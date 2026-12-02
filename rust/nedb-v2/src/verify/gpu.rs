//! OpenCL GPU backend for batch BLAKE2b verification (feature
//! `gpu-verify`).
//!
//! Why OpenCL, and why loaded dynamically:
//!
//! * BLAKE2b is built on 64-bit words and 64-bit rotations. OpenCL C
//!   has native `ulong` arithmetic, so the kernel below is a faithful
//!   port of the same algorithm the CPU path runs — bit-identical by
//!   construction. (WGSL, the wgpu shader language, has no portable
//!   64-bit integers; CUDA would tie the engine to one vendor.)
//! * The OpenCL library is `dlopen`ed at detection time via
//!   `libloading`. There is no link-time dependency: the engine binary
//!   is byte-identical in behaviour on a machine with no GPU, no
//!   driver, or no OpenCL runtime — detection simply reports
//!   unavailable and selection falls back to CPU.
//!
//! Detection is total and happens once, in [`try_create`]: load the
//! library → enumerate platforms → find a GPU device → create a
//! context/queue → BUILD the kernel. A driver that cannot compile
//! the kernel fails detection, not the first batch. Any later runtime
//! failure inside a batch falls back to CPU for that batch — verdicts
//! are never allowed to depend on GPU health.
//!
//! Batching contract: items are packed into one contents buffer with
//! per-item offset/length/expected-hash arrays; one work-item per
//! object computes BLAKE2b-512 and compares the first 32 digest bytes
//! against the expected hash. Items larger than [`MAX_GPU_ITEM_BYTES`]
//! are verified on the CPU inside this backend (a documented internal
//! split — the verdict function is identical, so the split is
//! unobservable except in timing).

use std::ffi::{c_char, c_void, CString};
use std::sync::{Arc, Mutex};

use libloading::Library;

use super::{verify_one_cpu, VerifyBackend, VerifyItem};

/// Items above this size verify on CPU even in the GPU backend:
/// object payloads in this engine are JSON documents, and a 4 MiB
/// cap keeps every realistic object on the GPU path while bounding
/// the packed buffer.
const MAX_GPU_ITEM_BYTES: usize = 4 * 1024 * 1024;

const CL_DEVICE_TYPE_GPU: u64 = 1 << 2;
const CL_MEM_READ_ONLY: u64 = 1 << 0;
const CL_MEM_WRITE_ONLY: u64 = 1 << 1;
const CL_MEM_COPY_HOST_PTR: u64 = 1 << 5;
const CL_PROGRAM_BUILD_LOG: u32 = 0x1183;
const CL_SUCCESS: i32 = 0;

type ClPlatform = *mut c_void;
type ClDevice = *mut c_void;
type ClContext = *mut c_void;
type ClQueue = *mut c_void;
type ClMem = *mut c_void;
type ClProgram = *mut c_void;
type ClKernel = *mut c_void;

/// The dozen OpenCL entry points this backend needs, resolved from
/// the dynamically loaded library.
struct Cl {
    get_platform_ids: unsafe extern "C" fn(u32, *mut ClPlatform, *mut u32) -> i32,
    get_device_ids: unsafe extern "C" fn(ClPlatform, u64, u32, *mut ClDevice, *mut u32) -> i32,
    create_context: unsafe extern "C" fn(
        *const isize,
        u32,
        *const ClDevice,
        Option<unsafe extern "C" fn(*const c_char, *const c_void, usize, *mut c_void)>,
        *mut c_void,
        *mut i32,
    ) -> ClContext,
    release_context: unsafe extern "C" fn(ClContext) -> i32,
    create_command_queue: unsafe extern "C" fn(ClQueue, ClDevice, u64, *mut i32) -> ClQueue,
    release_command_queue: unsafe extern "C" fn(ClQueue) -> i32,
    create_buffer: unsafe extern "C" fn(ClContext, u64, usize, *mut c_void, *mut i32) -> ClMem,
    release_mem_object: unsafe extern "C" fn(ClMem) -> i32,
    enqueue_write_buffer: unsafe extern "C" fn(
        ClQueue, ClMem, u32, usize, usize, *const c_void, u32, *const c_void, *mut c_void,
    ) -> i32,
    create_program_with_source: unsafe extern "C" fn(
        ClContext, u32, *const *const c_char, *const usize, *mut i32,
    ) -> ClProgram,
    build_program: unsafe extern "C" fn(
        ClProgram, u32, *const ClDevice, *const c_char, Option<unsafe extern "C" fn(ClProgram, *mut c_void)>, *mut c_void,
    ) -> i32,
    get_program_build_info: unsafe extern "C" fn(
        ClProgram, ClDevice, u32, usize, *mut c_void, *mut usize,
    ) -> i32,
    release_program: unsafe extern "C" fn(ClProgram) -> i32,
    create_kernel: unsafe extern "C" fn(ClProgram, *const c_char, *mut i32) -> ClKernel,
    release_kernel: unsafe extern "C" fn(ClKernel) -> i32,
    set_kernel_arg: unsafe extern "C" fn(ClKernel, u32, usize, *const c_void) -> i32,
    enqueue_nd_range_kernel: unsafe extern "C" fn(
        ClQueue, ClKernel, u32, *const usize, *const usize, *const usize, u32, *const c_void, *mut c_void,
    ) -> i32,
    enqueue_read_buffer: unsafe extern "C" fn(
        ClQueue, ClMem, u32, usize, usize, *mut c_void, u32, *const c_void, *mut c_void,
    ) -> i32,
    finish: unsafe extern "C" fn(ClQueue) -> i32,
}

macro_rules! sym {
    ($lib:expr, $name:literal, $ty:ty) => {
        *$lib
            .get::<$ty>($name.as_bytes())
            .map_err(|e| format!("OpenCL symbol {} unavailable: {e}", $name))?
    };
}

impl Cl {
    fn load(lib: &Library) -> Result<Cl, String> {
        // SAFETY: each symbol name is the documented OpenCL entry
        // point and each function-pointer type restates its C
        // signature from the OpenCL headers. libloading guarantees
        // the symbol stays valid while `lib` is alive; the backend
        // owns the Library for exactly that reason.
        unsafe {
            Ok(Cl {
                get_platform_ids: sym!(lib, "clGetPlatformIDs", unsafe extern "C" fn(u32, *mut ClPlatform, *mut u32) -> i32),
                get_device_ids: sym!(lib, "clGetDeviceIDs", unsafe extern "C" fn(ClPlatform, u64, u32, *mut ClDevice, *mut u32) -> i32),
                create_context: sym!(lib, "clCreateContext", unsafe extern "C" fn(*const isize, u32, *const ClDevice, Option<unsafe extern "C" fn(*const c_char, *const c_void, usize, *mut c_void)>, *mut c_void, *mut i32) -> ClContext),
                release_context: sym!(lib, "clReleaseContext", unsafe extern "C" fn(ClContext) -> i32),
                create_command_queue: sym!(lib, "clCreateCommandQueue", unsafe extern "C" fn(ClQueue, ClDevice, u64, *mut i32) -> ClQueue),
                release_command_queue: sym!(lib, "clReleaseCommandQueue", unsafe extern "C" fn(ClQueue) -> i32),
                create_buffer: sym!(lib, "clCreateBuffer", unsafe extern "C" fn(ClContext, u64, usize, *mut c_void, *mut i32) -> ClMem),
                release_mem_object: sym!(lib, "clReleaseMemObject", unsafe extern "C" fn(ClMem) -> i32),
                enqueue_write_buffer: sym!(lib, "clEnqueueWriteBuffer", unsafe extern "C" fn(ClQueue, ClMem, u32, usize, usize, *const c_void, u32, *const c_void, *mut c_void) -> i32),
                create_program_with_source: sym!(lib, "clCreateProgramWithSource", unsafe extern "C" fn(ClContext, u32, *const *const c_char, *const usize, *mut i32) -> ClProgram),
                build_program: sym!(lib, "clBuildProgram", unsafe extern "C" fn(ClProgram, u32, *const ClDevice, *const c_char, Option<unsafe extern "C" fn(ClProgram, *mut c_void)>, *mut c_void) -> i32),
                get_program_build_info: sym!(lib, "clGetProgramBuildInfo", unsafe extern "C" fn(ClProgram, ClDevice, u32, usize, *mut c_void, *mut usize) -> i32),
                release_program: sym!(lib, "clReleaseProgram", unsafe extern "C" fn(ClProgram) -> i32),
                create_kernel: sym!(lib, "clCreateKernel", unsafe extern "C" fn(ClProgram, *const c_char, *mut i32) -> ClKernel),
                release_kernel: sym!(lib, "clReleaseKernel", unsafe extern "C" fn(ClKernel) -> i32),
                set_kernel_arg: sym!(lib, "clSetKernelArg", unsafe extern "C" fn(ClKernel, u32, usize, *const c_void) -> i32),
                enqueue_nd_range_kernel: sym!(lib, "clEnqueueNDRangeKernel", unsafe extern "C" fn(ClQueue, ClKernel, u32, *const usize, *const usize, *const usize, u32, *const c_void, *mut c_void) -> i32),
                enqueue_read_buffer: sym!(lib, "clEnqueueReadBuffer", unsafe extern "C" fn(ClQueue, ClMem, u32, usize, usize, *mut c_void, u32, *const c_void, *mut c_void) -> i32),
                finish: sym!(lib, "clFinish", unsafe extern "C" fn(ClQueue) -> i32),
            })
        }
    }
}

struct Inner {
    cl: Cl,
    context: ClContext,
    queue: ClQueue,
    kernel: ClKernel,
    program: ClProgram,
    device: ClDevice,
    /// Last mid-batch error, if any batch had to finish on CPU.
    last_error: Option<String>,
}

// SAFETY: every OpenCL object in `Inner` is only ever touched while
// holding the backend's Mutex, and OpenCL contexts/queues are
// documented thread-safe handles. The Library is kept alive in the
// backend so the function pointers in `Cl` never dangle.
unsafe impl Send for Inner {}

pub struct GpuVerifyBackend {
    _lib: Library,
    inner: Mutex<Inner>,
}

// SAFETY: see Inner — all mutable state is behind the Mutex.
unsafe impl Sync for GpuVerifyBackend {}

impl Drop for Inner {
    fn drop(&mut self) {
        unsafe {
            (self.cl.release_kernel)(self.kernel);
            (self.cl.release_program)(self.program);
            (self.cl.release_command_queue)(self.queue);
            (self.cl.release_context)(self.context);
        }
    }
}

fn library_candidates() -> Vec<&'static str> {
    #[cfg(target_os = "windows")]
    {
        vec!["OpenCL.dll"]
    }
    #[cfg(target_os = "macos")]
    {
        vec!["/System/Library/Frameworks/OpenCL.framework/OpenCL", "libOpenCL.dylib"]
    }
    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
    {
        vec!["libOpenCL.so.1", "libOpenCL.so"]
    }
}

/// Attempt full GPU detection. `Ok` means: library loaded, a GPU
/// device exists, and the BLAKE2b kernel compiled for it. Every other
/// outcome is an `Err` carrying the reason, which selection records
/// in its report while falling back to CPU.
pub(super) fn try_create() -> Result<Arc<dyn VerifyBackend>, String> {
    let mut load_errors = Vec::new();
    let mut lib = None;
    for name in library_candidates() {
        match unsafe { Library::new(name) } {
            Ok(l) => {
                lib = Some(l);
                break;
            }
            Err(e) => load_errors.push(format!("{name}: {e}")),
        }
    }
    let lib = lib.ok_or_else(|| {
        format!("OpenCL runtime not loadable ({})", load_errors.join("; "))
    })?;
    let backend = GpuVerifyBackend::with_library(lib)?;
    Ok(Arc::new(backend))
}

impl GpuVerifyBackend {
    fn with_library(lib: Library) -> Result<Self, String> {
        let cl = Cl::load(&lib)?;
        unsafe {
            let mut num_platforms = 0u32;
            let mut rc = (cl.get_platform_ids)(0, std::ptr::null_mut(), &mut num_platforms);
            if rc != CL_SUCCESS || num_platforms == 0 {
                return Err(format!("no OpenCL platforms (rc={rc})"));
            }
            let mut platforms = vec![std::ptr::null_mut(); num_platforms as usize];
            rc = (cl.get_platform_ids)(num_platforms, platforms.as_mut_ptr(), std::ptr::null_mut());
            if rc != CL_SUCCESS {
                return Err(format!("clGetPlatformIDs failed (rc={rc})"));
            }
            // First platform that offers a GPU device wins.
            let mut found: Option<(ClPlatform, ClDevice)> = None;
            for platform in platforms {
                let mut num_devices = 0u32;
                let rc = (cl.get_device_ids)(
                    platform,
                    CL_DEVICE_TYPE_GPU,
                    0,
                    std::ptr::null_mut(),
                    &mut num_devices,
                );
                if rc == CL_SUCCESS && num_devices > 0 {
                    let mut devices = vec![std::ptr::null_mut(); num_devices as usize];
                    if (cl.get_device_ids)(
                        platform,
                        CL_DEVICE_TYPE_GPU,
                        num_devices,
                        devices.as_mut_ptr(),
                        std::ptr::null_mut(),
                    ) == CL_SUCCESS
                    {
                        found = Some((platform, devices[0]));
                        break;
                    }
                }
            }
            let (_platform, device) = found.ok_or("no OpenCL GPU device on any platform")?;

            let mut err = 0i32;
            let context = (cl.create_context)(
                std::ptr::null(),
                1,
                &device,
                None,
                std::ptr::null_mut(),
                &mut err,
            );
            if context.is_null() || err != CL_SUCCESS {
                return Err(format!("clCreateContext failed (rc={err})"));
            }
            let queue = (cl.create_command_queue)(context, device, 0, &mut err);
            if queue.is_null() || err != CL_SUCCESS {
                (cl.release_context)(context);
                return Err(format!("clCreateCommandQueue failed (rc={err})"));
            }
            let src = CString::new(KERNEL_SRC).expect("kernel source has no NUL");
            let src_ptr = src.as_ptr();
            let src_len = src.as_bytes().len();
            let program = (cl.create_program_with_source)(
                context,
                1,
                &src_ptr,
                &src_len,
                &mut err,
            );
            if program.is_null() || err != CL_SUCCESS {
                (cl.release_command_queue)(queue);
                (cl.release_context)(context);
                return Err(format!("clCreateProgramWithSource failed (rc={err})"));
            }
            let rc = (cl.build_program)(
                program,
                1,
                &device,
                std::ptr::null(),
                None,
                std::ptr::null_mut(),
            );
            if rc != CL_SUCCESS {
                // Surface the driver's own build log (truncated) —
                // this is the one failure an operator can act on.
                let mut log_len = 0usize;
                (cl.get_program_build_info)(
                    program,
                    device,
                    CL_PROGRAM_BUILD_LOG,
                    0,
                    std::ptr::null_mut(),
                    &mut log_len,
                );
                let mut log = vec![0u8; log_len.max(1)];
                (cl.get_program_build_info)(
                    program,
                    device,
                    CL_PROGRAM_BUILD_LOG,
                    log.len(),
                    log.as_mut_ptr() as *mut c_void,
                    std::ptr::null_mut(),
                );
                let log = String::from_utf8_lossy(&log);
                let log: String = log.chars().take(400).collect();
                (cl.release_program)(program);
                (cl.release_command_queue)(queue);
                (cl.release_context)(context);
                return Err(format!("BLAKE2b kernel build failed (rc={rc}): {log}"));
            }
            let kernel_name = CString::new("blake2b_verify_batch").expect("static name");
            let kernel = (cl.create_kernel)(program, kernel_name.as_ptr(), &mut err);
            if kernel.is_null() || err != CL_SUCCESS {
                (cl.release_program)(program);
                (cl.release_command_queue)(queue);
                (cl.release_context)(context);
                return Err(format!("clCreateKernel failed (rc={err})"));
            }
            Ok(GpuVerifyBackend {
                _lib: lib,
                inner: Mutex::new(Inner {
                    cl,
                    context,
                    queue,
                    kernel,
                    program,
                    device,
                    last_error: None,
                }),
            })
        }
    }

    /// Run the packed batch on the device. Any OpenCL error returns
    /// `Err` and the caller finishes the whole batch on CPU.
    fn run_on_device(inner: &Inner, items: &[VerifyItem]) -> Result<Vec<bool>, String> {
        let cl = &inner.cl;
        let n = items.len();
        let mut contents: Vec<u8> = Vec::new();
        let mut offsets: Vec<u32> = Vec::with_capacity(n);
        let mut lengths: Vec<u32> = Vec::with_capacity(n);
        let mut expected: Vec<u8> = Vec::with_capacity(n * 32);
        for item in items {
            offsets.push(contents.len() as u32);
            lengths.push(item.content.len() as u32);
            contents.extend_from_slice(item.content);
            let raw = hex::decode(item.expected_hash)
                .map_err(|_| "expected hash is not hex".to_string())?;
            if raw.len() != 32 {
                return Err("expected hash is not 32 bytes".to_string());
            }
            expected.extend_from_slice(&raw);
        }
        if contents.is_empty() {
            contents.push(0); // zero-length buffers are not portable
        }
        unsafe {
            let mut err = 0i32;
            let mk_buf = |flags: u64, size: usize, host: *mut c_void, err: &mut i32| {
                (cl.create_buffer)(inner.context, flags, size.max(1), host, err)
            };
            let b_contents = mk_buf(CL_MEM_READ_ONLY | CL_MEM_COPY_HOST_PTR, contents.len(), contents.as_ptr() as *mut c_void, &mut err);
            if b_contents.is_null() || err != CL_SUCCESS { return Err(format!("contents buffer (rc={err})")); }
            let b_offsets = mk_buf(CL_MEM_READ_ONLY | CL_MEM_COPY_HOST_PTR, offsets.len() * 4, offsets.as_ptr() as *mut c_void, &mut err);
            if b_offsets.is_null() || err != CL_SUCCESS { (cl.release_mem_object)(b_contents); return Err(format!("offsets buffer (rc={err})")); }
            let b_lengths = mk_buf(CL_MEM_READ_ONLY | CL_MEM_COPY_HOST_PTR, lengths.len() * 4, lengths.as_ptr() as *mut c_void, &mut err);
            if b_lengths.is_null() || err != CL_SUCCESS { (cl.release_mem_object)(b_contents); (cl.release_mem_object)(b_offsets); return Err(format!("lengths buffer (rc={err})")); }
            let b_expected = mk_buf(CL_MEM_READ_ONLY | CL_MEM_COPY_HOST_PTR, expected.len(), expected.as_ptr() as *mut c_void, &mut err);
            if b_expected.is_null() || err != CL_SUCCESS { (cl.release_mem_object)(b_contents); (cl.release_mem_object)(b_offsets); (cl.release_mem_object)(b_lengths); return Err(format!("expected buffer (rc={err})")); }
            let b_verdicts = mk_buf(CL_MEM_WRITE_ONLY, n, std::ptr::null_mut(), &mut err);
            if b_verdicts.is_null() || err != CL_SUCCESS { (cl.release_mem_object)(b_contents); (cl.release_mem_object)(b_offsets); (cl.release_mem_object)(b_lengths); (cl.release_mem_object)(b_expected); return Err(format!("verdicts buffer (rc={err})")); }

            let bufs = [b_contents, b_offsets, b_lengths, b_expected, b_verdicts];
            let mut rc = CL_SUCCESS;
            for (i, buf) in bufs.iter().enumerate() {
                rc = (cl.set_kernel_arg)(inner.kernel, i as u32, std::mem::size_of::<ClMem>(), buf as *const ClMem as *const c_void);
                if rc != CL_SUCCESS { break; }
            }
            if rc == CL_SUCCESS {
                let global = n;
                rc = (cl.enqueue_nd_range_kernel)(inner.queue, inner.kernel, 1, std::ptr::null(), &global, std::ptr::null(), 0, std::ptr::null(), std::ptr::null_mut());
            }
            let mut verdicts = vec![0u8; n];
            if rc == CL_SUCCESS {
                rc = (cl.enqueue_read_buffer)(inner.queue, b_verdicts, 1, 0, n, verdicts.as_mut_ptr() as *mut c_void, 0, std::ptr::null(), std::ptr::null_mut());
            }
            if rc == CL_SUCCESS {
                rc = (cl.finish)(inner.queue);
            }
            for buf in bufs {
                (cl.release_mem_object)(buf);
            }
            if rc != CL_SUCCESS {
                return Err(format!("batch execution failed (rc={rc})"));
            }
            Ok(verdicts.iter().map(|v| *v != 0).collect())
        }
    }
}

impl VerifyBackend for GpuVerifyBackend {
    fn name(&self) -> &'static str {
        "gpu-opencl"
    }

    fn verify_batch(&self, items: &[VerifyItem]) -> Vec<bool> {
        if items.is_empty() {
            return Vec::new();
        }
        // Split: oversize items verify on CPU (identical verdicts by
        // construction); the rest go to the device as one batch.
        let mut verdicts: Vec<bool> = vec![false; items.len()];
        let mut gpu_idx: Vec<usize> = Vec::new();
        let mut gpu_items: Vec<VerifyItem> = Vec::new();
        for (i, item) in items.iter().enumerate() {
            if item.content.len() > MAX_GPU_ITEM_BYTES {
                verdicts[i] = verify_one_cpu(item);
            } else {
                gpu_idx.push(i);
                gpu_items.push(*item);
            }
        }
        if gpu_items.is_empty() {
            return verdicts;
        }
        let outcome = {
            let mut inner = self.inner.lock().expect("gpu backend mutex");
            match Self::run_on_device(&inner, &gpu_items) {
                Ok(v) => Ok(v),
                Err(e) => {
                    inner.last_error = Some(e);
                    Err(())
                }
            }
        };
        match outcome {
            Ok(gpu_verdicts) => {
                for (slot, v) in gpu_idx.iter().zip(gpu_verdicts) {
                    verdicts[*slot] = v;
                }
            }
            Err(()) => {
                // Device failed mid-batch: the whole batch finishes on
                // CPU. Verdicts never depend on GPU health.
                for slot in gpu_idx {
                    verdicts[slot] = verify_one_cpu(&items[slot]);
                }
            }
        }
        verdicts
    }
}

/// BLAKE2b-512 (unkeyed), first 32 digest bytes compared against the
/// expected hash — the same construction as `store::blake2b`. The
/// parameter block word `0x01010040` encodes digest_length=64,
/// key_length=0, fanout=1, depth=1, matching `Blake2b512::new()`.
/// Ported from RFC 7693; OpenCL C's native `ulong` keeps the 64-bit
/// rotations exact.
const KERNEL_SRC: &str = r#"
__constant ulong IV[8] = {
    0x6a09e667f3bcc908UL, 0xbb67ae8584caa73bUL,
    0x3c6ef372fe94f82bUL, 0xa54ff53a5f1d36f1UL,
    0x510e527fade682d1UL, 0x9b05688c2b3e6c1fUL,
    0x1f83d9abfb41bd6bUL, 0x5be0cd19137e2179UL
};
__constant uchar SIGMA[12][16] = {
    {  0,  1,  2,  3,  4,  5,  6,  7,  8,  9, 10, 11, 12, 13, 14, 15 },
    { 14, 10,  4,  8,  9, 15, 13,  6,  1, 12,  0,  2, 11,  7,  5,  3 },
    { 11,  8, 12,  0,  5,  2, 15, 13, 10, 14,  3,  6,  7,  1,  9,  4 },
    {  7,  9,  3,  1, 13, 12, 11, 14,  2,  6,  5, 10,  4,  0, 15,  8 },
    {  9,  0,  5,  7,  2,  4, 10, 15, 14,  1, 11, 12,  6,  8,  3, 13 },
    {  2, 12,  6, 10,  0, 11,  8,  3,  4, 13,  7,  5, 15, 14,  1,  9 },
    { 12,  5,  1, 15, 14, 13,  4, 10,  0,  7,  6,  3,  9,  2,  8, 11 },
    { 13, 11,  7, 14, 12,  1,  3,  9,  5,  0, 15,  4,  8,  6,  2, 10 },
    {  6, 15, 14,  9, 11,  3,  0,  8, 12,  2, 13,  7,  1,  4, 10,  5 },
    { 10,  2,  8,  4,  7,  6,  1,  5, 15, 11,  9, 14,  3, 12, 13,  0 },
    {  0,  1,  2,  3,  4,  5,  6,  7,  8,  9, 10, 11, 12, 13, 14, 15 },
    { 14, 10,  4,  8,  9, 15, 13,  6,  1, 12,  0,  2, 11,  7,  5,  3 }
};
#define ROTR64(x, y) (((x) >> (y)) ^ ((x) << (64 - (y))))
#define G(v, a, b, c, d, x, y) do { \
    v[a] = v[a] + v[b] + (x); v[d] = ROTR64(v[d] ^ v[a], 32); \
    v[c] = v[c] + v[d];       v[b] = ROTR64(v[b] ^ v[c], 24); \
    v[a] = v[a] + v[b] + (y); v[d] = ROTR64(v[d] ^ v[a], 16); \
    v[c] = v[c] + v[d];       v[b] = ROTR64(v[b] ^ v[c], 63); \
} while (0)

static ulong load64(const uchar *src) {
    ulong w = 0;
    for (int i = 0; i < 8; i++) w |= ((ulong)src[i]) << (8 * i);
    return w;
}

static void compress(ulong h[8], const uchar block[128], ulong t, int last) {
    ulong m[16];
    ulong v[16];
    for (int i = 0; i < 16; i++) m[i] = load64(block + i * 8);
    for (int i = 0; i < 8; i++) { v[i] = h[i]; v[i + 8] = IV[i]; }
    v[12] ^= t;
    if (last) v[14] = ~v[14];
    for (int r = 0; r < 12; r++) {
        G(v, 0, 4,  8, 12, m[SIGMA[r][ 0]], m[SIGMA[r][ 1]]);
        G(v, 1, 5,  9, 13, m[SIGMA[r][ 2]], m[SIGMA[r][ 3]]);
        G(v, 2, 6, 10, 14, m[SIGMA[r][ 4]], m[SIGMA[r][ 5]]);
        G(v, 3, 7, 11, 15, m[SIGMA[r][ 6]], m[SIGMA[r][ 7]]);
        G(v, 0, 5, 10, 15, m[SIGMA[r][ 8]], m[SIGMA[r][ 9]]);
        G(v, 1, 6, 11, 12, m[SIGMA[r][10]], m[SIGMA[r][11]]);
        G(v, 2, 7,  8, 13, m[SIGMA[r][12]], m[SIGMA[r][13]]);
        G(v, 3, 4,  9, 14, m[SIGMA[r][14]], m[SIGMA[r][15]]);
    }
    for (int i = 0; i < 8; i++) h[i] ^= v[i] ^ v[i + 8];
}

__kernel void blake2b_verify_batch(
    __global const uchar *contents,
    __global const uint  *offsets,
    __global const uint  *lengths,
    __global const uchar *expected,
    __global uchar       *verdicts)
{
    uint idx = get_global_id(0);
    __global const uchar *data = contents + offsets[idx];
    uint len = lengths[idx];
    ulong h[8];
    for (int i = 0; i < 8; i++) h[i] = IV[i];
    h[0] ^= 0x01010040UL;
    if (len == 0) {
        uchar block[128];
        for (int i = 0; i < 128; i++) block[i] = 0;
        compress(h, block, 0, 1);
    } else {
        uint remaining = len;
        __global const uchar *p = data;
        uchar block[128];
        while (remaining > 128) {
            for (int i = 0; i < 128; i++) block[i] = p[i];
            compress(h, block, (ulong)(len - remaining + 128), 0);
            p += 128;
            remaining -= 128;
        }
        for (uint i = 0; i < 128; i++) block[i] = (i < remaining) ? p[i] : (uchar)0;
        compress(h, block, (ulong)len, 1);
    }
    uchar ok = 1;
    for (int i = 0; i < 4; i++) {
        ulong w = h[i];
        for (int j = 0; j < 8; j++) {
            if ((uchar)(w >> (8 * j)) != expected[idx * 32 + i * 8 + j]) ok = 0;
        }
    }
    verdicts[idx] = ok;
}
"#;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detection_is_total_on_this_machine() {
        // With or without a GPU, try_create must return — never panic,
        // never hang detection. (On the CI/VM fleet this exercises the
        // unavailable path; on a GPU box it exercises construction,
        // and a constructed backend must honour the contract.)
        match try_create() {
            Ok(backend) => {
                assert_eq!(backend.name(), "gpu-opencl");
                let content = b"hello nedb".to_vec();
                let good = crate::store::blake2b(&content);
                let items = vec![
                    VerifyItem { expected_hash: &good, content: &content },
                    VerifyItem { expected_hash: &good, content: b"tampered" },
                ];
                assert_eq!(backend.verify_batch(&items), vec![true, false]);
            }
            Err(reason) => {
                assert!(!reason.is_empty());
            }
        }
    }

    #[test]
    fn kernel_source_carries_the_parameter_block() {
        // The one constant that decides bit-identity with the CPU
        // construction: digest_length=64, key_length=0, fanout=1,
        // depth=1 → 0x01010040. If this drifts, GPU verdicts drift.
        assert!(KERNEL_SRC.contains("0x01010040"));
        assert!(KERNEL_SRC.contains("blake2b_verify_batch"));
    }
}
