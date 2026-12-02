# SPDX-FileCopyrightText: 2026 INTERCHAINED LLC
# SPDX-License-Identifier: BUSL-1.1
"""Batch BLAKE2b verification backends — upcycling slice S5.

This is the Python core's mirror of the Rust core's `verify` module
(rust/nedb-v2/src/verify.rs): the same preference values, the same
environment variable, the same report fields, and — above all — the
same verdict definition. A verdict is a pure function of
``(content, expected_hash)``: ``True`` iff the object hash of the
content equals the hash it is filed under. Backends are an execution
detail, never a semantic one; verdicts are bit-identical across them.

The object hash is the portal construction (see ``nedb.portal._b2``):
the first 32 bytes of BLAKE2b-512, hex-encoded — NOT
``digest_size=32``, which is a different parameterisation.

Backends:

* ``CpuVerifyBackend`` — the default, always available, defined
  directly in terms of :func:`object_hash`.
* ``GpuVerifyBackend`` — optional OpenCL backend. Detection loads the
  OpenCL runtime through ctypes (no import-time dependency),
  enumerates platforms and GPU devices, and compiles the BLAKE2b
  kernel; any failure at any step reports unavailable and selection
  falls back to CPU, silently and correctly. Items larger than
  ``MAX_GPU_ITEM_BYTES`` verify on CPU inside the GPU backend.

Selection: :func:`select_verify_backend` resolves a preference
(``"auto"`` / ``"cpu"`` / ``"gpu"``, from ``NEDB_VERIFY_BACKEND`` or
an argument) into a handle whose ``report`` records what was
requested, what actually runs, and whether an explicit GPU request
fell back — the same report shape the Rust core and the native
binding expose.
"""
from __future__ import annotations

import ctypes
import hashlib
import os

VERIFY_BACKEND_ENV = "NEDB_VERIFY_BACKEND"

PREFERENCES = ("auto", "cpu", "gpu")

#: Items above this size verify on CPU even in the GPU backend.
#: Mirrors the Rust core's MAX_GPU_ITEM_BYTES.
MAX_GPU_ITEM_BYTES = 4 * 1024 * 1024


def object_hash(data: bytes) -> str:
    """The NEDB object hash of ``data``: first 32 bytes of
    BLAKE2b-512, hex — identical to ``nedb.portal._b2`` and to the
    Rust core's ``store::blake2b``."""
    return hashlib.blake2b(data, digest_size=64).hexdigest()[:64]


def preference_from_env() -> str:
    """The preference named by ``NEDB_VERIFY_BACKEND``, defaulting to
    ``"auto"`` when unset or unrecognised."""
    raw = os.environ.get(VERIFY_BACKEND_ENV, "").strip().lower()
    return raw if raw in PREFERENCES else "auto"


class CpuVerifyBackend:
    """The ground-truth backend, defined by :func:`object_hash`."""

    name = "cpu"

    def verify_batch(self, items) -> list:
        """One verdict per ``(expected_hash, content)`` item, in order."""
        return [object_hash(content) == expected for expected, content in items]


class GpuVerifyBackend:
    """OpenCL GPU backend. Construction IS detection: it raises
    ``GpuUnavailable`` with the reason unless the runtime loads, a
    GPU device exists, and the kernel compiles for it."""

    name = "gpu-opencl"

    def __init__(self) -> None:
        self._cl, self._context, self._queue, self._kernel = _opencl_session()
        self._cpu = CpuVerifyBackend()
        self.last_error = None

    def verify_batch(self, items) -> list:
        items = list(items)
        if not items:
            return []
        verdicts = [False] * len(items)
        gpu_idx = []
        gpu_items = []
        for i, item in enumerate(items):
            if len(item[1]) > MAX_GPU_ITEM_BYTES:
                verdicts[i] = object_hash(item[1]) == item[0]
            else:
                gpu_idx.append(i)
                gpu_items.append(item)
        if not gpu_items:
            return verdicts
        try:
            results = _opencl_run(self._cl, self._context, self._queue,
                                  self._kernel, gpu_items)
        except Exception as exc:  # device failed mid-batch: finish on CPU
            self.last_error = str(exc)
            results = None
        if results is None:
            for slot in gpu_idx:
                expected, content = items[slot]
                verdicts[slot] = object_hash(content) == expected
        else:
            for slot, verdict in zip(gpu_idx, results):
                verdicts[slot] = verdict
        return verdicts


class GpuUnavailable(RuntimeError):
    """Raised when GPU detection fails; carries the reason."""


def _load_opencl():
    """Load the OpenCL runtime via ctypes. Raises GpuUnavailable."""
    candidates = []
    if os.name == "nt":
        candidates = ["OpenCL.dll"]
    elif os.uname().sysname == "Darwin":
        candidates = ["/System/Library/Frameworks/OpenCL.framework/OpenCL"]
    else:
        candidates = ["libOpenCL.so.1", "libOpenCL.so"]
    errors = []
    for name in candidates:
        try:
            return ctypes.CDLL(name)
        except OSError as exc:
            errors.append(f"{name}: {exc}")
    raise GpuUnavailable("OpenCL runtime not loadable (" + "; ".join(errors) + ")")


def _opencl_session():
    """Detection + session setup: platform → GPU device → context →
    queue → kernel build. Raises GpuUnavailable with the reason."""
    cl = _load_opencl()
    cl.clGetPlatformIDs.restype = ctypes.c_int
    cl.clGetPlatformIDs.argtypes = [ctypes.c_uint, ctypes.POINTER(ctypes.c_void_p),
                                    ctypes.POINTER(ctypes.c_uint)]
    num_platforms = ctypes.c_uint(0)
    rc = cl.clGetPlatformIDs(0, None, ctypes.byref(num_platforms))
    if rc != 0 or num_platforms.value == 0:
        raise GpuUnavailable(f"no OpenCL platforms (rc={rc})")
    platforms = (ctypes.c_void_p * num_platforms.value)()
    rc = cl.clGetPlatformIDs(num_platforms.value, platforms, None)
    if rc != 0:
        raise GpuUnavailable(f"clGetPlatformIDs failed (rc={rc})")
    cl.clGetDeviceIDs.restype = ctypes.c_int
    cl.clGetDeviceIDs.argtypes = [ctypes.c_void_p, ctypes.c_uint64, ctypes.c_uint,
                                  ctypes.POINTER(ctypes.c_void_p),
                                  ctypes.POINTER(ctypes.c_uint)]
    device = None
    for platform in platforms:
        num_devices = ctypes.c_uint(0)
        rc = cl.clGetDeviceIDs(platform, 1 << 2, 0, None, ctypes.byref(num_devices))
        if rc == 0 and num_devices.value > 0:
            devices = (ctypes.c_void_p * num_devices.value)()
            rc = cl.clGetDeviceIDs(platform, 1 << 2, num_devices.value, devices, None)
            if rc == 0:
                device = devices[0]
                break
    if device is None:
        raise GpuUnavailable("no OpenCL GPU device on any platform")
    cl.clCreateContext.restype = ctypes.c_void_p
    cl.clCreateContext.argtypes = [ctypes.c_void_p, ctypes.c_uint,
                                   ctypes.POINTER(ctypes.c_void_p), ctypes.c_void_p,
                                   ctypes.c_void_p, ctypes.POINTER(ctypes.c_int)]
    err = ctypes.c_int(0)
    device_arr = (ctypes.c_void_p * 1)(device)
    context = cl.clCreateContext(None, 1, device_arr, None, None, ctypes.byref(err))
    if not context or err.value != 0:
        raise GpuUnavailable(f"clCreateContext failed (rc={err.value})")
    cl.clCreateCommandQueue.restype = ctypes.c_void_p
    cl.clCreateCommandQueue.argtypes = [ctypes.c_void_p, ctypes.c_void_p,
                                        ctypes.c_uint64, ctypes.POINTER(ctypes.c_int)]
    queue = cl.clCreateCommandQueue(context, device, 0, ctypes.byref(err))
    if not queue or err.value != 0:
        raise GpuUnavailable(f"clCreateCommandQueue failed (rc={err.value})")
    cl.clCreateProgramWithSource.restype = ctypes.c_void_p
    cl.clCreateProgramWithSource.argtypes = [ctypes.c_void_p, ctypes.c_uint,
                                             ctypes.POINTER(ctypes.c_char_p),
                                             ctypes.POINTER(ctypes.c_size_t),
                                             ctypes.POINTER(ctypes.c_int)]
    src = _KERNEL_SRC.encode()
    src_arr = (ctypes.c_char_p * 1)(src)
    len_arr = (ctypes.c_size_t * 1)(len(src))
    program = cl.clCreateProgramWithSource(context, 1, src_arr, len_arr,
                                           ctypes.byref(err))
    if not program or err.value != 0:
        raise GpuUnavailable(f"clCreateProgramWithSource failed (rc={err.value})")
    cl.clBuildProgram.restype = ctypes.c_int
    cl.clBuildProgram.argtypes = [ctypes.c_void_p, ctypes.c_uint,
                                  ctypes.POINTER(ctypes.c_void_p), ctypes.c_char_p,
                                  ctypes.c_void_p, ctypes.c_void_p]
    rc = cl.clBuildProgram(program, 1, device_arr, None, None, None)
    if rc != 0:
        log = _build_log(cl, program, device)
        raise GpuUnavailable(f"BLAKE2b kernel build failed (rc={rc}): {log[:400]}")
    cl.clCreateKernel.restype = ctypes.c_void_p
    cl.clCreateKernel.argtypes = [ctypes.c_void_p, ctypes.c_char_p,
                                  ctypes.POINTER(ctypes.c_int)]
    kernel = cl.clCreateKernel(program, b"blake2b_verify_batch", ctypes.byref(err))
    if not kernel or err.value != 0:
        raise GpuUnavailable(f"clCreateKernel failed (rc={err.value})")
    return cl, context, queue, kernel


def _build_log(cl, program, device) -> str:
    try:
        cl.clGetProgramBuildInfo.restype = ctypes.c_int
        cl.clGetProgramBuildInfo.argtypes = [ctypes.c_void_p, ctypes.c_void_p,
                                             ctypes.c_uint, ctypes.c_size_t,
                                             ctypes.c_void_p,
                                             ctypes.POINTER(ctypes.c_size_t)]
        size = ctypes.c_size_t(0)
        cl.clGetProgramBuildInfo(program, device, 0x1183, 0, None, ctypes.byref(size))
        buf = ctypes.create_string_buffer(max(size.value, 1))
        cl.clGetProgramBuildInfo(program, device, 0x1183, len(buf), buf, None)
        return buf.value.decode(errors="replace")
    except Exception:
        return ""


def _opencl_run(cl, context, queue, kernel, items):
    """Run one packed batch on the device; returns a list of bool.
    Raises on any OpenCL error (the caller falls back to CPU)."""
    n = len(items)
    contents = bytearray()
    offsets = []
    lengths = []
    expected = bytearray()
    for exp, content in items:
        offsets.append(len(contents))
        lengths.append(len(content))
        contents.extend(content)
        raw = bytes.fromhex(exp)
        if len(raw) != 32:
            raise ValueError("expected hash is not 32 bytes")
        expected.extend(raw)
    if not contents:
        contents = bytearray(b"\0")

    cl.clCreateBuffer.restype = ctypes.c_void_p
    cl.clCreateBuffer.argtypes = [ctypes.c_void_p, ctypes.c_uint64, ctypes.c_size_t,
                                  ctypes.c_void_p, ctypes.POINTER(ctypes.c_int)]
    cl.clSetKernelArg.restype = ctypes.c_int
    cl.clSetKernelArg.argtypes = [ctypes.c_void_p, ctypes.c_uint, ctypes.c_size_t,
                                  ctypes.c_void_p]
    cl.clEnqueueNDRangeKernel.restype = ctypes.c_int
    cl.clEnqueueNDRangeKernel.argtypes = [ctypes.c_void_p, ctypes.c_void_p,
                                          ctypes.c_uint, ctypes.c_void_p,
                                          ctypes.POINTER(ctypes.c_size_t),
                                          ctypes.c_void_p, ctypes.c_uint,
                                          ctypes.c_void_p, ctypes.c_void_p]
    cl.clEnqueueReadBuffer.restype = ctypes.c_int
    cl.clEnqueueReadBuffer.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_uint,
                                       ctypes.c_size_t, ctypes.c_size_t,
                                       ctypes.c_void_p, ctypes.c_uint,
                                       ctypes.c_void_p, ctypes.c_void_p]
    cl.clReleaseMemObject.restype = ctypes.c_int
    cl.clReleaseMemObject.argtypes = [ctypes.c_void_p]

    READ_ONLY, WRITE_ONLY, COPY_HOST = 1, 2, 32
    err = ctypes.c_int(0)

    def buf(flags, data):
        raw = bytes(data)
        cbuf = ctypes.create_string_buffer(raw, max(len(raw), 1))
        mem = cl.clCreateBuffer(context, flags, max(len(raw), 1), cbuf,
                                ctypes.byref(err))
        if not mem or err.value != 0:
            raise RuntimeError(f"clCreateBuffer failed (rc={err.value})")
        return mem, cbuf  # cbuf kept alive until the kernel has run

    off_arr = (ctypes.c_uint * n)(*offsets)
    len_arr = (ctypes.c_uint * n)(*lengths)
    bufs = []
    keepalive = []
    try:
        for flags, data in ((READ_ONLY | COPY_HOST, contents),
                            (READ_ONLY | COPY_HOST, off_arr),
                            (READ_ONLY | COPY_HOST, len_arr),
                            (READ_ONLY | COPY_HOST, expected)):
            mem, keep = buf(flags, data if isinstance(data, (bytes, bytearray)) else bytes(data))
            bufs.append(mem)
            keepalive.append(keep)
        mem, _ = buf(WRITE_ONLY, bytearray(n))
        bufs.append(mem)
        for i, mem in enumerate(bufs):
            mem_ref = ctypes.c_void_p(mem)
            rc = cl.clSetKernelArg(kernel, i, ctypes.sizeof(ctypes.c_void_p),
                                   ctypes.byref(mem_ref))
            if rc != 0:
                raise RuntimeError(f"clSetKernelArg failed (rc={rc})")
        global_size = (ctypes.c_size_t * 1)(n)
        rc = cl.clEnqueueNDRangeKernel(queue, kernel, 1, None, global_size,
                                       None, 0, None, None)
        if rc != 0:
            raise RuntimeError(f"clEnqueueNDRangeKernel failed (rc={rc})")
        out = ctypes.create_string_buffer(n)
        rc = cl.clEnqueueReadBuffer(queue, bufs[4], 1, 0, n, out, 0, None, None)
        if rc != 0:
            raise RuntimeError(f"clEnqueueReadBuffer failed (rc={rc})")
        return [b != 0 for b in out.raw]
    finally:
        for mem in bufs:
            cl.clReleaseMemObject(mem)


#: The BLAKE2b-512 batch kernel, byte-for-byte the same source the
#: Rust core compiles (rust/nedb-v2/src/verify/gpu.rs). The parameter
#: word 0x01010040 (digest 64, key 0, fanout 1, depth 1) is what makes
#: GPU verdicts identical to the CPU construction.
_KERNEL_SRC = r"""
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
"""


class VerifyBackendHandle:
    """A resolved backend plus its report — the mirror of the Rust
    core's ``VerifyBackendHandle``."""

    def __init__(self, backend, report) -> None:
        self._backend = backend
        self.report = report

    @property
    def name(self) -> str:
        return self._backend.name

    def verify_batch(self, items) -> list:
        return self._backend.verify_batch(items)


def select_verify_backend(preference=None) -> VerifyBackendHandle:
    """Resolve a preference into the backend that will actually run.

    Total, like the Rust core's: never raises. ``preference=None``
    reads ``NEDB_VERIFY_BACKEND``. The returned handle's ``report``
    is a dict with the Rust report's fields: ``requested``,
    ``active``, ``fell_back``, ``detail``.
    """
    pref = preference if preference in PREFERENCES else preference_from_env()
    if pref == "cpu":
        return VerifyBackendHandle(
            CpuVerifyBackend(),
            {"requested": "cpu", "active": "cpu", "fell_back": False,
             "detail": "cpu backend requested"})
    try:
        backend = GpuVerifyBackend()
    except GpuUnavailable as exc:
        return VerifyBackendHandle(
            CpuVerifyBackend(),
            {"requested": pref, "active": "cpu",
             "fell_back": pref == "gpu", "detail": str(exc)})
    return VerifyBackendHandle(
        backend,
        {"requested": pref, "active": backend.name, "fell_back": False,
         "detail": "gpu device detected"})


def verify_batch(items, preference=None) -> list:
    """Convenience: select a backend and verify one batch."""
    return select_verify_backend(preference).verify_batch(items)
