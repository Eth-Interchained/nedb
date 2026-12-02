//! Batch BLAKE2b verification backends — upcycling slice S5.
//!
//! Boot hydration verifies every live object before trusting it: the
//! object's bytes must hash (BLAKE2b-512, first 32 bytes, hex — the
//! [`crate::store::blake2b`] construction) to the hash it is filed
//! under. That check is a pure function of `(content, expected_hash)`,
//! which makes it batchable and, in principle, GPU-shaped: thousands of
//! independent hashes with no shared state.
//!
//! This module is the backend seam for that batch verification:
//!
//! * [`VerifyBackend`] — the contract. `verify_batch` returns one
//!   verdict per item, in order. A verdict is `true` iff
//!   `blake2b(content) == expected_hash`. EVERY backend must produce
//!   bit-identical verdicts; the backend is an execution detail, never
//!   a semantic one.
//! * [`CpuVerifyBackend`] — the default, always available, defined
//!   directly in terms of [`crate::store::blake2b`].
//! * An optional OpenCL GPU backend (cargo feature `gpu-verify`,
//!   module `gpu`) for machines with a usable GPU. It is selected only
//!   after runtime detection succeeds (library load → platform → GPU
//!   device → kernel build). Any failure at any step degrades to the
//!   CPU backend, silently and correctly.
//!
//! Selection is governed by [`VerifyPreference`] (`auto` / `cpu` /
//! `gpu`), sourced from the `NEDB_VERIFY_BACKEND` environment variable
//! or passed programmatically. [`select_verify_backend`] resolves the
//! preference once and returns a [`VerifyBackendHandle`] whose
//! [`VerifyBackendReport`] records what was requested, what actually
//! runs, and whether a fallback happened — so callers (and the Python
//! core, which mirrors this contract exactly) can report the truth
//! instead of the request.
//!
//! Hydration itself still verifies through `ObjectStore::read` today;
//! the parallel-hydration work (slice S4) owns rewiring that loop.
//! This seam is the interface its verify stage composes with:
//! `Db::verify_object_batch` delegates here.

use std::sync::Arc;

/// Environment variable that selects the verify backend preference:
/// `auto` (default), `cpu`, or `gpu`. Mirrored by the Python core.
pub const VERIFY_BACKEND_ENV: &str = "NEDB_VERIFY_BACKEND";

/// Which backend the operator asked for. Resolution happens in
/// [`select_verify_backend`]; the preference is never the verdict —
/// the report is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerifyPreference {
    /// GPU if detection succeeds, otherwise CPU. Never falls "back" —
    /// CPU is a legitimate auto outcome.
    Auto,
    /// CPU always.
    Cpu,
    /// GPU if detection succeeds, otherwise CPU with the fallback
    /// recorded in the report.
    Gpu,
}

impl VerifyPreference {
    pub fn as_str(&self) -> &'static str {
        match self {
            VerifyPreference::Auto => "auto",
            VerifyPreference::Cpu => "cpu",
            VerifyPreference::Gpu => "gpu",
        }
    }

    /// Parse `auto` / `cpu` / `gpu` (case-insensitive). Unknown values
    /// return `None`; callers decide the default.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "auto" => Some(VerifyPreference::Auto),
            "cpu" => Some(VerifyPreference::Cpu),
            "gpu" => Some(VerifyPreference::Gpu),
            _ => None,
        }
    }

    /// The preference named by `NEDB_VERIFY_BACKEND`, defaulting to
    /// `Auto` when the variable is unset or unrecognised.
    pub fn from_env() -> Self {
        std::env::var(VERIFY_BACKEND_ENV)
            .ok()
            .and_then(|v| Self::parse(&v))
            .unwrap_or(VerifyPreference::Auto)
    }
}

/// One object to verify: the bytes as read, and the hash they must
/// reproduce. Borrowing, so a caller batching out of its own buffers
/// pays no copies.
#[derive(Debug, Clone, Copy)]
pub struct VerifyItem<'a> {
    pub expected_hash: &'a str,
    pub content: &'a [u8],
}

/// The verification contract. Implementations must be pure with
/// respect to the verdicts: same items in, same verdicts out,
/// regardless of backend, batch size, or hardware.
pub trait VerifyBackend: Send + Sync {
    /// Short stable identifier: `"cpu"`, `"gpu-opencl"`.
    fn name(&self) -> &'static str;
    /// One verdict per item, in item order.
    fn verify_batch(&self, items: &[VerifyItem]) -> Vec<bool>;
}

/// The CPU backend: the ground truth every other backend is measured
/// against, defined by the store's own hash function.
pub struct CpuVerifyBackend;

impl VerifyBackend for CpuVerifyBackend {
    fn name(&self) -> &'static str {
        "cpu"
    }

    fn verify_batch(&self, items: &[VerifyItem]) -> Vec<bool> {
        items.iter().map(verify_one_cpu).collect()
    }
}

/// Verify a single item on the CPU. Shared by backends that split a
/// batch (e.g. the GPU backend routes oversize items here) so the
/// split can never change a verdict.
pub(crate) fn verify_one_cpu(item: &VerifyItem) -> bool {
    crate::store::blake2b(item.content) == item.expected_hash
}

/// What selection resolved to. This — not the preference — is what
/// operators and bindings report.
#[derive(Debug, Clone)]
pub struct VerifyBackendReport {
    /// The preference that was asked for.
    pub requested: VerifyPreference,
    /// The backend that actually runs (`VerifyBackend::name`).
    pub active: String,
    /// True only when an explicit `gpu` request could not be honoured
    /// and the CPU backend took over.
    pub fell_back: bool,
    /// Human-readable resolution detail (detection outcome / reason).
    pub detail: String,
}

/// A resolved backend plus its report. Cheap to clone (Arc inside).
#[derive(Clone)]
pub struct VerifyBackendHandle {
    backend: Arc<dyn VerifyBackend>,
    pub report: VerifyBackendReport,
}

impl VerifyBackendHandle {
    pub fn name(&self) -> &'static str {
        self.backend.name()
    }

    pub fn verify_batch(&self, items: &[VerifyItem]) -> Vec<bool> {
        self.backend.verify_batch(items)
    }
}

fn handle(
    backend: Arc<dyn VerifyBackend>,
    requested: VerifyPreference,
    fell_back: bool,
    detail: String,
) -> VerifyBackendHandle {
    let report = VerifyBackendReport {
        requested,
        active: backend.name().to_string(),
        fell_back,
        detail,
    };
    VerifyBackendHandle { backend, report }
}

/// Resolve a preference into the backend that will actually run.
///
/// Detection is attempted at most once per call and is total: this
/// function never fails. A machine with no GPU, no driver, or a build
/// without the `gpu-verify` feature gets the CPU backend and a report
/// that says why.
pub fn select_verify_backend(pref: VerifyPreference) -> VerifyBackendHandle {
    match pref {
        VerifyPreference::Cpu => handle(
            Arc::new(CpuVerifyBackend),
            pref,
            false,
            "cpu backend requested".to_string(),
        ),
        VerifyPreference::Auto | VerifyPreference::Gpu => match gpu::try_create() {
            Ok(backend) => handle(backend, pref, false, "gpu device detected".to_string()),
            Err(reason) => handle(
                Arc::new(CpuVerifyBackend),
                pref,
                pref == VerifyPreference::Gpu,
                reason,
            ),
        },
    }
}

#[cfg(feature = "gpu-verify")]
mod gpu;

#[cfg(not(feature = "gpu-verify"))]
mod gpu {
    use super::{VerifyBackend, VerifyPreference};
    use std::sync::Arc;

    /// Stub for builds without the GPU backend compiled in: detection
    /// always reports unavailable, so selection degrades to CPU.
    pub(super) fn try_create() -> Result<Arc<dyn VerifyBackend>, String> {
        let _ = VerifyPreference::Auto;
        Err("gpu backend not compiled in (cargo feature 'gpu-verify' is off)".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Deterministic xorshift64* PRNG — test contents must be stable
    /// across runs and machines, and must not need a dev-dependency.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            self.0 = x;
            x.wrapping_mul(0x2545F4914F6CDD1D)
        }
        fn bytes(&mut self, n: usize) -> Vec<u8> {
            let mut out = Vec::with_capacity(n);
            while out.len() < n {
                out.extend_from_slice(&self.next().to_le_bytes());
            }
            out.truncate(n);
            out
        }
    }

    /// Build a batch: mostly genuine (content, its hash), with
    /// tampered variants interleaved. Returns items + expected verdicts
    /// computed straight from the store hash — the definition itself.
    fn batch(lengths: &[usize]) -> (Vec<Vec<u8>>, Vec<String>, Vec<bool>) {
        let mut rng = Rng(0x5EED_5EED_5EED_5EED);
        let mut contents = Vec::new();
        let mut hashes = Vec::new();
        let mut verdicts = Vec::new();
        for (i, &len) in lengths.iter().enumerate() {
            let content = rng.bytes(len);
            let hash = crate::store::blake2b(&content);
            if i % 3 == 2 {
                // Tampered: flip one byte when there is one, else lie
                // about the hash of an empty object.
                let mut bad = content.clone();
                if bad.is_empty() {
                    hashes.push(crate::store::blake2b(b"not the content"));
                } else {
                    bad[0] ^= 0xFF;
                    hashes.push(hash);
                }
                contents.push(bad);
                verdicts.push(false);
            } else {
                hashes.push(hash);
                contents.push(content);
                verdicts.push(true);
            }
        }
        (contents, hashes, verdicts)
    }

    fn items_of<'a>(contents: &'a [Vec<u8>], hashes: &'a [String]) -> Vec<VerifyItem<'a>> {
        contents
            .iter()
            .zip(hashes.iter())
            .map(|(c, h)| VerifyItem { expected_hash: h, content: c })
            .collect()
    }

    #[test]
    fn cpu_backend_verdicts_match_the_definition() {
        // Boundary lengths around the BLAKE2b block size (128) — the
        // classic last-block/t-counter bug habitat — plus empty and
        // multi-block contents.
        let lengths = [0, 1, 2, 63, 64, 127, 128, 129, 255, 256, 257, 1000, 4096];
        let (contents, hashes, expected) = batch(&lengths);
        let items = items_of(&contents, &hashes);
        let backend = CpuVerifyBackend;
        assert_eq!(backend.verify_batch(&items), expected);
        assert_eq!(backend.name(), "cpu");
    }

    #[test]
    fn cpu_backend_empty_batch() {
        assert!(CpuVerifyBackend.verify_batch(&[]).is_empty());
    }

    #[test]
    fn preference_parsing() {
        assert_eq!(VerifyPreference::parse("auto"), Some(VerifyPreference::Auto));
        assert_eq!(VerifyPreference::parse(" CPU "), Some(VerifyPreference::Cpu));
        assert_eq!(VerifyPreference::parse("Gpu"), Some(VerifyPreference::Gpu));
        assert_eq!(VerifyPreference::parse("tpu"), None);
        assert_eq!(VerifyPreference::parse(""), None);
    }

    #[test]
    fn selection_cpu_is_cpu_without_fallback() {
        let h = select_verify_backend(VerifyPreference::Cpu);
        assert_eq!(h.name(), "cpu");
        assert_eq!(h.report.active, "cpu");
        assert!(!h.report.fell_back);
        assert_eq!(h.report.requested, VerifyPreference::Cpu);
    }

    #[test]
    fn selection_auto_and_gpu_always_yield_correct_verdicts() {
        // On a GPU-less machine both resolve to CPU; on a GPU machine
        // they may resolve to the GPU backend. Either way the report
        // must be consistent and the verdicts definitional — that is
        // the equivalence contract, and it is testable everywhere.
        let lengths = [0, 1, 128, 129, 777];
        let (contents, hashes, expected) = batch(&lengths);
        let items = items_of(&contents, &hashes);
        for pref in [VerifyPreference::Auto, VerifyPreference::Gpu] {
            let h = select_verify_backend(pref);
            assert_eq!(h.report.active, h.name());
            if h.name() == "cpu" {
                assert_eq!(h.report.fell_back, pref == VerifyPreference::Gpu);
            } else {
                assert!(!h.report.fell_back);
            }
            assert_eq!(h.verify_batch(&items), expected, "pref={pref:?}");
        }
    }
}
