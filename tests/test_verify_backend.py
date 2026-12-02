# SPDX-FileCopyrightText: 2026 INTERCHAINED LLC
# SPDX-License-Identifier: BUSL-1.1
"""Verify-backend contract tests (upcycling S5).

The contract, identical in both cores: a verdict is
``object_hash(content) == expected_hash``; backend selection
(auto/cpu/gpu via NEDB_VERIFY_BACKEND) is total — it never raises —
and its report says what actually runs. On a GPU-less machine gpu
and auto resolve to CPU; on a GPU machine they may resolve to the
GPU backend, whose verdicts must still be definitional. Either way
these tests must pass: that is the equivalence contract.

Run: python3 -m pytest tests/test_verify_backend.py -q
"""
from __future__ import annotations

import hashlib
import os
import random
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "python"))

from nedb.verify import (  # noqa: E402
    CpuVerifyBackend,
    object_hash,
    preference_from_env,
    select_verify_backend,
    verify_batch,
)

# Boundary lengths around the BLAKE2b block size (128) — the classic
# last-block / t-counter bug habitat — plus empty and multi-block.
LENGTHS = [0, 1, 2, 63, 64, 127, 128, 129, 255, 256, 257, 1000, 4096]


def make_batch(lengths):
    rng = random.Random(0x5EED)
    items, verdicts = [], []
    for i, n in enumerate(lengths):
        content = bytes(rng.randrange(256) for _ in range(n))
        digest = object_hash(content)
        if i % 3 == 2:  # tampered
            if content:
                items.append((digest, bytes([content[0] ^ 0xFF]) + content[1:]))
            else:
                items.append((object_hash(b"not the content"), content))
            verdicts.append(False)
        else:
            items.append((digest, content))
            verdicts.append(True)
    return items, verdicts


def test_object_hash_matches_portal_construction():
    # First 32 bytes of BLAKE2b-512 — and NOT digest_size=32, the
    # divergence the cross-core fixture caught on 2026-11-11.
    for data in (b"", b"hello nedb", bytes(range(256)) * 3):
        assert object_hash(data) == hashlib.blake2b(data, digest_size=64).hexdigest()[:64]
        assert object_hash(data) != hashlib.blake2b(data, digest_size=32).hexdigest()


def test_cpu_backend_verdicts_are_definitional():
    items, verdicts = make_batch(LENGTHS)
    backend = CpuVerifyBackend()
    assert backend.name == "cpu"
    assert backend.verify_batch(items) == verdicts
    assert backend.verify_batch([]) == []


def test_selection_cpu():
    handle = select_verify_backend("cpu")
    assert handle.name == "cpu"
    assert handle.report == {"requested": "cpu", "active": "cpu",
                             "fell_back": False,
                             "detail": "cpu backend requested"}
    items, verdicts = make_batch([0, 128, 129])
    assert handle.verify_batch(items) == verdicts


def test_selection_auto_and_gpu_are_total_and_correct():
    items, verdicts = make_batch(LENGTHS)
    for pref in ("auto", "gpu"):
        handle = select_verify_backend(pref)
        assert handle.report["requested"] == pref
        assert handle.report["active"] == handle.name
        if handle.name == "cpu":
            # GPU unavailable here: explicit gpu records the fallback,
            # auto does not (CPU is a legitimate auto outcome).
            assert handle.report["fell_back"] is (pref == "gpu")
            assert handle.report["detail"]
        else:
            assert handle.report["fell_back"] is False
        assert handle.verify_batch(items) == verdicts


def test_preference_from_env(monkeypatch=None):
    saved = os.environ.pop("NEDB_VERIFY_BACKEND", None)
    try:
        assert preference_from_env() == "auto"
        os.environ["NEDB_VERIFY_BACKEND"] = "GPU"
        assert preference_from_env() == "gpu"
        os.environ["NEDB_VERIFY_BACKEND"] = "nonsense"
        assert preference_from_env() == "auto"
    finally:
        os.environ.pop("NEDB_VERIFY_BACKEND", None)
        if saved is not None:
            os.environ["NEDB_VERIFY_BACKEND"] = saved


def test_convenience_verify_batch():
    items, verdicts = make_batch([1, 128, 300])
    assert verify_batch(items, "cpu") == verdicts


if __name__ == "__main__":
    test_object_hash_matches_portal_construction()
    test_cpu_backend_verdicts_are_definitional()
    test_selection_cpu()
    test_selection_auto_and_gpu_are_total_and_correct()
    test_preference_from_env()
    test_convenience_verify_batch()
    print("test_verify_backend: all passed")
