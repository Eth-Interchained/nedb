#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 INTERCHAINED LLC
# SPDX-License-Identifier: BUSL-1.1
# NEDB · © 2026 INTERCHAINED LLC × Eth-Interchained × Vex (Claude Opus 5)

"""UPCYCLE S2 — two paths, same dir: reads complete DURING a write.

The embedded DAG core's contract: the read path and the write path are
separate lanes over the same store. A write call that takes a long time
inside the engine must not freeze reads issued from another thread —
reads proceed at the last committed state (AS-OF reads at their pinned
sequence) while the write is still executing.

The discriminating scenario is ONE long write call, not many small ones:
with the old binding every `NedbCore` call held the CPython GIL for its
whole duration, so a read issued mid-write could not even enter the
engine until the write returned — its completion always landed AFTER
the write finished. This test asserts the opposite ordering, with
timings printed as evidence.
"""
import os, sys, time, threading, json
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "python"))

PASS = FAIL = 0
def check(name, cond, detail=""):
    global PASS, FAIL
    if cond: PASS += 1; print(f"  ok  {name}")
    else: FAIL += 1; print(f"  FAIL {name} {detail}")

try:
    from nedb import _native
    from nedb.backends.dag import DagBackend, has_dag_native
    HAVE_NATIVE = has_dag_native()
except Exception:
    HAVE_NATIVE = False

if not HAVE_NATIVE:
    print("SKIP test_dag_two_paths: native DAG core not available")
    sys.exit(0)


def one_long_write(core, payload_mb):
    """Run one giant put on a writer thread; read from this thread while
    it is inside the call. Returns (write_seconds, read_seconds,
    read_finished_during_write, value_ok)."""
    doc = json.dumps({"blob": "x" * (payload_mb * 1024 * 1024)})
    entered = threading.Event()
    done = threading.Event()
    outcome = {}

    def writer():
        entered.set()
        t0 = time.perf_counter()
        core.put("big", "blob", doc)
        outcome["write_s"] = time.perf_counter() - t0
        done.set()

    core.put("t", "anchor", json.dumps({"v": "seed"}))
    th = threading.Thread(target=writer)
    th.start()
    entered.wait(5)
    time.sleep(0.15)  # the writer is inside the engine call by now
    t0 = time.perf_counter()
    raw = core.get("t", "anchor")
    read_s = time.perf_counter() - t0
    during = not done.is_set()
    th.join()
    value_ok = raw is not None and json.loads(raw).get("v") == "seed"
    return outcome["write_s"], read_s, during, value_ok


print("\n── reads during one long write (NedbCore) ──")
core = _native.NedbCore()
write_s = read_s = 0.0
during = value_ok = False
for payload_mb in (16, 64, 256):
    write_s, read_s, during, value_ok = one_long_write(core, payload_mb)
    print(f"  payload {payload_mb}MB: write {write_s:.2f}s, read {read_s*1000:.1f}ms, "
          f"read finished during write: {during}")
    if write_s >= 0.8:
        break
check("the write call is long enough to discriminate (>= 0.8s)", write_s >= 0.8,
      f"write took only {write_s:.2f}s even at the largest payload")
check("read returns the committed value", value_ok)
check("read completes DURING the write, not after it", during,
      "read only finished once the write returned — the lanes are serialized")
check("read latency is a read latency, not a write wait (< 0.5s)", read_s < 0.5,
      f"read took {read_s:.2f}s")

print("\n── reads during a write stream (DagBackend surface) ──")
be = DagBackend()
be.put("t", "anchor", {"v": "seed"})
anchor_seq = be.seq  # pin the AS-OF reads at the anchor's own sequence
stop = threading.Event()
def stream_writer():
    i = 0
    while not stop.is_set():
        be.put("t", f"doc-{i}", {"v": i, "payload": "y" * 4096})
        i += 1
wt = threading.Thread(target=stream_writer)
wt.start()
time.sleep(0.05)
t0 = time.perf_counter()
reads = 0
ok = True
while time.perf_counter() - t0 < 1.0:
    doc = be.get("t", "anchor")
    ok = ok and doc is not None and doc.get("v") == "seed"
    asof = be.get("t", "anchor", as_of=anchor_seq)
    ok = ok and asof is not None and asof.get("v") == "seed"
    reads += 1
stop.set()
wt.join()
check("DagBackend reads stay correct under a write stream", ok)
check("DagBackend reads keep flowing under a write stream (>= 50 in 1s)", reads >= 50,
      f"only {reads} read rounds in 1s")
check("chain verifies after concurrent load", be.verify())

print(f"\n{'ALL OK' if FAIL == 0 else 'FAILURES'}: {PASS} passed, {FAIL} failed")
sys.exit(1 if FAIL else 0)
