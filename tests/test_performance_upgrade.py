# SPDX-FileCopyrightText: 2026 INTERCHAINED LLC
# SPDX-License-Identifier: BUSL-1.1
"""Exercise native upgrades and code-only rollback with two installed builds."""

import argparse
from hashlib import sha256
import inspect
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time


DAYBOOK = (
    "SELECT a._id, c.name, a.start_minute FROM bookings_appointment{at} a "
    "JOIN clients_client c ON c._id = a.client_id "
    "WHERE a.scheduled_day = '2026-12-03' ORDER BY a.start_minute, a._id LIMIT 2"
)
CHECKOUT = (
    "SELECT p.method, SUM(s.total) AS total FROM checkout_sale{at} s "
    "JOIN checkout_payment{at} p ON p.sale_id = s._id "
    "WHERE s.state = 'settled' GROUP BY p.method ORDER BY p.method"
)
COLLECTION = "bookings_appointment"
CHECKPOINT = "checkpoints/native-live-v1.bin"
API = (
    "open", "encrypted", "get", "put", "delete", "create_index", "query",
    "nesql", "verify", "seq", "head", "tip", "tip_collection", "flush",
    "request_hydration_checkpoint", "scan_status",
)


def check_equal(actual, expected, context):
    if actual != expected:
        raise AssertionError(f"{context}: {actual!r} != {expected!r}")


def worker(operation, root, module_root, cutoff):
    from nedb import _native

    if not Path(_native.__file__).resolve().is_relative_to(module_root):
        raise RuntimeError(f"wrong native module: {_native.__file__}")
    core = _native.NedbCore
    db = core.open(str(root))
    checkpoint = root / CHECKPOINT

    def rows(sql):
        return [json.loads(row) for row in db.query(sql)]

    def put(coll, key, **values):
        return json.loads(db.put(coll, key, json.dumps(values)))

    def get(coll, key, seq=None):
        value = db.get(coll, key, seq)
        return None if value is None else json.loads(value)

    def wait_for_checkpoint(previous=None):
        # First open may hydrate synchronously or queue a checkpoint worker.
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            if checkpoint.is_file():
                current = checkpoint.stat().st_mtime_ns
                if previous is None or current != previous:
                    return
            time.sleep(0.02)
        raise AssertionError("live hydration checkpoint was not published")

    def publish_checkpoint():
        previous = checkpoint.stat().st_mtime_ns if checkpoint.exists() else None
        if not db.request_hydration_checkpoint():
            raise AssertionError("checkpoint request was refused")
        wait_for_checkpoint(previous)

    if operation == "seed":
        put("clients_client", "client-a", name="Clara")
        put("clients_client", "client-b", name="Orin")
        put(COLLECTION, "ap-1", client_id="client-a", scheduled_day="2026-12-03",
            start_minute=540, state="booked")
        put(COLLECTION, "ap-2", client_id="client-b", scheduled_day="2026-12-03",
            start_minute=570, state="booked")
        put(COLLECTION, "ap-3", client_id="client-a", scheduled_day="2026-12-04",
            start_minute=720, state="booked")
        put("checkout_sale", "sale-a", state="settled", total=120)
        put("checkout_payment", "payment-a", sale_id="sale-a", method="card")
        cutoff = db.seq() - 1
        put(COLLECTION, "ap-1", client_id="client-a", scheduled_day="2026-12-03",
            start_minute=585, state="checked_in")
        db.delete(COLLECTION, "ap-2")
        put("checkout_sale", "sale-a", state="refunded", total=120)
        db.flush()
        publish_checkpoint()
    elif operation == "crash":
        publish_checkpoint()

        # Both checkout rows are published by one multi-row native write.
        rows("INSERT INTO checkout_sale (_id, state, total) VALUES "
             "('sale-b', 'settled', 85), ('sale-c', 'settled', 140)")
        put("checkout_payment", "payment-b", sale_id="sale-b", method="cash")
        put("checkout_payment", "payment-c", sale_id="sale-c", method="card")
        put(COLLECTION, "ap-2", client_id="client-b", scheduled_day="2026-12-03",
            start_minute=630, state="booked")
        db.flush()

    db.create_index(COLLECTION, "scheduled_day", "eq")
    db.create_index(COLLECTION, "start_minute", "ordered")
    db.create_index("checkout_payment", "sale_id", "eq")
    historical = f" AS OF SYSTEM TIME {cutoff}"
    result = {
        "cutoff": cutoff,
        "seq": db.seq(),
        "head": db.head(),
        "tip": json.loads(db.tip()),
        "encrypted": db.encrypted(),
        "verify": db.verify(),
        "daybook": rows(DAYBOOK.format(at="")),
        "past_daybook": rows(DAYBOOK.format(at=historical)),
        "checkout": rows(CHECKOUT.format(at="")),
        "past_checkout": rows(CHECKOUT.format(at=historical)),
        "past_range": rows(f"FROM {COLLECTION} AS OF {cutoff} WHERE "
                           "start_minute BETWEEN 540 AND 600 ORDER BY start_minute"),
        "live_ap": get(COLLECTION, "ap-2"),
        "past_ap": get(COLLECTION, "ap-2", cutoff),
        "deleted_gap_ap": get(COLLECTION, "ap-2", cutoff + 2),
        "api": {name: str(inspect.signature(getattr(core, name))) for name in API},
    }
    print(json.dumps(result), flush=True)
    if operation == "crash":
        os._exit(0)  # No Python atexit, Rust Drop, or shutdown flush.


def run_worker(operation, root, module_root, cutoff, packed):
    env = dict(os.environ)
    for name in ("NEDB_DAG_V3", "NEDB_PORTAL_READS", "NEDB_SHARED_OPEN", "NEDB_TMK"):
        env.pop(name, None)
    env["NITRO_NEDB_HYDRATION"] = "true"
    env["NEDB_FLUSH_MS"] = "0"
    env["PYTHONPATH"] = str(module_root)
    if packed:
        env["NEDB_DAG_V3"] = "1"
        env["NEDB_TMK"] = "32" * 32  # Fixed key for synthetic checkout fixtures only.
    command = [
        sys.executable, str(Path(__file__).resolve()), "--worker", operation,
        str(root), str(module_root), str(cutoff),
    ]
    result = subprocess.run(command, capture_output=True, text=True, env=env, timeout=40)
    if result.returncode:
        raise RuntimeError(f"{operation} failed\n{result.stdout}{result.stderr}")
    return json.loads(result.stdout.splitlines()[-1])


def verify_oracle(result, packed, after_crash):
    check_equal(result["verify"], True, "object verification")
    check_equal(result["encrypted"], packed, "encryption mode")
    check_equal(result["past_daybook"], [
        {"_id": "ap-1", "name": "Clara", "start_minute": 540},
        {"_id": "ap-2", "name": "Orin", "start_minute": 570},
    ], "historical daybook")
    check_equal(result["past_checkout"], [{"method": "card", "total": 120}],
                "historical checkout")
    check_equal([row["_id"] for row in result["past_range"]], ["ap-1", "ap-2"],
                "historical range")
    check_equal(result["past_ap"]["start_minute"], 570, "historical point read")
    check_equal(result["deleted_gap_ap"], None, "historical deletion boundary")
    daybook = [{"_id": "ap-1", "name": "Clara", "start_minute": 585}]
    checkout = []
    if after_crash:
        daybook.append({"_id": "ap-2", "name": "Orin", "start_minute": 630})
        checkout = [{"method": "card", "total": 140}, {"method": "cash", "total": 85}]
        check_equal(result["live_ap"]["start_minute"], 630, "recreated appointment")
    else:
        check_equal(result["live_ap"], None, "deleted appointment")
    check_equal(result["daybook"], daybook, "live daybook")
    check_equal(result["checkout"], checkout, "live checkout")


def verify_upgrade(baseline, candidate, packed):
    label = "encrypted packed" if packed else "loose"
    with tempfile.TemporaryDirectory(prefix="nedb-upgrade-") as temp:
        root = Path(temp)
        # The identical basename preserves the DEK salt on copied stores.
        prior = root / "previous" / "salon"
        upgraded = root / "candidate" / "salon"
        expected = run_worker("seed", prior, baseline, 0, packed)
        verify_oracle(expected, packed, after_crash=False)
        mark = expected["cutoff"]
        check_equal(run_worker("read", prior, baseline, mark, packed),
                    expected, "baseline reopen")
        shutil.copytree(prior, upgraded)
        check_equal(run_worker("read", upgraded, candidate, mark, packed),
                    expected, "candidate reads prior store and checkpoint")
        print(f"PASS {label} upgrade and exact API/query/hash parity", flush=True)

        committed = run_worker("crash", upgraded, candidate, mark, packed)
        verify_oracle(committed, packed, after_crash=True)
        for key in ("past_daybook", "past_checkout", "past_range", "past_ap", "deleted_gap_ap", "api"):
            check_equal(committed[key], expected[key], f"{key} after candidate writes")
        check_equal(run_worker("read", upgraded, candidate, mark, packed),
                    committed, "recovery after abrupt exit")
        print(f"PASS {label} recovery after durable flush and abrupt exit", flush=True)

        check_equal(run_worker("read", upgraded, baseline, mark, packed),
                    committed, "baseline rollback reads candidate writes/checkpoint")
        print(f"PASS {label} code-only rollback on the candidate store", flush=True)

        (upgraded / CHECKPOINT).write_bytes(b"NEDB-LIVE-1\0torn")
        check_equal(run_worker("read", upgraded, candidate, mark, packed),
                    committed, "torn derived checkpoint fallback")
        print(f"PASS {label} recovery from a torn derived checkpoint", flush=True)


def native_digest(root):
    artifacts = [
        path for path in (root / "nedb").glob("_native.*")
        if path.suffix in {".so", ".pyd"}
    ]
    if len(artifacts) != 1:
        raise ValueError(f"expected one loadable native artifact under {root / 'nedb'}")
    return sha256(artifacts[0].read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, help="import root for the prior native build")
    parser.add_argument("--candidate", type=Path, help="import root for the candidate native build")
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("worker_args", nargs="*", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        operation, root, module_root, cutoff = args.worker_args
        worker(operation, Path(root), Path(module_root), int(cutoff))
        return 0
    if args.baseline is None or args.candidate is None:
        parser.error("--baseline and --candidate are required")
    baseline, candidate = args.baseline.resolve(), args.candidate.resolve()
    try:
        prior_hash, candidate_hash = native_digest(baseline), native_digest(candidate)
        if prior_hash == candidate_hash:
            raise ValueError("baseline and candidate are the same native artifact")
    except ValueError as error:
        print(f"INVALID {error}", file=sys.stderr)
        return 2
    print(f"baseline sha256={prior_hash}\ncandidate sha256={candidate_hash}", flush=True)
    for packed in (False, True):
        try:
            verify_upgrade(baseline, candidate, packed)
        except AssertionError as error:
            print(f"FAIL {error}", file=sys.stderr)
            return 1
        except (RuntimeError, subprocess.TimeoutExpired) as error:
            print(f"FAIL {error}", file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
