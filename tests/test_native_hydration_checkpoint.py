# SPDX-FileCopyrightText: 2026 INTERCHAINED LLC
# SPDX-License-Identifier: BUSL-1.1
"""Native hydration checkpoint integration tests.

Run with the current PyO3 wheel installed:
    python tests/test_native_hydration_checkpoint.py -v
"""

from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap
import unittest

try:
    from nedb._native import NedbCore
except ImportError:
    NedbCore = None


WORKER = r"""
import json
import os
from pathlib import Path
import sys
import time

from nedb._native import NedbCore

root = Path(sys.argv[1])
checkpoint = root / sys.argv[2]
db = NedbCore.open(str(root))

def put(id, value):
    return json.loads(db.put("items", id, json.dumps({"value": value})))["_seq"]

def get(id, as_of=None):
    result = db.get("items", id, as_of)
    return None if result is None else json.loads(result)["value"]

def sql_values():
    return sorted(json.loads(row)["value"] for row in db.nesql(
        'SELECT "items"."value" FROM "items"'
    ))

def generation():
    try:
        return checkpoint.stat().st_mtime_ns
    except FileNotFoundError:
        return None

def wait_for_checkpoint(previous=None, *, values=None):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        current = generation()
        if current is not None and current != previous:
            if values is None:
                return current
            # This fixture is unencrypted. Inspect its payload to prove the
            # worker published the final edits, independent of replay on open.
            header_length = len(b"NEDB-LIVE-1\0") + 1 + 64
            payload = json.loads(checkpoint.read_bytes()[header_length:])
            actual = {
                node["id"]: node["data"]["value"] for node in payload["nodes"]
                if node["coll"] == "items"
            }
            if actual == values:
                return current
        time.sleep(0.02)
    raise AssertionError("expected checkpoint generation did not reach disk")
"""


@unittest.skipIf(NedbCore is None, "requires the native PyO3 extension")
class NativeHydrationCheckpointTests(unittest.TestCase):
    checkpoint_name = "checkpoints/native-live-v1.bin"

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name) / "store"
        self.checkpoint = self.root / self.checkpoint_name

    def run_process(self, body, *, hydration=True, encrypted=False):
        env = dict(os.environ)
        for name in ("NEDB_DAG_V3", "NEDB_PORTAL_READS", "NEDB_SHARED_OPEN", "NEDB_TMK"):
            env.pop(name, None)
        env["NITRO_NEDB_HYDRATION"] = "true" if hydration else "false"
        env["NEDB_FLUSH_MS"] = "50"
        if encrypted:
            env["NEDB_TMK"] = "32" * 32
        completed = subprocess.run(
            [sys.executable, "-c", WORKER + "\n" + textwrap.dedent(body),
             str(self.root), self.checkpoint_name],
            env=env,
            capture_output=True,
            text=True,
            timeout=45,
        )
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)

    def test_fallback_first_checkpoint_and_reopen_after_nonhydrated_writes(self):
        self.run_process("""
            put("updated", 10)
            put("deleted", 20)
            put("unchanged", 30)
            db.flush()
            assert not checkpoint.exists()
        """, hydration=False)
        self.assertFalse(self.checkpoint.exists())

        self.run_process("""
            assert sql_values() == [10, 20, 30]
            wait_for_checkpoint()
        """)
        self.assertTrue(self.checkpoint.is_file())
        self.run_process("""
            assert sql_values() == [10, 20, 30]
            put("updated", 11)
            db.delete("items", "deleted")
            put("new", 40)
            db.flush()
            os._exit(0)  # Skip atexit and Rust Drop; cache must still recover.
        """, hydration=False)

        self.run_process("""
            assert get("updated") == 11
            assert get("deleted") is None
            assert get("unchanged") == 30
            assert get("new") == 40
            assert sql_values() == [11, 30, 40]
            assert db.verify()
        """)

    def test_torn_checkpoint_falls_back_to_canonical_data(self):
        self.run_process("""
            put("kept", 1)
            old_seq = put("deleted", 2)
            db.delete("items", "deleted")
            db.flush()
            wait_for_checkpoint()
            (root / "old-seq").write_text(str(old_seq))
        """)
        self.checkpoint.write_bytes(b"NEDB-LIVE-1\0torn")

        self.run_process("""
            old_seq = int((root / "old-seq").read_text())
            assert sql_values() == [1]
            assert get("deleted") is None
            assert get("deleted", old_seq) == 2
            assert db.verify()
        """)

    def test_background_refresh_during_writes_preserves_latest_values(self):
        self.run_process("""
            old_seq = put("deleted", -1)
            put("updated", 0)
            initial = wait_for_checkpoint()

            # Exercise the native background thread while writes churn.
            # Then let the refresh catch up after writes become quiet.
            for revision in range(1, 381):
                put("updated", revision)
                assert get("updated") == revision
                time.sleep(0.02)

            put("updated", revision + 1)
            db.delete("items", "deleted")
            put("new", 900)
            db.flush()
            wait_for_checkpoint(initial, values={"updated": revision + 1, "new": 900})
            (root / "expected.json").write_text(json.dumps([revision + 1, old_seq]))
        """)

        self.run_process("""
            revision, old_seq = json.loads((root / "expected.json").read_text())
            assert get("updated") == revision
            assert get("deleted") is None
            assert get("deleted", old_seq) == -1
            assert sql_values() == [revision, 900]
            assert db.verify()
        """)

    def test_warm_open_replaces_same_head_checkpoint_in_place(self):
        self.run_process("""
            put("unchanged", 42)
            db.flush()
        """, hydration=False)
        self.run_process("""
            assert sql_values() == [42]
            wait_for_checkpoint(values={"unchanged": 42})
        """)
        # Age only the file metadata. Comparing nanoseconds from the same
        # timestamp tick could miss a replacement on a coarse filesystem.
        os.utime(self.checkpoint, (1_234_567_890, 1_234_567_890))
        previous = self.checkpoint.stat().st_mtime_ns

        self.run_process(f"""
            before = (db.seq(), db.head())
            assert sql_values() == [42]
            wait_for_checkpoint({previous}, values={{"unchanged": 42}})
            assert (db.seq(), db.head()) == before
            assert db.verify()
        """)
        self.assertNotEqual(self.checkpoint.stat().st_mtime_ns, previous)
        self.assertEqual(list(self.checkpoint.parent.iterdir()), [self.checkpoint])

    def test_explicit_checkpoint_is_queued_and_replaces_the_current_file(self):
        self.run_process("""
            assert not db.request_hydration_checkpoint()
            put("at_close", 5)
            db.flush()
        """, hydration=False)
        self.run_process("""
            initial = wait_for_checkpoint(values={"at_close": 5})
            assert db.request_hydration_checkpoint()
            wait_for_checkpoint(initial, values={"at_close": 5})
            assert [p.name for p in checkpoint.parent.iterdir()] == [checkpoint.name]
        """)

    def test_encrypted_checkpoint_keeps_document_payload_encrypted(self):
        self.run_process("""
            assert db.encrypted()
            put("protected", "sealed-document-payload")
            db.flush()
        """, hydration=False, encrypted=True)
        self.assertFalse(self.checkpoint.exists())

        self.run_process("""
            assert db.encrypted()
            assert sql_values() == ["sealed-document-payload"]
            wait_for_checkpoint()
        """, encrypted=True)
        frame = self.checkpoint.read_bytes()
        self.assertNotIn(b"sealed-document-payload", frame)
        # Verify the encrypted frame contains the real document rather than
        # simply checking that plaintext is absent from a possibly empty cache.
        from Crypto.Cipher import AES

        header = b"NEDB-LIVE-1\0\x01"
        self.assertTrue(frame.startswith(header))
        payload = frame[len(header) + 64:]
        key = sha256(bytes.fromhex("32" * 32) + self.root.name.encode()).digest()
        cipher = AES.new(key, AES.MODE_GCM, nonce=payload[:12])
        checkpoint = json.loads(cipher.decrypt_and_verify(payload[12:-16], payload[-16:]))
        values = {
            node["id"]: node["data"]["value"] for node in checkpoint["nodes"]
            if node["coll"] == "items"
        }
        self.assertEqual(values, {"protected": "sealed-document-payload"})

        self.run_process("""
            assert db.encrypted()
            assert sql_values() == ["sealed-document-payload"]
            assert db.verify()
        """, encrypted=True)


if __name__ == "__main__":
    unittest.main()
