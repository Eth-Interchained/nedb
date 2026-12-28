"""Historical equality buckets, snapshot reconstruction, and tail replay."""
import tempfile
import unittest

from nedb.engine import NEDB


class HistoricalIndexTest(unittest.TestCase):
    def test_ordered_history_uses_visible_value_after_updates(self):
        db = NEDB()
        db.create_index("appts", "start", "ordered")
        db.put("appts", "a", {"start": 9})
        old = db.put("appts", "b", {"start": 11})["_seq"]
        for seq, expected in [(old, ["a"]), (old + 1, ["a", "b"])]:
            rows = db.query(f"FROM appts AS OF {seq} WHERE start <= 10 ORDER BY _id")
            self.assertEqual([r["_id"] for r in rows], expected)
            if seq == old:
                db.put("appts", "b", {"start": 10})
        db.delete("appts", "a")
        self.assertEqual([r["_id"] for r in db.query(
            f"FROM appts AS OF {old} WHERE start >= 11")], ["b"])

    def test_pre_checkpoint_history_is_readable_after_reopen(self):
        with tempfile.TemporaryDirectory() as path:
            db = NEDB(path)
            db.create_index("appts", "stylist")
            old = db.put("appts", "a", {"stylist": "staff-1"})["_seq"]
            db.put("appts", "a", {"stylist": "staff-2"})
            db.delete("appts", "a")
            gap = db.seq
            db.checkpoint()
            new = db.put("appts", "a", {"stylist": "staff-3"})["_seq"]
            db.close()
            db = NEDB(path)
            for seq, expected in [(old, ["staff-1"]), (gap, []), (new, [])]:
                rows = db.query(f'FROM appts AS OF {seq} WHERE stylist = "staff-1"')
                self.assertEqual([row["stylist"] for row in rows], expected)
            self.assertEqual(db.get("appts", "a", old)["stylist"], "staff-1")
            self.assertTrue(db.verify())
            db.close()


if __name__ == "__main__":
    unittest.main()
