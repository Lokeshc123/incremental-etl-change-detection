import unittest
from functools import partial

from etl.cdc import cdc_setup, cdc_sync
from etl.compare import compare
from etl.db import connect, reset
from etl.gen import MIX, Gen, apply, load
from etl.strategies import ENCODINGS, full_reload, hash_sync, timestamp_sync

CLEAN = {"missed_insert": 0, "missed_delete": 0, "missed_update": 0, "misapplied": 0}
NO_HARD_DELETES = {k: v for k, v in MIX.items() if k != "delete"}


class Base(unittest.TestCase):
    def setUp(self):
        self.conn = connect()
        self.addCleanup(self.conn.close)
        self.addCleanup(reset, self.conn)  # drops the replication slot, which would otherwise pin WAL
        reset(self.conn)
        self.gen = Gen()
        load(self.conn, self.gen, 300)
        self.conn.commit()

    def sql(self, statement):
        self.conn.execute(statement)
        self.conn.commit()


class TestCompare(Base):
    def setUp(self):
        super().setUp()
        full_reload(self.conn)

    def test_identical_tables_are_clean(self):
        self.assertEqual(compare(self.conn), CLEAN)

    def test_each_kind_of_disagreement_is_classified(self):
        self.sql("delete from tgt.items where id = 1")  # target lacks a source row
        self.sql("delete from src.items where id = 2")  # target keeps a deleted row
        self.sql("update src.items set amount = amount + 1 where id = 3")  # target is stale
        self.sql("update src.items set is_deleted = true where id = 4")  # soft delete counts as an update
        self.sql("update src.items set amount = amount + 1 where id = 5")
        self.sql("update tgt.items set amount = -1 where id = 5")  # written after the change, but wrong
        self.assertEqual(
            compare(self.conn), {"missed_insert": 1, "missed_delete": 1, "missed_update": 2, "misapplied": 1}
        )

    def test_stale_row_written_after_the_change_committed_is_missed(self):
        """A sync that read the old version and committed after the change did not see the change."""
        self.sql("update src.items set amount = amount + 1, updated_at = clock_timestamp() where id = 6")
        self.sql("update tgt.items set amount = amount where id = 6")  # old values, later commit
        self.assertEqual(compare(self.conn), {**CLEAN, "missed_update": 1})

    def test_null_differences_are_seen(self):
        self.sql("update src.items set a = null, b = 'x' where id = 1")
        self.sql("update tgt.items set a = 'x', b = null where id = 1")
        self.assertEqual(compare(self.conn)["misapplied"], 1)


class TestStrategies(Base):
    """Every strategy must leave the target identical to the source under normal conditions."""

    def check(self, sync, mix=MIX, stamp="clock_timestamp()"):
        sync(self.conn)
        self.assertEqual(compare(self.conn), CLEAN)
        for _ in range(3):
            apply(self.conn, self.gen.changes(150, mix), stamp)
            self.conn.commit()
            self.assertNotEqual(compare(self.conn), CLEAN)  # the changes are visible to the comparison
            sync(self.conn)
            self.assertEqual(compare(self.conn), CLEAN)

    def test_full_reload(self):
        self.check(full_reload)

    def test_hash_sync(self):
        for encoding in ENCODINGS:
            with self.subTest(encoding):
                self.sql("truncate tgt.items")
                self.check(partial(hash_sync, encoding=encoding))

    def test_hash_sync_rewrites_only_changed_rows(self):
        hash_sync(self.conn)
        apply(self.conn, [("update", {"id": 7, "a": "x", "b": None, "amount": 1})])
        self.conn.commit()
        before = self.conn.execute("select max(xmin::text::bigint) from tgt.items").fetchone()[0]
        hash_sync(self.conn)
        rewritten = self.conn.execute(
            "select array_agg(id) from tgt.items where xmin::text::bigint > %s", [before]
        ).fetchone()[0]
        self.assertEqual(rewritten, [7])

    def test_timestamp_sync(self):
        for stamp in "now()", "clock_timestamp()":
            for lookback in "0 seconds", "1 hour":
                with self.subTest(stamp=stamp, lookback=lookback):
                    self.sql("truncate tgt.items; update tgt.watermark set ts = '-infinity'")
                    self.check(partial(timestamp_sync, lookback=lookback), NO_HARD_DELETES, stamp)

    def test_timestamp_sync_never_sees_hard_deletes(self):
        timestamp_sync(self.conn)
        self.sql("delete from src.items where id in (1, 2, 3)")
        timestamp_sync(self.conn)
        self.assertEqual(compare(self.conn), {**CLEAN, "missed_delete": 3})

    def test_lookback_reaches_a_stamp_older_than_the_watermark(self):
        """A row stamped 5 s before the watermark (as after a late commit) needs a lookback of at least 5 s."""
        timestamp_sync(self.conn)
        late = [("update", {"id": 7, "a": "late", "b": None, "amount": 1})]
        apply(self.conn, late, stamp="clock_timestamp() - interval '5 seconds'")
        self.conn.commit()
        timestamp_sync(self.conn)
        timestamp_sync(self.conn, lookback="4 seconds")
        self.assertEqual(compare(self.conn), {**CLEAN, "missed_update": 1})
        timestamp_sync(self.conn, lookback="6 seconds")
        self.assertEqual(compare(self.conn), CLEAN)

    def test_cdc_sync(self):
        for identity, toast_aware in ("default", True), ("full", True), ("full", False):
            with self.subTest(identity=identity, toast_aware=toast_aware):
                reset(self.conn)
                self.gen = Gen()
                load(self.conn, self.gen, 300)
                self.conn.commit()
                cdc_setup(self.conn, identity)
                self.check(partial(cdc_sync, toast_aware=toast_aware))

    def test_cdc_naive_applier_loses_unchanged_toast_under_default_identity(self):
        cdc_setup(self.conn, "default")
        changes = self.gen.changes(150)
        touched = {p["id"] for kind, p in changes if kind in ("update", "soft_delete")}
        touched -= {p["id"] for kind, p in changes if kind == "delete"}
        apply(self.conn, changes)
        self.conn.commit()
        cdc_sync(self.conn, toast_aware=False)
        self.assertEqual(compare(self.conn), {**CLEAN, "misapplied": len(touched)})
        wrong = self.conn.execute("select count(*) from tgt.items where big is null").fetchone()[0]
        self.assertEqual(wrong, len(touched))

    def test_encodings_are_the_ones_named(self):
        """naive collides on a NULL shift, sentinel on a delimiter shift, injective on neither."""
        def same(encoding, x, y):
            return self.conn.execute(
                f"select count(distinct {ENCODINGS[encoding]}) = 1 from (values"
                " (%s, %s, 1, 'z', false), (%s, %s, 1, 'z', false)) v(a, b, amount, big, is_deleted)",
                [*x, *y],
            ).fetchone()[0]

        null_shift = ("a", None), (None, "a")
        delim_shift = ("a-b", "c"), ("a", "b-c")
        self.assertEqual([same("naive", *null_shift), same("naive", *delim_shift)], [True, False])
        self.assertEqual([same("sentinel", *null_shift), same("sentinel", *delim_shift)], [False, True])
        self.assertEqual([same("injective", *null_shift), same("injective", *delim_shift)], [False, False])


if __name__ == "__main__":
    unittest.main()
