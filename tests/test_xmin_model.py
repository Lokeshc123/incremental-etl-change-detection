import unittest

from etl.compare import compare
from etl.db import connect
from etl.gen import apply
from etl.model import expected_misses, p_miss, wilson
from etl.run import pareto_holds
from etl.strategies import timestamp_sync, xmin_sync
from tests.test_strategies import CLEAN, Base


class TestXminWatermark(Base):
    def setUp(self):
        super().setUp()
        xmin_sync(self.conn)  # first sync: watermark 0, copies everything

    def test_first_sync_copies_the_source(self):
        self.assertEqual(compare(self.conn), CLEAN)

    def test_late_commit_is_picked_up_not_missed(self):
        """A transaction open across two syncs, stamped before a committed later change, is still copied."""
        late = connect()
        self.addCleanup(late.close)
        changes = self.gen.updates(10)  # distinct rows, so neither session waits on the other's lock
        apply(late, changes[:5])  # stamped now, left uncommitted
        apply(self.conn, changes[5:])  # stamped later, committed
        self.conn.commit()
        xmin_sync(self.conn)
        xmin_sync(self.conn)  # both syncs run while `late` is still open
        late.commit()
        xmin_sync(self.conn)
        self.assertEqual(compare(self.conn), CLEAN)

    def test_same_late_commit_is_missed_by_timestamp_detection(self):
        """Control for the test above: the same interleaving defeats a watermark on stamps."""
        timestamp_sync(self.conn)
        late = connect()
        self.addCleanup(late.close)
        changes = self.gen.updates(10)
        apply(late, changes[:5])
        apply(self.conn, changes[5:])
        self.conn.commit()
        timestamp_sync(self.conn)
        late.commit()
        timestamp_sync(self.conn)
        self.assertEqual(compare(self.conn)["missed_update"], 5)

    def test_watermark_does_not_pass_an_open_transaction(self):
        late = connect()
        self.addCleanup(late.close)
        changes = self.gen.updates(4)
        apply(late, changes[:1])
        xid = late.execute("select pg_current_xact_id()::text::bigint").fetchone()[0]
        for c in changes[1:]:
            apply(self.conn, [c])
            self.conn.commit()
            xmin_sync(self.conn)
        wm = self.conn.execute("select x::text::bigint from tgt.xmin_watermark").fetchone()[0]
        self.conn.commit()
        self.assertLessEqual(wm, xid)
        late.rollback()


class TestModel(unittest.TestCase):
    def test_p_miss(self):
        self.assertEqual(p_miss(0.05, 0.0, 0.5), 0.1)
        self.assertEqual(p_miss(0.05, 0.05, 0.5), 0.0)  # lookback covers the gap
        self.assertEqual(p_miss(2.0, 0.5, 0.5), 1.0)  # window longer than the sync period
        self.assertAlmostEqual(p_miss(0.05, 0.0, 0.5, lag=0.005), 0.09)

    def test_expected_misses_sums_rows(self):
        self.assertAlmostEqual(expected_misses([0.05] * 10, 0.0, 0.5), 1.0)

    def test_wilson(self):
        self.assertEqual(wilson(0, 300), (0.0, 0.01))
        lo, hi = wilson(50, 100)
        self.assertAlmostEqual(lo, 0.4038, places=3)
        self.assertAlmostEqual(hi, 0.5962, places=3)

    def test_pareto_holds_seeded_and_bounded(self):
        a, b = pareto_holds(1, 1000), pareto_holds(1, 1000)
        self.assertEqual(a, b)
        self.assertGreaterEqual(min(a), 0.05)
        self.assertLessEqual(max(a), 10.0)


if __name__ == "__main__":
    unittest.main()
