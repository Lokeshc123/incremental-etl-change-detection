import json
import os
import tempfile
import unittest

from etl.compare import compare
from etl.db import connect, reset
from etl.gen import Gen, load, shift
from etl.run import CONDITIONS, STRATEGIES, run
from etl.strategies import full_reload

CLEAN = {"missed_insert": 0, "missed_delete": 0, "missed_update": 0, "misapplied": 0}


def results(path):
    with open(os.path.join(path, "results.jsonl")) as f:
        return [json.loads(line) for line in f]


class TestShift(unittest.TestCase):
    def test_shift_moves_values_across_the_column_boundary(self):
        with connect() as conn:
            reset(conn)
            load(conn, Gen(null_rate=0.3, delim_rate=0.5), 300)
            full_reload(conn)
            n_null = shift(conn, "null", 20)
            conn.commit()
            # same values, other column: the multiset of non-NULL values per row is unchanged
            unchanged = conn.execute(
                "select count(*) from src.items s join tgt.items t using (id)"
                " where (s.a, s.b) is distinct from (t.a, t.b) and coalesce(s.a, s.b) = coalesce(t.a, t.b)"
            ).fetchone()[0]
            self.assertEqual((n_null, unchanged), (20, 20))
            full_reload(conn)
            n_delim = shift(conn, "delim", 20)
            conn.commit()
            moved = conn.execute(
                "select count(*) from src.items s join tgt.items t using (id)"
                " where s.a <> t.a and s.a || s.b <> t.a || t.b"
                " and translate(s.a || s.b, '-|', '') = translate(t.a || t.b, '-|', '')"
            ).fetchone()[0]
            self.assertEqual((n_delim, moved), (20, 20))
            self.assertEqual(compare(conn)["missed_update"], 20)
            reset(conn)


class TestRun(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = tmp.name

    def test_matrix_writes_config_and_one_row_per_cell(self):
        path = run("matrix", quick=True, root=self.root)
        with open(os.path.join(path, "config.json")) as f:
            config = json.load(f)
        self.assertEqual(config["seed"], 20260101)
        self.assertIn("PostgreSQL 17.11", config["postgres"])
        rows = results(path)
        self.assertEqual({(r["condition"], r["strategy"]) for r in rows},
                         {(c, s) for c in CONDITIONS for s in STRATEGIES})
        self.assertTrue(all(r["changes"] > 0 for r in rows))
        for r in rows:  # the oracle is correct under every condition
            if r["strategy"] == "full_reload":
                self.assertEqual({k: r[k] for k in CLEAN}, CLEAN, r["condition"])

    def test_late_commit_sweep(self):
        rows = results(run("late_commit", quick=True, root=self.root))
        self.assertEqual(len(rows), 4)  # 2 stamps x 2 lookbacks
        for r in rows:
            self.assertGreater(r["syncs"], 1)
            nominal_gap = r["hold"] + (r["think"] if r["stamp"] == "now()" else 0)
            self.assertGreater(r["max_commit_minus_stamp"], nominal_gap - 0.02)

    def test_cost(self):
        rows = results(run("cost", quick=True, root=self.root))
        measured = [r for r in rows if "sync" in r]
        self.assertEqual(len(measured), 2 * 7 * 2)
        self.assertTrue(all(r["sync"]["seconds"] > 0 and r["workload"]["wal_bytes"] > 0 for r in measured))
        self.assertTrue(all(r["check"] == CLEAN for r in rows if "check" in r))
        by = {(r["rows"], r["strategy"], r["churn"]): r["sync"] for r in measured}
        self.assertEqual(by[2000, "full_reload", 0.5]["tgt_rows_written"], 2000)
        self.assertEqual(by[2000, "hash_injective", 0.5]["tgt_rows_written"], 1000)
        self.assertGreaterEqual(by[2000, "hash_injective", 0.01]["src_rows_read"], 2000)


if __name__ == "__main__":
    unittest.main()
