import unittest

from etl.db import connect, reset
from etl.gen import Gen, apply, load


def replay(rows, changes):
    """Expected source contents after `changes`, as {id: (a, b, amount, big, is_deleted)}."""
    model = {r["id"]: [r["a"], r["b"], r["amount"], r["big"], False] for r in rows}
    for kind, p in changes:
        if kind == "insert":
            model[p["id"]] = [p["a"], p["b"], p["amount"], p["big"], False]
        elif kind == "update":
            model[p["id"]][:3] = p["a"], p["b"], p["amount"]
        elif kind == "delete":
            del model[p["id"]]
        else:
            model[p["id"]][4] = True
    return {k: tuple(v) for k, v in model.items()}


class TestGen(unittest.TestCase):
    def test_same_seed_same_output(self):
        def run(seed):
            g = Gen(seed)
            return [g.insert() for _ in range(50)], g.changes(200)

        self.assertEqual(run(1), run(1))
        self.assertNotEqual(run(1), run(2))
        self.assertEqual(Gen().rng.random(), Gen().rng.random())  # the default seed is fixed

    def test_changes_cover_every_kind_and_respect_rates(self):
        g = Gen(null_rate=0.2, delim_rate=0.3)
        rows = [g.insert() for _ in range(2000)]
        self.assertEqual({k for k, _ in g.changes(500)}, {"insert", "update", "delete", "soft_delete"})
        texts = [r[c] for r in rows for c in "ab"]
        nulls = sum(t is None for t in texts)
        delims = sum("-" in t or "|" in t for t in texts if t is not None)
        self.assertAlmostEqual(nulls / len(texts), 0.2, delta=0.03)
        self.assertAlmostEqual(delims / (len(texts) - nulls), 0.3, delta=0.03)

    def test_load_and_apply_match_replay(self):
        g, ref = Gen(), Gen()
        rows = [ref.insert() for _ in range(300)]
        changes = ref.changes(400)
        with connect() as conn:
            reset(conn)
            load(conn, g, 300)
            apply(conn, g.changes(400))
            conn.commit()
            actual = {r[0]: r[1:] for r in conn.execute("select id, a, b, amount, big, is_deleted from src.items")}
            inline = conn.execute("select count(*) from src.items where pg_column_toast_chunk_id(big) is null").fetchone()[0]
        self.assertEqual(actual, replay(rows, changes))
        self.assertEqual(inline, 0, "every `big` value must be stored out of line (TOAST)")


if __name__ == "__main__":
    unittest.main()
