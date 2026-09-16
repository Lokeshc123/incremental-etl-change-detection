import random

SEED = 20260101
MIX = {"insert": 0.2, "update": 0.6, "delete": 0.1, "soft_delete": 0.1}


class Gen:
    """Deterministic source of synthetic rows and changes. Touches no database."""

    def __init__(self, seed=SEED, null_rate=0.1, delim_rate=0.1, big_len=3000):
        self.rng = random.Random(seed)
        self.null_rate, self.delim_rate, self.big_len = null_rate, delim_rate, big_len
        self.live = []  # ids that can still be updated or deleted
        self.next_id = 1

    def _text(self):
        r = self.rng
        if r.random() < self.null_rate:
            return None
        s = f"{r.getrandbits(32):08x}"
        if r.random() < self.delim_rate:  # '|' and '-' are the delimiters of the two non-injective hash encodings
            k = r.randrange(1, len(s))
            s = s[:k] + r.choice("-|") + s[k:]
        return s

    def _values(self):
        return {"a": self._text(), "b": self._text(), "amount": self.rng.randrange(100_000)}

    def insert(self):
        row = {"id": self.next_id, **self._values(), "big": self.rng.randbytes(self.big_len // 2).hex()}
        self.live.append(self.next_id)
        self.next_id += 1
        return row

    def changes(self, n, mix=MIX):
        """n changes as (kind, params), to be applied in order. Updates leave `big` untouched."""
        r, out = self.rng, []
        for kind in r.choices(list(mix), weights=list(mix.values()), k=n):
            if kind == "insert" or not self.live:
                out.append(("insert", self.insert()))
                continue
            i = r.randrange(len(self.live))
            if kind == "update":
                out.append((kind, {"id": self.live[i], **self._values()}))
            else:  # delete / soft_delete: the id takes no further changes
                self.live[i], self.live[-1] = self.live[-1], self.live[i]
                out.append((kind, {"id": self.live.pop()}))
        return out


def load(conn, gen, n):
    """Bulk-load n new rows: the starting table."""
    with conn.cursor().copy("copy src.items (id, a, b, amount, big) from stdin") as copy:
        for _ in range(n):
            copy.write_row(tuple(gen.insert().values()))


_SQL = {
    "insert": "insert into src.items (id, a, b, amount, big, updated_at)"
              " values (%(id)s, %(a)s, %(b)s, %(amount)s, %(big)s, {stamp})",
    "update": "update src.items set a = %(a)s, b = %(b)s, amount = %(amount)s, updated_at = {stamp} where id = %(id)s",
    "delete": "delete from src.items where id = %(id)s",
    "soft_delete": "update src.items set is_deleted = true, updated_at = {stamp} where id = %(id)s",
}


def apply(conn, changes, stamp="clock_timestamp()"):
    """Run changes in order inside the caller's transaction.

    `stamp` is the SQL expression written to updated_at. It comes from experiment config, never from user input.
    """
    with conn.pipeline(), conn.cursor() as cur:
        for kind, params in changes:
            cur.execute(_SQL[kind].format(stamp=stamp), params)
