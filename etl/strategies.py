from etl.db import COLS

_cols = ", ".join(COLS)
_set = ", ".join(f"{c} = excluded.{c}" for c in COLS[1:])


def full_reload(conn):
    """Replace the target with the source as of one snapshot. Baseline and correctness oracle."""
    conn.execute("truncate tgt.items")
    conn.execute(f"insert into tgt.items ({_cols}) select {_cols} from src.items")
    conn.commit()


# Hashed columns: everything except the key and updated_at. Hashing is the strategy for sources
# without a trustworthy timestamp, and hashing the timestamp would hide every encoding collision.
_data = ", ".join(c for c in COLS[1:] if c != "updated_at")

ENCODINGS = {
    # concat_ws skips NULLs, so a value moving to a neighbouring column encodes the same.
    "naive": f"concat_ws('|', {_data})",
    # NULL-safe, but a delimiter inside a value can still shift the field boundary.
    "sentinel": " || '-' || ".join(f"coalesce({c}::text, '_null_')" for c in _data.split(", ")),
    "injective": f"row({_data})::text",
}


def hash_sync(conn, encoding="injective"):
    """Upsert source rows whose hash is new or changed; drop target rows that left the source.

    One statement, one snapshot. Reads (and hashes) every source row on every run.
    """
    conn.execute(f"""
        with s as (select {_cols}, md5({ENCODINGS[encoding]}) as row_hash from src.items),
        gone as (delete from tgt.items t where not exists (select from src.items s where s.id = t.id))
        insert into tgt.items ({_cols}, row_hash)
        select * from s
        where not exists (select from tgt.items t where t.id = s.id and t.row_hash = s.row_hash)
        on conflict (id) do update set {_set}, row_hash = excluded.row_hash
    """)
    conn.commit()
