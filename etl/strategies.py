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


def xmin_sync(conn):
    """Upsert source row versions written by transactions that were not yet finished at the previous sync.

    The watermark is pg_snapshot_xmin of the previous sync's snapshot: the oldest transaction still
    running then. A row version whose transaction id is below it was already committed and visible to
    that sync, so it was picked up then; everything at or above it is read again now. An open
    transaction therefore holds the watermark back instead of being skipped: late commits become
    re-reads, not misses. One statement, so the rows and the new watermark come from one snapshot.

    Assumes the transaction-id epoch is 0 (xmin::text::xid8), true for a fresh cluster and for every
    run here. A production version would store pg_current_xact_id() in an indexed column instead:
    filtering on xmin is a full scan of the source. Hard deletes leave no row and are not picked up.
    """
    conn.execute(f"""
        with s as (
            select {_cols} from src.items
            where xmin::text::xid8 >= (select x from tgt.xmin_watermark)
        ), up as (
            insert into tgt.items ({_cols}) select * from s
            on conflict (id) do update set {_set}
        )
        update tgt.xmin_watermark set x = pg_snapshot_xmin(pg_current_snapshot())
    """)
    conn.commit()


def max_xmin_sync(conn):
    """Control for xmin_sync: a cursor on the largest row xmin seen so far, with no snapshot.

    Looks as safe as xmin_sync but is not: a transaction id is assigned at the transaction's first write,
    not at commit, so a long transaction can commit after rows with larger ids have moved the cursor
    past it. Same epoch-0 assumption and full scan as xmin_sync.
    """
    conn.execute(f"""
        with s as (
            select {_cols}, xmin::text::xid8 as x from src.items
            where xmin::text::xid8 > (select x from tgt.xmin_watermark)
        ), up as (
            insert into tgt.items ({_cols}) select {_cols} from s
            on conflict (id) do update set {_set}
        )
        update tgt.xmin_watermark set x = greatest(x, (select max(x) from s))
    """)
    conn.commit()


def timestamp_sync(conn, lookback="0 seconds"):
    """Upsert source rows stamped after (watermark - lookback), then move the watermark to the newest stamp seen.

    One statement, one snapshot. How the source stamps updated_at (now() or clock_timestamp()) is the
    writer's choice, see gen.apply. Hard deletes leave no row to find, so they are never picked up.
    """
    conn.execute(f"""
        with s as (
            select {_cols} from src.items
            where updated_at > (select ts from tgt.watermark) - %s::interval
        ), up as (
            insert into tgt.items ({_cols}) select * from s
            on conflict (id) do update set {_set}
        )
        update tgt.watermark set ts = greatest(ts, (select max(updated_at) from s))
    """, [lookback])
    conn.commit()
