import os

import psycopg

# Docker Compose sets DATABASE_URL; the default is the local dev instance (see README).
DSN = os.environ.get("DATABASE_URL", "postgresql://postgres@localhost:5433/postgres")

COLS = ("id", "a", "b", "amount", "big", "is_deleted", "updated_at")

# a, b: short nullable text (NULL-valued / delimiter-bearing). big: wide text, stored out of line (TOAST).
SCHEMA = """
drop schema if exists src cascade;
drop schema if exists tgt cascade;
create schema src;
create schema tgt;
create table src.items (
    id         bigint primary key,
    a          text,
    b          text,
    amount     integer not null,
    big        text not null,
    is_deleted boolean not null default false,
    updated_at timestamptz not null default clock_timestamp()
);
-- No NOT NULL on the target: a strategy that writes a wrong value must fail silently, not with an error.
create table tgt.items (
    id         bigint primary key,
    a          text,
    b          text,
    amount     integer,
    big        text,
    is_deleted boolean,
    updated_at timestamptz,
    row_hash   text  -- bookkeeping for the hashing strategy; not part of the comparison
);
-- Timestamp detection: without this index every extraction is a full scan of the source.
create index on src.items (updated_at);
create table tgt.watermark as select '-infinity'::timestamptz as ts;
"""


def connect(**kw):
    return psycopg.connect(DSN, **kw)


def reset(conn):
    """Drop and recreate empty source and target tables."""
    conn.execute(SCHEMA)
    conn.commit()
