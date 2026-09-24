import struct

from etl.db import COLS, PUB, SLOT
from etl.strategies import full_reload

UNCHANGED = object()  # a TOASTed column the update did not touch: the event carries no value for it


def _tuple(msg, pos):
    (n,) = struct.unpack_from(">h", msg, pos)
    pos += 2
    values = []
    for _ in range(n):
        kind = msg[pos:pos + 1]
        pos += 1
        if kind == b"t":
            (size,) = struct.unpack_from(">i", msg, pos)
            values.append(msg[pos + 4:pos + 4 + size].decode())
            pos += 4 + size
        else:
            values.append(None if kind == b"n" else UNCHANGED)  # b"u"
    return values, pos


def decode(msg):
    """pgoutput (protocol 1) message -> (op, new values, old values) for I/U/D; None for anything else.

    Values are text, in table column order. Old values are the key columns only under REPLICA IDENTITY
    DEFAULT and the whole old row under FULL. pgoutput marks an untouched TOASTed column as unchanged
    in the new row under either setting; under FULL its value is in the old row, so it is filled in here.
    """
    op = msg[:1].decode()
    if op not in "IUD":
        return None
    new = old = None
    full_old = False
    pos = 5  # op byte + relation oid
    while pos < len(msg):
        tag = msg[pos:pos + 1]
        values, pos = _tuple(msg, pos + 1)
        if tag == b"N":
            new = values
            if full_old:
                new = [o if v is UNCHANGED else v for v, o in zip(new, old)]
        else:
            old, full_old = values, tag == b"O"
    return op, new, old


def cdc_setup(conn, replica_identity="default"):
    """Start capturing changes and seed the target with a snapshot. Call while no writer is active."""
    conn.execute(f"alter table src.items replica identity {replica_identity}")
    conn.execute(f"create publication {PUB} for table src.items")
    conn.commit()
    conn.execute("select pg_create_logical_replication_slot(%s, 'pgoutput')", [SLOT])
    conn.commit()
    full_reload(conn)


def cdc_sync(conn, toast_aware=True):
    """Apply every change committed since the last call, in commit order.

    The naive applier treats each event as a full row, so a column the event does not carry is written
    as NULL. The TOAST-aware applier leaves such a column alone.
    """
    # ponytail: the slot advances when changes are read, so a crash before commit loses them, and one
    # huge source transaction is held in memory whole. Peek + advance and streaming if either matters.
    while True:
        msgs = conn.execute(
            "select data from pg_logical_slot_get_binary_changes(%s, null, 10000,"
            " 'proto_version', '1', 'publication_names', %s)",
            [SLOT, PUB],
        ).fetchall()
        if not msgs:
            break
        with conn.pipeline(), conn.cursor() as cur:
            for op, new, old in filter(None, (decode(m[0]) for m in msgs)):
                if op == "D":
                    cur.execute("delete from tgt.items where id = %s", [old[0]])
                    continue
                row = dict(zip(COLS, new))
                if toast_aware:
                    row = {c: v for c, v in row.items() if v is not UNCHANGED}
                cols = list(row)
                cur.execute(
                    f"insert into tgt.items ({', '.join(cols)}) values ({', '.join(['%s'] * len(cols))})"
                    f" on conflict (id) do update set {', '.join(f'{c} = excluded.{c}' for c in cols[1:])}",
                    [None if v is UNCHANGED else v for v in row.values()],
                )
        conn.commit()
