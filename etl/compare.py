from etl.db import COLS

_s = ", ".join(f"s.{c}" for c in COLS)
_t = ", ".join(f"t.{c}" for c in COLS)

# One statement, so source and target are read at one snapshot.
# A wrong target row is "misapplied" if the strategy saw the source row's current version and wrote
# the wrong thing: it carries that version's updated_at and was written after that version committed.
# Otherwise it is "missed" (stale). Both tests are needed. Commit order alone calls a row misapplied
# when a sync read the old version, the change committed, and the sync's own commit landed after it.
# The stamp alone calls a row misapplied when two versions carry the same stamp.
# ponytail: commit times come from xmin, which reads NULL once a row is frozen; fine for runs
# far shorter than vacuum_freeze_min_age, keep a history table if that ever stops holding.
_SQL = f"""
select
    count(*) filter (where t.id is null) as missed_insert,
    count(*) filter (where s.id is null) as missed_delete,
    count(*) filter (where s.id = t.id and not coalesce(saw_current, false)) as missed_update,
    count(*) filter (where s.id = t.id and saw_current) as misapplied
from src.items s
full join tgt.items t on s.id = t.id
cross join lateral (
    select t.updated_at = s.updated_at
       and pg_xact_commit_timestamp(t.xmin) > pg_xact_commit_timestamp(s.xmin) as saw_current
) x
where s.id is null or t.id is null or ({_s}) is distinct from ({_t})
"""


def compare(conn):
    """Count target rows that disagree with the source.

    Counts are rows left wrong at comparison time, not change events: a row changed three times
    and never picked up counts once. Soft deletes are updates.
    """
    cur = conn.execute(_SQL)
    return dict(zip([d.name for d in cur.description], cur.fetchone()))
