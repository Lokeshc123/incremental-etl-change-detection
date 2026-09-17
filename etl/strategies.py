def full_reload(conn):
    """Replace the target with the source as of one snapshot. Baseline and correctness oracle."""
    conn.execute("truncate tgt.items")
    conn.execute("insert into tgt.items select * from src.items")
    conn.commit()
