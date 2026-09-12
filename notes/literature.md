# Literature Notes

## Paper 1 — Recent Increments in Incremental View Maintenance

### What I understood

Incremental View Maintenance (IVM) means that when the underlying
database changes, we don't necessarily need to run the entire query
again.

If the change is small, we can calculate the effect of that change
and update the existing output directly.

### Why it matters

Recomputing the whole result can be expensive when only a small amount
of data has changed.

### Connection to my project

My project is related because I also want to deal with changes in
underlying data efficiently.

However, my project focuses more on how we **detect/identify the
changes** that need to be processed.

---

## Paper 2 — Maintaining Views Incrementally

### What I understood

Materialized views can improve query performance because the query
result is already stored.

However, when the underlying data changes, the materialized view
needs to be updated.

The important question is:

**How can we update only what is necessary, and when is incremental
maintenance cheaper than rebuilding the result from scratch?**

### What I learned

The paper discusses previous approaches to maintaining views and
their capabilities and limitations.

### Connection to my project

My project also compares different ways of dealing with changes and
asks about the trade-off between **cost and correctness**.
