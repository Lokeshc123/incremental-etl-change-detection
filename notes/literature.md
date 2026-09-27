# Literature Notes

## Paper 1: Recent Increments in Incremental View Maintenance

### What I Understood

Incremental View Maintenance (IVM) means that when the underlying
database changes, we do not necessarily need to run the entire query
again.

If the change is small, we can calculate the effect of that change
and update the existing output directly.

### Why It Matters

Recomputing the whole result can be expensive when only a small amount
of data has changed.

### Connection to My Project

My project is related because I also want to deal with changes in
underlying data efficiently.

However, my project focuses more on how we **detect and identify the
changes** that need to be processed.


## Paper 2: Maintaining Views Incrementally

### What I Understood

Materialized views can improve query performance because the query
result is already stored.

However, when the underlying data changes, the materialized view
needs to be updated.

The important question is:

**How can we update only what is necessary, and when is incremental
maintenance cheaper than rebuilding the result from scratch?**

### What I Learned

The paper discusses previous approaches to maintaining views and
their capabilities and limitations.

### Connection to My Project

My project also compares different ways of dealing with changes and
asks about the trade-off between **cost and correctness**.


## Paper 3: CDC / Incremental Loading

### What I Understood

Full loading processes the entire dataset, while CDC aims to process
only changes.

CDC is not a single technique. Different approaches such as
timestamp-based and snapshot-based detection have different
requirements and trade-offs.

### Important Observation

The benefit of CDC depends on how reliably changes can be detected.

A method can be efficient but potentially miss changes if its
assumptions about the source data are violated.

### Connection to My Project

Instead of simply asking whether CDC is faster than full loading,
I should investigate the trade-off between change-detection
correctness and processing cost under different source conditions.

## Paper 4: Formalizing ETL Jobs for Incremental Loading of Data Warehouses

### What I Understood

The paper discusses incremental loading as an alternative to
processing the complete dataset.

Incremental loading is particularly useful when only a relatively
small amount of data changes.

### Important Observation

The usefulness of incremental processing depends on the amount and
nature of the changes in the source data.

### Connection to My Project

This supports the idea that the amount of changed data is an
important factor when comparing incremental processing with
full loading.

However, this paper does not give me a sufficiently new answer
about the correctness and failure modes of different
change-detection strategies.

## Paper 5: Modification of Timestamped CDC in RDBMS

### What I Understood

Timestamp-based CDC can identify rows that have been inserted or
updated using timestamps.

However, deletion creates a problem. Once a row is deleted, the
row and its timestamp are no longer available for the timestamp
based CDC process.

The paper proposes a modification to account for deleted rows.

### Important Observation

A change-detection method can work correctly for some types of
changes but fail to detect other types of changes.

### Connection to My Project

This supports the idea that correctness should be evaluated
separately for different change types, such as inserts, updates,
and deletes.

