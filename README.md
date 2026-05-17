# StreamPulse Spark Execution Plan Audit

## Overview

This project analyzes Spark execution plans for multiple analytics workloads using PySpark.

The audit identifies:
- shuffle bottlenecks
- inefficient joins
- missing broadcast opportunities
- redundant computations
- partition pruning behavior

---

## Technologies

- PySpark
- Spark SQL
- Catalyst Optimizer
- Parquet
- Python

---

## Key Concepts Demonstrated

- Execution plan analysis
- Broadcast vs SortMerge joins
- Exchange/shuffle analysis
- Predicate pushdown
- Column pruning
- Spark optimization strategies

---

## How to Run

```bash
source ../.venv/bin/activate
python execution_plan_analysis.py