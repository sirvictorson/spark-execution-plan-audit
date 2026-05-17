# StreamPulse Execution Plan Audit Report

## Summary

- Total queries analyzed: 5
- Queries needing optimization: 4
- Most common issue: Shuffle-heavy SortMergeJoin operations
- Estimated total improvement potential: 40-70%

---

# Query-by-Query Findings

---

## Query 1: Simple Filter

### Status
Efficient

### Findings
- Partition pruning applied on `year`
- Column pruning applied
- No joins
- No shuffle exchanges
- Minimal ReadSchema

### Recommendation
No major optimization needed.

---

## Query 2: Events JOIN Artists

### Status
Needs Optimization

### Findings
- SortMergeJoin used
- Artists table extremely small (~5K rows)
- Multiple Exchange operations detected
- Filter applied after join

### Recommendation
- Push filter before join
- Use BroadcastHashJoin for artists table

---

## Query 3: Three-table Join with Aggregation

### Status
Critical Optimization Needed

### Findings
- Multiple SortMergeJoins
- Heavy shuffle operations
- Aggregation triggers additional Exchange
- Genre filter not fully optimized

### Recommendation
- Broadcast artists table
- Filter early before joins
- Reduce shuffle partitions

---

## Query 4: Repeated Aggregations

### Status
Needs Optimization

### Findings
- Enriched dataset recomputed twice
- No caching present
- Duplicate join execution

### Recommendation
- Cache enriched dataframe before reuse

---

## Query 5: Self-Join Pattern

### Status
Needs Optimization

### Findings
- Events scanned multiple times
- Expensive aggregation followed by self-join
- Shuffle-heavy execution

### Recommendation
- Cache aggregated intermediate dataframe
- Broadcast smaller aggregated result if feasible

---

# Priority Recommendations

1. Enable broadcast joins for small dimension tables
2. Add caching for reused intermediate DataFrames
3. Push filters before joins and aggregations

---

# Configuration Recommendations

| Configuration | Recommendation |
|---|---|
| spark.sql.autoBroadcastJoinThreshold | Increase from disabled state |
| spark.sql.shuffle.partitions | Reduce from 200 to ~50 |
| Adaptive Query Execution | Enable |
| Caching Strategy | Cache reused joins and aggregations |

---

# Optimized Query Example

```python
q2_optimized = events \
    .filter(col("year") == 2024) \
    .join(broadcast(artists), "artist_id") \
    .select("event_id", "name", "genre", "duration_sec")