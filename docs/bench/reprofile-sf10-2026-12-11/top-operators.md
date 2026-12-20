
### Q21

| operator | summed CPU or scan time s | output rows |
|---|---:|---:|
| RunningGroupsExec | 1.84 | 13.75 M |
| RunningGroupsExec | 1.77 | 15.00 M |
| DataSourceExec [l_orderkey, l_suppkey, l_commitdate, l_receiptdate] processing=1.18s scanning_total=2.02s pushdown_rows_pruned=0 | 1.18 | 59.99 M |
| HashJoinExec RightSemi build_time=1.02s build_rows=15.00 M | 1.16 | 707.6 K |
| DataSourceExec [l_orderkey, l_suppkey, l_commitdate, l_receiptdate] processing=1.10s scanning_total=2.37s pushdown_rows_pruned=0 | 1.10 | 59.99 M |
| DataSourceExec [l_orderkey, l_suppkey] processing=902.44ms scanning_total=2.07s pushdown_rows_pruned=0 | 0.90 | 59.99 M |

### Q6

| operator | summed CPU or scan time s | output rows |
|---|---:|---:|
| DataSourceExec [l_quantity, l_extendedprice, l_discount, l_shipdate] processing=1.02s scanning_total=1.64s pushdown_rows_pruned=0 | 1.02 | 59.99 M |
| ProgressiveFilterExec | 0.37 | 1.14 M |
| AggregateExec Partial | 0.02 | 8 |
| AggregateExec Final | 0.00 | 1 |
| ProjectionExec | 0.00 | 1 |

### Q1

| operator | summed CPU or scan time s | output rows |
|---|---:|---:|
| AggregateExec Partial | 1.82 | 32 |
| DataSourceExec [l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate] processing=1.51s scanning_total=4.28s pushdown_rows_pruned=0 | 1.51 | 59.99 M |
| FilterExec | 0.33 | 59.14 M |
| ProjectionExec | 0.31 | 59.14 M |
| AggregateExec FinalPartitioned | 0.00 | 4 |
| SortPreservingMergeExec | 0.00 | 4 |

### Q7

| operator | summed CPU or scan time s | output rows |
|---|---:|---:|
| DataSourceExec [l_orderkey, l_suppkey, l_extendedprice, l_discount, l_shipdate] processing=2.75s scanning_total=2.72s pushdown_rows_pruned=59.87 M | 2.75 | 117.0 K |
| DataSourceExec [o_orderkey, o_custkey] processing=648.37ms scanning_total=656.92ms pushdown_rows_pruned=13.79 M | 0.65 | 1.21 M |
| HashJoinExec Inner build_time=33.64ms build_rows=1.21 M | 0.05 | 117.0 K |
| DataSourceExec [c_custkey, c_nationkey] processing=43.60ms scanning_total=38.34ms pushdown_rows_pruned=1.38 M | 0.04 | 120.5 K |
| DataSourceExec [s_suppkey, s_nationkey] processing=8.19ms scanning_total=3.70ms pushdown_rows_pruned=91.99 K | 0.01 | 8.01 K |
| HashJoinExec Inner build_time=2.57ms build_rows=120.5 K | 0.01 | 117.0 K |

### Q19

| operator | summed CPU or scan time s | output rows |
|---|---:|---:|
| DataSourceExec [l_partkey, l_quantity, l_extendedprice, l_discount, l_shipinstruct, l_shipmode] processing=2.66s scanning_total=2.63s pushdown_rows_pruned=59.98 M | 2.66 | 3.05 K |
| DataSourceExec [p_partkey, p_brand, p_size, p_container] processing=51.18ms scanning_total=77.47ms pushdown_rows_pruned=0 | 0.05 | 2.00 M |
| ProgressiveFilterExec | 0.04 | 4.75 K |
| ProgressiveFilterExec | 0.01 | 3.05 K |
| HashJoinExec Inner build_time=2.20ms build_rows=4.75 K | 0.00 | 1.13 K |
| AggregateExec Partial | 0.00 | 8 |

### Q10

| operator | summed CPU or scan time s | output rows |
|---|---:|---:|
| DataSourceExec [l_orderkey, l_extendedprice, l_discount, l_returnflag] processing=1.52s scanning_total=3.14s pushdown_rows_pruned=0 | 1.52 | 59.99 M |
| HashJoinExec Inner build_time=75.95ms build_rows=573.2 K | 0.53 | 1.15 M |
| FilterExec | 0.36 | 14.81 M |
| DataSourceExec [o_orderkey, o_custkey, o_orderdate] processing=330.26ms scanning_total=433.47ms pushdown_rows_pruned=0 | 0.33 | 15.00 M |
| AggregateExec Partial | 0.27 | 381.1 K |
| DataSourceExec [c_custkey, c_name, c_address, c_nationkey, c_phone, c_acctbal, c_comment] processing=256.79ms scanning_total=536.62ms pushdown_rows_pruned=0 | 0.26 | 1.50 M |

### Q9

| operator | summed CPU or scan time s | output rows |
|---|---:|---:|
| DataSourceExec [l_orderkey, l_partkey, l_suppkey, l_quantity, l_extendedprice, l_discount] processing=2.64s scanning_total=4.99s pushdown_rows_pruned=0 | 2.64 | 59.99 M |
| HashJoinExec Inner build_time=806.51ms build_rows=15.00 M | 1.07 | 3.26 M |
| HashJoinExec Inner build_time=1.25ms build_rows=108.8 K | 1.03 | 3.26 M |
| HashJoinExec Inner build_time=457.44ms build_rows=8.00 M | 0.89 | 3.26 M |
| DataSourceExec [ps_partkey, ps_suppkey, ps_supplycost] processing=212.27ms scanning_total=370.67ms pushdown_rows_pruned=0 | 0.21 | 8.00 M |
| DataSourceExec [o_orderkey, o_orderdate] processing=191.60ms scanning_total=312.13ms pushdown_rows_pruned=0 | 0.19 | 15.00 M |
