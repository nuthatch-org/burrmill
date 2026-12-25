
### Q21

| operator | summed CPU or scan time s | output rows |
|---|---:|---:|
| DataSourceExec [l_orderkey, l_suppkey, l_commitdate, l_receiptdate] processing=1.04s scanning_total=2.15s pushdown_rows_pruned=0 | 1.04 | 59.99 M |
| DataSourceExec [l_orderkey, l_suppkey, l_commitdate, l_receiptdate] processing=1.04s scanning_total=2.15s pushdown_rows_pruned=0 | 1.04 | 59.99 M |
| DataSourceExec [l_orderkey, l_suppkey] processing=828.36ms scanning_total=1.26s pushdown_rows_pruned=0 | 0.83 | 59.99 M |
| HashJoinExec LeftSemi build_time=33.94ms build_rows=734.5 K | 0.43 | 707.6 K |
| HashJoinExec Inner build_time=227.68ms build_rows=7.31 M | 0.28 | 734.5 K |
| HashJoinExec LeftAnti build_time=18.13ms build_rows=707.6 K | 0.24 | 39.45 K |

### Q6

| operator | summed CPU or scan time s | output rows |
|---|---:|---:|
| DataSourceExec [l_quantity, l_extendedprice, l_discount, l_shipdate] processing=957.20ms scanning_total=1.58s pushdown_rows_pruned=0 | 0.96 | 59.99 M |
| ProgressiveFilterExec | 0.33 | 1.14 M |
| AggregateExec Partial | 0.02 | 8 |
| AggregateExec Final | 0.00 | 1 |
| ProjectionExec | 0.00 | 1 |

### Q1

| operator | summed CPU or scan time s | output rows |
|---|---:|---:|
| FusedPartialExec | 2.10 | 32 |
| DataSourceExec [l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate] processing=1.37s scanning_total=3.85s pushdown_rows_pruned=0 | 1.37 | 59.99 M |
| AggregateExec FinalPartitioned | 0.00 | 4 |
| RepartitionExec | 0.00 | 32 |
| SortPreservingMergeExec | 0.00 | 4 |
| SortExec | 0.00 | 4 |

### Q7

| operator | summed CPU or scan time s | output rows |
|---|---:|---:|
| DataSourceExec [l_orderkey, l_suppkey, l_extendedprice, l_discount, l_shipdate] processing=2.53s scanning_total=2.51s pushdown_rows_pruned=59.87 M | 2.53 | 117.0 K |
| DataSourceExec [o_orderkey, o_custkey] processing=507.21ms scanning_total=512.60ms pushdown_rows_pruned=13.79 M | 0.51 | 1.21 M |
| HashJoinExec Inner build_time=33.39ms build_rows=1.21 M | 0.05 | 117.0 K |
| DataSourceExec [c_custkey, c_nationkey] processing=33.78ms scanning_total=29.86ms pushdown_rows_pruned=1.38 M | 0.03 | 120.5 K |
| HashJoinExec Inner build_time=2.50ms build_rows=120.5 K | 0.01 | 117.0 K |
| DataSourceExec [s_suppkey, s_nationkey] processing=6.52ms scanning_total=2.85ms pushdown_rows_pruned=91.99 K | 0.01 | 8.01 K |

### Q19

| operator | summed CPU or scan time s | output rows |
|---|---:|---:|
| DataSourceExec [l_partkey, l_quantity, l_extendedprice, l_discount, l_shipinstruct, l_shipmode] processing=2.47s scanning_total=2.45s pushdown_rows_pruned=59.98 M | 2.47 | 3.05 K |
| DataSourceExec [p_partkey, p_brand, p_size, p_container] processing=39.88ms scanning_total=59.10ms pushdown_rows_pruned=0 | 0.04 | 2.00 M |
| ProgressiveFilterExec | 0.03 | 4.75 K |
| ProgressiveFilterExec | 0.01 | 3.05 K |
| HashJoinExec Inner build_time=1.21ms build_rows=4.75 K | 0.00 | 1.13 K |
| AggregateExec Partial | 0.00 | 8 |

### Q10

| operator | summed CPU or scan time s | output rows |
|---|---:|---:|
| DataSourceExec [l_orderkey, l_extendedprice, l_discount, l_returnflag] processing=1.36s scanning_total=2.91s pushdown_rows_pruned=0 | 1.36 | 59.99 M |
| HashJoinExec Inner build_time=77.74ms build_rows=573.2 K | 0.54 | 1.15 M |
| FilterExec | 0.31 | 14.81 M |
| DataSourceExec [o_orderkey, o_custkey, o_orderdate] processing=303.19ms scanning_total=413.60ms pushdown_rows_pruned=0 | 0.30 | 15.00 M |
| AggregateExec Partial | 0.29 | 381.1 K |
| DataSourceExec [c_custkey, c_name, c_address, c_nationkey, c_phone, c_acctbal, c_comment] processing=244.22ms scanning_total=535.11ms pushdown_rows_pruned=0 | 0.24 | 1.50 M |

### Q9

| operator | summed CPU or scan time s | output rows |
|---|---:|---:|
| DataSourceExec [l_orderkey, l_partkey, l_suppkey, l_quantity, l_extendedprice, l_discount] processing=2.59s scanning_total=5.16s pushdown_rows_pruned=0 | 2.59 | 59.99 M |
| HashJoinExec Inner build_time=952.97ms build_rows=15.00 M | 1.22 | 3.26 M |
| HashJoinExec Inner build_time=604.82ms build_rows=8.00 M | 1.08 | 3.26 M |
| HashJoinExec Inner build_time=2.18ms build_rows=108.8 K | 1.07 | 3.26 M |
| DataSourceExec [ps_partkey, ps_suppkey, ps_supplycost] processing=270.09ms scanning_total=477.83ms pushdown_rows_pruned=0 | 0.27 | 8.00 M |
| DataSourceExec [o_orderkey, o_orderdate] processing=197.81ms scanning_total=321.07ms pushdown_rows_pruned=0 | 0.20 | 15.00 M |
