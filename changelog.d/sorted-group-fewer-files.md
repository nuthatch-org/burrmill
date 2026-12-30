- A group-by over sorted Parquet files no longer fails with "RunningGroupsExec input partitions
  changed" when there are fewer files than threads and a `WHERE` or a computed column sits under it.
