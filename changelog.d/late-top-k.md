- A `WHERE ... ORDER BY ... LIMIT k` over Parquet that reads many columns (`SELECT *`) now reads the
  filter and sort columns first, and the other columns only for the k rows that win (k up to 1,000,
  at least 8 columns left for the second pass, not in deterministic mode). ClickBench Q24 (#385).
