- A Parquet lookup by an equality or a short `IN` list on a column of many values, not declared
  sorted, now decodes the other columns only for the rows it finds, when the statement reads text
  beside it. `SELECT * FROM hits WHERE UserID = ...` over ClickBench's `hits` went from 10 s to
  0.43 s (#666).
- An `IN` list of 21 to 256 values now skips row groups and pages by their statistics; past 20 it
  skipped none (#666).
- A scan now keeps a Parquet file's page index in the footer cache instead of reading it again for
  every statement (#666).
