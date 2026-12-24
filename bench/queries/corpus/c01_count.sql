-- ClickBench Q2: a filtered count.
SELECT count(*) AS n FROM hits WHERE "AdvEngineID" <> 0
