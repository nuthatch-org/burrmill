-- ClickBench Q10 without its average: several aggregates per region.
SELECT "RegionID", CAST(sum("AdvEngineID") AS BIGINT) AS engines, count(*) AS c,
       count(DISTINCT "UserID") AS u
FROM hits GROUP BY "RegionID" ORDER BY c DESC, "RegionID" LIMIT 10
