WITH o(id, g, x) AS (
    VALUES (1, 0, 7), (2, 0, NULL), (3, 1, 7), (4, 1, NULL),
           (5, 2, 7), (6, 2, 8), (6, 2, 8), (7, 2, NULL)
), i(g, priority, y) AS (
    VALUES (1, 1, NULL), (1, 2, 7), (2, 1, 7), (2, 2, NULL)
)
SELECT o.id, o.x NOT IN (
    SELECT y FROM (
        SELECT y, row_number() OVER (PARTITION BY g ORDER BY priority) AS rn
        FROM i WHERE i.g = o.g
    ) ranked WHERE rn = 1
) AS absent
FROM o ORDER BY id;
