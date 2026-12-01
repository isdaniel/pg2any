-- Scenario 4: Verification - Check if mixed operations were replicated
-- The input is deterministic (see scenario4_input.sql): 30 + 20 rows inserted, 4 rows updated to
-- 999999, 5 rows (val < 100000) deleted, 10 rows inserted: exactly 55 rows, 4 of them 999999.
SELECT
    CASE
        WHEN COUNT(*) = 55
         AND SUM(CASE WHEN val = 999999 THEN 1 ELSE 0 END) = 4
         AND SUM(CASE WHEN val < 100000 THEN 1 ELSE 0 END) = 0
        THEN 'PASS'
        ELSE 'FAIL'
    END AS test_result,
    COUNT(*) AS total_count,
    COALESCE(SUM(CASE WHEN val = 999999 THEN 1 ELSE 0 END), 0) AS marker_count,
    COALESCE(SUM(CASE WHEN val < 100000 THEN 1 ELSE 0 END), 0) AS below_100000_count
FROM dbo.t1;
GO
