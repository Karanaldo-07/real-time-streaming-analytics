WITH aggregate_flow AS (
 SELECT belt,bucket,COUNT(*) AS bags,
 SUM(CASE WHEN dwell>150 THEN 1 ELSE 0 END) AS slow, AVG(dwell) AS mean_seconds
 FROM scans GROUP BY belt,bucket
)
SELECT belt,bucket,bags,slow,mean_seconds,
 bags - LAG(bags,1,0) OVER (PARTITION BY belt ORDER BY bucket) AS change_in_volume
FROM aggregate_flow ORDER BY bucket,belt
