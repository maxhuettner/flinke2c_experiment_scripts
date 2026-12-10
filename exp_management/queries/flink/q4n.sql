CREATE TABLE
  nexmark_q4 (
    id BIGINT,
    final BIGINT,
    latency_ts BIGINT
  )
WITH (
  'connector' = 'tcp-sink',
  'host' = '10.10.0.10',
  'port' = '9000'
);

-- q4 with the join and both aggregations windowed (24 h tumbling event-time windows) so that NES, which has neither
-- unwindowed joins nor unbounded aggregations, runs the same query. Run this one (not q4.sql) on both systems when comparing
-- them. The source data spans about one second of event time, so the result equals the final result of the unwindowed q4;
-- it is emitted once at window close instead of being updated on every bid.
INSERT INTO
  nexmark_q4
SELECT
  Q.category,
  AVG(Q.final),
  MAX(Q.latency_ts)
FROM
  (
    SELECT
      MAX(B.price) AS final,
      A.category,
      MAX(
        CASE
          WHEN B.latency_ts >= A.latency_ts THEN B.latency_ts
          ELSE A.latency_ts
        END
      ) AS latency_ts,
      A.window_start,
      A.window_end
    FROM
      (SELECT * FROM TABLE(TUMBLE(TABLE auctions, DESCRIPTOR(`dateTime`), INTERVAL '24' HOUR))) A
      JOIN
      (SELECT * FROM TABLE(TUMBLE(TABLE bids, DESCRIPTOR(`dateTime`), INTERVAL '24' HOUR))) B
      ON A.id = B.auction AND A.window_start = B.window_start AND A.window_end = B.window_end
    WHERE
      B.`dateTime` BETWEEN A.`dateTime` AND A.expires
    GROUP BY
      A.window_start,
      A.window_end,
      A.id,
      A.category
  ) Q
GROUP BY
  Q.window_start,
  Q.window_end,
  Q.category;
