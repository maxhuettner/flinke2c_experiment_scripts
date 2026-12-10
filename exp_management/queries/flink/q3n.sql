CREATE TABLE nexmark_q3 (
  name  VARCHAR,
  city  VARCHAR,
  state  VARCHAR,
  id  BIGINT,
  latency_ts BIGINT
) WITH (
  'connector' = 'tcp-sink',
  'host' = '10.10.0.10',
  'port' = '9000'
);

-- q3 with the join windowed (24 h tumbling event-time windows on both sides) so that NES, which only has windowed joins, runs
-- the same query. Run this one (not q3.sql) on both systems when comparing them. The source data spans about one second of
-- event time, so the result set equals that of the unwindowed q3; only the emission timing differs (at window close).
INSERT INTO nexmark_q3
SELECT
    P.name,
    P.city,
    P.state,
    A.id,
    CASE
        WHEN A.latency_ts >= P.latency_ts THEN A.latency_ts
        ELSE P.latency_ts
    END AS latency_ts
FROM
    (SELECT * FROM TABLE(TUMBLE(TABLE auctions, DESCRIPTOR(`dateTime`), INTERVAL '24' HOUR))
     WHERE category = 10) AS A
    INNER JOIN
    (SELECT * FROM TABLE(TUMBLE(TABLE persons, DESCRIPTOR(`dateTime`), INTERVAL '24' HOUR))
     WHERE state = 'OR' OR state = 'ID' OR state = 'CA') AS P
    ON A.seller = P.id AND A.window_start = P.window_start AND A.window_end = P.window_end;
