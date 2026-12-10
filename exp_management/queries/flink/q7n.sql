CREATE TABLE nexmark_q7 (
  auction  BIGINT,
  bidder  BIGINT,
  price  BIGINT,
  `dateTime`  TIMESTAMP(3),
  extra  VARCHAR,
  latency_ts BIGINT
) WITH (
  'connector' = 'tcp-sink',
  'host' = '10.10.0.10',
  'port' = '9000'
);

-- q7 with the join windowed: every bid is joined with the max price of its own 10 s tumbling window, so that NES, which only
-- has windowed joins, runs the same query. Run this one (not q7.sql) on both systems when comparing them. Unlike q7.sql
-- (B.dateTime BETWEEN window_end - 10 s AND window_end, inclusive at both ends), a bid at exactly window_end belongs to the
-- next window only. Same output column order as q7.sql (price is written into the bidder column and vice versa).
INSERT INTO nexmark_q7
SELECT B.auction, B.price, B.bidder, B.`dateTime`, B.extra, B.latency_ts
FROM
  (SELECT * FROM TABLE(TUMBLE(TABLE bids, DESCRIPTOR(`dateTime`), INTERVAL '10' SECOND))) B
  JOIN (
    SELECT MAX(price) AS maxprice, window_start, window_end
    FROM TABLE(TUMBLE(TABLE bids, DESCRIPTOR(`dateTime`), INTERVAL '10' SECOND))
    GROUP BY window_start, window_end
  ) B1
  ON B.price = B1.maxprice AND B.window_start = B1.window_start AND B.window_end = B1.window_end;
