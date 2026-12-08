WITH original_q3 AS (
    SELECT l.orderkey,
           CAST(round(sum(l.extendedprice * (1 - l.discount)), 2) AS DECIMAL(36, 2)) AS revenue,
           o.orderdate, o.shippriority
    FROM tpch.sf1.customer AS c
    JOIN tpch.sf1.orders AS o ON c.custkey = o.custkey
    JOIN tpch.sf1.lineitem AS l ON l.orderkey = o.orderkey
    WHERE c.mktsegment = 'BUILDING'
      AND o.orderdate < DATE '1995-03-15'
      AND l.shipdate > DATE '1995-03-15'
    GROUP BY l.orderkey, o.orderdate, o.shippriority
    ORDER BY revenue DESC, l.orderkey
    LIMIT 10
), actual AS (
    SELECT orderkey, CAST(revenue AS DECIMAL(36, 2)) AS revenue, orderdate, shippriority
    FROM lakehouse.gold.shipping_priority
), differences AS (
    (SELECT * FROM original_q3 EXCEPT ALL SELECT * FROM actual)
    UNION ALL
    (SELECT * FROM actual EXCEPT ALL SELECT * FROM original_q3)
)
SELECT IF((SELECT count(*) FROM actual) = 10 AND count(*) = 0, 'Q3 совпадает',
          fail('Gold отличается от эталонного запроса TPC-H Q3')) AS verification
FROM differences;

SELECT orderkey, CAST(revenue AS DECIMAL(36, 2)) AS revenue, orderdate, shippriority
FROM lakehouse.gold.shipping_priority
ORDER BY revenue DESC, orderkey;
