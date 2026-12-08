SELECT l.orderkey, l.linenumber, o.orderdate, o.shippriority, l.shipdate,
       l.extendedprice * (DECIMAL '1.00' - l.discount) AS net_amount
FROM lakehouse.__BRONZE__.customer AS c
JOIN lakehouse.__BRONZE__.orders AS o ON c.custkey = o.custkey
JOIN lakehouse.__BRONZE__.lineitem AS l ON o.orderkey = l.orderkey
WHERE c.mktsegment = 'BUILDING'
  AND o.orderdate < DATE '1995-03-15'
  AND l.shipdate > DATE '1995-03-15';
