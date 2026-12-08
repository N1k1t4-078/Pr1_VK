SELECT orderkey, sum(net_amount) AS revenue, orderdate, shippriority
FROM __LINES__
GROUP BY orderkey, orderdate, shippriority
ORDER BY revenue DESC, orderkey
LIMIT 10;
