-- __BRONZE__ заменяется именем схемы стандартного или экспериментального слоя.
CREATE TABLE IF NOT EXISTS lakehouse.__BRONZE__.customer
WITH (format = 'PARQUET') AS
SELECT custkey, mktsegment
FROM tpch.sf1.customer;

CREATE TABLE IF NOT EXISTS lakehouse.__BRONZE__.orders
WITH (format = 'PARQUET') AS
SELECT orderkey, custkey, orderdate, shippriority
FROM tpch.sf1.orders;

CREATE TABLE IF NOT EXISTS lakehouse.__BRONZE__.lineitem
WITH (format = 'PARQUET') AS
SELECT orderkey, linenumber, shipdate,
       CAST(extendedprice AS DECIMAL(15, 2)) AS extendedprice,
       CAST(discount AS DECIMAL(4, 2)) AS discount
FROM tpch.sf1.lineitem;
