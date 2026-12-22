EXPLAIN (TYPE IO, FORMAT JSON) SELECT status, count(*) FILTER (WHERE status = 'x'), LISTAGG(status, ',') WITHIN GROUP (ORDER BY status) FROM orders GROUP BY GROUPING SETS ((status), ())
