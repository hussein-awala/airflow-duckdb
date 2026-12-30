SELECT sum(d.amount) AS delta_total, sum(i.amount) AS iceberg_total
FROM delta_scan('{{ params.delta_dir }}') AS d
JOIN iceberg_scan('{{ params.iceberg_metadata }}') AS i USING (id)
