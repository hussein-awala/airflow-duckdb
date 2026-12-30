-- Use the preceding calendar month for both cron triggers and data interval schedules.
{% set month = (data_interval_end | default(none) or dag_run.run_after).subtract(months=1) %}
CREATE TEMP TABLE expired AS
SELECT *
FROM read_csv('s3://duckdb/public_chauffeurs.csv', all_varchar = true)
WHERE Expires = '{{ month.strftime("%m/%Y") }}';

-- One deterministic object per month makes retries safe, even for an empty result.
COPY expired TO 's3://duckdb/expired_licenses/year={{ month.strftime("%Y") }}/month={{ month.strftime("%m") }}/data.parquet'
(FORMAT PARQUET);

SELECT count(*) AS expired_licenses_count FROM expired;
