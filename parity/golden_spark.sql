SELECT
    count(*) AS total_rows,
    coalesce(sum(fatality_count), 0) AS sum_fatalities,
    coalesce(sum(injury_count), 0) AS sum_injuries,
    count(DISTINCT h3_r5) AS distinct_h3_r5,
    date_format(min(event_ts), 'yyyy-MM-dd HH:mm:ss') AS min_event_ts,
    date_format(max(event_ts), 'yyyy-MM-dd HH:mm:ss') AS max_event_ts
FROM ${table};

SELECT event_year AS k, count(*) AS n FROM ${table} GROUP BY event_year;

SELECT coalesce(country_code, 'null') AS k, count(*) AS n
FROM ${table}
GROUP BY coalesce(country_code, 'null')
ORDER BY n DESC, k ASC
LIMIT 10;
