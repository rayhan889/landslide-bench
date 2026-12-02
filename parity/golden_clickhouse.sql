SELECT
    count() AS total_rows,
    coalesce(sum(fatality_count), 0) AS sum_fatalities,
    coalesce(sum(injury_count), 0) AS sum_injuries,
    uniqExact(h3_r5) AS distinct_h3_r5,
    formatDateTime(min(event_ts), '%Y-%m-%d %H:%i:%S') AS min_event_ts,
    formatDateTime(max(event_ts), '%Y-%m-%d %H:%i:%S') AS max_event_ts
FROM ${table};

SELECT event_year AS k, count() AS n FROM ${table} GROUP BY event_year;

SELECT ifNull(country_code, 'null') AS k, count() AS n
FROM ${table}
GROUP BY k
ORDER BY n DESC, k ASC
LIMIT 10;
