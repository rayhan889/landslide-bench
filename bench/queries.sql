-- Q1: count of the whole table
SELECT count(*) AS n
FROM ${table};

-- Q2: events in one H3 cell at resolution 7 (busiest SF1 cell, in India)
SELECT event_id, event_ts, landslide_trigger, fatality_count
FROM ${table}
WHERE h3_r7 = 609062408824029183
ORDER BY event_id;

-- Q3a: events and fatalities per month, 2010 to 2012
SELECT event_year, event_month, count(*) AS n, coalesce(sum(fatality_count), 0) AS fatalities
FROM ${table}
WHERE event_year BETWEEN 2010 AND 2012
GROUP BY event_year, event_month
ORDER BY event_year, event_month;

-- Q3b: count of events before 2000
SELECT count(*) AS n
FROM ${table}
WHERE event_year < 2000;

-- Q4: events and fatalities per h3_r5 cell, top 50
SELECT h3_r5, count(*) AS n, coalesce(sum(fatality_count), 0) AS fatalities
FROM ${table}
GROUP BY h3_r5
ORDER BY n DESC, h3_r5
LIMIT 50;

-- Q5: trigger mix in Indonesia
SELECT coalesce(landslide_trigger, 'null') AS trigger_kind, count(*) AS n,
       coalesce(sum(fatality_count), 0) AS fatalities
FROM ${table}
WHERE country_code = 'ID'
GROUP BY landslide_trigger
ORDER BY n DESC, trigger_kind;

-- Q6: trigger and size counts where the description mentions rain
SELECT coalesce(landslide_trigger, 'null') AS trigger_kind,
       coalesce(landslide_size, 'null') AS size_kind, count(*) AS n
FROM ${table}
WHERE event_description LIKE '%rain%'
GROUP BY landslide_trigger, landslide_size
ORDER BY trigger_kind, size_kind;

-- Q7: every column of the first 1,000 events of 2010
SELECT *
FROM ${table}
WHERE event_year = 2010
ORDER BY event_ts, event_id
LIMIT 1000;

-- Q8: events within about 50 km of Rio de Janeiro (bounding box)
SELECT count(*) AS n, coalesce(sum(fatality_count), 0) AS fatalities
FROM ${table}
WHERE latitude BETWEEN -23.35 AND -22.45
  AND longitude BETWEEN -43.59 AND -42.61;
