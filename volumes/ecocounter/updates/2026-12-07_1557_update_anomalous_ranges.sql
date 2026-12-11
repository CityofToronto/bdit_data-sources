--- new anomalous ranges prior to 12-2026 open-data publication (see issue 1557)

--- The new ranges
INSERT INTO ecocounter.anomalous_ranges (
    site_id, time_range, notes, investigation_level, problem_level
)
VALUES
(
    300028595,
    tsrange('2026-08-31'::date, NULL, '[)'),
    'Suspiciously spikes in data',
    'suspect',
    'do-not-use'
),
(
    300028462,
    tsrange('2026-11-17'::date, NULL, '[)'),
    'Suspicious zeros-value counts',
    'suspect',
    'do-not-use'
);

--- Remove existing range for flow_id = 353341332
DELETE FROM ecocounter.anomalous_ranges
WHERE uid = 97;

INSERT INTO ecocounter.anomalous_ranges (
    flow_id, site_id, time_range, notes, investigation_level, problem_level
)
VALUES
(
    353341330,
    300028395,
    tsrange('2025-12-28 15:30:00'::timestamp, '2025-12-28 19:45:00'::timestamp, '[]'),
    'implausibly high numbers',
    'confirmed',
    'do-not-use'
);

--- Deletions
---- We do not publish partial days, so I am removing the entire day
DELETE FROM ecocounter.open_data_daily_counts AS od
WHERE
    od.site_id = 300028395
    AND direction = 'Northbound'
    AND od.dt = '2025-12-28'::date;


DELETE FROM ecocounter.open_data_15min_counts AS od
WHERE
    od.site_id = 300028395
    AND direction = 'Northbound'
    AND od.datetime_bin::date = '2025-12-28'::date;

-- NEW DELETIONS (missed in previous PR)

DELETE FROM ecocounter.open_data_daily_counts AS od
WHERE
    od.site_id = 300028462
AND od.dt >= '2026-11-17'::date;

DELETE FROM ecocounter.open_data_15min_counts AS od
WHERE
    od.site_id = 300028462
AND od.datetime_bin::date >= '2026-11-17'::date;

-- NEW DELETIONS (missed in previous PR)

DELETE FROM ecocounter.open_data_daily_counts AS od
WHERE
    od.site_id = 300028595
AND od.dt >= '2026-08-31'::date;

DELETE FROM ecocounter.open_data_15min_counts AS od
WHERE
    od.site_id = 300028595
AND od.datetime_bin::date >= '2026-08-31'::date;
