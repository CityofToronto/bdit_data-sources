--- new anomalous ranges prior to 12-2026 open-data publication (see issue 1557)

--- The new ranges
INSERT INTO dboucau.anomalous_ranges (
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

--- Remove existing range for a site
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
---- As both direcitons are being removed, we are ok to remove at the site level
DELETE FROM ecocounter.open_data_daily_counts AS od
USING (
    SELECT * FROM ecocounter.anomalous_ranges
    WHERE
        flow_id = 353341330
        AND problem_level = 'do-not-use'
) AS ar
WHERE
    od.site_id = ar.site_id
    AND od.dt::date <@ daterange(
        lower(ar.time_range)::date,
        upper(ar.time_range)::date,
        '[]'
    );

DELETE FROM ecocounter.open_data_15min_counts AS od
USING (
    SELECT * FROM ecocounter.anomalous_ranges
    WHERE
        flow_id = 353341330
        AND problem_level = 'do-not-use'
) AS ar
WHERE
    od.site_id = ar.site_id
    AND od.datetime_bin::date <@ daterange(
        lower(ar.time_range)::date,
        upper(ar.time_range)::date,
        '[]'
    );

