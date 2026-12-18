DROP VIEW if EXISTS here.ta_path_combined;

CREATE OR REPLACE VIEW here.ta_path_combined AS
SELECT
    link_dir,
    tx::date AS dt,
    tx,
    harmonic_mean AS mean,
    stddev,
    min_spd,
    max_spd,
    pct_50,
    pct_85,
    sample_size
FROM
    here.ta_path_hm
WHERE
    tx >= '2023-12-13'
UNION ALL
SELECT
    link_dir,
    dt,
    tx,
    mean,
    stddev,
    min_spd,
    max_spd,
    pct_50,
    pct_85,
    sample_size
FROM
    here.ta_path
WHERE
    dt < '2023-12-13';
    
ALTER TABLE here.ta_path_combined OWNER TO here_admins;

GRANT SELECT ON TABLE here.ta_path_combined TO bdit_humans;
GRANT SELECT ON TABLE here.ta_path_combined TO tt_request_bot;

COMMENT ON VIEW here.ta_path_combined
IS 'A view which unions ta_path (pre 2023-12-13) and ta_path_hm (on or after 2023-12-13).
The column `mean` therefore refers to the arithmetic mean pre 2023-12-13 and the harmonic mean on or after 2023-12-13.';
