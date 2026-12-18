--DROP VIEW here.street_valid_range_combined;
CREATE OR REPLACE VIEW here.street_valid_range_combined AS

SELECT
    street_version,
    valid_range * hm_valid_range AS valid_range
FROM here.street_valid_range_path_hm,
daterange('2023-12-13', null, '[)') AS hm_valid_range

UNION

SELECT
    street_version,
    valid_range * path_valid_range AS valid_range
FROM here.street_valid_range_path,
daterange(null, '2023-12-13', '[)') AS path_valid_range
WHERE valid_range && path_valid_range
ORDER BY valid_range;

ALTER VIEW here.street_valid_range_combined OWNER TO here_admins;

GRANT SELECT ON TABLE here.street_valid_range_combined TO bdit_humans;
GRANT SELECT ON TABLE here.street_valid_range_combined TO tt_request_bot;

COMMENT ON VIEW here.street_valid_range_combined IS 'A combined streets valid range for ta_path and ta_path_hm. For use with here.ta_path_combined.';
