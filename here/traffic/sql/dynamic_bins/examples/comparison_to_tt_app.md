# Corridors ✅

**One day, one hour:** ✅
```sql
--98.9
https://trans-bdit.intra.prod-toronto.ca/tt-request-backend/aggregate-travel-times/30420278/30419014/5/6/2026-02-15/2026-02-16/true/1234567
--98.9
SELECT round(AVG(tt)::numeric,1)
FROM here_agg.return_dynamic_bins(
    start_date := '2026-02-15'::date,
    end_date := '2026-02-16'::date,
    start_tod := '05:00:00'::time without time zone,
    end_tod := '06:00:00'::time without time zone,
    dow_list := '{1,2,3,4,5,6,7}'::integer [],
    node_start := 30420278,
    node_end := 30419014,
    holidays := True::boolean
)
```

**Many days, one hour:** ✅
```sql
--100.6
https://trans-bdit.intra.prod-toronto.ca/tt-request-backend/aggregate-travel-times/30420278/30419014/5/6/2026-02-01/2026-02-16/true/1234567
--100.6
SELECT round(AVG(tt)::numeric,1), COUNT(*)
FROM here_agg.return_dynamic_bins(
    start_date := '2026-02-01'::date,
    end_date := '2026-02-16'::date,
    start_tod := '05:00:00'::time without time zone,
    end_tod := '06:00:00'::time without time zone,
    dow_list := '{1,2,3,4,5,6,7}'::integer [],
    node_start := 30420278,
    node_end := 30419014,
    holidays := True::boolean
)
```

# Segments ❌

**One day, many hours** ❌
- Max bin length differs. For segments, DB functions use 15 minutes while TT App uses 30 minutes.

```sql
--93.3
https://trans-bdit.intra.prod-toronto.ca/tt-request-backend/aggregate-travel-times/30334262/30334233/0/24/2023-12-13/2023-12-14/true/1234567

--93.2
SELECT AVG(round(tt::numeric, 1))
FROM here_agg.raw_segments
WHERE
    segment_id = 2
    AND bin_start >= '2023-12-13 00:00'
    AND bin_start < '2023-12-14 00:00'
```

**Many days, one hour** ❌
- Max bin length differs. For segments, DB functions use 15 minutes while TT App uses 30 minutes.
- TT App only uses data fully within the hour (5-6), whereas `raw_segments` is created with 24 hour data and then bins are assigned to hours based on majority so some bins aren't fully within the hour.

```sql
--62.8
https://trans-bdit.intra.prod-toronto.ca/tt-request-backend/aggregate-travel-times/30334262/30334233/5/6/2026-02-01/2026-03-01/true/1234567

--63.7
SELECT tt, bin_range
FROM here_agg.raw_segments
WHERE
    segment_id = 2
    AND bin_start >= '2026-02-01'
    AND bin_start < '2026-03-01'
    AND hr = 5
ORDER BY bin_start
```