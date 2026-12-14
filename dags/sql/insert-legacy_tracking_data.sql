-- insert Nov and Dec 2026 counts into legacy_tracking table
INSERT INTO collisions_pipeline.legacy_tracking (
	snapshot_date,
	snapshot_ts,
	run_type,
	record_src,
	record_count
)
VALUES
	('2026-11-06', '2026-11-06 10:42:57.62129-05', 'scheduled', 'crc', 549238),
	('2026-11-06', '2026-11-06 10:42:57.62129-05', 'scheduled', 'tps', 122366),
	('2026-11-06', '2026-11-06 10:42:57.62129-05', 'scheduled', 'unk', 102),
	('2026-12-11', '2026-12-11 07:30:05.233004-05', 'scheduled', 'crc', 552504),
	('2026-12-11', '2026-12-11 07:30:05.233004-05', 'scheduled', 'tps', 122856),
	('2026-12-11', '2026-12-11 07:30:05.233004-05', 'scheduled', 'unk', 102)
;