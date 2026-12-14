CREATE TABLE collisions_pipeline.legacy_tracking (
	snapshot_date	date			NOT NULL
		DEFAULT CURRENT_DATE,
	snapshot_ts		timestamptz		NOT NULL
		DEFAULT CURRENT_TIMESTAMP,
	run_type		text			NOT NULL
		CHECK (run_type IN ('scheduled', 'manual')),
	record_src		text			NOT NULL
		CHECK (record_src IN ('crc', 'tps', 'unk')),
	record_count	bigint			NOT NULL,
	
	PRIMARY KEY (
		snapshot_date,
		run_type,
		record_src
	)
);

TABLESPACE pg_default;

ALTER TABLE IF EXISTS collisions_pipeline.legacy_tracking OWNER to qchen;

REVOKE ALL ON TABLE collisions_pipeline.legacy_tracking FROM bdit_humans;

GRANT SELECT ON TABLE collisions_pipeline.legacy_tracking TO bdit_humans;

GRANT ALL ON TABLE collisions_pipeline.legacy_tracking TO collisions_bot;

GRANT ALL ON TABLE collisions_pipeline.legacy_tracking TO qchen;

COMMENT ON TABLE collisions_pipeline.legacy_tracking IS 'Updated monthly by collisions_monitor_legacy_pipeline DAG.
Tracks change in number of records in collision.events compared to last month by source.
Counts are based on dates on or after 2014-01-01.';