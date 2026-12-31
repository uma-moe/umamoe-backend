CREATE TABLE IF NOT EXISTS circle_member_fan_snapshots_v2 (
    id BIGSERIAL,
    circle_id BIGINT NOT NULL,
    viewer_ids BIGINT[] NOT NULL,
    fans BIGINT[] NOT NULL,
    last_login_times TIMESTAMPTZ(0)[] NOT NULL,
    snapshot_time TIMESTAMPTZ(0) NOT NULL DEFAULT NOW(),
    PRIMARY KEY (snapshot_time, id),
    UNIQUE (circle_id, snapshot_time, id)
) PARTITION BY RANGE (snapshot_time);

DO $$
DECLARE
    base_day DATE := (NOW() AT TIME ZONE 'UTC')::date;
    day_offset INTEGER;
    part_day DATE;
    next_day DATE;
    part_name TEXT;
BEGIN
    FOR day_offset IN -1..7 LOOP
        part_day := base_day + day_offset;
        next_day := part_day + 1;
        part_name := format('circle_member_fan_snapshots_v2_%s', to_char(part_day, 'YYYY_MM_DD'));
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS %I PARTITION OF circle_member_fan_snapshots_v2 FOR VALUES FROM (%L) TO (%L)',
            part_name,
            to_char(part_day, 'YYYY-MM-DD') || ' 00:00:00+00',
            to_char(next_day, 'YYYY-MM-DD') || ' 00:00:00+00'
        );
    END LOOP;
END
$$;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'honsemoe') THEN
        GRANT SELECT ON circle_member_fan_snapshots_v2 TO honsemoe;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'umamoe_analytics') THEN
        GRANT SELECT ON circle_member_fan_snapshots_v2 TO umamoe_analytics;
    END IF;
END
$$;
