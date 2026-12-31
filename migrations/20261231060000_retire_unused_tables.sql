DO $$
DECLARE
    tbl text;
    tables text[] := ARRAY[
        'blue_factors',
        'pink_factors',
        'unique_skills',
        'votes',
        'inheritance_records',
        'support_card_records',
        'team_stadium_characters',
        'friendlist_reports',
        'daily_visitor_counters',
        'viewer_top_streaks',
        'borrow_interaction_buckets',
        'borrow_interaction_totals'
    ];
BEGIN
    SET LOCAL lock_timeout = '5s';
    FOREACH tbl IN ARRAY tables LOOP
        IF EXISTS (
            SELECT 1
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = current_schema()
              AND c.relname = tbl
              AND c.relkind IN ('r', 'p')
        ) AND NOT EXISTS (
            SELECT 1
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = current_schema()
              AND c.relname = 'unused_' || tbl
        ) THEN
            EXECUTE format('ALTER TABLE %I.%I RENAME TO %I', current_schema(), tbl, 'unused_' || tbl);
        END IF;
    END LOOP;
END
$$;
