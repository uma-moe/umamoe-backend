--
-- PostgreSQL database dump
--


-- Dumped from database version 17.12 (Debian 17.12-1.pgdg12+1)
-- Dumped by pg_dump version 17.12 (Debian 17.12-1.pgdg12+1)

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: btree_gin; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS btree_gin WITH SCHEMA public;


--
-- Name: EXTENSION btree_gin; Type: COMMENT; Schema: -; Owner: -
--

COMMENT ON EXTENSION btree_gin IS 'support for indexing common datatypes in GIN';


--
-- Name: intarray; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS intarray WITH SCHEMA public;


--
-- Name: EXTENSION intarray; Type: COMMENT; Schema: -; Owner: -
--

COMMENT ON EXTENSION intarray IS 'functions, operators, and index support for 1-D arrays of integers';


--
-- Name: pg_trgm; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public;


--
-- Name: EXTENSION pg_trgm; Type: COMMENT; Schema: -; Owner: -
--

COMMENT ON EXTENSION pg_trgm IS 'text similarity measurement and index searching based on trigrams';


--
-- Name: pgcrypto; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA public;


--
-- Name: EXTENSION pgcrypto; Type: COMMENT; Schema: -; Owner: -
--

COMMENT ON EXTENSION pgcrypto IS 'cryptographic functions';


--
-- Name: uuid-ossp; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS "uuid-ossp" WITH SCHEMA public;


--
-- Name: EXTENSION "uuid-ossp"; Type: COMMENT; Schema: -; Owner: -
--

COMMENT ON EXTENSION "uuid-ossp" IS 'generate universally unique identifiers (UUIDs)';


--
-- Name: archive_circle_rankings_month(integer, integer); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.archive_circle_rankings_month(p_year integer, p_month integer) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    target_month date := make_date(p_year, p_month, 1);
    previous_jst_month date := (
        date_trunc('month', (CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Tokyo')::date)
        - interval '1 month'
    )::date;
BEGIN
    DELETE FROM circle_ranks_monthly_archive
    WHERE year = p_year AND month = p_month;

    INSERT INTO circle_ranks_monthly_archive
        (circle_id, year, month, rank, total_points, member_count, circle_name)
    WITH circle_totals AS (
        SELECT
            r.circle_id,
            SUM(r.monthly_gain)::bigint AS total_points,
            COUNT(*)::int AS member_count,
            MAX(r.circle_name) AS circle_name
        FROM user_fan_rankings_monthly r
        WHERE r.year = p_year
          AND r.month = p_month
          AND r.circle_id IS NOT NULL
        GROUP BY r.circle_id
    ),
    ranked AS (
        SELECT
            t.*,
            RANK() OVER (
                ORDER BY t.total_points DESC
            )::int AS rank
        FROM circle_totals t
    )
    SELECT
        r.circle_id,
        p_year,
        p_month,
        r.rank,
        r.total_points,
        r.member_count,
        COALESCE(r.circle_name, c.name)
    FROM ranked r
    LEFT JOIN circles c ON c.circle_id = r.circle_id;

    -- Immediately after rollover, the game's last-month values are more
    -- authoritative than a reconstruction from incomplete member snapshots.
    IF target_month = previous_jst_month THEN
        INSERT INTO circle_ranks_monthly_archive
            (circle_id, year, month, rank, total_points, member_count, circle_name)
        SELECT
            c.circle_id,
            p_year,
            p_month,
            NULLIF(c.last_month_rank, 0),
            NULLIF(c.last_month_point, 0),
            c.member_count,
            c.name
        FROM circles c
        WHERE NOT COALESCE(c.archived, false)
          AND (c.last_month_rank > 0 OR c.last_month_point > 0)
        ON CONFLICT (circle_id, year, month) DO UPDATE SET
            rank = COALESCE(EXCLUDED.rank, circle_ranks_monthly_archive.rank),
            total_points = COALESCE(
                EXCLUDED.total_points,
                circle_ranks_monthly_archive.total_points
            ),
            member_count = COALESCE(
                EXCLUDED.member_count,
                circle_ranks_monthly_archive.member_count
            ),
            circle_name = COALESCE(
                EXCLUDED.circle_name,
                circle_ranks_monthly_archive.circle_name
            );
    END IF;
END;
$$;


--
-- Name: archive_fan_rankings_month(integer, integer); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.archive_fan_rankings_month(p_year integer, p_month integer) RETURNS void
    LANGUAGE sql
    AS $$
INSERT INTO user_fan_rankings_monthly_archive
    (viewer_id, trainer_name, year, month, total_fans, monthly_gain,
     active_days, avg_daily, avg_3d, avg_7d, avg_monthly, rank,
     circle_id, circle_name, next_month_start)
WITH daily_expanded AS (
    SELECT
        cm.viewer_id, cm.year, cm.month, cm.circle_id,
        d.ord::int as day_of_month,
        d.val as cumulative_fans
    FROM circle_member_fans_monthly cm,
    LATERAL unnest(cm.daily_fans) WITH ORDINALITY AS d(val, ord)
    WHERE d.val > 0
      AND d.ord <= extract(day from (make_date(cm.year, cm.month, 1)
                   + interval '1 month' - interval '1 day'))
      AND cm.year = p_year AND cm.month = p_month
),
viewer_daily AS (
    SELECT viewer_id, year, month, day_of_month,
           MAX(cumulative_fans) as cumulative_fans
    FROM daily_expanded
    GROUP BY viewer_id, year, month, day_of_month
),
viewer_daily_with_delta AS (
    SELECT *,
           (cumulative_fans - COALESCE(
               LAG(cumulative_fans) OVER (
                   PARTITION BY viewer_id, year, month
                   ORDER BY day_of_month
               ), 0
           )) as daily_delta
    FROM viewer_daily
),
viewer_monthly_raw AS (
    SELECT viewer_id, year, month,
        MAX(cumulative_fans)::bigint as max_fans,
        MIN(cumulative_fans)::bigint as min_fans,
        COUNT(*) FILTER (WHERE daily_delta > 0)::int as active_days,
        MAX(day_of_month) as last_day
    FROM viewer_daily_with_delta
    GROUP BY viewer_id, year, month
    HAVING COUNT(*) >= 3
),
next_month_lookup AS (
    SELECT
        vmr.viewer_id, vmr.year, vmr.month,
        (SELECT MAX(cm2.daily_fans[1])
         FROM circle_member_fans_monthly cm2
         WHERE cm2.viewer_id = vmr.viewer_id
           AND cm2.year  = CASE WHEN vmr.month = 12 THEN vmr.year + 1 ELSE vmr.year END
           AND cm2.month = CASE WHEN vmr.month = 12 THEN 1 ELSE vmr.month + 1 END
           AND cm2.daily_fans[1] > 0
        )::bigint as next_month_start
    FROM viewer_monthly_raw vmr
),
viewer_monthly_stats AS (
    SELECT
        vmr.viewer_id, vmr.year, vmr.month,
        COALESCE(nml.next_month_start, vmr.max_fans)::bigint as total_fans,
        (COALESCE(nml.next_month_start, vmr.max_fans) - vmr.min_fans)::bigint as monthly_gain,
        vmr.active_days,
        vmr.last_day,
        nml.next_month_start
    FROM viewer_monthly_raw vmr
    LEFT JOIN next_month_lookup nml
        ON vmr.viewer_id = nml.viewer_id
        AND vmr.year = nml.year AND vmr.month = nml.month
),
end_of_month_circle AS (
    SELECT DISTINCT ON (viewer_id, year, month)
        viewer_id, year, month, circle_id
    FROM daily_expanded
    ORDER BY viewer_id, year, month, day_of_month DESC, cumulative_fans DESC
),
lookback AS (
    SELECT vd.viewer_id, vd.year, vd.month,
        MAX(CASE WHEN vd.day_of_month <= vms.last_day - 3
            THEN vd.cumulative_fans END) as fans_3d_ago,
        MAX(CASE WHEN vd.day_of_month <= vms.last_day - 7
            THEN vd.cumulative_fans END) as fans_7d_ago
    FROM viewer_daily vd
    JOIN viewer_monthly_stats vms
        ON vd.viewer_id = vms.viewer_id
        AND vd.year = vms.year AND vd.month = vms.month
    GROUP BY vd.viewer_id, vd.year, vd.month
)
SELECT
    vms.viewer_id, t.name, vms.year, vms.month,
    vms.total_fans, vms.monthly_gain, vms.active_days,
    (vms.monthly_gain::float8 / NULLIF(vms.active_days, 0)),
    CASE WHEN lb.fans_3d_ago IS NOT NULL
        THEN ((vms.total_fans - lb.fans_3d_ago)::float8 / 3.0)
        ELSE NULL END,
    CASE WHEN lb.fans_7d_ago IS NOT NULL
        THEN ((vms.total_fans - lb.fans_7d_ago)::float8 / 7.0)
        ELSE NULL END,
    (vms.monthly_gain::float8 / extract(day from (
        make_date(vms.year, vms.month, 1) + interval '1 month' - interval '1 day'))),
    RANK() OVER (PARTITION BY vms.year, vms.month
                 ORDER BY vms.monthly_gain DESC)::int,
    eoc.circle_id,
    c.name,
    vms.next_month_start
FROM viewer_monthly_stats vms
LEFT JOIN lookback lb
    ON vms.viewer_id = lb.viewer_id
    AND vms.year = lb.year AND vms.month = lb.month
LEFT JOIN end_of_month_circle eoc
    ON vms.viewer_id = eoc.viewer_id
    AND vms.year = eoc.year AND vms.month = eoc.month
LEFT JOIN circles c ON eoc.circle_id = c.circle_id
LEFT JOIN trainer t ON vms.viewer_id::text = t.account_id
ON CONFLICT (year, month, viewer_id) DO NOTHING;
$$;


--
-- Name: calculate_sparks_score(integer[], integer[]); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.calculate_sparks_score(sparks integer[], factor_ids integer[]) RETURNS integer
    LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
    AS $$
DECLARE
    score int := 0;
    spark int;
    factor int;
    seen_factors int[] := '{}';
BEGIN
    IF sparks IS NULL OR factor_ids IS NULL OR array_length(factor_ids, 1) IS NULL THEN
        RETURN 0;
    END IF;

    FOREACH spark IN ARRAY sparks LOOP
        factor := spark / 10;
        
        -- Check if factor is in factor_ids
        IF factor = ANY(factor_ids) THEN
            score := score + (spark % 10);
            
            -- Check if we already counted this factor
            IF NOT (factor = ANY(seen_factors)) THEN
                seen_factors := array_append(seen_factors, factor);
                score := score + 100; -- Add 100 for the distinct factor
            END IF;
        END IF;
    END LOOP;
    
    RETURN score;
END;
$$;


--
-- Name: calculate_star_sums(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.calculate_star_sums() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    NEW.blue_stars_sum := COALESCE((SELECT SUM(x % 10) FROM unnest(NEW.blue_sparks) AS x), 0);
    NEW.pink_stars_sum := COALESCE((SELECT SUM(x % 10) FROM unnest(NEW.pink_sparks) AS x), 0);
    NEW.green_stars_sum := COALESCE((SELECT SUM(x % 10) FROM unnest(NEW.green_sparks) AS x), 0);
    NEW.white_stars_sum := COALESCE((SELECT SUM(x % 10) FROM unnest(NEW.white_sparks) AS x), 0);
    RETURN NEW;
END;
$$;


--
-- Name: count_array_overlap(integer[], integer[]); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.count_array_overlap(arr integer[], search_values integer[]) RETURNS integer
    LANGUAGE sql IMMUTABLE PARALLEL SAFE
    AS $$
    SELECT COUNT(*)::int
    FROM unnest(arr) AS elem
    WHERE elem = ANY(search_values);
$$;


--
-- Name: fix_daily_fans_array_bounds(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.fix_daily_fans_array_bounds() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF array_lower(NEW.daily_fans, 1) IS DISTINCT FROM 1 AND NEW.daily_fans != '{}'::bigint[] THEN
        NEW.daily_fans := (
            SELECT array_agg(v ORDER BY ordinality)
            FROM unnest(NEW.daily_fans) WITH ORDINALITY AS t(v, ordinality)
        );
    END IF;
    RETURN NEW;
END;
$$;


--
-- Name: increment_daily_inheritance_uploads(date); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.increment_daily_inheritance_uploads(target_date date) RETURNS integer
    LANGUAGE plpgsql
    AS $$
DECLARE
    current_count INTEGER;
BEGIN
    INSERT INTO daily_stats (date, total_visitors, unique_visitors, inheritance_uploads, support_card_uploads)
    VALUES (target_date, 0, 0, 1, 0)
    ON CONFLICT (date) 
    DO UPDATE SET 
        inheritance_uploads = daily_stats.inheritance_uploads + 1,
        updated_at = NOW()
    RETURNING inheritance_uploads INTO current_count;
    
    RETURN current_count;
END;
$$;


--
-- Name: FUNCTION increment_daily_inheritance_uploads(target_date date); Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON FUNCTION public.increment_daily_inheritance_uploads(target_date date) IS 'Atomically increments daily inheritance upload count';


--
-- Name: increment_daily_support_card_uploads(date); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.increment_daily_support_card_uploads(target_date date) RETURNS integer
    LANGUAGE plpgsql
    AS $$
DECLARE
    current_count INTEGER;
BEGIN
    INSERT INTO daily_stats (date, total_visitors, unique_visitors, inheritance_uploads, support_card_uploads)
    VALUES (target_date, 0, 0, 0, 1)
    ON CONFLICT (date) 
    DO UPDATE SET 
        support_card_uploads = daily_stats.support_card_uploads + 1,
        updated_at = NOW()
    RETURNING support_card_uploads INTO current_count;
    
    RETURN current_count;
END;
$$;


--
-- Name: FUNCTION increment_daily_support_card_uploads(target_date date); Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON FUNCTION public.increment_daily_support_card_uploads(target_date date) IS 'Atomically increments daily support card upload count';


--
-- Name: increment_daily_visitor_count(date); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.increment_daily_visitor_count(target_date date) RETURNS integer
    LANGUAGE plpgsql
    AS $$
DECLARE
    new_count INTEGER;
BEGIN
    -- Insert or update the daily_stats for the target date
    INSERT INTO daily_stats (date, total_visitors, unique_visitors, visitor_count, created_at, updated_at)
    VALUES (target_date, 1, 1, 1, NOW(), NOW())
    ON CONFLICT (date) 
    DO UPDATE SET 
        total_visitors = daily_stats.total_visitors + 1,
        unique_visitors = daily_stats.unique_visitors + 1,
        updated_at = NOW()
    RETURNING total_visitors INTO new_count;
    
    RETURN new_count;
END;
$$;


--
-- Name: FUNCTION increment_daily_visitor_count(target_date date); Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON FUNCTION public.increment_daily_visitor_count(target_date date) IS 'Atomically increments daily visitor count, handles concurrent access safely';


--
-- Name: inheritance_content_hash(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.inheritance_content_hash() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    NEW.content_hash := md5(
        'inheritance-content-v2|' ||
        coalesce(NEW.main_parent_id::text, '')       || '|' ||
        coalesce(NEW.parent_left_id::text, '')       || '|' ||
        coalesce(NEW.parent_right_id::text, '')      || '|' ||
        coalesce(NEW.parent_rank::text, '')          || '|' ||
        coalesce(NEW.parent_rarity::text, '')        || '|' ||
        coalesce(NEW.blue_sparks::text, '')          || '|' ||
        coalesce(NEW.pink_sparks::text, '')          || '|' ||
        coalesce(NEW.green_sparks::text, '')         || '|' ||
        coalesce(NEW.white_sparks::text, '')         || '|' ||
        coalesce(NEW.win_count::text, '')            || '|' ||
        coalesce(NEW.white_count::text, '')          || '|' ||
        coalesce(NEW.main_blue_factors::text, '')    || '|' ||
        coalesce(NEW.main_pink_factors::text, '')    || '|' ||
        coalesce(NEW.main_green_factors::text, '')   || '|' ||
        coalesce(NEW.main_white_factors::text, '')   || '|' ||
        coalesce(NEW.main_white_count::text, '')     || '|' ||
        coalesce(NEW.left_blue_factors::text, '')    || '|' ||
        coalesce(NEW.left_pink_factors::text, '')    || '|' ||
        coalesce(NEW.left_green_factors::text, '')   || '|' ||
        coalesce(NEW.left_white_factors::text, '')   || '|' ||
        coalesce(NEW.left_white_count::text, '')     || '|' ||
        coalesce(NEW.right_blue_factors::text, '')   || '|' ||
        coalesce(NEW.right_pink_factors::text, '')   || '|' ||
        coalesce(NEW.right_green_factors::text, '')  || '|' ||
        coalesce(NEW.right_white_factors::text, '')  || '|' ||
        coalesce(NEW.right_white_count::text, '')    || '|' ||
        coalesce(NEW.main_win_saddles::text, '')     || '|' ||
        coalesce(NEW.left_win_saddles::text, '')     || '|' ||
        coalesce(NEW.right_win_saddles::text, '')    || '|' ||
        coalesce(NEW.race_results::text, '')
    );
    RETURN NEW;
END;
$$;


--
-- Name: notify_task_completion(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.notify_task_completion() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.status IN ('processing', 'completed', 'failed')
       AND (OLD.status IS DISTINCT FROM NEW.status) THEN
        PERFORM pg_notify(
            'task_completion',
            NEW.id::text || ':' || NEW.status
        );
    END IF;
    RETURN NEW;
END;
$$;


--
-- Name: partner_inheritance_content_hash(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.partner_inheritance_content_hash() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    NEW.content_hash := md5(
        'partner-inheritance-content-v1|' ||
        coalesce(NEW.main_parent_id::text, '')       || '|' ||
        coalesce(NEW.scenario_id::text, '')          || '|' ||
        coalesce(NEW.parent_left_id::text, '')       || '|' ||
        coalesce(NEW.parent_right_id::text, '')      || '|' ||
        coalesce(NEW.parent_rank::text, '')          || '|' ||
        coalesce(NEW.parent_rarity::text, '')        || '|' ||
        coalesce(NEW.blue_sparks::text, '')          || '|' ||
        coalesce(NEW.pink_sparks::text, '')          || '|' ||
        coalesce(NEW.green_sparks::text, '')         || '|' ||
        coalesce(NEW.white_sparks::text, '')         || '|' ||
        coalesce(NEW.win_count::text, '')            || '|' ||
        coalesce(NEW.white_count::text, '')          || '|' ||
        coalesce(NEW.main_blue_factors::text, '')    || '|' ||
        coalesce(NEW.main_pink_factors::text, '')    || '|' ||
        coalesce(NEW.main_green_factors::text, '')   || '|' ||
        coalesce(NEW.main_white_factors::text, '')   || '|' ||
        coalesce(NEW.main_white_count::text, '')     || '|' ||
        coalesce(NEW.left_blue_factors::text, '')    || '|' ||
        coalesce(NEW.left_pink_factors::text, '')    || '|' ||
        coalesce(NEW.left_green_factors::text, '')   || '|' ||
        coalesce(NEW.left_white_factors::text, '')   || '|' ||
        coalesce(NEW.left_white_count::text, '')     || '|' ||
        coalesce(NEW.right_blue_factors::text, '')   || '|' ||
        coalesce(NEW.right_pink_factors::text, '')   || '|' ||
        coalesce(NEW.right_green_factors::text, '')  || '|' ||
        coalesce(NEW.right_white_factors::text, '')  || '|' ||
        coalesce(NEW.right_white_count::text, '')    || '|' ||
        coalesce(NEW.main_win_saddles::text, '')     || '|' ||
        coalesce(NEW.left_win_saddles::text, '')     || '|' ||
        coalesce(NEW.right_win_saddles::text, '')    || '|' ||
        coalesce(NEW.race_results::text, '')
    );
    RETURN NEW;
END;
$$;


--
-- Name: refresh_circle_live_ranks(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.refresh_circle_live_ranks() RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    REFRESH MATERIALIZED VIEW CONCURRENTLY circle_live_ranks;
END;
$$;


--
-- Name: refresh_stats_counts(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.refresh_stats_counts() RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
  REFRESH MATERIALIZED VIEW CONCURRENTLY stats_counts;
END;
$$;


--
-- Name: update_friendlist_reports_count(); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.update_friendlist_reports_count() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    -- This would update a count field if we had one
    -- For now, we'll just count reports in queries
    RETURN NEW;
END;
$$;


SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: api_key_client_usage; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.api_key_client_usage (
    api_key_id uuid NOT NULL,
    date date DEFAULT CURRENT_DATE NOT NULL,
    client_ip text NOT NULL,
    user_agent character varying(160) DEFAULT ''::character varying NOT NULL,
    country character varying(8) DEFAULT ''::character varying NOT NULL,
    asn integer,
    requests bigint DEFAULT 0 NOT NULL,
    shadow_requests bigint DEFAULT 0 NOT NULL,
    archive_requests bigint DEFAULT 0 NOT NULL,
    status_4xx bigint DEFAULT 0 NOT NULL,
    status_5xx bigint DEFAULT 0 NOT NULL,
    first_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    last_seen_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: api_key_shadow_events; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.api_key_shadow_events (
    id bigint NOT NULL,
    api_key_id uuid,
    client_ip text NOT NULL,
    user_agent character varying(160) DEFAULT ''::character varying NOT NULL,
    reason text NOT NULL,
    metrics_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: api_key_shadow_events_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.api_key_shadow_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: api_key_shadow_events_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.api_key_shadow_events_id_seq OWNED BY public.api_key_shadow_events.id;


--
-- Name: api_key_usage; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.api_key_usage (
    api_key_id uuid NOT NULL,
    endpoint character varying(255) NOT NULL,
    date date DEFAULT CURRENT_DATE NOT NULL,
    requests bigint DEFAULT 1 NOT NULL,
    shadow_requests bigint DEFAULT 0 NOT NULL,
    archive_requests bigint DEFAULT 0 NOT NULL,
    status_4xx bigint DEFAULT 0 NOT NULL,
    status_5xx bigint DEFAULT 0 NOT NULL,
    distinct_targets integer DEFAULT 0 NOT NULL,
    first_seen_at timestamp with time zone,
    last_seen_at timestamp with time zone
);


--
-- Name: api_keys; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.api_keys (
    id uuid DEFAULT public.gen_random_uuid() NOT NULL,
    user_id uuid NOT NULL,
    name character varying(255) NOT NULL,
    key_hash character varying(64) NOT NULL,
    key_prefix character varying(16) NOT NULL,
    last_used timestamp without time zone,
    created_at timestamp without time zone DEFAULT now() NOT NULL,
    revoked boolean DEFAULT false NOT NULL,
    total_requests bigint DEFAULT 0 NOT NULL,
    shadow_mode boolean DEFAULT false NOT NULL,
    shadow_reason text,
    shadowed_at timestamp with time zone,
    active_days integer DEFAULT 0 NOT NULL,
    last_active_date date,
    baseline_daily_requests bigint DEFAULT 0 NOT NULL,
    created_ip text,
    last_ip text,
    last_user_agent text,
    last_country character varying(8)
);


--
-- Name: automation_attestations; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.automation_attestations (
    account_hash character(64) NOT NULL,
    policy_version character varying(32) NOT NULL,
    accepted_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: blue_factors; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.blue_factors (
    record_id uuid NOT NULL,
    factor_type character varying(20) NOT NULL,
    level integer NOT NULL,
    CONSTRAINT blue_factors_factor_type_check CHECK (((factor_type)::text = ANY (ARRAY[('Speed'::character varying)::text, ('Stamina'::character varying)::text, ('Power'::character varying)::text, ('Guts'::character varying)::text, ('Wit'::character varying)::text]))),
    CONSTRAINT blue_factors_level_check CHECK (((level >= 1) AND (level <= 9)))
);


--
-- Name: bookmark_content_hash_backfill_queue; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.bookmark_content_hash_backfill_queue (
    account_id character varying(255) NOT NULL,
    queued_at timestamp with time zone DEFAULT now() NOT NULL,
    processed_at timestamp with time zone,
    attempts integer DEFAULT 0 NOT NULL,
    last_error text,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: borrow_interaction_buckets; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.borrow_interaction_buckets (
    trainer_id text NOT NULL,
    inheritance_id bigint DEFAULT 0 NOT NULL,
    support_card_id integer DEFAULT 0 NOT NULL,
    interaction_type text NOT NULL,
    actor_hash text NOT NULL,
    bucket_start timestamp with time zone NOT NULL,
    event_count integer DEFAULT 1 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT borrow_interaction_buckets_interaction_type_check CHECK ((interaction_type = ANY (ARRAY['view'::text, 'copy'::text])))
);


--
-- Name: borrow_interaction_buckets_v2; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.borrow_interaction_buckets_v2 (
    trainer_id text NOT NULL,
    borrow_key text NOT NULL,
    inheritance_id bigint DEFAULT 0 NOT NULL,
    support_card_id integer DEFAULT 0 NOT NULL,
    interaction_type text NOT NULL,
    actor_hash text NOT NULL,
    bucket_start timestamp with time zone NOT NULL,
    event_count integer DEFAULT 1 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT borrow_interaction_buckets_v2_interaction_type_check CHECK ((interaction_type = ANY (ARRAY['view'::text, 'copy'::text])))
)
WITH (autovacuum_vacuum_insert_scale_factor='0.02', autovacuum_vacuum_insert_threshold='10000', autovacuum_vacuum_scale_factor='0.01', autovacuum_vacuum_threshold='1000', autovacuum_analyze_scale_factor='0.02', autovacuum_analyze_threshold='1000');


--
-- Name: borrow_interaction_totals; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.borrow_interaction_totals (
    trainer_id text NOT NULL,
    inheritance_id bigint DEFAULT 0 NOT NULL,
    support_card_id integer DEFAULT 0 NOT NULL,
    support_card_limit_break integer,
    support_card_experience integer,
    view_count bigint DEFAULT 0 NOT NULL,
    copy_count bigint DEFAULT 0 NOT NULL,
    theoretical_copy_count integer DEFAULT 0 NOT NULL,
    last_known_follower_num integer,
    last_viewed_at timestamp with time zone,
    last_copied_at timestamp with time zone,
    last_recheck_at timestamp with time zone,
    last_recheck_task_created_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: borrow_interaction_totals_v2; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.borrow_interaction_totals_v2 (
    trainer_id text NOT NULL,
    borrow_key text NOT NULL,
    inheritance_id bigint DEFAULT 0 NOT NULL,
    support_card_id integer DEFAULT 0 NOT NULL,
    support_card_limit_break integer,
    support_card_experience integer,
    view_count bigint DEFAULT 0 NOT NULL,
    copy_count bigint DEFAULT 0 NOT NULL,
    theoretical_copy_count integer DEFAULT 0 NOT NULL,
    last_known_follower_num integer,
    last_viewed_at timestamp with time zone,
    last_copied_at timestamp with time zone,
    last_recheck_at timestamp with time zone,
    last_recheck_task_created_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: borrow_interaction_trends; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.borrow_interaction_trends (
    trend_date date NOT NULL,
    trainer_id text NOT NULL,
    borrow_key text NOT NULL,
    inheritance_id bigint DEFAULT 0 NOT NULL,
    support_card_id integer DEFAULT 0 NOT NULL,
    support_card_limit_break integer,
    support_card_experience integer,
    view_count bigint DEFAULT 0 NOT NULL,
    copy_count bigint DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
)
WITH (autovacuum_vacuum_insert_scale_factor='0.02', autovacuum_vacuum_insert_threshold='10000', autovacuum_vacuum_scale_factor='0.01', autovacuum_vacuum_threshold='2000', autovacuum_analyze_scale_factor='0.02', autovacuum_analyze_threshold='2000');


--
-- Name: carat_plan_shares; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.carat_plan_shares (
    share_id character varying(16) NOT NULL,
    user_id uuid NOT NULL,
    plan_id character varying(100) NOT NULL,
    plan_name character varying(80) NOT NULL,
    plan jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT carat_plan_shares_plan_check CHECK ((jsonb_typeof(plan) = 'object'::text)),
    CONSTRAINT carat_plan_shares_plan_check1 CHECK ((octet_length((plan)::text) <= 262144))
);


--
-- Name: carat_planner_states; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.carat_planner_states (
    user_id uuid NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    collection jsonb NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT carat_planner_states_collection_check CHECK ((jsonb_typeof(collection) = 'object'::text)),
    CONSTRAINT carat_planner_states_collection_check1 CHECK ((octet_length((collection)::text) <= 1048576)),
    CONSTRAINT carat_planner_states_revision_check CHECK ((revision > 0))
);


--
-- Name: cheat_analysis_meta; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.cheat_analysis_meta (
    id integer DEFAULT 1 NOT NULL,
    last_snapshot_id bigint DEFAULT 0 NOT NULL,
    last_refreshed_at timestamp with time zone DEFAULT now() NOT NULL,
    last_duration_ms integer DEFAULT 0 NOT NULL,
    snapshots_processed bigint DEFAULT 0 NOT NULL,
    viewers_scored bigint DEFAULT 0 NOT NULL,
    CONSTRAINT cheat_analysis_meta_id_check CHECK ((id = 1))
);


--
-- Name: circles; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.circles (
    circle_id bigint NOT NULL,
    name character varying(255) NOT NULL,
    comment text,
    leader_viewer_id bigint,
    member_count integer,
    join_style integer,
    policy integer,
    created_at timestamp without time zone,
    last_updated timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    monthly_rank integer,
    monthly_point bigint,
    last_month_rank integer,
    last_month_point bigint,
    archived boolean DEFAULT false,
    yesterday_updated timestamp without time zone,
    yesterday_points bigint,
    yesterday_rank integer,
    live_rank integer,
    live_points bigint,
    live_ranking integer,
    last_live_update timestamp without time zone
)
WITH (fillfactor='90', autovacuum_vacuum_scale_factor='0.01', autovacuum_vacuum_threshold='2000', autovacuum_analyze_scale_factor='0.02', autovacuum_analyze_threshold='2000');


--
-- Name: COLUMN circles.live_rank; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.circles.live_rank IS 'Live rank for circles in the live refresh window. Top-100 rows may update every 5 minutes; broader top-10k/top-11k rows may update hourly.';


--
-- Name: COLUMN circles.live_points; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.circles.live_points IS 'Live fan count for circles in the live refresh window. Top-100 rows may update every 5 minutes; broader top-10k/top-11k rows may update hourly.';


--
-- Name: COLUMN circles.last_live_update; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.circles.last_live_update IS 'Timestamp of the latest circles.live_rank/live_points refresh.';


--
-- Name: circle_live_ranks; Type: MATERIALIZED VIEW; Schema: public; Owner: -
--

CREATE MATERIALIZED VIEW public.circle_live_ranks AS
 SELECT circle_id,
    rank() OVER (ORDER BY
        CASE
            WHEN (live_points > 0) THEN COALESCE(GREATEST(live_points, monthly_point), live_points, monthly_point)
            ELSE monthly_point
        END DESC NULLS LAST,
        CASE
            WHEN ((live_points > 0) AND (live_rank > 0)) THEN live_rank
            ELSE NULL::integer
        END) AS live_rank,
    row_number() OVER (ORDER BY yesterday_points DESC NULLS LAST, NULLIF(yesterday_rank, 0), NULLIF(monthly_rank, 0), circle_id) AS live_yesterday_rank
   FROM public.circles c
  WHERE ((last_updated >= date_trunc('month'::text, ((CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Tokyo'::text) - '2 days'::interval))) AND (NOT COALESCE(archived, false)))
  WITH NO DATA;


--
-- Name: circle_member_fan_snapshots; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.circle_member_fan_snapshots (
    id bigint NOT NULL,
    circle_id bigint NOT NULL,
    viewer_ids bigint[] NOT NULL,
    fans bigint[] NOT NULL,
    last_login_times text[] NOT NULL,
    snapshot_time timestamp with time zone DEFAULT now() NOT NULL
)
WITH (autovacuum_vacuum_scale_factor='0.01', autovacuum_vacuum_threshold='10000', autovacuum_analyze_scale_factor='0.02', autovacuum_analyze_threshold='10000', autovacuum_vacuum_insert_scale_factor='0.02', autovacuum_vacuum_insert_threshold='10000');


--
-- Name: circle_member_fan_snapshots_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.circle_member_fan_snapshots_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: circle_member_fan_snapshots_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.circle_member_fan_snapshots_id_seq OWNED BY public.circle_member_fan_snapshots.id;


--
-- Name: circle_member_fans_monthly; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.circle_member_fans_monthly (
    id bigint NOT NULL,
    circle_id bigint NOT NULL,
    viewer_id bigint NOT NULL,
    year integer NOT NULL,
    month integer NOT NULL,
    daily_fans bigint[] DEFAULT '{}'::bigint[] NOT NULL,
    last_updated timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    last_login_time text
)
WITH (autovacuum_vacuum_scale_factor='0.01', autovacuum_vacuum_threshold='10000', autovacuum_analyze_scale_factor='0.02', autovacuum_analyze_threshold='10000', autovacuum_vacuum_insert_scale_factor='0.02', autovacuum_vacuum_insert_threshold='10000');


--
-- Name: circle_member_fans_monthly_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.circle_member_fans_monthly_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: circle_member_fans_monthly_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.circle_member_fans_monthly_id_seq OWNED BY public.circle_member_fans_monthly.id;


--
-- Name: circle_ranks_monthly_archive; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.circle_ranks_monthly_archive (
    circle_id bigint NOT NULL,
    year integer NOT NULL,
    month integer NOT NULL,
    rank integer,
    total_points bigint,
    member_count integer,
    circle_name text
);


--
-- Name: trainer; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.trainer (
    account_id character varying(255) NOT NULL,
    name character varying(255) NOT NULL,
    follower_num integer DEFAULT 0,
    last_updated timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    circle_id bigint,
    circle_name character varying(255),
    circle_membership integer,
    fans bigint,
    best_team_class integer,
    team_class integer,
    team_evaluation_point bigint DEFAULT 0,
    leader_chara_dress_id integer,
    rank_score bigint,
    release_num_info jsonb,
    trophy_num_info jsonb,
    team_stadium_user jsonb,
    own_follow_num integer,
    enable_circle_scout integer,
    comment text,
    is_deleted_or_banned boolean DEFAULT false,
    deleted_or_banned_at timestamp without time zone
)
WITH (autovacuum_vacuum_scale_factor='0.01', autovacuum_vacuum_threshold='10000', autovacuum_analyze_scale_factor='0.02', autovacuum_analyze_threshold='10000', autovacuum_vacuum_insert_scale_factor='0.02', autovacuum_vacuum_insert_threshold='10000', fillfactor='95');


--
-- Name: circle_search_documents; Type: MATERIALIZED VIEW; Schema: public; Owner: -
--

CREATE MATERIALIZED VIEW public.circle_search_documents AS
 WITH target_month AS (
         SELECT (EXTRACT(year FROM ((CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Tokyo'::text) - '2 days'::interval)))::integer AS year,
            (EXTRACT(month FROM ((CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Tokyo'::text) - '2 days'::interval)))::integer AS month
        ), current_member_names AS (
         SELECT cm.circle_id,
            string_agg(DISTINCT (member.name)::text, ' '::text ORDER BY (member.name)::text) AS member_names
           FROM ((public.circle_member_fans_monthly cm
             CROSS JOIN target_month target)
             JOIN public.trainer member ON (((member.account_id)::text = (cm.viewer_id)::text)))
          WHERE ((cm.year = target.year) AND (cm.month = target.month) AND (member.name IS NOT NULL))
          GROUP BY cm.circle_id
        )
 SELECT circle.circle_id,
    concat_ws(' '::text, circle.name, leader.name, members.member_names) AS search_text
   FROM ((public.circles circle
     LEFT JOIN public.trainer leader ON (((leader.account_id)::text = (circle.leader_viewer_id)::text)))
     LEFT JOIN current_member_names members ON ((members.circle_id = circle.circle_id)))
  WITH NO DATA;


--
-- Name: companion_sessions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.companion_sessions (
    session_id uuid DEFAULT gen_random_uuid() NOT NULL,
    user_id uuid NOT NULL,
    device_name character varying(128) DEFAULT 'Companion Device'::character varying NOT NULL,
    token_prefix character varying(16) NOT NULL,
    token_hash character(64) NOT NULL,
    scopes text[] DEFAULT ARRAY['companion:ingest'::text, 'companion:prefs'::text] NOT NULL,
    created_ip text,
    user_agent character varying(256),
    last_used_at timestamp with time zone,
    revoked_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: companion_sync_prefs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.companion_sync_prefs (
    account_id character varying(255) NOT NULL,
    sync_support_roster boolean DEFAULT true NOT NULL,
    sync_cm_results boolean DEFAULT true NOT NULL,
    sync_achievements boolean DEFAULT true NOT NULL,
    sync_gacha_pulls boolean DEFAULT true NOT NULL,
    sync_training_runs boolean DEFAULT true NOT NULL,
    sync_replays boolean DEFAULT true NOT NULL,
    sync_profile_live boolean DEFAULT true NOT NULL,
    sync_loh_results boolean DEFAULT true NOT NULL,
    sync_events boolean DEFAULT true NOT NULL,
    allow_anon_aggregates boolean DEFAULT true NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    sync_characters boolean DEFAULT true NOT NULL
);


--
-- Name: daily_stats; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.daily_stats (
    id integer NOT NULL,
    date date NOT NULL,
    total_visitors integer DEFAULT 0,
    unique_visitors integer DEFAULT 0,
    inheritance_uploads integer DEFAULT 0,
    support_card_uploads integer DEFAULT 0,
    created_at timestamp with time zone DEFAULT now(),
    updated_at timestamp with time zone DEFAULT now(),
    visitor_count integer DEFAULT 0
);


--
-- Name: TABLE daily_stats; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.daily_stats IS 'Efficient daily aggregated stats - one row per day instead of individual visit tracking';


--
-- Name: daily_stats_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.daily_stats_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: daily_stats_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.daily_stats_id_seq OWNED BY public.daily_stats.id;


--
-- Name: daily_visitor_counters; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.daily_visitor_counters (
    date date NOT NULL,
    visitor_count integer DEFAULT 0,
    created_at timestamp with time zone DEFAULT now(),
    updated_at timestamp with time zone DEFAULT now()
);


--
-- Name: event_ranking_snapshots; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.event_ranking_snapshots (
    region character varying(16) DEFAULT 'global'::character varying NOT NULL,
    event_type character varying(32) NOT NULL,
    event_id integer NOT NULL,
    board_key character varying(64) DEFAULT 'overall'::character varying NOT NULL,
    viewer_id bigint NOT NULL,
    rank integer NOT NULL,
    score bigint DEFAULT 0 NOT NULL,
    payload_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    observed_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: friendlist_reports; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.friendlist_reports (
    trainer_id character varying(15) NOT NULL,
    reported_at timestamp with time zone DEFAULT now(),
    report_count integer DEFAULT 1,
    CONSTRAINT trainer_id_format_fl CHECK (((trainer_id)::text ~ '^[0-9 ]+$'::text))
);


--
-- Name: inheritance; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.inheritance (
    inheritance_id integer NOT NULL,
    account_id character varying(255) NOT NULL,
    main_parent_id integer DEFAULT 0 NOT NULL,
    parent_left_id integer DEFAULT 0 NOT NULL,
    parent_right_id integer DEFAULT 0 NOT NULL,
    blue_sparks integer[] DEFAULT '{}'::integer[],
    pink_sparks integer[] DEFAULT '{}'::integer[],
    green_sparks integer[] DEFAULT '{}'::integer[],
    white_sparks integer[] DEFAULT '{}'::integer[],
    win_count integer DEFAULT 0,
    white_count integer DEFAULT 0,
    parent_rank integer DEFAULT 0 NOT NULL,
    parent_rarity integer DEFAULT 0 NOT NULL,
    main_blue_factors integer DEFAULT 0,
    main_pink_factors integer DEFAULT 0,
    main_green_factors integer DEFAULT 0,
    main_white_factors integer[] DEFAULT '{}'::integer[],
    main_white_count integer DEFAULT 0,
    main_chara_id integer GENERATED ALWAYS AS ((main_parent_id / 100)) STORED,
    left_chara_id integer GENERATED ALWAYS AS ((parent_left_id / 100)) STORED,
    right_chara_id integer GENERATED ALWAYS AS ((parent_right_id / 100)) STORED,
    affinity_scores integer[],
    base_affinity integer DEFAULT 0,
    race_affinity integer DEFAULT 0,
    blue_stars_sum integer DEFAULT 0,
    pink_stars_sum integer DEFAULT 0,
    green_stars_sum integer DEFAULT 0,
    white_stars_sum integer DEFAULT 0,
    main_win_saddles integer[] DEFAULT '{}'::integer[],
    race_results integer[] DEFAULT '{}'::integer[],
    left_blue_factors integer DEFAULT 0,
    left_pink_factors integer DEFAULT 0,
    left_green_factors integer DEFAULT 0,
    left_white_factors integer[] DEFAULT '{}'::integer[],
    left_white_count integer DEFAULT 0,
    left_win_saddles integer[] DEFAULT '{}'::integer[],
    right_blue_factors integer DEFAULT 0,
    right_pink_factors integer DEFAULT 0,
    right_green_factors integer DEFAULT 0,
    right_white_factors integer[] DEFAULT '{}'::integer[],
    right_white_count integer DEFAULT 0,
    right_win_saddles integer[] DEFAULT '{}'::integer[],
    content_hash text,
    scenario_id integer DEFAULT 0 NOT NULL
)
WITH (autovacuum_vacuum_scale_factor='0.01', autovacuum_vacuum_threshold='10000', autovacuum_analyze_scale_factor='0.02', autovacuum_analyze_threshold='10000', autovacuum_vacuum_insert_scale_factor='0.02', autovacuum_vacuum_insert_threshold='10000');


--
-- Name: TABLE inheritance; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.inheritance IS 'Inheritance records combining main parent with left/right sub-legacies. Includes pre-computed affinity scores for instant sorting without JOINs.';


--
-- Name: COLUMN inheritance.main_chara_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.inheritance.main_chara_id IS 'Character ID extracted from main_parent_id (parent_id / 100). Used for affinity JOINs.';


--
-- Name: COLUMN inheritance.left_chara_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.inheritance.left_chara_id IS 'Character ID extracted from parent_left_id (parent_id / 100). Used for affinity JOINs.';


--
-- Name: COLUMN inheritance.right_chara_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.inheritance.right_chara_id IS 'Character ID extracted from parent_right_id (parent_id / 100). Used for affinity JOINs.';


--
-- Name: COLUMN inheritance.affinity_scores; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.inheritance.affinity_scores IS 'Pre-computed affinity scores with all characters as int[]. Index mapping: chara_id 1001 = index 1, 1002 = index 2, etc. Formula: aff2(player,main) + aff3(player,main,left) + aff3(player,main,right). Populated by affinity.py script.';


--
-- Name: COLUMN inheritance.base_affinity; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.inheritance.base_affinity IS 'Base affinity score (main×left×right) for default sorting when no player character is selected. Formula: aff2(main,left) + aff3(main,left,right). Populated by affinity.py script.';


--
-- Name: COLUMN inheritance.race_affinity; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.inheritance.race_affinity IS 'Race affinity bonus from parent combination (left×right). Formula: aff2(left,right). Added to both affinity_scores[N] and base_affinity for final sort score. Populated by affinity.py script.';


--
-- Name: inheritance_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.inheritance_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: inheritance_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.inheritance_id_seq OWNED BY public.inheritance.inheritance_id;


--
-- Name: inheritance_records; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.inheritance_records (
    id uuid DEFAULT public.uuid_generate_v4() NOT NULL,
    trainer_id character varying(15) NOT NULL,
    main_character_id integer NOT NULL,
    parent1_id integer NOT NULL,
    parent2_id integer NOT NULL,
    submitted_at timestamp with time zone DEFAULT now(),
    verified boolean DEFAULT false,
    upvotes integer DEFAULT 0,
    downvotes integer DEFAULT 0,
    notes text,
    CONSTRAINT trainer_id_format CHECK (((trainer_id)::text ~ '^[0-9 ]+$'::text))
);


--
-- Name: linked_accounts; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.linked_accounts (
    id integer NOT NULL,
    user_id uuid NOT NULL,
    account_id character varying(255) NOT NULL,
    verification_token character varying(64),
    verification_status character varying(20) DEFAULT 'pending'::character varying NOT NULL,
    verified_at timestamp without time zone,
    created_at timestamp without time zone DEFAULT now() NOT NULL,
    updated_at timestamp without time zone DEFAULT now() NOT NULL
);


--
-- Name: linked_accounts_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.linked_accounts_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: linked_accounts_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.linked_accounts_id_seq OWNED BY public.linked_accounts.id;


--
-- Name: loh_ranking_borders; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.loh_ranking_borders (
    region character varying(16) DEFAULT 'global'::character varying NOT NULL,
    heroes_id integer NOT NULL,
    ranking_range_id integer NOT NULL,
    observed_bucket timestamp with time zone NOT NULL,
    league_score integer NOT NULL,
    sample_count integer DEFAULT 1 NOT NULL,
    observed_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: loh_ranking_entries; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.loh_ranking_entries (
    region character varying(16) DEFAULT 'global'::character varying NOT NULL,
    heroes_id integer NOT NULL,
    viewer_id bigint NOT NULL,
    snapshot_id bigint DEFAULT 0 NOT NULL,
    rank integer NOT NULL,
    league_score integer NOT NULL,
    team_name character varying(255),
    leader_chara_id integer,
    leader_chara_dress_id integer,
    team_member_array jsonb DEFAULT '[]'::jsonb NOT NULL,
    honor_data jsonb DEFAULT '{}'::jsonb NOT NULL,
    inspected_charas_json jsonb DEFAULT '[]'::jsonb NOT NULL,
    observed_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: master_versions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.master_versions (
    id integer NOT NULL,
    app_version character varying(50) NOT NULL,
    resource_version character varying(50) NOT NULL,
    updated_at timestamp without time zone DEFAULT now() NOT NULL,
    region text DEFAULT 'global'::text NOT NULL,
    CONSTRAINT master_versions_region_check CHECK ((region = ANY (ARRAY['global'::text, 'jp'::text])))
);


--
-- Name: master_versions_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.master_versions_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: master_versions_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.master_versions_id_seq OWNED BY public.master_versions.id;


--
-- Name: partner_inheritance; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.partner_inheritance (
    id integer NOT NULL,
    user_id uuid NOT NULL,
    account_id text NOT NULL,
    main_parent_id integer DEFAULT 0 NOT NULL,
    parent_left_id integer DEFAULT 0 NOT NULL,
    parent_right_id integer DEFAULT 0 NOT NULL,
    parent_rank integer DEFAULT 0 NOT NULL,
    parent_rarity integer DEFAULT 0 NOT NULL,
    blue_sparks integer[] DEFAULT '{}'::integer[] NOT NULL,
    pink_sparks integer[] DEFAULT '{}'::integer[] NOT NULL,
    green_sparks integer[] DEFAULT '{}'::integer[] NOT NULL,
    white_sparks integer[] DEFAULT '{}'::integer[] NOT NULL,
    win_count integer DEFAULT 0 NOT NULL,
    white_count integer DEFAULT 0 NOT NULL,
    main_blue_factors integer DEFAULT 0 NOT NULL,
    main_pink_factors integer DEFAULT 0 NOT NULL,
    main_green_factors integer DEFAULT 0 NOT NULL,
    main_white_factors integer[] DEFAULT '{}'::integer[] NOT NULL,
    main_white_count integer DEFAULT 0 NOT NULL,
    left_blue_factors integer DEFAULT 0 NOT NULL,
    left_pink_factors integer DEFAULT 0 NOT NULL,
    left_green_factors integer DEFAULT 0 NOT NULL,
    left_white_factors integer[] DEFAULT '{}'::integer[] NOT NULL,
    left_white_count integer DEFAULT 0 NOT NULL,
    right_blue_factors integer DEFAULT 0 NOT NULL,
    right_pink_factors integer DEFAULT 0 NOT NULL,
    right_green_factors integer DEFAULT 0 NOT NULL,
    right_white_factors integer[] DEFAULT '{}'::integer[] NOT NULL,
    right_white_count integer DEFAULT 0 NOT NULL,
    main_win_saddles integer[] DEFAULT '{}'::integer[] NOT NULL,
    left_win_saddles integer[] DEFAULT '{}'::integer[] NOT NULL,
    right_win_saddles integer[] DEFAULT '{}'::integer[] NOT NULL,
    race_results integer[] DEFAULT '{}'::integer[] NOT NULL,
    blue_stars_sum integer DEFAULT 0 NOT NULL,
    pink_stars_sum integer DEFAULT 0 NOT NULL,
    green_stars_sum integer DEFAULT 0 NOT NULL,
    white_stars_sum integer DEFAULT 0 NOT NULL,
    affinity_score integer,
    trainer_name text,
    label text,
    created_at timestamp without time zone DEFAULT now() NOT NULL,
    updated_at timestamp without time zone DEFAULT now() NOT NULL,
    scenario_id integer DEFAULT 0 NOT NULL,
    content_hash text NOT NULL
);


--
-- Name: partner_inheritance_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.partner_inheritance_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: partner_inheritance_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.partner_inheritance_id_seq OWNED BY public.partner_inheritance.id;


--
-- Name: pink_factors; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.pink_factors (
    record_id uuid NOT NULL,
    factor_type character varying(20) NOT NULL,
    level integer NOT NULL,
    CONSTRAINT pink_factors_factor_type_check CHECK (((factor_type)::text = ANY (ARRAY[('Turf'::character varying)::text, ('Dirt'::character varying)::text, ('Sprint'::character varying)::text, ('Mile'::character varying)::text, ('Middle'::character varying)::text, ('Long'::character varying)::text, ('Front Runner'::character varying)::text, ('Pace Chaser'::character varying)::text, ('Late Surger'::character varying)::text, ('End'::character varying)::text]))),
    CONSTRAINT pink_factors_level_check CHECK (((level >= 1) AND (level <= 9)))
);


--
-- Name: race_replays; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.race_replays (
    replay_id uuid DEFAULT gen_random_uuid() NOT NULL,
    account_id character varying(255) NOT NULL,
    race_kind character varying(32) DEFAULT 'cm'::character varying NOT NULL,
    race_id bigint,
    cm_id integer,
    r2_key text NOT NULL,
    r2_size_bytes bigint,
    summary jsonb DEFAULT '{}'::jsonb NOT NULL,
    share_id character varying(32),
    visibility character varying(16) DEFAULT 'private'::character varying NOT NULL,
    redact_trainer boolean DEFAULT false NOT NULL,
    recorded_at timestamp with time zone DEFAULT now() NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT race_replays_visibility_check CHECK (((visibility)::text = ANY (ARRAY[('private'::character varying)::text, ('unlisted'::character varying)::text, ('public'::character varying)::text])))
);


--
-- Name: shadowed_ips; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.shadowed_ips (
    client_ip text NOT NULL,
    reason text NOT NULL,
    source_user_id uuid,
    hit_count bigint DEFAULT 1 NOT NULL,
    first_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    last_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone NOT NULL
);


--
-- Name: tasks; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.tasks (
    id integer NOT NULL,
    task_type character varying(255) NOT NULL,
    task_data jsonb NOT NULL,
    priority integer DEFAULT 0,
    status character varying(50) DEFAULT 'pending'::character varying,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    worker_id character varying(255),
    error_message text,
    account_id character varying(255),
    retry_count integer DEFAULT 0,
    max_retries integer DEFAULT 3
)
WITH (autovacuum_vacuum_scale_factor='0.01', autovacuum_vacuum_threshold='10000', autovacuum_analyze_scale_factor='0.02', autovacuum_analyze_threshold='10000', autovacuum_vacuum_insert_scale_factor='0.02', autovacuum_vacuum_insert_threshold='10000');


--
-- Name: team_stadium; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.team_stadium (
    id integer NOT NULL,
    trainer_id character varying(255) NOT NULL,
    distance_type integer NOT NULL,
    member_id integer NOT NULL,
    trained_chara_id integer NOT NULL,
    running_style integer NOT NULL,
    card_id bigint NOT NULL,
    speed integer DEFAULT 0 NOT NULL,
    power integer DEFAULT 0 NOT NULL,
    stamina integer DEFAULT 0 NOT NULL,
    wiz integer DEFAULT 0 NOT NULL,
    guts integer DEFAULT 0 NOT NULL,
    fans integer DEFAULT 0 NOT NULL,
    rank_score integer DEFAULT 0 NOT NULL,
    skills integer[] DEFAULT '{}'::integer[],
    creation_time timestamp without time zone NOT NULL,
    scenario_id integer DEFAULT 0 NOT NULL,
    factors integer[] DEFAULT '{}'::integer[],
    support_cards integer[] DEFAULT '{}'::integer[],
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    proper_ground_turf integer DEFAULT 0,
    proper_ground_dirt integer DEFAULT 0,
    proper_running_style_front integer DEFAULT 0,
    proper_running_style_pace integer DEFAULT 0,
    proper_running_style_late integer DEFAULT 0,
    proper_running_style_end integer DEFAULT 0,
    proper_distance_short integer DEFAULT 0,
    proper_distance_mile integer DEFAULT 0,
    proper_distance_middle integer DEFAULT 0,
    proper_distance_long integer DEFAULT 0,
    rarity integer DEFAULT 0,
    talent_level integer DEFAULT 0,
    proper_running_style_nige integer DEFAULT 0,
    proper_running_style_senko integer DEFAULT 0,
    proper_running_style_sashi integer DEFAULT 0,
    proper_running_style_oikomi integer DEFAULT 0,
    team_rating integer DEFAULT 0,
    parent_factors_10 integer[] DEFAULT '{}'::integer[],
    parent_factors_20 integer[] DEFAULT '{}'::integer[],
    parent_factors_11 integer[] DEFAULT '{}'::integer[],
    parent_factors_12 integer[] DEFAULT '{}'::integer[],
    parent_factors_21 integer[] DEFAULT '{}'::integer[],
    parent_factors_22 integer[] DEFAULT '{}'::integer[]
)
WITH (autovacuum_vacuum_scale_factor='0.01', autovacuum_vacuum_threshold='10000', autovacuum_analyze_scale_factor='0.02', autovacuum_analyze_threshold='10000', autovacuum_vacuum_insert_scale_factor='0.02', autovacuum_vacuum_insert_threshold='10000');


--
-- Name: stats_counts; Type: MATERIALIZED VIEW; Schema: public; Owner: -
--

CREATE MATERIALIZED VIEW public.stats_counts AS
 WITH totals AS (
         SELECT ( SELECT count(*) AS count
                   FROM public.trainer) AS trainer_count,
            ( SELECT count(*) AS count
                   FROM public.team_stadium) AS umas_tracked
        )
 SELECT (1)::smallint AS singleton_key,
    ( SELECT count(*) AS count
           FROM public.tasks
          WHERE (((tasks.status)::text = 'completed'::text) AND (tasks.updated_at >= (now() - '24:00:00'::interval)))) AS tasks_24h,
    ( SELECT count(*) AS count
           FROM public.trainer
          WHERE (trainer.last_updated >= (now() - '24:00:00'::interval))) AS accounts_24h,
    trainer_count,
    trainer_count AS accounts_7d,
    umas_tracked,
    now() AS last_refreshed
   FROM totals
  WITH NO DATA;


--
-- Name: support_card; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.support_card (
    account_id character varying(255) NOT NULL,
    support_card_id integer NOT NULL,
    limit_break_count integer DEFAULT 0,
    experience integer DEFAULT 0 NOT NULL
);


--
-- Name: support_card_records; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.support_card_records (
    id uuid DEFAULT public.uuid_generate_v4() NOT NULL,
    trainer_id character varying(15) NOT NULL,
    card_id character varying(50) NOT NULL,
    limit_break integer NOT NULL,
    rarity integer NOT NULL,
    card_type integer NOT NULL,
    submitted_at timestamp with time zone DEFAULT now(),
    upvotes integer DEFAULT 0,
    downvotes integer DEFAULT 0,
    CONSTRAINT support_card_records_card_type_check CHECK (((card_type >= 0) AND (card_type <= 6))),
    CONSTRAINT support_card_records_limit_break_check CHECK (((limit_break >= 0) AND (limit_break <= 4))),
    CONSTRAINT support_card_records_rarity_check CHECK (((rarity >= 1) AND (rarity <= 3))),
    CONSTRAINT trainer_id_format CHECK (((trainer_id)::text ~ '^[0-9]+$'::text))
);


--
-- Name: task_attempts; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.task_attempts (
    id bigint NOT NULL,
    task_id bigint,
    worker_id text NOT NULL,
    account_id text,
    proxy_label text,
    steam_proxy_label text,
    endpoint text NOT NULL,
    dialect text NOT NULL,
    result_code integer,
    response_code integer,
    result_class text NOT NULL,
    elapsed_ms bigint NOT NULL,
    request_bytes integer,
    response_bytes integer,
    error_kind text,
    error_message text,
    created_at timestamp with time zone DEFAULT now() NOT NULL
)
WITH (autovacuum_vacuum_scale_factor='0.01', autovacuum_vacuum_threshold='10000', autovacuum_analyze_scale_factor='0.02', autovacuum_analyze_threshold='10000', autovacuum_vacuum_insert_scale_factor='0.02', autovacuum_vacuum_insert_threshold='10000');


--
-- Name: task_attempts_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.task_attempts_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: task_attempts_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.task_attempts_id_seq OWNED BY public.task_attempts.id;


--
-- Name: tasks_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.tasks_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: tasks_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.tasks_id_seq OWNED BY public.tasks.id;


--
-- Name: team_stadium_characters; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.team_stadium_characters (
    id integer NOT NULL,
    trainer_id bigint NOT NULL,
    distance_type integer NOT NULL,
    member_id integer NOT NULL,
    trained_chara_id integer NOT NULL,
    running_style integer NOT NULL,
    card_id bigint NOT NULL,
    speed integer DEFAULT 0 NOT NULL,
    power integer DEFAULT 0 NOT NULL,
    stamina integer DEFAULT 0 NOT NULL,
    wiz integer DEFAULT 0 NOT NULL,
    guts integer DEFAULT 0 NOT NULL,
    fans integer DEFAULT 0 NOT NULL,
    rank_score integer DEFAULT 0 NOT NULL,
    skills text,
    creation_time timestamp without time zone NOT NULL,
    scenario_id integer DEFAULT 0 NOT NULL,
    factors text,
    support_cards text,
    created_at timestamp without time zone DEFAULT CURRENT_TIMESTAMP
);


--
-- Name: team_stadium_characters_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.team_stadium_characters_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: team_stadium_characters_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.team_stadium_characters_id_seq OWNED BY public.team_stadium_characters.id;


--
-- Name: team_stadium_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.team_stadium_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: team_stadium_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.team_stadium_id_seq OWNED BY public.team_stadium.id;


--
-- Name: trainer_achievements; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.trainer_achievements (
    account_id character varying(255) NOT NULL,
    kind character varying(32) NOT NULL,
    item_id integer NOT NULL,
    meta_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    unlocked_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT trainer_achievements_kind_check CHECK (((kind)::text = ANY (ARRAY[('title'::character varying)::text, ('trophy'::character varying)::text, ('achievement'::character varying)::text])))
);


--
-- Name: trainer_cm_chara_stats; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.trainer_cm_chara_stats (
    account_id character varying(255) NOT NULL,
    cm_id integer NOT NULL,
    trained_chara_id bigint NOT NULL,
    card_id integer,
    race_count integer DEFAULT 0 NOT NULL,
    win_count integer DEFAULT 0 NOT NULL,
    second_count integer DEFAULT 0 NOT NULL,
    third_count integer DEFAULT 0 NOT NULL,
    history_json jsonb DEFAULT '[]'::jsonb NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: trainer_cm_results; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.trainer_cm_results (
    account_id character varying(255) NOT NULL,
    cm_id integer NOT NULL,
    round_no smallint NOT NULL,
    league character varying(32) DEFAULT 'graded'::character varying NOT NULL,
    group_id character varying(16),
    wins smallint DEFAULT 0 NOT NULL,
    losses smallint DEFAULT 0 NOT NULL,
    final_rank smallint,
    team_json jsonb DEFAULT '[]'::jsonb NOT NULL,
    recorded_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: trainer_copies; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.trainer_copies (
    trainer_id text NOT NULL,
    copy_count integer DEFAULT 0 NOT NULL,
    last_copied timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: trainer_event_records; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.trainer_event_records (
    account_id character varying(255) NOT NULL,
    event_type character varying(32) NOT NULL,
    event_id integer NOT NULL,
    score bigint,
    rank integer,
    win_count integer,
    clear_count integer,
    details_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT trainer_event_records_event_type_check CHECK (((event_type)::text = ANY (ARRAY[('training_challenge'::character varying)::text, ('team_building'::character varying)::text, ('ultimate_race'::character varying)::text, ('challenge_match'::character varying)::text, ('story_event'::character varying)::text, ('collect_raid'::character varying)::text, ('factor_research'::character varying)::text, ('legend_race'::character varying)::text])))
);


--
-- Name: trainer_gacha_pulls; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.trainer_gacha_pulls (
    account_id character varying(255) NOT NULL,
    pull_uid character varying(128) NOT NULL,
    banner_id integer NOT NULL,
    gacha_type character varying(32) DEFAULT 'character'::character varying NOT NULL,
    rarity smallint NOT NULL,
    item_id integer NOT NULL,
    is_pickup boolean DEFAULT false NOT NULL,
    is_free boolean DEFAULT false NOT NULL,
    pity_count integer,
    pulled_at timestamp with time zone DEFAULT now() NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: trainer_loh_chara_stats; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.trainer_loh_chara_stats (
    account_id character varying(255) NOT NULL,
    heroes_id integer NOT NULL,
    trained_chara_id bigint NOT NULL,
    card_id integer,
    running_style smallint,
    rank_count_1 integer DEFAULT 0 NOT NULL,
    rank_count_2 integer DEFAULT 0 NOT NULL,
    rank_count_3 integer DEFAULT 0 NOT NULL,
    rank_count_unplaced integer DEFAULT 0 NOT NULL,
    race_history_json jsonb DEFAULT '[]'::jsonb NOT NULL,
    trained_chara_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: trainer_loh_results; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.trainer_loh_results (
    account_id character varying(255) NOT NULL,
    heroes_id integer NOT NULL,
    region character varying(16) DEFAULT 'global'::character varying NOT NULL,
    stage smallint,
    stage_step smallint,
    league_rank integer,
    league_score integer DEFAULT 0 NOT NULL,
    ranking integer,
    perfect_league_score integer,
    is_finalist boolean DEFAULT false NOT NULL,
    hero_gauge integer,
    hero_skill_id integer,
    honor_chara_id integer,
    team_name character varying(255),
    own_team_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    final_info_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: trainer_run_analytics_rollup; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.trainer_run_analytics_rollup (
    account_id character varying(255) NOT NULL,
    scenario_id integer NOT NULL,
    run_mode character varying(16) NOT NULL,
    run_count bigint DEFAULT 0 NOT NULL,
    best_rank_score bigint DEFAULT 0 NOT NULL,
    rank_score_sum bigint DEFAULT 0 NOT NULL,
    total_sparks_3star bigint DEFAULT 0 NOT NULL,
    luck_score_sum double precision DEFAULT 0 NOT NULL,
    luck_score_count bigint DEFAULT 0 NOT NULL,
    last_run_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT trainer_run_analytics_rollup_run_mode_check CHECK (((run_mode)::text = ANY (ARRAY[('manual'::character varying)::text, ('independent'::character varying)::text])))
);


--
-- Name: trainer_support_roster; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.trainer_support_roster (
    account_id character varying(255) NOT NULL,
    support_card_id integer NOT NULL,
    limit_break smallint DEFAULT 0 NOT NULL,
    level smallint DEFAULT 1 NOT NULL,
    experience integer DEFAULT 0 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: training_runs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.training_runs (
    run_id uuid DEFAULT gen_random_uuid() NOT NULL,
    account_id character varying(255) NOT NULL,
    trained_chara_id bigint,
    card_id integer,
    scenario_id integer NOT NULL,
    run_mode character varying(16) NOT NULL,
    has_turn_log boolean DEFAULT false NOT NULL,
    r2_key text,
    r2_archived_key text,
    r2_size_bytes bigint,
    rank_score bigint,
    luck_score double precision,
    final_stats jsonb DEFAULT '{}'::jsonb NOT NULL,
    deck jsonb DEFAULT '[]'::jsonb NOT NULL,
    parents jsonb DEFAULT '[]'::jsonb NOT NULL,
    sparks jsonb DEFAULT '{}'::jsonb NOT NULL,
    summary_metrics jsonb DEFAULT '{}'::jsonb NOT NULL,
    share_id character varying(32),
    visibility character varying(16) DEFAULT 'private'::character varying NOT NULL,
    share_scope character varying(16) DEFAULT 'summary_only'::character varying NOT NULL,
    redact_trainer boolean DEFAULT false NOT NULL,
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    region character varying(16) DEFAULT 'global'::character varying NOT NULL,
    status character varying(16) DEFAULT 'completed'::character varying NOT NULL,
    turn_count integer DEFAULT 0 NOT NULL,
    last_turn integer,
    r2_prefix text,
    r2_turns_prefix text,
    rollup_counted boolean DEFAULT true NOT NULL,
    CONSTRAINT chk_training_runs_mode_integrity CHECK (((((run_mode)::text = 'manual'::text) AND ((r2_turns_prefix IS NOT NULL) OR ((has_turn_log = true) AND (r2_key IS NOT NULL)))) OR (((run_mode)::text = 'independent'::text) AND (has_turn_log = false) AND (r2_turns_prefix IS NULL) AND (r2_archived_key IS NULL) AND ((share_scope)::text = 'summary_only'::text)))),
    CONSTRAINT training_runs_region_check CHECK (((region)::text = ANY (ARRAY[('global'::character varying)::text, ('jp'::character varying)::text]))),
    CONSTRAINT training_runs_run_mode_check CHECK (((run_mode)::text = ANY (ARRAY[('manual'::character varying)::text, ('independent'::character varying)::text]))),
    CONSTRAINT training_runs_share_scope_check CHECK (((share_scope)::text = ANY (ARRAY[('summary_only'::character varying)::text, ('full_replay'::character varying)::text]))),
    CONSTRAINT training_runs_status_check CHECK (((status)::text = ANY (ARRAY[('in_progress'::character varying)::text, ('completed'::character varying)::text, ('abandoned'::character varying)::text]))),
    CONSTRAINT training_runs_turn_count_check CHECK ((turn_count >= 0)),
    CONSTRAINT training_runs_visibility_check CHECK (((visibility)::text = ANY (ARRAY[('private'::character varying)::text, ('unlisted'::character varying)::text, ('public'::character varying)::text])))
);


--
-- Name: tt_cutoff_snapshots; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.tt_cutoff_snapshots (
    region character varying(16) DEFAULT 'global'::character varying NOT NULL,
    term_id integer NOT NULL,
    team_class smallint NOT NULL,
    observed_bucket timestamp with time zone NOT NULL,
    promotion_rank integer DEFAULT 0 NOT NULL,
    keep_rank integer DEFAULT 0 NOT NULL,
    demotion_rank integer DEFAULT 0 NOT NULL,
    promotion_point integer DEFAULT 0 NOT NULL,
    keep_point integer DEFAULT 0 NOT NULL,
    demotion_point integer DEFAULT 0 NOT NULL,
    max_observed_rank integer DEFAULT 0 NOT NULL,
    estimated_class_players bigint,
    sample_count integer DEFAULT 1 NOT NULL,
    observed_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT tt_cutoff_snapshots_team_class_check CHECK (((team_class >= 1) AND (team_class <= 6)))
);


--
-- Name: unique_skills; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.unique_skills (
    record_id uuid NOT NULL,
    skill_id integer NOT NULL,
    level integer NOT NULL,
    CONSTRAINT unique_skills_level_check CHECK (((level >= 1) AND (level <= 9)))
);


--
-- Name: user_bookmarks; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.user_bookmarks (
    id integer NOT NULL,
    user_id uuid NOT NULL,
    created_at timestamp without time zone DEFAULT now() NOT NULL,
    account_id character varying(255) NOT NULL,
    bookmarked_hash text,
    bookmarked_borrow_key text,
    support_card_id integer,
    support_card_limit_break integer,
    support_card_experience integer
);


--
-- Name: user_bookmarks_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.user_bookmarks_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: user_bookmarks_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.user_bookmarks_id_seq OWNED BY public.user_bookmarks.id;


--
-- Name: user_fan_rankings_monthly_archive; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.user_fan_rankings_monthly_archive (
    viewer_id bigint NOT NULL,
    trainer_name text,
    year integer NOT NULL,
    month integer NOT NULL,
    total_fans bigint NOT NULL,
    monthly_gain bigint NOT NULL,
    active_days integer NOT NULL,
    avg_daily double precision,
    avg_3d double precision,
    avg_7d double precision,
    avg_monthly double precision,
    rank integer NOT NULL,
    circle_id bigint,
    circle_name text,
    next_month_start bigint
);


--
-- Name: user_fan_rankings_monthly_current; Type: MATERIALIZED VIEW; Schema: public; Owner: -
--

CREATE MATERIALIZED VIEW public.user_fan_rankings_monthly_current AS
 WITH daily_expanded AS (
         SELECT cm.viewer_id,
            cm.year,
            cm.month,
            cm.circle_id,
            (d.ord)::integer AS day_of_month,
            d.val AS cumulative_fans
           FROM public.circle_member_fans_monthly cm,
            LATERAL unnest(cm.daily_fans) WITH ORDINALITY d(val, ord)
          WHERE ((d.val > 0) AND ((d.ord)::double precision <= date_part('day'::text, ((make_date(cm.year, cm.month, 1) + '1 mon'::interval) - '1 day'::interval))) AND (make_date(cm.year, cm.month, 1) >= date_trunc('month'::text, ((timezone('Asia/Tokyo'::text, CURRENT_TIMESTAMP))::date - '1 mon'::interval))))
        ), viewer_daily AS (
         SELECT daily_expanded.viewer_id,
            daily_expanded.year,
            daily_expanded.month,
            daily_expanded.day_of_month,
            max(daily_expanded.cumulative_fans) AS cumulative_fans
           FROM daily_expanded
          GROUP BY daily_expanded.viewer_id, daily_expanded.year, daily_expanded.month, daily_expanded.day_of_month
        ), viewer_daily_with_delta AS (
         SELECT viewer_daily.viewer_id,
            viewer_daily.year,
            viewer_daily.month,
            viewer_daily.day_of_month,
            viewer_daily.cumulative_fans,
            (viewer_daily.cumulative_fans - COALESCE(lag(viewer_daily.cumulative_fans) OVER (PARTITION BY viewer_daily.viewer_id, viewer_daily.year, viewer_daily.month ORDER BY viewer_daily.day_of_month), (0)::bigint)) AS daily_delta
           FROM viewer_daily
        ), viewer_monthly_raw AS (
         SELECT viewer_daily_with_delta.viewer_id,
            viewer_daily_with_delta.year,
            viewer_daily_with_delta.month,
            max(viewer_daily_with_delta.cumulative_fans) AS max_fans,
            min(viewer_daily_with_delta.cumulative_fans) AS min_fans,
            (count(*) FILTER (WHERE (viewer_daily_with_delta.daily_delta > 0)))::integer AS active_days,
            max(viewer_daily_with_delta.day_of_month) AS last_day
           FROM viewer_daily_with_delta
          GROUP BY viewer_daily_with_delta.viewer_id, viewer_daily_with_delta.year, viewer_daily_with_delta.month
         HAVING (count(*) >= 3)
        ), next_month_lookup AS (
         SELECT vmr.viewer_id,
            vmr.year,
            vmr.month,
            ( SELECT max(cm2.daily_fans[1]) AS max
                   FROM public.circle_member_fans_monthly cm2
                  WHERE ((cm2.viewer_id = vmr.viewer_id) AND (cm2.year =
                        CASE
                            WHEN (vmr.month = 12) THEN (vmr.year + 1)
                            ELSE vmr.year
                        END) AND (cm2.month =
                        CASE
                            WHEN (vmr.month = 12) THEN 1
                            ELSE (vmr.month + 1)
                        END) AND (cm2.daily_fans[1] > 0))) AS next_month_start
           FROM viewer_monthly_raw vmr
        ), viewer_monthly_stats AS (
         SELECT vmr.viewer_id,
            vmr.year,
            vmr.month,
            COALESCE(nml.next_month_start, vmr.max_fans) AS total_fans,
            (COALESCE(nml.next_month_start, vmr.max_fans) - vmr.min_fans) AS monthly_gain,
            vmr.active_days,
            vmr.last_day,
            nml.next_month_start
           FROM (viewer_monthly_raw vmr
             LEFT JOIN next_month_lookup nml ON (((vmr.viewer_id = nml.viewer_id) AND (vmr.year = nml.year) AND (vmr.month = nml.month))))
        ), end_of_month_circle AS (
         SELECT DISTINCT ON (daily_expanded.viewer_id, daily_expanded.year, daily_expanded.month) daily_expanded.viewer_id,
            daily_expanded.year,
            daily_expanded.month,
            daily_expanded.circle_id
           FROM daily_expanded
          ORDER BY daily_expanded.viewer_id, daily_expanded.year, daily_expanded.month, daily_expanded.day_of_month DESC, daily_expanded.cumulative_fans DESC
        ), lookback AS (
         SELECT vd.viewer_id,
            vd.year,
            vd.month,
            max(
                CASE
                    WHEN (vd.day_of_month <= (vms_1.last_day - 3)) THEN vd.cumulative_fans
                    ELSE NULL::bigint
                END) AS fans_3d_ago,
            max(
                CASE
                    WHEN (vd.day_of_month <= (vms_1.last_day - 7)) THEN vd.cumulative_fans
                    ELSE NULL::bigint
                END) AS fans_7d_ago
           FROM (viewer_daily vd
             JOIN viewer_monthly_stats vms_1 ON (((vd.viewer_id = vms_1.viewer_id) AND (vd.year = vms_1.year) AND (vd.month = vms_1.month))))
          GROUP BY vd.viewer_id, vd.year, vd.month
        )
 SELECT vms.viewer_id,
    t.name AS trainer_name,
    vms.year,
    vms.month,
    vms.total_fans,
    vms.monthly_gain,
    vms.active_days,
    ((vms.monthly_gain)::double precision / (NULLIF(vms.active_days, 0))::double precision) AS avg_daily,
        CASE
            WHEN (lb.fans_3d_ago IS NOT NULL) THEN (((vms.total_fans - lb.fans_3d_ago))::double precision / (3.0)::double precision)
            ELSE NULL::double precision
        END AS avg_3d,
        CASE
            WHEN (lb.fans_7d_ago IS NOT NULL) THEN (((vms.total_fans - lb.fans_7d_ago))::double precision / (7.0)::double precision)
            ELSE NULL::double precision
        END AS avg_7d,
    ((vms.monthly_gain)::double precision / date_part('day'::text, ((make_date(vms.year, vms.month, 1) + '1 mon'::interval) - '1 day'::interval))) AS avg_monthly,
    (rank() OVER (PARTITION BY vms.year, vms.month ORDER BY vms.monthly_gain DESC))::integer AS rank,
    eoc.circle_id,
    c.name AS circle_name,
    vms.next_month_start
   FROM ((((viewer_monthly_stats vms
     LEFT JOIN lookback lb ON (((vms.viewer_id = lb.viewer_id) AND (vms.year = lb.year) AND (vms.month = lb.month))))
     LEFT JOIN end_of_month_circle eoc ON (((vms.viewer_id = eoc.viewer_id) AND (vms.year = eoc.year) AND (vms.month = eoc.month))))
     LEFT JOIN public.circles c ON ((eoc.circle_id = c.circle_id)))
     LEFT JOIN public.trainer t ON (((vms.viewer_id)::text = (t.account_id)::text)))
  WITH NO DATA;


--
-- Name: user_fan_rankings_monthly; Type: VIEW; Schema: public; Owner: -
--

CREATE VIEW public.user_fan_rankings_monthly AS
 SELECT user_fan_rankings_monthly_archive.viewer_id,
    user_fan_rankings_monthly_archive.trainer_name,
    user_fan_rankings_monthly_archive.year,
    user_fan_rankings_monthly_archive.month,
    user_fan_rankings_monthly_archive.total_fans,
    user_fan_rankings_monthly_archive.monthly_gain,
    user_fan_rankings_monthly_archive.active_days,
    user_fan_rankings_monthly_archive.avg_daily,
    user_fan_rankings_monthly_archive.avg_3d,
    user_fan_rankings_monthly_archive.avg_7d,
    user_fan_rankings_monthly_archive.avg_monthly,
    user_fan_rankings_monthly_archive.rank,
    user_fan_rankings_monthly_archive.circle_id,
    user_fan_rankings_monthly_archive.circle_name,
    user_fan_rankings_monthly_archive.next_month_start
   FROM public.user_fan_rankings_monthly_archive
  WHERE (make_date(user_fan_rankings_monthly_archive.year, user_fan_rankings_monthly_archive.month, 1) < date_trunc('month'::text, ((timezone('Asia/Tokyo'::text, CURRENT_TIMESTAMP))::date - '1 mon'::interval)))
UNION ALL
 SELECT user_fan_rankings_monthly_current.viewer_id,
    user_fan_rankings_monthly_current.trainer_name,
    user_fan_rankings_monthly_current.year,
    user_fan_rankings_monthly_current.month,
    user_fan_rankings_monthly_current.total_fans,
    user_fan_rankings_monthly_current.monthly_gain,
    user_fan_rankings_monthly_current.active_days,
    user_fan_rankings_monthly_current.avg_daily,
    user_fan_rankings_monthly_current.avg_3d,
    user_fan_rankings_monthly_current.avg_7d,
    user_fan_rankings_monthly_current.avg_monthly,
    user_fan_rankings_monthly_current.rank,
    user_fan_rankings_monthly_current.circle_id,
    user_fan_rankings_monthly_current.circle_name,
    user_fan_rankings_monthly_current.next_month_start
   FROM public.user_fan_rankings_monthly_current;


--
-- Name: user_fan_rankings_alltime; Type: MATERIALIZED VIEW; Schema: public; Owner: -
--

CREATE MATERIALIZED VIEW public.user_fan_rankings_alltime AS
 WITH ranked_monthly AS (
         SELECT r.viewer_id,
            r.trainer_name,
            r.year,
            r.month,
            r.total_fans,
            r.monthly_gain,
            r.active_days,
            r.avg_daily,
            r.avg_3d,
            r.avg_7d,
            r.avg_monthly,
            r.rank,
            r.circle_id,
            r.circle_name,
            r.next_month_start,
            row_number() OVER (PARTITION BY r.viewer_id ORDER BY r.year DESC, r.month DESC) AS recency
           FROM public.user_fan_rankings_monthly r
        ), monthly_totals AS (
         SELECT r.viewer_id,
            max(r.total_fans) FILTER (WHERE (r.recency = 1)) AS snapshot_fans,
            (sum(r.monthly_gain))::bigint AS snapshot_gain,
            (sum(r.active_days))::integer AS active_days,
            (count(*))::integer AS months_active,
            max(r.avg_7d) FILTER (WHERE (r.recency = 1)) AS latest_avg_7d,
            max(r.circle_id) FILTER (WHERE (r.recency = 1)) AS circle_id,
            max(r.circle_name) FILTER (WHERE (r.recency = 1)) AS circle_name
           FROM ranked_monthly r
          GROUP BY r.viewer_id
        ), current_totals AS (
         SELECT m.viewer_id,
            COALESCE(t.name, (latest.trainer_name)::character varying) AS trainer_name,
            GREATEST(m.snapshot_fans, COALESCE(t.fans, m.snapshot_fans)) AS total_fans,
            (m.snapshot_gain + GREATEST((COALESCE(t.fans, m.snapshot_fans) - m.snapshot_fans), (0)::bigint)) AS total_gain,
            m.active_days,
            m.months_active,
                CASE
                    WHEN (m.latest_avg_7d IS NULL) THEN NULL::double precision
                    ELSE ((m.latest_avg_7d * (7.0)::double precision) + (GREATEST((COALESCE(t.fans, m.snapshot_fans) - m.snapshot_fans), (0)::bigint))::double precision)
                END AS avg_week,
            m.circle_id,
            COALESCE(c.name, (m.circle_name)::character varying) AS circle_name
           FROM (((monthly_totals m
             JOIN ranked_monthly latest ON (((latest.viewer_id = m.viewer_id) AND (latest.recency = 1))))
             LEFT JOIN public.trainer t ON (((t.account_id)::text = (m.viewer_id)::text)))
             LEFT JOIN public.circles c ON ((c.circle_id = m.circle_id)))
        ), scored AS (
         SELECT c.viewer_id,
            c.trainer_name,
            c.total_fans,
            c.total_gain,
            c.active_days,
            c.months_active,
            c.avg_week,
            c.circle_id,
            c.circle_name,
            ((c.total_gain)::double precision / (NULLIF(c.active_days, 0))::double precision) AS avg_day,
            ((c.total_gain)::double precision / (NULLIF(c.months_active, 0))::double precision) AS avg_month
           FROM current_totals c
        )
 SELECT viewer_id,
    trainer_name,
    total_fans,
    total_gain,
    active_days,
    avg_day,
    avg_week,
    avg_month,
    (rank() OVER (ORDER BY total_gain DESC))::integer AS rank,
    (rank() OVER (ORDER BY total_fans DESC))::integer AS rank_total_fans,
    (rank() OVER (ORDER BY total_gain DESC))::integer AS rank_total_gain,
    (rank() OVER (ORDER BY avg_day DESC NULLS LAST))::integer AS rank_avg_day,
    (rank() OVER (ORDER BY avg_week DESC NULLS LAST))::integer AS rank_avg_week,
    (rank() OVER (ORDER BY avg_month DESC NULLS LAST))::integer AS rank_avg_month,
    circle_id,
    circle_name
   FROM scored s
  WITH NO DATA;


--
-- Name: user_fan_rankings_gains; Type: MATERIALIZED VIEW; Schema: public; Owner: -
--

CREATE MATERIALIZED VIEW public.user_fan_rankings_gains AS
 WITH ref AS (
         SELECT ((timezone('Asia/Tokyo'::text, CURRENT_TIMESTAMP) - '1 day'::interval))::date AS ref_date
        ), daily_expanded AS (
         SELECT cm.viewer_id,
            cm.circle_id,
            (make_date(cm.year, cm.month, 1) + ((d.ord)::integer - 1)) AS fan_date,
            d.val AS cumulative_fans
           FROM public.circle_member_fans_monthly cm,
            LATERAL unnest(cm.daily_fans) WITH ORDINALITY d(val, ord)
          WHERE ((d.val > 0) AND ((d.ord)::double precision <= date_part('day'::text, ((make_date(cm.year, cm.month, 1) + '1 mon'::interval) - '1 day'::interval))) AND (make_date(cm.year, cm.month, 1) >= (CURRENT_DATE - '60 days'::interval)))
        ), viewer_daily AS (
         SELECT daily_expanded.viewer_id,
            daily_expanded.fan_date,
            max(daily_expanded.cumulative_fans) AS cumulative_fans
           FROM daily_expanded
          GROUP BY daily_expanded.viewer_id, daily_expanded.fan_date
        ), qualified AS (
         SELECT viewer_daily.viewer_id
           FROM viewer_daily
          GROUP BY viewer_daily.viewer_id
         HAVING (count(*) >= 3)
        ), current_circle AS (
         SELECT DISTINCT ON (daily_expanded.viewer_id) daily_expanded.viewer_id,
            daily_expanded.circle_id
           FROM daily_expanded
          ORDER BY daily_expanded.viewer_id, daily_expanded.fan_date DESC, daily_expanded.cumulative_fans DESC
        ), lookbacks AS (
         SELECT vd.viewer_id,
            max(
                CASE
                    WHEN (vd.fan_date <= r.ref_date) THEN vd.cumulative_fans
                    ELSE NULL::bigint
                END) AS latest_fans,
            max(
                CASE
                    WHEN (vd.fan_date <= (r.ref_date - 3)) THEN vd.cumulative_fans
                    ELSE NULL::bigint
                END) AS fans_3d_ago,
            max(
                CASE
                    WHEN (vd.fan_date <= (r.ref_date - 7)) THEN vd.cumulative_fans
                    ELSE NULL::bigint
                END) AS fans_7d_ago,
            max(
                CASE
                    WHEN (vd.fan_date <= (r.ref_date - 30)) THEN vd.cumulative_fans
                    ELSE NULL::bigint
                END) AS fans_30d_ago
           FROM ((viewer_daily vd
             CROSS JOIN ref r)
             JOIN qualified q ON ((q.viewer_id = vd.viewer_id)))
          WHERE (vd.fan_date <= r.ref_date)
          GROUP BY vd.viewer_id
        )
 SELECT lb.viewer_id,
    t.name AS trainer_name,
    COALESCE((lb.latest_fans - lb.fans_3d_ago), (0)::bigint) AS gain_3d,
    COALESCE((lb.latest_fans - lb.fans_7d_ago), (0)::bigint) AS gain_7d,
    COALESCE((lb.latest_fans - lb.fans_30d_ago), (0)::bigint) AS gain_30d,
    (rank() OVER (ORDER BY COALESCE((lb.latest_fans - lb.fans_3d_ago), (0)::bigint) DESC))::integer AS rank_3d,
    (rank() OVER (ORDER BY COALESCE((lb.latest_fans - lb.fans_7d_ago), (0)::bigint) DESC))::integer AS rank_7d,
    (rank() OVER (ORDER BY COALESCE((lb.latest_fans - lb.fans_30d_ago), (0)::bigint) DESC))::integer AS rank_30d,
    cc.circle_id,
    c.name AS circle_name
   FROM (((lookbacks lb
     LEFT JOIN current_circle cc ON ((lb.viewer_id = cc.viewer_id)))
     LEFT JOIN public.circles c ON ((cc.circle_id = c.circle_id)))
     LEFT JOIN public.trainer t ON (((lb.viewer_id)::text = (t.account_id)::text)))
  WHERE ((lb.latest_fans IS NOT NULL) AND ((lb.fans_3d_ago IS NOT NULL) OR (lb.fans_7d_ago IS NOT NULL) OR (lb.fans_30d_ago IS NOT NULL)))
  WITH NO DATA;


--
-- Name: user_identities; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.user_identities (
    id integer NOT NULL,
    user_id uuid NOT NULL,
    provider character varying(20) NOT NULL,
    provider_user_id character varying(255) NOT NULL,
    display_name character varying(255),
    email character varying(255),
    avatar_url text,
    created_at timestamp without time zone DEFAULT now() NOT NULL,
    updated_at timestamp without time zone DEFAULT now() NOT NULL
);


--
-- Name: user_identities_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.user_identities_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: user_identities_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.user_identities_id_seq OWNED BY public.user_identities.id;


--
-- Name: user_privacy_settings; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.user_privacy_settings (
    account_id text NOT NULL,
    profile_hidden boolean DEFAULT false NOT NULL,
    hidden_sections text[] DEFAULT '{}'::text[] NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: users; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.users (
    id uuid DEFAULT public.gen_random_uuid() NOT NULL,
    display_name character varying(255),
    email character varying(255),
    avatar_url text,
    created_at timestamp without time zone DEFAULT now() NOT NULL,
    updated_at timestamp without time zone DEFAULT now() NOT NULL
);


--
-- Name: veteran_characters; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.veteran_characters (
    account_id text NOT NULL,
    trained_chara_id bigint NOT NULL,
    card_id integer,
    scenario_id integer,
    route_id integer,
    rarity integer,
    succession_trained_chara_id_1 bigint,
    succession_trained_chara_id_2 bigint,
    succession_num integer,
    speed integer,
    stamina integer,
    power integer,
    wiz integer,
    guts integer,
    fans integer,
    rank_score bigint,
    rank integer,
    chara_grade integer,
    talent_level integer,
    running_style integer,
    race_cloth_id integer,
    nickname_id integer,
    wins integer,
    proper_ground_turf integer,
    proper_ground_dirt integer,
    proper_running_style_nige integer,
    proper_running_style_senko integer,
    proper_running_style_sashi integer,
    proper_running_style_oikomi integer,
    proper_distance_short integer,
    proper_distance_mile integer,
    proper_distance_middle integer,
    proper_distance_long integer,
    skill_array jsonb DEFAULT '[]'::jsonb NOT NULL,
    support_card_list jsonb DEFAULT '[]'::jsonb NOT NULL,
    factor_info_array jsonb DEFAULT '[]'::jsonb NOT NULL,
    win_saddle_id_array jsonb DEFAULT '[]'::jsonb NOT NULL,
    register_time timestamp with time zone,
    create_time timestamp with time zone,
    ingested_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    succession_chara_array jsonb DEFAULT '[]'::jsonb NOT NULL,
    id uuid DEFAULT gen_random_uuid() NOT NULL
);


--
-- Name: veteran_pins; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.veteran_pins (
    account_id text NOT NULL,
    trained_chara_id bigint NOT NULL,
    pinned_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: viewer_activity_daily; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.viewer_activity_daily (
    viewer_id bigint NOT NULL,
    day date NOT NULL,
    active_seconds integer NOT NULL,
    careers integer NOT NULL,
    fan_gain bigint NOT NULL,
    sessions integer NOT NULL,
    longest_session_sec integer NOT NULL,
    distinct_hours smallint NOT NULL
)
WITH (autovacuum_vacuum_scale_factor='0.01', autovacuum_vacuum_threshold='10000', autovacuum_analyze_scale_factor='0.02', autovacuum_analyze_threshold='10000', autovacuum_vacuum_insert_scale_factor='0.02', autovacuum_vacuum_insert_threshold='10000');


--
-- Name: viewer_activity_heatmap; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.viewer_activity_heatmap (
    viewer_id bigint NOT NULL,
    dow smallint NOT NULL,
    hour smallint NOT NULL,
    active_seconds integer NOT NULL,
    careers integer NOT NULL
)
WITH (autovacuum_vacuum_scale_factor='0.01', autovacuum_vacuum_threshold='10000', autovacuum_analyze_scale_factor='0.02', autovacuum_analyze_threshold='10000', autovacuum_vacuum_insert_scale_factor='0.02', autovacuum_vacuum_insert_threshold='10000');


--
-- Name: viewer_short_career_snapshots; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.viewer_short_career_snapshots (
    viewer_id bigint NOT NULL,
    rank smallint NOT NULL,
    total_count integer NOT NULL,
    snapshot_id bigint NOT NULL,
    circle_id bigint NOT NULL,
    snapshot_time timestamp with time zone NOT NULL,
    previous_snapshot_id bigint NOT NULL,
    previous_snapshot_time timestamp with time zone NOT NULL,
    previous_snapshot_fans bigint NOT NULL,
    current_fans bigint NOT NULL,
    fan_gain bigint NOT NULL,
    snapshot_gap_seconds integer NOT NULL,
    previous_career_snapshot_time timestamp with time zone NOT NULL,
    previous_career_gap_seconds integer NOT NULL,
    career_length_seconds integer NOT NULL,
    fans_per_minute double precision NOT NULL,
    short_training_score double precision NOT NULL,
    is_high_fan_short boolean NOT NULL,
    prior_snapshots jsonb DEFAULT '[]'::jsonb NOT NULL,
    next_snapshots jsonb DEFAULT '[]'::jsonb NOT NULL
)
WITH (autovacuum_vacuum_insert_scale_factor='0.02', autovacuum_vacuum_insert_threshold='10000', autovacuum_vacuum_scale_factor='0.02', autovacuum_vacuum_threshold='500', autovacuum_analyze_scale_factor='0.05', autovacuum_analyze_threshold='500');


--
-- Name: viewer_suspicion_scores; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.viewer_suspicion_scores (
    viewer_id bigint NOT NULL,
    first_seen timestamp with time zone NOT NULL,
    last_seen timestamp with time zone NOT NULL,
    days_observed integer NOT NULL,
    days_active integer NOT NULL,
    total_active_seconds bigint NOT NULL,
    total_fan_gain bigint NOT NULL,
    total_careers integer NOT NULL,
    careers_per_active_hour double precision NOT NULL,
    avg_career_length_last20_seconds double precision NOT NULL,
    career_length_buckets integer[] DEFAULT '{}'::integer[] NOT NULL,
    fans_per_active_minute double precision NOT NULL,
    peak_fans_per_minute double precision NOT NULL,
    max_daily_active_seconds integer NOT NULL,
    max_daily_careers integer NOT NULL,
    max_session_seconds integer NOT NULL,
    days_over_16h integer NOT NULL,
    days_over_20h integer NOT NULL,
    distinct_weekly_hour_buckets smallint NOT NULL,
    flag_no_sleep boolean NOT NULL,
    flag_extreme_session boolean NOT NULL,
    flag_inhuman_career_rate boolean NOT NULL,
    flag_247 boolean NOT NULL,
    flag_marathon boolean NOT NULL,
    suspicion_score integer NOT NULL,
    refreshed_at timestamp with time zone DEFAULT now() NOT NULL,
    trainer_name text,
    circle_id bigint,
    circle_name text,
    circle_monthly_rank integer,
    short_high_fan_careers integer DEFAULT 0 NOT NULL,
    short_fan_gain_score double precision DEFAULT 0 NOT NULL,
    short_fan_gain_score_buckets double precision[] DEFAULT '{}'::double precision[] NOT NULL,
    short_career_avg_fan_gain double precision DEFAULT 0 NOT NULL,
    short_career_p50_fan_gain double precision DEFAULT 0 NOT NULL,
    short_career_p90_fan_gain double precision DEFAULT 0 NOT NULL,
    short_career_p95_fan_gain double precision DEFAULT 0 NOT NULL,
    short_career_max_fan_gain double precision DEFAULT 0 NOT NULL,
    recent_fan_gain_3d bigint DEFAULT 0 NOT NULL,
    baseline_fan_gain_14d bigint DEFAULT 0 NOT NULL,
    recent_fans_per_day double precision DEFAULT 0 NOT NULL,
    baseline_fans_per_day double precision DEFAULT 0 NOT NULL,
    fan_gain_spike_ratio double precision DEFAULT 0 NOT NULL,
    behavior_change_score double precision DEFAULT 0 NOT NULL,
    reset_recovery_windows integer DEFAULT 0 NOT NULL,
    reset_breaks integer DEFAULT 0 NOT NULL,
    max_reset_recovery_seconds integer DEFAULT 0 NOT NULL,
    reset_break_score double precision DEFAULT 0 NOT NULL,
    probe_score double precision DEFAULT 0 NOT NULL,
    probe_metrics jsonb DEFAULT '{}'::jsonb NOT NULL,
    career_rate_sample_count integer DEFAULT 0 NOT NULL,
    career_rate_sample_seconds bigint DEFAULT 0 NOT NULL,
    career_rate_breakdown jsonb DEFAULT '{}'::jsonb NOT NULL,
    avg_careers_per_day double precision DEFAULT 0 NOT NULL,
    high_fan_rate_windows integer DEFAULT 0 NOT NULL,
    high_fan_rate_total_fan_gain bigint DEFAULT 0 NOT NULL,
    high_fan_rate_total_seconds integer DEFAULT 0 NOT NULL
)
WITH (autovacuum_vacuum_insert_scale_factor='0.02', autovacuum_vacuum_insert_threshold='10000', autovacuum_vacuum_scale_factor='0.01', autovacuum_vacuum_threshold='500', autovacuum_analyze_scale_factor='0.02', autovacuum_analyze_threshold='500');


--
-- Name: viewer_top_sessions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.viewer_top_sessions (
    viewer_id bigint NOT NULL,
    rank smallint NOT NULL,
    started_at timestamp with time zone NOT NULL,
    ended_at timestamp with time zone NOT NULL,
    duration_seconds integer NOT NULL,
    active_seconds integer NOT NULL,
    idle_seconds integer NOT NULL,
    careers integer NOT NULL,
    fan_gain bigint NOT NULL,
    day date,
    session_count integer DEFAULT 0 NOT NULL,
    longest_session_sec integer DEFAULT 0 NOT NULL,
    distinct_hours smallint DEFAULT 0 NOT NULL,
    sessions jsonb DEFAULT '[]'::jsonb NOT NULL
)
WITH (autovacuum_vacuum_scale_factor='0.01', autovacuum_vacuum_threshold='10000', autovacuum_analyze_scale_factor='0.02', autovacuum_analyze_threshold='10000', autovacuum_vacuum_insert_scale_factor='0.02', autovacuum_vacuum_insert_threshold='10000');


--
-- Name: votes; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.votes (
    id integer NOT NULL,
    record_id uuid NOT NULL,
    user_ip inet NOT NULL,
    vote_type character varying(10) NOT NULL,
    created_at timestamp with time zone DEFAULT now(),
    CONSTRAINT votes_vote_type_check CHECK (((vote_type)::text = ANY (ARRAY[('up'::character varying)::text, ('down'::character varying)::text])))
);


--
-- Name: votes_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.votes_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: votes_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.votes_id_seq OWNED BY public.votes.id;


--
-- Name: api_key_shadow_events id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.api_key_shadow_events ALTER COLUMN id SET DEFAULT nextval('public.api_key_shadow_events_id_seq'::regclass);


--
-- Name: circle_member_fan_snapshots id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.circle_member_fan_snapshots ALTER COLUMN id SET DEFAULT nextval('public.circle_member_fan_snapshots_id_seq'::regclass);


--
-- Name: circle_member_fans_monthly id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.circle_member_fans_monthly ALTER COLUMN id SET DEFAULT nextval('public.circle_member_fans_monthly_id_seq'::regclass);


--
-- Name: daily_stats id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.daily_stats ALTER COLUMN id SET DEFAULT nextval('public.daily_stats_id_seq'::regclass);


--
-- Name: inheritance inheritance_id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.inheritance ALTER COLUMN inheritance_id SET DEFAULT nextval('public.inheritance_id_seq'::regclass);


--
-- Name: linked_accounts id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.linked_accounts ALTER COLUMN id SET DEFAULT nextval('public.linked_accounts_id_seq'::regclass);


--
-- Name: master_versions id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.master_versions ALTER COLUMN id SET DEFAULT nextval('public.master_versions_id_seq'::regclass);


--
-- Name: partner_inheritance id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.partner_inheritance ALTER COLUMN id SET DEFAULT nextval('public.partner_inheritance_id_seq'::regclass);


--
-- Name: task_attempts id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.task_attempts ALTER COLUMN id SET DEFAULT nextval('public.task_attempts_id_seq'::regclass);


--
-- Name: tasks id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.tasks ALTER COLUMN id SET DEFAULT nextval('public.tasks_id_seq'::regclass);


--
-- Name: team_stadium id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.team_stadium ALTER COLUMN id SET DEFAULT nextval('public.team_stadium_id_seq'::regclass);


--
-- Name: team_stadium_characters id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.team_stadium_characters ALTER COLUMN id SET DEFAULT nextval('public.team_stadium_characters_id_seq'::regclass);


--
-- Name: user_bookmarks id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_bookmarks ALTER COLUMN id SET DEFAULT nextval('public.user_bookmarks_id_seq'::regclass);


--
-- Name: user_identities id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_identities ALTER COLUMN id SET DEFAULT nextval('public.user_identities_id_seq'::regclass);


--
-- Name: votes id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.votes ALTER COLUMN id SET DEFAULT nextval('public.votes_id_seq'::regclass);


--
-- Name: api_key_client_usage api_key_client_usage_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.api_key_client_usage
    ADD CONSTRAINT api_key_client_usage_pkey PRIMARY KEY (api_key_id, date, client_ip, user_agent);


--
-- Name: api_key_shadow_events api_key_shadow_events_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.api_key_shadow_events
    ADD CONSTRAINT api_key_shadow_events_pkey PRIMARY KEY (id);


--
-- Name: api_key_usage api_key_usage_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.api_key_usage
    ADD CONSTRAINT api_key_usage_pkey PRIMARY KEY (api_key_id, endpoint, date);


--
-- Name: api_keys api_keys_key_hash_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.api_keys
    ADD CONSTRAINT api_keys_key_hash_key UNIQUE (key_hash);


--
-- Name: api_keys api_keys_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.api_keys
    ADD CONSTRAINT api_keys_pkey PRIMARY KEY (id);


--
-- Name: automation_attestations automation_attestations_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.automation_attestations
    ADD CONSTRAINT automation_attestations_pkey PRIMARY KEY (account_hash);


--
-- Name: blue_factors blue_factors_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.blue_factors
    ADD CONSTRAINT blue_factors_pkey PRIMARY KEY (record_id, factor_type);


--
-- Name: bookmark_content_hash_backfill_queue bookmark_content_hash_backfill_queue_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.bookmark_content_hash_backfill_queue
    ADD CONSTRAINT bookmark_content_hash_backfill_queue_pkey PRIMARY KEY (account_id);


--
-- Name: borrow_interaction_buckets borrow_interaction_buckets_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.borrow_interaction_buckets
    ADD CONSTRAINT borrow_interaction_buckets_pkey PRIMARY KEY (trainer_id, inheritance_id, support_card_id, interaction_type, actor_hash, bucket_start);


--
-- Name: borrow_interaction_buckets_v2 borrow_interaction_buckets_v2_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.borrow_interaction_buckets_v2
    ADD CONSTRAINT borrow_interaction_buckets_v2_pkey PRIMARY KEY (trainer_id, borrow_key, interaction_type, actor_hash, bucket_start);


--
-- Name: borrow_interaction_totals borrow_interaction_totals_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.borrow_interaction_totals
    ADD CONSTRAINT borrow_interaction_totals_pkey PRIMARY KEY (trainer_id, inheritance_id, support_card_id);


--
-- Name: borrow_interaction_totals_v2 borrow_interaction_totals_v2_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.borrow_interaction_totals_v2
    ADD CONSTRAINT borrow_interaction_totals_v2_pkey PRIMARY KEY (trainer_id, borrow_key);


--
-- Name: borrow_interaction_trends borrow_interaction_trends_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.borrow_interaction_trends
    ADD CONSTRAINT borrow_interaction_trends_pkey PRIMARY KEY (trend_date, trainer_id, borrow_key);


--
-- Name: carat_plan_shares carat_plan_shares_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.carat_plan_shares
    ADD CONSTRAINT carat_plan_shares_pkey PRIMARY KEY (share_id);


--
-- Name: carat_plan_shares carat_plan_shares_user_id_plan_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.carat_plan_shares
    ADD CONSTRAINT carat_plan_shares_user_id_plan_id_key UNIQUE (user_id, plan_id);


--
-- Name: carat_planner_states carat_planner_states_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.carat_planner_states
    ADD CONSTRAINT carat_planner_states_pkey PRIMARY KEY (user_id);


--
-- Name: cheat_analysis_meta cheat_analysis_meta_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.cheat_analysis_meta
    ADD CONSTRAINT cheat_analysis_meta_pkey PRIMARY KEY (id);


--
-- Name: circle_member_fan_snapshots circle_member_fan_snapshots_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.circle_member_fan_snapshots
    ADD CONSTRAINT circle_member_fan_snapshots_pkey PRIMARY KEY (id);


--
-- Name: circle_member_fans_monthly circle_member_fans_monthly_circle_id_viewer_id_year_month_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.circle_member_fans_monthly
    ADD CONSTRAINT circle_member_fans_monthly_circle_id_viewer_id_year_month_key UNIQUE (circle_id, viewer_id, year, month);


--
-- Name: circle_member_fans_monthly circle_member_fans_monthly_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.circle_member_fans_monthly
    ADD CONSTRAINT circle_member_fans_monthly_pkey PRIMARY KEY (id);


--
-- Name: circle_ranks_monthly_archive circle_ranks_monthly_archive_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.circle_ranks_monthly_archive
    ADD CONSTRAINT circle_ranks_monthly_archive_pkey PRIMARY KEY (circle_id, year, month);


--
-- Name: circles circles_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.circles
    ADD CONSTRAINT circles_pkey PRIMARY KEY (circle_id);


--
-- Name: companion_sessions companion_sessions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.companion_sessions
    ADD CONSTRAINT companion_sessions_pkey PRIMARY KEY (session_id);


--
-- Name: companion_sessions companion_sessions_token_hash_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.companion_sessions
    ADD CONSTRAINT companion_sessions_token_hash_key UNIQUE (token_hash);


--
-- Name: companion_sync_prefs companion_sync_prefs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.companion_sync_prefs
    ADD CONSTRAINT companion_sync_prefs_pkey PRIMARY KEY (account_id);


--
-- Name: daily_stats daily_stats_date_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.daily_stats
    ADD CONSTRAINT daily_stats_date_key UNIQUE (date);


--
-- Name: daily_stats daily_stats_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.daily_stats
    ADD CONSTRAINT daily_stats_pkey PRIMARY KEY (id);


--
-- Name: daily_visitor_counters daily_visitor_counters_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.daily_visitor_counters
    ADD CONSTRAINT daily_visitor_counters_pkey PRIMARY KEY (date);


--
-- Name: event_ranking_snapshots event_ranking_snapshots_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.event_ranking_snapshots
    ADD CONSTRAINT event_ranking_snapshots_pkey PRIMARY KEY (region, event_type, event_id, board_key, viewer_id);


--
-- Name: friendlist_reports friendlist_reports_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.friendlist_reports
    ADD CONSTRAINT friendlist_reports_pkey PRIMARY KEY (trainer_id);


--
-- Name: inheritance inheritance_account_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.inheritance
    ADD CONSTRAINT inheritance_account_id_key UNIQUE (account_id);


--
-- Name: inheritance inheritance_account_id_unique; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.inheritance
    ADD CONSTRAINT inheritance_account_id_unique UNIQUE (account_id);


--
-- Name: inheritance inheritance_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.inheritance
    ADD CONSTRAINT inheritance_pkey PRIMARY KEY (inheritance_id);


--
-- Name: inheritance_records inheritance_records_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.inheritance_records
    ADD CONSTRAINT inheritance_records_pkey PRIMARY KEY (id);


--
-- Name: linked_accounts linked_accounts_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.linked_accounts
    ADD CONSTRAINT linked_accounts_pkey PRIMARY KEY (id);


--
-- Name: linked_accounts linked_accounts_user_id_account_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.linked_accounts
    ADD CONSTRAINT linked_accounts_user_id_account_id_key UNIQUE (user_id, account_id);


--
-- Name: loh_ranking_borders loh_ranking_borders_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.loh_ranking_borders
    ADD CONSTRAINT loh_ranking_borders_pkey PRIMARY KEY (region, heroes_id, ranking_range_id, observed_bucket);


--
-- Name: loh_ranking_entries loh_ranking_entries_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.loh_ranking_entries
    ADD CONSTRAINT loh_ranking_entries_pkey PRIMARY KEY (region, heroes_id, viewer_id, snapshot_id);


--
-- Name: master_versions master_versions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.master_versions
    ADD CONSTRAINT master_versions_pkey PRIMARY KEY (id);


--
-- Name: partner_inheritance partner_inheritance_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.partner_inheritance
    ADD CONSTRAINT partner_inheritance_pkey PRIMARY KEY (id);


--
-- Name: partner_inheritance partner_inheritance_user_id_account_id_content_hash_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.partner_inheritance
    ADD CONSTRAINT partner_inheritance_user_id_account_id_content_hash_key UNIQUE (user_id, account_id, content_hash);


--
-- Name: pink_factors pink_factors_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.pink_factors
    ADD CONSTRAINT pink_factors_pkey PRIMARY KEY (record_id, factor_type);


--
-- Name: race_replays race_replays_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.race_replays
    ADD CONSTRAINT race_replays_pkey PRIMARY KEY (replay_id);


--
-- Name: race_replays race_replays_share_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.race_replays
    ADD CONSTRAINT race_replays_share_id_key UNIQUE (share_id);


--
-- Name: shadowed_ips shadowed_ips_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.shadowed_ips
    ADD CONSTRAINT shadowed_ips_pkey PRIMARY KEY (client_ip);


--
-- Name: support_card support_card_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.support_card
    ADD CONSTRAINT support_card_pkey PRIMARY KEY (account_id, support_card_id);


--
-- Name: support_card_records support_card_records_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.support_card_records
    ADD CONSTRAINT support_card_records_pkey PRIMARY KEY (id);


--
-- Name: task_attempts task_attempts_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.task_attempts
    ADD CONSTRAINT task_attempts_pkey PRIMARY KEY (id);


--
-- Name: tasks tasks_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.tasks
    ADD CONSTRAINT tasks_pkey PRIMARY KEY (id);


--
-- Name: team_stadium_characters team_stadium_characters_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.team_stadium_characters
    ADD CONSTRAINT team_stadium_characters_pkey PRIMARY KEY (id);


--
-- Name: team_stadium_characters team_stadium_characters_trainer_id_distance_type_member_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.team_stadium_characters
    ADD CONSTRAINT team_stadium_characters_trainer_id_distance_type_member_id_key UNIQUE (trainer_id, distance_type, member_id);


--
-- Name: team_stadium team_stadium_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.team_stadium
    ADD CONSTRAINT team_stadium_pkey PRIMARY KEY (id);


--
-- Name: team_stadium team_stadium_trainer_id_distance_type_member_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.team_stadium
    ADD CONSTRAINT team_stadium_trainer_id_distance_type_member_id_key UNIQUE (trainer_id, distance_type, member_id);


--
-- Name: trainer_achievements trainer_achievements_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trainer_achievements
    ADD CONSTRAINT trainer_achievements_pkey PRIMARY KEY (account_id, kind, item_id);


--
-- Name: trainer_cm_chara_stats trainer_cm_chara_stats_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trainer_cm_chara_stats
    ADD CONSTRAINT trainer_cm_chara_stats_pkey PRIMARY KEY (account_id, cm_id, trained_chara_id);


--
-- Name: trainer_cm_results trainer_cm_results_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trainer_cm_results
    ADD CONSTRAINT trainer_cm_results_pkey PRIMARY KEY (account_id, cm_id, round_no);


--
-- Name: trainer_copies trainer_copies_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trainer_copies
    ADD CONSTRAINT trainer_copies_pkey PRIMARY KEY (trainer_id);


--
-- Name: trainer_event_records trainer_event_records_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trainer_event_records
    ADD CONSTRAINT trainer_event_records_pkey PRIMARY KEY (account_id, event_type, event_id);


--
-- Name: trainer_gacha_pulls trainer_gacha_pulls_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trainer_gacha_pulls
    ADD CONSTRAINT trainer_gacha_pulls_pkey PRIMARY KEY (account_id, pull_uid);


--
-- Name: trainer_loh_chara_stats trainer_loh_chara_stats_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trainer_loh_chara_stats
    ADD CONSTRAINT trainer_loh_chara_stats_pkey PRIMARY KEY (account_id, heroes_id, trained_chara_id);


--
-- Name: trainer_loh_results trainer_loh_results_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trainer_loh_results
    ADD CONSTRAINT trainer_loh_results_pkey PRIMARY KEY (account_id, heroes_id);


--
-- Name: trainer trainer_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trainer
    ADD CONSTRAINT trainer_pkey PRIMARY KEY (account_id);


--
-- Name: trainer_run_analytics_rollup trainer_run_analytics_rollup_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trainer_run_analytics_rollup
    ADD CONSTRAINT trainer_run_analytics_rollup_pkey PRIMARY KEY (account_id, scenario_id, run_mode);


--
-- Name: trainer_support_roster trainer_support_roster_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.trainer_support_roster
    ADD CONSTRAINT trainer_support_roster_pkey PRIMARY KEY (account_id, support_card_id);


--
-- Name: training_runs training_runs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.training_runs
    ADD CONSTRAINT training_runs_pkey PRIMARY KEY (run_id);


--
-- Name: training_runs training_runs_share_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.training_runs
    ADD CONSTRAINT training_runs_share_id_key UNIQUE (share_id);


--
-- Name: tt_cutoff_snapshots tt_cutoff_snapshots_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.tt_cutoff_snapshots
    ADD CONSTRAINT tt_cutoff_snapshots_pkey PRIMARY KEY (region, term_id, team_class, observed_bucket);


--
-- Name: unique_skills unique_skills_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.unique_skills
    ADD CONSTRAINT unique_skills_pkey PRIMARY KEY (record_id, skill_id);


--
-- Name: support_card_records unique_submission; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.support_card_records
    ADD CONSTRAINT unique_submission UNIQUE (trainer_id, card_id, limit_break);


--
-- Name: user_bookmarks user_bookmarks_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_bookmarks
    ADD CONSTRAINT user_bookmarks_pkey PRIMARY KEY (id);


--
-- Name: user_bookmarks user_bookmarks_user_id_account_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_bookmarks
    ADD CONSTRAINT user_bookmarks_user_id_account_id_key UNIQUE (user_id, account_id);


--
-- Name: user_fan_rankings_monthly_archive user_fan_rankings_monthly_archive_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_fan_rankings_monthly_archive
    ADD CONSTRAINT user_fan_rankings_monthly_archive_pkey PRIMARY KEY (year, month, viewer_id);


--
-- Name: user_identities user_identities_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_identities
    ADD CONSTRAINT user_identities_pkey PRIMARY KEY (id);


--
-- Name: user_identities user_identities_provider_provider_user_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_identities
    ADD CONSTRAINT user_identities_provider_provider_user_id_key UNIQUE (provider, provider_user_id);


--
-- Name: user_privacy_settings user_privacy_settings_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_privacy_settings
    ADD CONSTRAINT user_privacy_settings_pkey PRIMARY KEY (account_id);


--
-- Name: users users_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.users
    ADD CONSTRAINT users_pkey PRIMARY KEY (id);


--
-- Name: veteran_characters veteran_characters_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.veteran_characters
    ADD CONSTRAINT veteran_characters_pkey PRIMARY KEY (account_id, trained_chara_id);


--
-- Name: veteran_pins veteran_pins_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.veteran_pins
    ADD CONSTRAINT veteran_pins_pkey PRIMARY KEY (account_id, trained_chara_id);


--
-- Name: viewer_activity_daily viewer_activity_daily_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.viewer_activity_daily
    ADD CONSTRAINT viewer_activity_daily_pkey PRIMARY KEY (viewer_id, day);


--
-- Name: viewer_activity_heatmap viewer_activity_heatmap_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.viewer_activity_heatmap
    ADD CONSTRAINT viewer_activity_heatmap_pkey PRIMARY KEY (viewer_id, dow, hour);


--
-- Name: viewer_short_career_snapshots viewer_short_career_snapshots_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.viewer_short_career_snapshots
    ADD CONSTRAINT viewer_short_career_snapshots_pkey PRIMARY KEY (viewer_id, rank);


--
-- Name: viewer_suspicion_scores viewer_suspicion_scores_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.viewer_suspicion_scores
    ADD CONSTRAINT viewer_suspicion_scores_pkey PRIMARY KEY (viewer_id);


--
-- Name: viewer_top_sessions viewer_top_sessions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.viewer_top_sessions
    ADD CONSTRAINT viewer_top_sessions_pkey PRIMARY KEY (viewer_id, rank);


--
-- Name: votes votes_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.votes
    ADD CONSTRAINT votes_pkey PRIMARY KEY (id);


--
-- Name: votes votes_record_id_user_ip_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.votes
    ADD CONSTRAINT votes_record_id_user_ip_key UNIQUE (record_id, user_ip);


--
-- Name: circle_search_documents_circle_id_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX circle_search_documents_circle_id_idx ON public.circle_search_documents USING btree (circle_id);


--
-- Name: circle_search_documents_text_trgm_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX circle_search_documents_text_trgm_idx ON public.circle_search_documents USING gin (search_text public.gin_trgm_ops);


--
-- Name: idx_api_key_client_usage_date; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_api_key_client_usage_date ON public.api_key_client_usage USING btree (date);


--
-- Name: idx_api_key_client_usage_ip_date; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_api_key_client_usage_ip_date ON public.api_key_client_usage USING btree (client_ip, date);


--
-- Name: idx_api_key_shadow_events_api_key_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_api_key_shadow_events_api_key_id ON public.api_key_shadow_events USING btree (api_key_id) WHERE (api_key_id IS NOT NULL);


--
-- Name: idx_api_key_shadow_events_created_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_api_key_shadow_events_created_at ON public.api_key_shadow_events USING btree (created_at);


--
-- Name: idx_api_key_usage_date; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_api_key_usage_date ON public.api_key_usage USING btree (date);


--
-- Name: idx_api_keys_key_hash; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_api_keys_key_hash ON public.api_keys USING btree (key_hash);


--
-- Name: idx_api_keys_shadow_mode; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_api_keys_shadow_mode ON public.api_keys USING btree (id) WHERE (shadow_mode = true);


--
-- Name: idx_api_keys_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_api_keys_user_id ON public.api_keys USING btree (user_id);


--
-- Name: idx_api_keys_user_shadow; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_api_keys_user_shadow ON public.api_keys USING btree (user_id) WHERE (shadow_mode = true);


--
-- Name: idx_blue_factors_composite; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_blue_factors_composite ON public.blue_factors USING btree (factor_type, level, record_id);


--
-- Name: idx_blue_factors_record; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_blue_factors_record ON public.blue_factors USING btree (record_id);


--
-- Name: idx_blue_factors_type_level; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_blue_factors_type_level ON public.blue_factors USING btree (factor_type, level);


--
-- Name: idx_bookmark_content_hash_backfill_pending; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_bookmark_content_hash_backfill_pending ON public.bookmark_content_hash_backfill_queue USING btree (queued_at, account_id) WHERE (processed_at IS NULL);


--
-- Name: idx_borrow_interaction_buckets_actor_recent; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_borrow_interaction_buckets_actor_recent ON public.borrow_interaction_buckets USING btree (actor_hash, bucket_start DESC);


--
-- Name: idx_borrow_interaction_buckets_bucket_start; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_borrow_interaction_buckets_bucket_start ON public.borrow_interaction_buckets USING btree (bucket_start);


--
-- Name: idx_borrow_interaction_buckets_combo_recent; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_borrow_interaction_buckets_combo_recent ON public.borrow_interaction_buckets USING btree (trainer_id, inheritance_id, support_card_id, interaction_type, bucket_start DESC);


--
-- Name: idx_borrow_interaction_buckets_v2_bucket_start; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_borrow_interaction_buckets_v2_bucket_start ON public.borrow_interaction_buckets_v2 USING btree (bucket_start);


--
-- Name: idx_borrow_interaction_buckets_v2_combo_recent; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_borrow_interaction_buckets_v2_combo_recent ON public.borrow_interaction_buckets_v2 USING btree (trainer_id, borrow_key, interaction_type, bucket_start DESC);


--
-- Name: idx_borrow_interaction_totals_combo; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_borrow_interaction_totals_combo ON public.borrow_interaction_totals USING btree (inheritance_id, support_card_id, updated_at DESC);


--
-- Name: idx_borrow_interaction_totals_recent_copies; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_borrow_interaction_totals_recent_copies ON public.borrow_interaction_totals USING btree (last_copied_at DESC) WHERE (last_copied_at IS NOT NULL);


--
-- Name: idx_borrow_interaction_totals_recent_views; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_borrow_interaction_totals_recent_views ON public.borrow_interaction_totals USING btree (last_viewed_at DESC) WHERE (last_viewed_at IS NOT NULL);


--
-- Name: idx_borrow_interaction_totals_trainer; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_borrow_interaction_totals_trainer ON public.borrow_interaction_totals USING btree (trainer_id, updated_at DESC);


--
-- Name: idx_borrow_interaction_totals_trending; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_borrow_interaction_totals_trending ON public.borrow_interaction_totals USING btree (((view_count + (copy_count * 3))) DESC, updated_at DESC);


--
-- Name: idx_borrow_interaction_totals_v2_combo; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_borrow_interaction_totals_v2_combo ON public.borrow_interaction_totals_v2 USING btree (borrow_key, updated_at DESC);


--
-- Name: idx_borrow_interaction_totals_v2_trending; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_borrow_interaction_totals_v2_trending ON public.borrow_interaction_totals_v2 USING btree (copy_count DESC, view_count DESC, updated_at DESC);


--
-- Name: idx_borrow_interaction_trends_combo; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_borrow_interaction_trends_combo ON public.borrow_interaction_trends USING btree (trainer_id, borrow_key, trend_date DESC);


--
-- Name: idx_borrow_interaction_trends_recent; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_borrow_interaction_trends_recent ON public.borrow_interaction_trends USING btree (trend_date DESC, copy_count DESC, view_count DESC);


--
-- Name: idx_carat_plan_shares_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_carat_plan_shares_user_id ON public.carat_plan_shares USING btree (user_id);


--
-- Name: idx_circle_leader; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circle_leader ON public.circles USING btree (leader_viewer_id);


--
-- Name: idx_circle_live_ranks_id; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_circle_live_ranks_id ON public.circle_live_ranks USING btree (circle_id);


--
-- Name: idx_circle_live_ranks_rank; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circle_live_ranks_rank ON public.circle_live_ranks USING btree (live_rank);


--
-- Name: idx_circle_live_ranks_yesterday_rank; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circle_live_ranks_yesterday_rank ON public.circle_live_ranks USING btree (live_yesterday_rank);


--
-- Name: idx_circle_member_fans_circle_month; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circle_member_fans_circle_month ON public.circle_member_fans_monthly USING btree (circle_id, year, month);


--
-- Name: idx_circle_member_fans_member_month; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circle_member_fans_member_month ON public.circle_member_fans_monthly USING btree (viewer_id, year, month);


--
-- Name: idx_circle_member_fans_month; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circle_member_fans_month ON public.circle_member_fans_monthly USING btree (year, month);


--
-- Name: idx_circle_member_fans_search; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circle_member_fans_search ON public.circle_member_fans_monthly USING btree (circle_id, year, month);


--
-- Name: idx_circle_member_fans_viewer; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circle_member_fans_viewer ON public.circle_member_fans_monthly USING btree (viewer_id);


--
-- Name: idx_circle_member_fans_viewer_text; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circle_member_fans_viewer_text ON public.circle_member_fans_monthly USING btree (((viewer_id)::text));


--
-- Name: idx_circle_member_fans_viewer_text_month; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circle_member_fans_viewer_text_month ON public.circle_member_fans_monthly USING btree (((viewer_id)::text), year, month) INCLUDE (circle_id);


--
-- Name: idx_circle_member_fans_ym_circle; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circle_member_fans_ym_circle ON public.circle_member_fans_monthly USING btree (year, month, circle_id);


--
-- Name: idx_circle_ranks_archive_month_rank; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circle_ranks_archive_month_rank ON public.circle_ranks_monthly_archive USING btree (year, month, rank, circle_id);


--
-- Name: idx_circle_ranks_archive_name; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circle_ranks_archive_name ON public.circle_ranks_monthly_archive USING gin (circle_name public.gin_trgm_ops);


--
-- Name: idx_circle_updated; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circle_updated ON public.circles USING btree (last_updated);


--
-- Name: idx_circles_active_monthly_point; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circles_active_monthly_point ON public.circles USING btree (monthly_point DESC) WHERE ((archived = false) AND (monthly_point IS NOT NULL));


--
-- Name: idx_circles_last_live_update; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circles_last_live_update ON public.circles USING btree (last_live_update) WHERE ((live_rank IS NOT NULL) OR (live_points IS NOT NULL));


--
-- Name: idx_circles_leader_viewer_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circles_leader_viewer_id ON public.circles USING btree (leader_viewer_id);


--
-- Name: idx_circles_leader_viewer_text; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circles_leader_viewer_text ON public.circles USING btree (((leader_viewer_id)::text));


--
-- Name: idx_circles_list_filter; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circles_list_filter ON public.circles USING btree (last_updated, monthly_rank) WHERE ((archived IS NULL) OR (archived = false));


--
-- Name: idx_circles_live_points; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circles_live_points ON public.circles USING btree (live_points DESC NULLS LAST) WHERE ((archived IS NULL) OR (archived = false));


--
-- Name: idx_circles_live_rank; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circles_live_rank ON public.circles USING btree (live_rank) WHERE ((live_rank > 0) AND (live_points > 0) AND ((archived IS NULL) OR (archived = false)));


--
-- Name: idx_circles_name_trgm; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circles_name_trgm ON public.circles USING gin (name public.gin_trgm_ops);


--
-- Name: idx_circles_ranking_monthly; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circles_ranking_monthly ON public.circles USING btree (last_updated, monthly_point DESC) WHERE ((archived IS NULL) OR (archived = false));


--
-- Name: idx_circles_ranking_yesterday; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_circles_ranking_yesterday ON public.circles USING btree (last_updated, yesterday_points DESC) WHERE ((archived IS NULL) OR (archived = false));


--
-- Name: idx_companion_sessions_user_active; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_companion_sessions_user_active ON public.companion_sessions USING btree (user_id, created_at DESC) WHERE (revoked_at IS NULL);


--
-- Name: idx_companion_sessions_user_all; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_companion_sessions_user_all ON public.companion_sessions USING btree (user_id, created_at DESC);


--
-- Name: idx_daily_stats_date; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_daily_stats_date ON public.daily_stats USING btree (date);


--
-- Name: idx_daily_stats_date_performance; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_daily_stats_date_performance ON public.daily_stats USING btree (date DESC);


--
-- Name: idx_daily_visitor_counters_date; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_daily_visitor_counters_date ON public.daily_visitor_counters USING btree (date);


--
-- Name: idx_event_ranking_snapshots_rank; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_event_ranking_snapshots_rank ON public.event_ranking_snapshots USING btree (region, event_type, event_id, board_key, rank);


--
-- Name: idx_fan_snapshots_circle_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_fan_snapshots_circle_time ON public.circle_member_fan_snapshots USING btree (circle_id, snapshot_time DESC);


--
-- Name: idx_fan_snapshots_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_fan_snapshots_time ON public.circle_member_fan_snapshots USING btree (snapshot_time DESC);


--
-- Name: idx_fan_snapshots_viewer_ids_gin; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_fan_snapshots_viewer_ids_gin ON public.circle_member_fan_snapshots USING gin (viewer_ids);


--
-- Name: idx_friendlist_reports_reported_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_friendlist_reports_reported_at ON public.friendlist_reports USING btree (reported_at);


--
-- Name: idx_friendlist_reports_trainer; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_friendlist_reports_trainer ON public.friendlist_reports USING btree (trainer_id);


--
-- Name: idx_inheritance_account_default_affinity; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_account_default_affinity ON public.inheritance USING btree (account_id, ((base_affinity + race_affinity)) DESC);


--
-- Name: idx_inheritance_account_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_account_id ON public.inheritance USING btree (account_id) WHERE (inheritance_id IS NOT NULL);


--
-- Name: idx_inheritance_account_rarity_win; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_account_rarity_win ON public.inheritance USING btree (account_id, parent_rarity DESC, win_count DESC, white_count DESC);


--
-- Name: idx_inheritance_account_wins; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_account_wins ON public.inheritance USING btree (account_id, win_count DESC, parent_rank DESC);


--
-- Name: idx_inheritance_affinity_default; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_affinity_default ON public.inheritance USING btree (((COALESCE(base_affinity, 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_blue_sparks; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_blue_sparks ON public.inheritance USING gin (blue_sparks);


--
-- Name: idx_inheritance_blue_sparks_gin; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_blue_sparks_gin ON public.inheritance USING gin (blue_sparks public.gin__int_ops);


--
-- Name: idx_inheritance_blue_stars_sum; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_blue_stars_sum ON public.inheritance USING btree (blue_stars_sum);


--
-- Name: idx_inheritance_default_affinity; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_default_affinity ON public.inheritance USING btree (((COALESCE(base_affinity, 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_filter_composite; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_filter_composite ON public.inheritance USING btree (parent_rarity DESC, win_count DESC, white_count DESC, main_white_count DESC);


--
-- Name: idx_inheritance_green_sparks; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_green_sparks ON public.inheritance USING gin (green_sparks);


--
-- Name: idx_inheritance_green_sparks_gin; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_green_sparks_gin ON public.inheritance USING gin (green_sparks public.gin__int_ops);


--
-- Name: idx_inheritance_green_stars_sum; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_green_stars_sum ON public.inheritance USING btree (green_stars_sum);


--
-- Name: idx_inheritance_left_chara; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_left_chara ON public.inheritance USING btree (left_chara_id);


--
-- Name: idx_inheritance_main_blue_factors; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_main_blue_factors ON public.inheritance USING btree (main_blue_factors);


--
-- Name: idx_inheritance_main_chara; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_main_chara ON public.inheritance USING btree (main_chara_id);


--
-- Name: idx_inheritance_main_chara_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_main_chara_id ON public.inheritance USING btree (main_chara_id);


--
-- Name: idx_inheritance_main_chara_id_hash; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_main_chara_id_hash ON public.inheritance USING hash (main_chara_id);


--
-- Name: idx_inheritance_main_character; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_main_character ON public.inheritance_records USING btree (main_character_id);


--
-- Name: idx_inheritance_main_green_factors; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_main_green_factors ON public.inheritance USING btree (main_green_factors);


--
-- Name: idx_inheritance_main_parent_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_main_parent_id ON public.inheritance USING btree (main_parent_id);


--
-- Name: idx_inheritance_main_pink_factors; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_main_pink_factors ON public.inheritance USING btree (main_pink_factors);


--
-- Name: idx_inheritance_main_white_factors_gin; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_main_white_factors_gin ON public.inheritance USING gin (main_white_factors public.gin__int_ops);


--
-- Name: idx_inheritance_parent_left_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_parent_left_id ON public.inheritance USING btree (parent_left_id);


--
-- Name: idx_inheritance_parent_rank; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_parent_rank ON public.inheritance USING btree (parent_rank);


--
-- Name: idx_inheritance_parent_rarity; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_parent_rarity ON public.inheritance USING btree (parent_rarity);


--
-- Name: idx_inheritance_parent_right_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_parent_right_id ON public.inheritance USING btree (parent_right_id);


--
-- Name: idx_inheritance_parents; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_parents ON public.inheritance_records USING btree (parent1_id, parent2_id);


--
-- Name: idx_inheritance_pink_sparks; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_pink_sparks ON public.inheritance USING gin (pink_sparks);


--
-- Name: idx_inheritance_pink_sparks_gin; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_pink_sparks_gin ON public.inheritance USING gin (pink_sparks public.gin__int_ops);


--
-- Name: idx_inheritance_pink_stars_sum; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_pink_stars_sum ON public.inheritance USING btree (pink_stars_sum);


--
-- Name: idx_inheritance_race_affinity; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_race_affinity ON public.inheritance USING btree (race_affinity DESC NULLS LAST);


--
-- Name: idx_inheritance_right_chara; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_right_chara ON public.inheritance USING btree (right_chara_id);


--
-- Name: idx_inheritance_search; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_search ON public.inheritance USING btree (account_id, main_parent_id, parent_left_id, parent_right_id);


--
-- Name: idx_inheritance_submitted; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_submitted ON public.inheritance_records USING btree (submitted_at DESC);


--
-- Name: idx_inheritance_total_affinity_1001; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1001 ON public.inheritance USING btree (((COALESCE(affinity_scores[1], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1002; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1002 ON public.inheritance USING btree (((COALESCE(affinity_scores[2], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1003; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1003 ON public.inheritance USING btree (((COALESCE(affinity_scores[3], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1004; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1004 ON public.inheritance USING btree (((COALESCE(affinity_scores[4], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1005; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1005 ON public.inheritance USING btree (((COALESCE(affinity_scores[5], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1006; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1006 ON public.inheritance USING btree (((COALESCE(affinity_scores[6], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1007; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1007 ON public.inheritance USING btree (((COALESCE(affinity_scores[7], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1008; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1008 ON public.inheritance USING btree (((COALESCE(affinity_scores[8], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1009; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1009 ON public.inheritance USING btree (((COALESCE(affinity_scores[9], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1010; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1010 ON public.inheritance USING btree (((COALESCE(affinity_scores[10], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1011; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1011 ON public.inheritance USING btree (((COALESCE(affinity_scores[11], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1012; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1012 ON public.inheritance USING btree (((COALESCE(affinity_scores[12], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1013; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1013 ON public.inheritance USING btree (((COALESCE(affinity_scores[13], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1014; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1014 ON public.inheritance USING btree (((COALESCE(affinity_scores[14], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1015; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1015 ON public.inheritance USING btree (((COALESCE(affinity_scores[15], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1016; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1016 ON public.inheritance USING btree (((COALESCE(affinity_scores[16], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1017; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1017 ON public.inheritance USING btree (((COALESCE(affinity_scores[17], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1018; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1018 ON public.inheritance USING btree (((COALESCE(affinity_scores[18], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1019; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1019 ON public.inheritance USING btree (((COALESCE(affinity_scores[19], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1020; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1020 ON public.inheritance USING btree (((COALESCE(affinity_scores[20], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1021; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1021 ON public.inheritance USING btree (((COALESCE(affinity_scores[21], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1022; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1022 ON public.inheritance USING btree (((COALESCE(affinity_scores[22], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1023; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1023 ON public.inheritance USING btree (((COALESCE(affinity_scores[23], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1024; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1024 ON public.inheritance USING btree (((COALESCE(affinity_scores[24], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1025; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1025 ON public.inheritance USING btree (((COALESCE(affinity_scores[25], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1026; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1026 ON public.inheritance USING btree (((COALESCE(affinity_scores[26], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1027; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1027 ON public.inheritance USING btree (((COALESCE(affinity_scores[27], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1028; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1028 ON public.inheritance USING btree (((COALESCE(affinity_scores[28], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1030; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1030 ON public.inheritance USING btree (((COALESCE(affinity_scores[30], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1032; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1032 ON public.inheritance USING btree (((COALESCE(affinity_scores[32], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1033; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1033 ON public.inheritance USING btree (((COALESCE(affinity_scores[33], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1034; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1034 ON public.inheritance USING btree (((COALESCE(affinity_scores[34], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1035; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1035 ON public.inheritance USING btree (((COALESCE(affinity_scores[35], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1037; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1037 ON public.inheritance USING btree (((COALESCE(affinity_scores[37], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1038; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1038 ON public.inheritance USING btree (((COALESCE(affinity_scores[38], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1039; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1039 ON public.inheritance USING btree (((COALESCE(affinity_scores[39], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1040; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1040 ON public.inheritance USING btree (((COALESCE(affinity_scores[40], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1041; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1041 ON public.inheritance USING btree (((COALESCE(affinity_scores[41], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1044; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1044 ON public.inheritance USING btree (((COALESCE(affinity_scores[44], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1045; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1045 ON public.inheritance USING btree (((COALESCE(affinity_scores[45], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1046; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1046 ON public.inheritance USING btree (((COALESCE(affinity_scores[46], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1048; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1048 ON public.inheritance USING btree (((COALESCE(affinity_scores[48], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1050; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1050 ON public.inheritance USING btree (((COALESCE(affinity_scores[50], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1051; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1051 ON public.inheritance USING btree (((COALESCE(affinity_scores[51], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1052; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1052 ON public.inheritance USING btree (((COALESCE(affinity_scores[52], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1056; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1056 ON public.inheritance USING btree (((COALESCE(affinity_scores[56], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1058; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1058 ON public.inheritance USING btree (((COALESCE(affinity_scores[58], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1059; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1059 ON public.inheritance USING btree (((COALESCE(affinity_scores[59], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1060; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1060 ON public.inheritance USING btree (((COALESCE(affinity_scores[60], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1061; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1061 ON public.inheritance USING btree (((COALESCE(affinity_scores[61], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1068; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1068 ON public.inheritance USING btree (((COALESCE(affinity_scores[68], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1069; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1069 ON public.inheritance USING btree (((COALESCE(affinity_scores[69], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_total_affinity_1071; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_total_affinity_1071 ON public.inheritance USING btree (((COALESCE(affinity_scores[71], 0) + COALESCE(race_affinity, 0))) DESC);


--
-- Name: idx_inheritance_trainer; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_trainer ON public.inheritance_records USING btree (trainer_id);


--
-- Name: idx_inheritance_trainer_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_trainer_id ON public.inheritance USING btree (account_id);


--
-- Name: idx_inheritance_verified; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_verified ON public.inheritance_records USING btree (verified);


--
-- Name: idx_inheritance_white_count; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_white_count ON public.inheritance USING btree (white_count DESC);


--
-- Name: idx_inheritance_white_sparks; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_white_sparks ON public.inheritance USING gin (white_sparks);


--
-- Name: idx_inheritance_white_sparks_gin; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_white_sparks_gin ON public.inheritance USING gin (white_sparks public.gin__int_ops);


--
-- Name: idx_inheritance_white_stars_sum; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_white_stars_sum ON public.inheritance USING btree (white_stars_sum);


--
-- Name: idx_inheritance_win_count; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_win_count ON public.inheritance USING btree (win_count DESC);


--
-- Name: idx_inheritance_win_count_desc; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_inheritance_win_count_desc ON public.inheritance USING btree (win_count DESC, account_id);


--
-- Name: idx_linked_accounts_account_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_linked_accounts_account_id ON public.linked_accounts USING btree (account_id);


--
-- Name: idx_linked_accounts_pending_token; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_linked_accounts_pending_token ON public.linked_accounts USING btree (verification_token) WHERE ((verification_status)::text = 'pending'::text);


--
-- Name: idx_linked_accounts_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_linked_accounts_status ON public.linked_accounts USING btree (verification_status);


--
-- Name: idx_linked_accounts_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_linked_accounts_user_id ON public.linked_accounts USING btree (user_id);


--
-- Name: idx_loh_ranking_entries_rank; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_loh_ranking_entries_rank ON public.loh_ranking_entries USING btree (region, heroes_id, rank);


--
-- Name: idx_partner_inheritance_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_partner_inheritance_user_id ON public.partner_inheritance USING btree (user_id);


--
-- Name: idx_pink_factors_composite; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_pink_factors_composite ON public.pink_factors USING btree (factor_type, level, record_id);


--
-- Name: idx_pink_factors_record; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_pink_factors_record ON public.pink_factors USING btree (record_id);


--
-- Name: idx_pink_factors_type_level; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_pink_factors_type_level ON public.pink_factors USING btree (factor_type, level);


--
-- Name: idx_race_replays_account_recorded; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_race_replays_account_recorded ON public.race_replays USING btree (account_id, recorded_at DESC);


--
-- Name: idx_race_replays_share_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_race_replays_share_id ON public.race_replays USING btree (share_id) WHERE (share_id IS NOT NULL);


--
-- Name: idx_shadowed_ips_expires_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_shadowed_ips_expires_at ON public.shadowed_ips USING btree (expires_at);


--
-- Name: idx_stats_counts_singleton; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_stats_counts_singleton ON public.stats_counts USING btree (singleton_key);


--
-- Name: idx_support_card_account_unique; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_support_card_account_unique ON public.support_card USING btree (account_id);


--
-- Name: idx_support_card_exp_desc_account; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_support_card_exp_desc_account ON public.support_card USING btree (experience DESC, account_id);


--
-- Name: idx_support_card_experience_account; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_support_card_experience_account ON public.support_card USING btree (experience DESC NULLS LAST, account_id);


--
-- Name: idx_support_card_filter; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_support_card_filter ON public.support_card USING btree (account_id, support_card_id, limit_break_count, experience);


--
-- Name: idx_support_card_id_lb_exp; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_support_card_id_lb_exp ON public.support_card USING btree (support_card_id, limit_break_count, experience DESC, account_id) WHERE (support_card_id IS NOT NULL);


--
-- Name: idx_support_card_records_card_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_support_card_records_card_id ON public.support_card_records USING btree (card_id);


--
-- Name: idx_support_card_records_limit_break; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_support_card_records_limit_break ON public.support_card_records USING btree (limit_break);


--
-- Name: idx_support_card_records_submitted_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_support_card_records_submitted_at ON public.support_card_records USING btree (submitted_at);


--
-- Name: idx_support_card_records_trainer_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_support_card_records_trainer_id ON public.support_card_records USING btree (trainer_id);


--
-- Name: idx_support_card_records_type_rarity; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_support_card_records_type_rarity ON public.support_card_records USING btree (card_type, rarity);


--
-- Name: idx_support_card_records_type_rarity_lb; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_support_card_records_type_rarity_lb ON public.support_card_records USING btree (card_type, rarity, limit_break);


--
-- Name: idx_support_card_records_upvotes; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_support_card_records_upvotes ON public.support_card_records USING btree (upvotes DESC);


--
-- Name: idx_task_attempts_account_recent; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_task_attempts_account_recent ON public.task_attempts USING btree (account_id, created_at DESC) WHERE (account_id IS NOT NULL);


--
-- Name: idx_task_attempts_created_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_task_attempts_created_at ON public.task_attempts USING btree (created_at DESC);


--
-- Name: idx_task_attempts_endpoint_recent; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_task_attempts_endpoint_recent ON public.task_attempts USING btree (endpoint, dialect, created_at DESC);


--
-- Name: idx_task_attempts_proxy_recent; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_task_attempts_proxy_recent ON public.task_attempts USING btree (proxy_label, created_at DESC) WHERE (proxy_label IS NOT NULL);


--
-- Name: idx_tasks_account_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_tasks_account_status ON public.tasks USING btree (account_id, status, updated_at);


--
-- Name: idx_tasks_active_unique; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_tasks_active_unique ON public.tasks USING btree (task_type, task_data) WHERE ((status)::text = ANY (ARRAY[('pending'::character varying)::text, ('processing'::character varying)::text]));


--
-- Name: idx_tasks_dedup; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_tasks_dedup ON public.tasks USING btree (task_type, status) WHERE ((status)::text = ANY (ARRAY[('pending'::character varying)::text, ('processing'::character varying)::text]));


--
-- Name: idx_tasks_friend_viewer_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_tasks_friend_viewer_id ON public.tasks USING btree (((task_data ->> 'friend_viewer_id'::text))) WHERE (((task_type)::text = 'friend/search'::text) AND ((status)::text = ANY (ARRAY[('pending'::character varying)::text, ('processing'::character varying)::text])));


--
-- Name: idx_tasks_management_claim_pending; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_tasks_management_claim_pending ON public.tasks USING btree (priority, created_at, id) WHERE (((status)::text = 'pending'::text) AND (((task_type)::text = ANY (ARRAY[('circle/ranking_top'::character varying)::text, ('circle/ranking_full'::character varying)::text])) OR (COALESCE((task_data ->> 'management_only'::text), 'false'::text) = 'true'::text)));


--
-- Name: idx_tasks_pending_claim; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_tasks_pending_claim ON public.tasks USING btree (priority, created_at, id) WHERE ((status)::text = 'pending'::text);


--
-- Name: idx_tasks_pending_priority; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_tasks_pending_priority ON public.tasks USING btree (priority, created_at) WHERE ((status)::text = 'pending'::text);


--
-- Name: idx_tasks_pending_priority_created_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_tasks_pending_priority_created_id ON public.tasks USING btree (priority, created_at, id) WHERE ((status)::text = 'pending'::text);


--
-- Name: idx_tasks_priority; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_tasks_priority ON public.tasks USING btree (priority DESC);


--
-- Name: idx_tasks_processing_stale; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_tasks_processing_stale ON public.tasks USING btree (updated_at, task_type) WHERE ((status)::text = 'processing'::text);


--
-- Name: idx_tasks_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_tasks_status ON public.tasks USING btree (status);


--
-- Name: idx_tasks_task_data_gin; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_tasks_task_data_gin ON public.tasks USING gin (task_data);


--
-- Name: idx_tasks_task_type_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_tasks_task_type_status ON public.tasks USING btree (task_type, status, priority, created_at, id);


--
-- Name: idx_tasks_updated_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_tasks_updated_status ON public.tasks USING btree (updated_at DESC) WHERE ((status)::text = 'completed'::text);


--
-- Name: idx_tasks_viral_friend_unique; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_tasks_viral_friend_unique ON public.tasks USING btree (task_type, ((task_data ->> 'friend_viewer_id'::text)), status) WHERE (((task_type)::text = 'friend/search'::text) AND ((status)::text = ANY (ARRAY[('pending'::character varying)::text, ('processing'::character varying)::text])));


--
-- Name: idx_tasks_worker_claim_pending; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_tasks_worker_claim_pending ON public.tasks USING btree (priority, created_at, id) WHERE (((status)::text = 'pending'::text) AND (NOT (((task_type)::text = ANY (ARRAY[('circle/ranking_top'::character varying)::text, ('circle/ranking_full'::character varying)::text])) OR (COALESCE((task_data ->> 'management_only'::text), 'false'::text) = 'true'::text))));


--
-- Name: idx_team_stadium_chara; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_team_stadium_chara ON public.team_stadium_characters USING btree (trained_chara_id);


--
-- Name: idx_team_stadium_creation; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_team_stadium_creation ON public.team_stadium_characters USING btree (creation_time);


--
-- Name: idx_team_stadium_distance; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_team_stadium_distance ON public.team_stadium_characters USING btree (distance_type);


--
-- Name: idx_team_stadium_factors_gin; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_team_stadium_factors_gin ON public.team_stadium_characters USING gin (((factors)::jsonb));


--
-- Name: idx_team_stadium_rank; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_team_stadium_rank ON public.team_stadium_characters USING btree (rank_score);


--
-- Name: idx_team_stadium_scenario; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_team_stadium_scenario ON public.team_stadium_characters USING btree (scenario_id);


--
-- Name: idx_team_stadium_skills_gin; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_team_stadium_skills_gin ON public.team_stadium_characters USING gin (((skills)::jsonb));


--
-- Name: idx_team_stadium_stats; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_team_stadium_stats ON public.team_stadium_characters USING btree (speed, power, stamina, wiz, guts);


--
-- Name: idx_team_stadium_style; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_team_stadium_style ON public.team_stadium_characters USING btree (running_style);


--
-- Name: idx_team_stadium_support_gin; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_team_stadium_support_gin ON public.team_stadium_characters USING gin (((support_cards)::jsonb));


--
-- Name: idx_team_stadium_trainer; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_team_stadium_trainer ON public.team_stadium_characters USING btree (trainer_id);


--
-- Name: idx_trainer_account_follower; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trainer_account_follower ON public.trainer USING btree (account_id, follower_num) WHERE ((follower_num IS NULL) OR (follower_num < 1000));


--
-- Name: idx_trainer_account_id_filtered; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trainer_account_id_filtered ON public.trainer USING btree (account_id) WHERE ((follower_num IS NULL) OR (follower_num < 1000));


--
-- Name: idx_trainer_circle; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trainer_circle ON public.trainer USING btree (circle_id);


--
-- Name: idx_trainer_cm_results_cm_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trainer_cm_results_cm_id ON public.trainer_cm_results USING btree (cm_id, league, final_rank);


--
-- Name: idx_trainer_deleted_or_banned; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trainer_deleted_or_banned ON public.trainer USING btree (is_deleted_or_banned, deleted_or_banned_at);


--
-- Name: idx_trainer_evaluation; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trainer_evaluation ON public.trainer USING btree (team_evaluation_point DESC);


--
-- Name: idx_trainer_follower_account_composite; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trainer_follower_account_composite ON public.trainer USING btree (account_id, follower_num) WHERE ((follower_num IS NULL) OR (follower_num < 1000));


--
-- Name: idx_trainer_follower_num; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trainer_follower_num ON public.trainer USING btree (follower_num) WHERE ((follower_num IS NULL) OR (follower_num < 1000));


--
-- Name: idx_trainer_gacha_pulls_account_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trainer_gacha_pulls_account_time ON public.trainer_gacha_pulls USING btree (account_id, pulled_at DESC);


--
-- Name: idx_trainer_gacha_pulls_banner; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trainer_gacha_pulls_banner ON public.trainer_gacha_pulls USING btree (account_id, banner_id);


--
-- Name: idx_trainer_last_updated; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trainer_last_updated ON public.trainer USING btree (last_updated);


--
-- Name: idx_trainer_name_trgm; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trainer_name_trgm ON public.trainer USING gin (name public.gin_trgm_ops);


--
-- Name: idx_trainer_updated; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trainer_updated ON public.trainer USING btree (last_updated);


--
-- Name: idx_trainers_follower_num; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_trainers_follower_num ON public.trainer USING btree (follower_num DESC);


--
-- Name: idx_training_runs_account_created; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_training_runs_account_created ON public.training_runs USING btree (account_id, created_at DESC);


--
-- Name: idx_training_runs_account_mode_created; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_training_runs_account_mode_created ON public.training_runs USING btree (account_id, run_mode, created_at DESC);


--
-- Name: idx_training_runs_compaction; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_training_runs_compaction ON public.training_runs USING btree (created_at, account_id) WHERE (((run_mode)::text = 'manual'::text) AND ((status)::text = 'completed'::text) AND (has_turn_log = true) AND (r2_archived_key IS NULL) AND ((r2_turns_prefix IS NOT NULL) OR (r2_key IS NOT NULL)));


--
-- Name: idx_training_runs_share_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_training_runs_share_id ON public.training_runs USING btree (share_id) WHERE (share_id IS NOT NULL);


--
-- Name: idx_tt_cutoff_snapshots_term; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_tt_cutoff_snapshots_term ON public.tt_cutoff_snapshots USING btree (region, term_id DESC, team_class, observed_bucket DESC);


--
-- Name: idx_ufr_alltime_circle_name; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_alltime_circle_name ON public.user_fan_rankings_alltime USING gin (circle_name public.gin_trgm_ops);


--
-- Name: idx_ufr_alltime_name; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_alltime_name ON public.user_fan_rankings_alltime USING gin (trainer_name public.gin_trgm_ops);


--
-- Name: idx_ufr_alltime_pk; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_ufr_alltime_pk ON public.user_fan_rankings_alltime USING btree (viewer_id);


--
-- Name: idx_ufr_alltime_rank; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_alltime_rank ON public.user_fan_rankings_alltime USING btree (rank);


--
-- Name: idx_ufr_alltime_rank_avg_day; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_alltime_rank_avg_day ON public.user_fan_rankings_alltime USING btree (rank_avg_day);


--
-- Name: idx_ufr_alltime_rank_avg_month; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_alltime_rank_avg_month ON public.user_fan_rankings_alltime USING btree (rank_avg_month);


--
-- Name: idx_ufr_alltime_rank_avg_week; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_alltime_rank_avg_week ON public.user_fan_rankings_alltime USING btree (rank_avg_week);


--
-- Name: idx_ufr_alltime_rank_total_fans; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_alltime_rank_total_fans ON public.user_fan_rankings_alltime USING btree (rank_total_fans);


--
-- Name: idx_ufr_alltime_rank_total_gain; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_alltime_rank_total_gain ON public.user_fan_rankings_alltime USING btree (rank_total_gain);


--
-- Name: idx_ufr_alltime_total_fans; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_alltime_total_fans ON public.user_fan_rankings_alltime USING btree (total_fans DESC);


--
-- Name: idx_ufr_alltime_total_gain; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_alltime_total_gain ON public.user_fan_rankings_alltime USING btree (total_gain DESC);


--
-- Name: idx_ufr_archive_active_days; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_archive_active_days ON public.user_fan_rankings_monthly_archive USING btree (year, month, active_days DESC);


--
-- Name: idx_ufr_archive_circle_name_gin; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_archive_circle_name_gin ON public.user_fan_rankings_monthly_archive USING gin (circle_name public.gin_trgm_ops);


--
-- Name: idx_ufr_archive_gain; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_archive_gain ON public.user_fan_rankings_monthly_archive USING btree (year, month, monthly_gain DESC);


--
-- Name: idx_ufr_archive_name; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_archive_name ON public.user_fan_rankings_monthly_archive USING gin (trainer_name public.gin_trgm_ops);


--
-- Name: idx_ufr_archive_rank; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_archive_rank ON public.user_fan_rankings_monthly_archive USING btree (year, month, rank);


--
-- Name: idx_ufr_archive_total_fans; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_archive_total_fans ON public.user_fan_rankings_monthly_archive USING btree (year, month, total_fans DESC);


--
-- Name: idx_ufr_archive_viewer; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_archive_viewer ON public.user_fan_rankings_monthly_archive USING btree (viewer_id);


--
-- Name: idx_ufr_current_active_days; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_current_active_days ON public.user_fan_rankings_monthly_current USING btree (year, month, active_days DESC);


--
-- Name: idx_ufr_current_gain; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_current_gain ON public.user_fan_rankings_monthly_current USING btree (year, month, monthly_gain DESC);


--
-- Name: idx_ufr_current_name; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_current_name ON public.user_fan_rankings_monthly_current USING gin (trainer_name public.gin_trgm_ops);


--
-- Name: idx_ufr_current_pk; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_ufr_current_pk ON public.user_fan_rankings_monthly_current USING btree (viewer_id, year, month);


--
-- Name: idx_ufr_current_rank; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_current_rank ON public.user_fan_rankings_monthly_current USING btree (year, month, rank);


--
-- Name: idx_ufr_current_total_fans; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_current_total_fans ON public.user_fan_rankings_monthly_current USING btree (year, month, total_fans DESC);


--
-- Name: idx_ufr_current_viewer; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_current_viewer ON public.user_fan_rankings_monthly_current USING btree (viewer_id);


--
-- Name: idx_ufr_gains_circle_name; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_gains_circle_name ON public.user_fan_rankings_gains USING gin (circle_name public.gin_trgm_ops);


--
-- Name: idx_ufr_gains_gain_30d; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_gains_gain_30d ON public.user_fan_rankings_gains USING btree (gain_30d DESC);


--
-- Name: idx_ufr_gains_gain_3d; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_gains_gain_3d ON public.user_fan_rankings_gains USING btree (gain_3d DESC);


--
-- Name: idx_ufr_gains_gain_7d; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_gains_gain_7d ON public.user_fan_rankings_gains USING btree (gain_7d DESC);


--
-- Name: idx_ufr_gains_name; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_gains_name ON public.user_fan_rankings_gains USING gin (trainer_name public.gin_trgm_ops);


--
-- Name: idx_ufr_gains_pk; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_ufr_gains_pk ON public.user_fan_rankings_gains USING btree (viewer_id);


--
-- Name: idx_ufr_gains_rank_30d; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_gains_rank_30d ON public.user_fan_rankings_gains USING btree (rank_30d);


--
-- Name: idx_ufr_gains_rank_3d; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_gains_rank_3d ON public.user_fan_rankings_gains USING btree (rank_3d);


--
-- Name: idx_ufr_gains_rank_7d; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ufr_gains_rank_7d ON public.user_fan_rankings_gains USING btree (rank_7d);


--
-- Name: idx_unique_skills_composite; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_unique_skills_composite ON public.unique_skills USING btree (skill_id, level, record_id);


--
-- Name: idx_unique_skills_record; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_unique_skills_record ON public.unique_skills USING btree (record_id);


--
-- Name: idx_unique_skills_skill_level; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_unique_skills_skill_level ON public.unique_skills USING btree (skill_id, level);


--
-- Name: idx_user_bookmarks_account_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_user_bookmarks_account_id ON public.user_bookmarks USING btree (account_id);


--
-- Name: idx_user_bookmarks_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_user_bookmarks_user_id ON public.user_bookmarks USING btree (user_id);


--
-- Name: idx_user_identities_user_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_user_identities_user_id ON public.user_identities USING btree (user_id);


--
-- Name: idx_user_identities_user_provider; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_user_identities_user_provider ON public.user_identities USING btree (user_id, provider);


--
-- Name: idx_veteran_characters_account_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_veteran_characters_account_id ON public.veteran_characters USING btree (account_id);


--
-- Name: idx_veteran_characters_id; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX idx_veteran_characters_id ON public.veteran_characters USING btree (id);


--
-- Name: idx_veteran_pins_account_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_veteran_pins_account_id ON public.veteran_pins USING btree (account_id);


--
-- Name: idx_votes_record; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_votes_record ON public.votes USING btree (record_id);


--
-- Name: viewer_activity_daily_day_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX viewer_activity_daily_day_idx ON public.viewer_activity_daily USING btree (day);


--
-- Name: viewer_short_career_snapshots_viewer_time_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX viewer_short_career_snapshots_viewer_time_idx ON public.viewer_short_career_snapshots USING btree (viewer_id, snapshot_time DESC);


--
-- Name: viewer_suspicion_scores_avg_careers_day_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX viewer_suspicion_scores_avg_careers_day_idx ON public.viewer_suspicion_scores USING btree (avg_careers_per_day DESC, suspicion_score DESC);


--
-- Name: viewer_suspicion_scores_behavior_change_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX viewer_suspicion_scores_behavior_change_idx ON public.viewer_suspicion_scores USING btree (behavior_change_score DESC, fan_gain_spike_ratio DESC);


--
-- Name: viewer_suspicion_scores_probe_metrics_gin_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX viewer_suspicion_scores_probe_metrics_gin_idx ON public.viewer_suspicion_scores USING gin (probe_metrics jsonb_path_ops);


--
-- Name: viewer_suspicion_scores_probe_score_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX viewer_suspicion_scores_probe_score_idx ON public.viewer_suspicion_scores USING btree (probe_score DESC, suspicion_score DESC);


--
-- Name: viewer_suspicion_scores_reset_break_score_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX viewer_suspicion_scores_reset_break_score_idx ON public.viewer_suspicion_scores USING btree (reset_break_score DESC, reset_breaks DESC);


--
-- Name: viewer_suspicion_scores_score_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX viewer_suspicion_scores_score_idx ON public.viewer_suspicion_scores USING btree (suspicion_score DESC, max_session_seconds DESC);


--
-- Name: viewer_suspicion_scores_session_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX viewer_suspicion_scores_session_idx ON public.viewer_suspicion_scores USING btree (max_session_seconds DESC);


--
-- Name: viewer_suspicion_scores_short_fan_gain_score_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX viewer_suspicion_scores_short_fan_gain_score_idx ON public.viewer_suspicion_scores USING btree (short_fan_gain_score DESC, short_high_fan_careers DESC);


--
-- Name: viewer_suspicion_scores_short_high_fan_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX viewer_suspicion_scores_short_high_fan_idx ON public.viewer_suspicion_scores USING btree (short_high_fan_careers DESC, suspicion_score DESC);


--
-- Name: viewer_suspicion_scores_trainer_name_idx; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX viewer_suspicion_scores_trainer_name_idx ON public.viewer_suspicion_scores USING btree (trainer_name);


--
-- Name: friendlist_reports friendlist_reports_trigger; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER friendlist_reports_trigger AFTER INSERT ON public.friendlist_reports FOR EACH ROW EXECUTE FUNCTION public.update_friendlist_reports_count();


--
-- Name: circle_member_fans_monthly trg_fix_daily_fans_bounds; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER trg_fix_daily_fans_bounds BEFORE INSERT OR UPDATE OF daily_fans ON public.circle_member_fans_monthly FOR EACH ROW EXECUTE FUNCTION public.fix_daily_fans_array_bounds();


--
-- Name: inheritance trg_inheritance_content_hash; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER trg_inheritance_content_hash BEFORE INSERT OR UPDATE ON public.inheritance FOR EACH ROW EXECUTE FUNCTION public.inheritance_content_hash();


--
-- Name: tasks trg_notify_task_completion; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER trg_notify_task_completion AFTER UPDATE OF status ON public.tasks FOR EACH ROW EXECUTE FUNCTION public.notify_task_completion();


--
-- Name: partner_inheritance trg_partner_inheritance_content_hash; Type: TRIGGER; Schema: public; Owner: -
--

CREATE TRIGGER trg_partner_inheritance_content_hash BEFORE INSERT OR UPDATE ON public.partner_inheritance FOR EACH ROW EXECUTE FUNCTION public.partner_inheritance_content_hash();


--
-- Name: api_key_client_usage api_key_client_usage_api_key_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.api_key_client_usage
    ADD CONSTRAINT api_key_client_usage_api_key_id_fkey FOREIGN KEY (api_key_id) REFERENCES public.api_keys(id) ON DELETE CASCADE;


--
-- Name: api_key_shadow_events api_key_shadow_events_api_key_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.api_key_shadow_events
    ADD CONSTRAINT api_key_shadow_events_api_key_id_fkey FOREIGN KEY (api_key_id) REFERENCES public.api_keys(id) ON DELETE SET NULL;


--
-- Name: api_key_usage api_key_usage_api_key_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.api_key_usage
    ADD CONSTRAINT api_key_usage_api_key_id_fkey FOREIGN KEY (api_key_id) REFERENCES public.api_keys(id) ON DELETE CASCADE;


--
-- Name: api_keys api_keys_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.api_keys
    ADD CONSTRAINT api_keys_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: blue_factors blue_factors_record_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.blue_factors
    ADD CONSTRAINT blue_factors_record_id_fkey FOREIGN KEY (record_id) REFERENCES public.inheritance_records(id) ON DELETE CASCADE;


--
-- Name: carat_plan_shares carat_plan_shares_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.carat_plan_shares
    ADD CONSTRAINT carat_plan_shares_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: carat_planner_states carat_planner_states_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.carat_planner_states
    ADD CONSTRAINT carat_planner_states_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: companion_sessions companion_sessions_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.companion_sessions
    ADD CONSTRAINT companion_sessions_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: inheritance inheritance_account_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.inheritance
    ADD CONSTRAINT inheritance_account_id_fkey FOREIGN KEY (account_id) REFERENCES public.trainer(account_id) ON DELETE CASCADE;


--
-- Name: linked_accounts linked_accounts_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.linked_accounts
    ADD CONSTRAINT linked_accounts_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: partner_inheritance partner_inheritance_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.partner_inheritance
    ADD CONSTRAINT partner_inheritance_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: pink_factors pink_factors_record_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.pink_factors
    ADD CONSTRAINT pink_factors_record_id_fkey FOREIGN KEY (record_id) REFERENCES public.inheritance_records(id) ON DELETE CASCADE;


--
-- Name: support_card support_card_account_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.support_card
    ADD CONSTRAINT support_card_account_id_fkey FOREIGN KEY (account_id) REFERENCES public.trainer(account_id);


--
-- Name: unique_skills unique_skills_record_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.unique_skills
    ADD CONSTRAINT unique_skills_record_id_fkey FOREIGN KEY (record_id) REFERENCES public.inheritance_records(id) ON DELETE CASCADE;


--
-- Name: user_bookmarks user_bookmarks_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_bookmarks
    ADD CONSTRAINT user_bookmarks_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: user_identities user_identities_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.user_identities
    ADD CONSTRAINT user_identities_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: votes votes_record_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.votes
    ADD CONSTRAINT votes_record_id_fkey FOREIGN KEY (record_id) REFERENCES public.inheritance_records(id) ON DELETE CASCADE;


--
-- PostgreSQL database dump complete
--


