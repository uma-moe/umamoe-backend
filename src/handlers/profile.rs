use axum::{
    extract::{Path, State},
    response::Json,
    routing::{get, put},
    Router,
};
use sqlx::FromRow;
use uuid::Uuid;

use crate::borrow_key;
use crate::club_rank::{monthly_club_rank_joins, monthly_club_rank_selects};
use crate::errors::AppError;
use crate::middleware::auth::AuthenticatedUser;
use crate::models::companion::{
    AchievementEntry, CmResultEntry, LohResultEntry, ProfileCompanionSummary,
};
use crate::models::profile::{
    BorrowStats, CircleHistoryEntry, CircleInfo, FanHistory, ProfileResponse, ProfileVisibility,
    TeamStadiumMember, TrainerInfo, VeteranCharacter,
};
use crate::models::{
    Inheritance, SupportCard, UserFanRankingAlltime, UserFanRankingGains, UserFanRankingMonthly,
    INHERITANCE_SELECT_COLUMNS, SUPPORT_CARD_SELECT_COLUMNS,
};
use crate::AppState;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/veterans/:veteran_id", get(get_veteran))
        .route("/:account_id", get(get_profile))
        .route(
            "/:account_id/visibility",
            get(get_visibility).put(update_visibility),
        )
        .route(
            "/:account_id/veterans/:trained_chara_id/pin",
            put(pin_veteran).delete(unpin_veteran),
        )
}

/// GET /api/v4/user/profile/:account_id — single call returning everything for a user profile
pub async fn get_profile(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    auth_user: Option<AuthenticatedUser>,
    viewer: Option<super::companion::RecordsViewer>,
    shadow: Option<axum::Extension<crate::middleware::shadow::ShadowDecision>>,
) -> Result<Json<ProfileResponse>, AppError> {
    let is_owner = check_is_owner(&state.db, auth_user.as_ref(), &account_id).await?;
    let visibility = get_privacy_settings(&state.db, &account_id).await?;

    if visibility.profile_hidden && !is_owner {
        return Err(AppError::Forbidden("This profile is hidden".into()));
    }
    // 1) Trainer info
    let trainer = sqlx::query_as::<_, TrainerInfo>(
        r#"SELECT account_id, name, follower_num, best_team_class, team_class,
               s.suspicion_score AS shame_score,
               team_evaluation_point, leader_chara_dress_id, rank_score,
               release_num_info, trophy_num_info, team_stadium_user,
               own_follow_num, enable_circle_scout, comment
        FROM trainer
        LEFT JOIN viewer_suspicion_scores s ON s.viewer_id::text = trainer.account_id
        WHERE account_id = $1"#,
    )
    .bind(&account_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("Trainer not found".into()))?;

    let viewer_id: i64 = account_id
        .parse()
        .map_err(|_| AppError::BadRequest("Invalid account_id".into()))?;

    // 2) Current circle — resolve the viewer's current active club (ignoring disbanded
    //    or previously left clubs when they moved mid-month or left without rejoining)
    let current_circle_id =
        crate::handlers::circles::find_current_active_circle_id(&state.db, viewer_id).await?;

    let circle = if let Some(circle_id) = current_circle_id {
        #[derive(FromRow)]
        struct CircleRow {
            circle_id: i64,
            name: String,
            member_count: Option<i32>,
            monthly_rank: Option<i32>,
            monthly_point: Option<i64>,
            last_month_rank: Option<i32>,
            last_month_point: Option<i64>,
            live_points: Option<i64>,
            live_rank: Option<i32>,
        }
        sqlx::query_as::<_, CircleRow>(
            r#"
            SELECT circle_id, name, member_count,
                   monthly_rank, monthly_point,
                   last_month_rank, last_month_point,
                   live_points, live_rank
            FROM circles
            WHERE circle_id = $1
            "#,
        )
        .bind(circle_id)
        .fetch_optional(&state.db)
        .await?
        .map(|c| CircleInfo {
            circle_id: c.circle_id,
            name: c.name,
            member_count: c.member_count,
            monthly_rank: c.monthly_rank,
            monthly_point: c.monthly_point,
            last_month_rank: c.last_month_rank,
            last_month_point: c.last_month_point,
            live_points: c.live_points,
            live_rank: c.live_rank,
        })
    } else {
        None
    };

    // 3) Circle membership history — which circle the user was in each month, with rank
    let circle_history = sqlx::query_as::<_, CircleHistoryEntry>(
        r#"
        SELECT DISTINCT ON (cmf.year, cmf.month)
               cmf.year, cmf.month, cmf.circle_id,
               COALESCE(cra.circle_name, c.name) AS circle_name,
               COALESCE(
                   NULLIF(cra.rank, 0),
                   CASE
                       WHEN cmf.year = EXTRACT(YEAR FROM CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Tokyo')::int
                        AND cmf.month = EXTRACT(MONTH FROM CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Tokyo')::int
                       THEN NULLIF(lr.live_rank::int, 0)
                   END
               ) AS circle_rank,
               COALESCE(
                   cra.total_points,
                   CASE
                       WHEN cmf.year = EXTRACT(YEAR FROM CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Tokyo')::int
                        AND cmf.month = EXTRACT(MONTH FROM CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Tokyo')::int
                       THEN c.live_points
                   END
               ) AS circle_points
        FROM circle_member_fans_monthly cmf
        LEFT JOIN circles c ON c.circle_id = cmf.circle_id
        LEFT JOIN circle_live_ranks lr ON lr.circle_id = cmf.circle_id
        LEFT JOIN circle_ranks_monthly_archive cra
            ON cra.circle_id = cmf.circle_id
            AND cra.year = cmf.year
            AND cra.month = cmf.month
        LEFT JOIN LATERAL (
            SELECT
                d.ord::int AS last_active_day,
                d.val AS last_active_fans
            FROM unnest(cmf.daily_fans) WITH ORDINALITY AS d(val, ord)
            WHERE d.val > 0
              AND d.ord <= EXTRACT(
                  DAY FROM (
                      make_date(cmf.year, cmf.month, 1) + interval '1 month' - interval '1 day'
                  )
              )::int
            ORDER BY d.ord DESC
            LIMIT 1
        ) latest_day ON TRUE
        WHERE cmf.viewer_id = $1
        ORDER BY
            cmf.year DESC,
            cmf.month DESC,
            COALESCE(latest_day.last_active_day, 0) DESC,
            (NOT COALESCE(c.archived, false)) DESC,
            COALESCE(latest_day.last_active_fans, 0) DESC,
            cmf.last_updated DESC NULLS LAST,
            cmf.id DESC
        "#,
    )
    .bind(viewer_id)
    .fetch_all(&state.db)
    .await?;

    // 4) Fan history — monthly rankings (graceful fallback if views have old schema)
    let club_rank_joins = monthly_club_rank_joins("r");
    let (club_rank_expr, club_rank_name_expr) = monthly_club_rank_selects("r");
    let monthly_sql = format!(
        r#"
         SELECT r.viewer_id, r.trainer_name, s.suspicion_score AS shame_score,
             r.year, r.month, r.total_fans, r.monthly_gain,
             r.active_days, r.avg_daily, r.avg_3d, r.avg_7d, r.avg_monthly, r.rank,
             r.circle_id, r.circle_name,
             {club_rank_expr} AS club_rank,
             {club_rank_name_expr} AS club_rank_name,
             r.next_month_start
         FROM user_fan_rankings_monthly r
         LEFT JOIN viewer_suspicion_scores s ON s.viewer_id = r.viewer_id
         {club_rank_joins}
         WHERE r.viewer_id = $1
         ORDER BY r.year DESC, r.month DESC
        "#
    );
    let monthly = sqlx::query_as::<_, UserFanRankingMonthly>(&monthly_sql)
        .bind(viewer_id)
        .fetch_all(&state.db)
        .await
        .unwrap_or_default();

    // 5) Rolling gains
    let rolling = sqlx::query_as::<_, UserFanRankingGains>(
        r#"SELECT r.viewer_id, r.trainer_name, s.suspicion_score AS shame_score,
            r.gain_3d, r.gain_7d, r.gain_30d,
            r.rank_3d, r.rank_7d, r.rank_30d, r.circle_id, r.circle_name
         FROM user_fan_rankings_gains r
         LEFT JOIN viewer_suspicion_scores s ON s.viewer_id = r.viewer_id
         WHERE r.viewer_id = $1"#,
    )
    .bind(viewer_id)
    .fetch_optional(&state.db)
    .await
    .unwrap_or(None);

    // 6) All-time ranking
    let alltime = sqlx::query_as::<_, UserFanRankingAlltime>(
        r#"SELECT r.viewer_id, r.trainer_name, s.suspicion_score AS shame_score,
            r.total_fans, r.total_gain, r.active_days,
            r.avg_day, r.avg_week, r.avg_month, r.rank,
            r.rank_total_fans, r.rank_total_gain, r.rank_avg_day, r.rank_avg_week, r.rank_avg_month,
            r.circle_id, r.circle_name
         FROM user_fan_rankings_alltime r
         LEFT JOIN viewer_suspicion_scores s ON s.viewer_id = r.viewer_id
         WHERE r.viewer_id = $1"#,
    )
    .bind(viewer_id)
    .fetch_optional(&state.db)
    .await
    .unwrap_or(None);

    // 7) Inheritance
    let inheritance_sql =
        format!("SELECT {INHERITANCE_SELECT_COLUMNS} FROM inheritance WHERE account_id = $1");
    let mut inheritance = sqlx::query_as::<_, Inheritance>(&inheritance_sql)
        .bind(&account_id)
        .fetch_optional(&state.db)
        .await?;
    if let Some(ref mut inh) = inheritance {
        inh.apply_extended_factors();
    }

    // 8) Support card
    let support_card_sql =
        format!("SELECT {SUPPORT_CARD_SELECT_COLUMNS} FROM support_card WHERE account_id = $1");
    let support_card = sqlx::query_as::<_, SupportCard>(&support_card_sql)
        .bind(&account_id)
        .fetch_optional(&state.db)
        .await?;

    let inheritance_id = inheritance
        .as_ref()
        .map(|inheritance| inheritance.inheritance_id as i64)
        .unwrap_or(0);
    let support_card_id = support_card
        .as_ref()
        .map(|support_card| support_card.support_card_id)
        .unwrap_or(0);
    let support_card_limit_break = support_card
        .as_ref()
        .and_then(|support_card| support_card.limit_break_count);
    let support_card_experience = support_card
        .as_ref()
        .map(|support_card| support_card.experience);
    let borrow_key = borrow_key::key_from_profile(inheritance.as_ref(), support_card.as_ref());
    let borrow_stats = sqlx::query_as::<_, BorrowStats>(
        r#"
        WITH matched AS (
            SELECT view_count, copy_count, theoretical_copy_count,
                   last_known_follower_num, last_viewed_at, last_copied_at, last_recheck_at
            FROM borrow_interaction_totals_v2
            WHERE trainer_id = $1
              AND (
                borrow_key = $2
                OR borrow_key = 'legacy-trainer:' || $1
                OR (
                    borrow_key LIKE 'bk1:%'
                    AND inheritance_id = $3
                    AND support_card_id = $4
                    AND support_card_limit_break IS NOT DISTINCT FROM $5
                    AND support_card_experience IS NOT DISTINCT FROM $6
                )
              )
        )
        SELECT
            $1::text AS trainer_id,
            $2::text AS borrow_key,
            $3::bigint AS inheritance_id,
            $4::int AS support_card_id,
            COALESCE(SUM(view_count), 0)::bigint AS view_count,
            COALESCE(SUM(copy_count), 0)::bigint AS copy_count,
            COALESCE(SUM(theoretical_copy_count), 0)::int AS theoretical_copy_count,
            MAX(last_known_follower_num) AS last_known_follower_num,
            MAX(last_viewed_at) AS last_viewed_at,
            MAX(last_copied_at) AS last_copied_at,
            MAX(last_recheck_at) AS last_recheck_at
        FROM matched
        HAVING COUNT(*) > 0
        "#,
    )
    .bind(&account_id)
    .bind(&borrow_key)
    .bind(inheritance_id)
    .bind(support_card_id)
    .bind(support_card_limit_break)
    .bind(support_card_experience)
    .fetch_optional(&state.db)
    .await?;

    // 9) Team stadium members
    let team_stadium = sqlx::query_as::<_, TeamStadiumMember>(
        r#"SELECT id, trainer_id, distance_type, member_id, trained_chara_id,
               running_style, card_id::int4, speed, power, stamina, wiz, guts, fans,
               rank_score::int8, skills, creation_time::text, scenario_id, factors, support_cards,
               proper_ground_turf, proper_ground_dirt,
               proper_running_style_nige, proper_running_style_senko,
               proper_running_style_sashi, proper_running_style_oikomi,
               proper_distance_short, proper_distance_mile,
               proper_distance_middle, proper_distance_long,
               rarity, talent_level, team_rating
        FROM team_stadium WHERE trainer_id = $1
        ORDER BY distance_type, member_id"#,
    )
    .bind(&account_id)
    .fetch_all(&state.db)
    .await?;

    // 10) Veteran characters with pinned status
    let veteran_sql = veteran_select_sql(
        "vc.account_id = $1",
        "ORDER BY is_pinned DESC, vc.rank_score DESC NULLS LAST",
    );
    let mut veterans = sqlx::query_as::<_, VeteranCharacter>(&veteran_sql)
        .bind(&account_id)
        .fetch_all(&state.db)
        .await?;
    for vet in &mut veterans {
        crate::extended_factors::normalize_veteran_factors(vet);
    }

    // Apply per-section visibility for non-owners
    let hidden = &visibility.hidden_sections;
    let circle = if !is_owner && hidden.iter().any(|s| s == "circle") {
        None
    } else {
        circle
    };
    let circle_history = if !is_owner && hidden.iter().any(|s| s == "circle") {
        vec![]
    } else {
        circle_history
    };
    let (monthly, rolling, alltime) = if !is_owner && hidden.iter().any(|s| s == "fan_history") {
        (vec![], None, None)
    } else {
        (monthly, rolling, alltime)
    };
    let inheritance = if !is_owner && hidden.iter().any(|s| s == "inheritance") {
        None
    } else {
        inheritance
    };
    let support_card = if !is_owner && hidden.iter().any(|s| s == "support_card") {
        None
    } else {
        support_card
    };
    let team_stadium = if !is_owner && hidden.iter().any(|s| s == "team_stadium") {
        vec![]
    } else {
        team_stadium
    };
    let veterans = if !is_owner && hidden.iter().any(|s| s == "veterans") {
        vec![]
    } else {
        veterans
    };

    let records_visible = |section: &str| {
        viewer.is_some() && (is_owner || !hidden.iter().any(|s| s == section))
    };

    let cm_results = if !records_visible("cm_results") {
        None
    } else {
        let rows = sqlx::query_as::<_, CmResultEntry>(
            r#"
            SELECT account_id, cm_id, round_no, league, group_id,
                   wins, losses, final_rank, team_json, recorded_at, updated_at
            FROM trainer_cm_results
            WHERE account_id = $1
            ORDER BY cm_id DESC, round_no DESC
            LIMIT 50
            "#,
        )
        .bind(&account_id)
        .fetch_all(&state.db)
        .await?;
        (!rows.is_empty()).then_some(rows)
    };

    let achievements = if !records_visible("achievements") {
        None
    } else {
        let rows = sqlx::query_as::<_, AchievementEntry>(
            r#"
            SELECT account_id, kind, item_id, meta_json, unlocked_at, updated_at
            FROM trainer_achievements
            WHERE account_id = $1
            ORDER BY kind ASC, unlocked_at DESC NULLS LAST, item_id ASC
            LIMIT 200
            "#,
        )
        .bind(&account_id)
        .fetch_all(&state.db)
        .await?;
        (!rows.is_empty()).then_some(rows)
    };

    let companion_summary = if !records_visible("companion_summary") {
        None
    } else {
        let summary = sqlx::query_as::<_, ProfileCompanionSummary>(
            r#"
            SELECT
                COALESCE(SUM(run_count) FILTER (WHERE run_mode = 'manual'), 0)::bigint AS manual_runs,
                COALESCE(SUM(run_count) FILTER (WHERE run_mode = 'independent'), 0)::bigint AS independent_runs,
                MAX(best_rank_score) FILTER (WHERE run_mode = 'manual') AS best_manual_rank_score,
                COALESCE(SUM(total_sparks_3star), 0)::bigint AS total_sparks_3star,
                MAX(last_run_at) AS last_run_at
            FROM trainer_run_analytics_rollup
            WHERE account_id = $1
            HAVING COUNT(*) > 0
            "#,
        )
        .bind(&account_id)
        .fetch_optional(&state.db)
        .await?;
        summary
    };

    let loh_results = if !records_visible("loh_results") {
        None
    } else {
        let rows = sqlx::query_as::<_, LohResultEntry>(
            r#"
            SELECT account_id, heroes_id, region, stage, stage_step, league_rank,
                   league_score, ranking, perfect_league_score, is_finalist,
                   hero_gauge, hero_skill_id, honor_chara_id, team_name,
                   own_team_json, final_info_json, updated_at
            FROM trainer_loh_results
            WHERE account_id = $1
            ORDER BY heroes_id DESC
            LIMIT 25
            "#,
        )
        .bind(&account_id)
        .fetch_all(&state.db)
        .await?;
        (!rows.is_empty()).then_some(rows)
    };

    let mut response = ProfileResponse {
        trainer,
        circle,
        circle_history,
        fan_history: FanHistory {
            monthly,
            rolling,
            alltime,
        },
        inheritance,
        support_card,
        borrow_stats,
        team_stadium,
        veterans,
        cm_results,
        achievements,
        companion_summary,
        loh_results,
    };

    if let Some(axum::Extension(decision)) = shadow.as_ref() {
        if decision.active {
            crate::shadow_data::scramble_profile_response(
                &mut response,
                &decision.seed_key,
                &account_id,
            );
        }
    }

    Ok(Json(response))
}

/// GET /api/v4/user/profile/veterans/:veteran_id — lightweight veteran payload for sharing
async fn get_veteran(
    State(state): State<AppState>,
    Path(veteran_id): Path<Uuid>,
    auth_user: Option<AuthenticatedUser>,
    shadow: Option<axum::Extension<crate::middleware::shadow::ShadowDecision>>,
) -> Result<Json<VeteranCharacter>, AppError> {
    let veteran_sql = veteran_select_sql("vc.id = $1", "");
    let mut veteran = sqlx::query_as::<_, VeteranCharacter>(&veteran_sql)
        .bind(veteran_id)
        .fetch_optional(&state.db)
        .await?
        .ok_or_else(|| AppError::NotFound("Veteran not found".into()))?;
    crate::extended_factors::normalize_veteran_factors(&mut veteran);

    let is_owner = check_is_owner(&state.db, auth_user.as_ref(), &veteran.account_id).await?;
    let visibility = get_privacy_settings(&state.db, &veteran.account_id).await?;
    if !is_owner && visibility.profile_hidden {
        return Err(AppError::Forbidden("This profile is hidden".into()));
    }
    if !is_owner && visibility.hidden_sections.iter().any(|s| s == "veterans") {
        return Err(AppError::Forbidden(
            "Veterans are hidden on this profile".into(),
        ));
    }

    if let Some(axum::Extension(decision)) = shadow.as_ref() {
        if decision.active {
            crate::shadow_data::scramble_veteran_character(&mut veteran, &decision.seed_key);
        }
    }

    Ok(Json(veteran))
}

/// GET /api/v4/user/profile/:account_id/visibility
async fn get_visibility(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
) -> Result<Json<ProfileVisibility>, AppError> {
    let vis = get_privacy_settings(&state.db, &account_id).await?;
    Ok(Json(vis))
}

/// PUT /api/v4/user/profile/:account_id/visibility
async fn update_visibility(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    auth_user: AuthenticatedUser,
    Json(body): Json<ProfileVisibility>,
) -> Result<Json<ProfileVisibility>, AppError> {
    let is_owner = check_is_owner(&state.db, Some(&auth_user), &account_id).await?;
    if !is_owner {
        return Err(AppError::Forbidden(
            "You don't have permission to edit this profile".into(),
        ));
    }

    sqlx::query(
        r#"INSERT INTO user_privacy_settings (account_id, profile_hidden, hidden_sections)
           VALUES ($1, $2, $3)
           ON CONFLICT (account_id) DO UPDATE SET
               profile_hidden = EXCLUDED.profile_hidden,
               hidden_sections = EXCLUDED.hidden_sections,
               updated_at = NOW()"#,
    )
    .bind(&account_id)
    .bind(body.profile_hidden)
    .bind(&body.hidden_sections)
    .execute(&state.db)
    .await?;

    Ok(Json(body))
}

/// PUT /api/v4/user/profile/:account_id/veterans/:trained_chara_id/pin
async fn pin_veteran(
    State(state): State<AppState>,
    Path((account_id, trained_chara_id)): Path<(String, i64)>,
    auth_user: AuthenticatedUser,
) -> Result<Json<serde_json::Value>, AppError> {
    let is_owner = check_is_owner(&state.db, Some(&auth_user), &account_id).await?;
    if !is_owner {
        return Err(AppError::Forbidden(
            "You don't have permission to pin veterans on this profile".into(),
        ));
    }

    sqlx::query(
        r#"INSERT INTO veteran_pins (account_id, trained_chara_id)
           VALUES ($1, $2)
           ON CONFLICT DO NOTHING"#,
    )
    .bind(&account_id)
    .bind(trained_chara_id)
    .execute(&state.db)
    .await?;

    Ok(Json(serde_json::json!({ "pinned": true })))
}

/// DELETE /api/v4/user/profile/:account_id/veterans/:trained_chara_id/pin
async fn unpin_veteran(
    State(state): State<AppState>,
    Path((account_id, trained_chara_id)): Path<(String, i64)>,
    auth_user: AuthenticatedUser,
) -> Result<Json<serde_json::Value>, AppError> {
    let is_owner = check_is_owner(&state.db, Some(&auth_user), &account_id).await?;
    if !is_owner {
        return Err(AppError::Forbidden(
            "You don't have permission to unpin veterans on this profile".into(),
        ));
    }

    sqlx::query("DELETE FROM veteran_pins WHERE account_id = $1 AND trained_chara_id = $2")
        .bind(&account_id)
        .bind(trained_chara_id)
        .execute(&state.db)
        .await?;

    Ok(Json(serde_json::json!({ "pinned": false })))
}

// ── Helpers ─────────────────────────────────────────────────────────────────

fn veteran_select_sql(where_clause: &str, order_clause: &str) -> String {
    format!(
        r#"
        SELECT vc.id, vc.account_id, vc.trained_chara_id, vc.card_id, vc.scenario_id, vc.route_id,
               vc.rarity, vc.succession_trained_chara_id_1, vc.succession_trained_chara_id_2,
               vc.succession_num, vc.speed, vc.stamina, vc.power, vc.wiz, vc.guts, vc.fans,
               vc.rank_score, vc.rank, vc.chara_grade, vc.talent_level, vc.running_style,
               vc.race_cloth_id, vc.nickname_id, vc.wins,
               vc.proper_ground_turf, vc.proper_ground_dirt,
               vc.proper_running_style_nige, vc.proper_running_style_senko,
               vc.proper_running_style_sashi, vc.proper_running_style_oikomi,
               vc.proper_distance_short, vc.proper_distance_mile,
               vc.proper_distance_middle, vc.proper_distance_long,
               vc.skill_array, vc.support_card_list, vc.factor_info_array, vc.win_saddle_id_array,
               vc.succession_chara_array,
               vc.register_time, vc.create_time, vc.ingested_at, vc.updated_at,
               (vp.trained_chara_id IS NOT NULL) AS is_pinned
        FROM veteran_characters vc
        LEFT JOIN veteran_pins vp
            ON vp.account_id = vc.account_id AND vp.trained_chara_id = vc.trained_chara_id
        WHERE {where_clause}
        {order_clause}
        "#
    )
}

async fn get_privacy_settings(
    db: &sqlx::PgPool,
    account_id: &str,
) -> Result<ProfileVisibility, AppError> {
    let row = sqlx::query_as::<_, ProfileVisibility>(
        "SELECT profile_hidden, hidden_sections FROM user_privacy_settings WHERE account_id = $1",
    )
    .bind(account_id)
    .fetch_optional(db)
    .await?;

    Ok(row.unwrap_or(ProfileVisibility {
        profile_hidden: false,
        hidden_sections: vec![],
    }))
}

async fn check_is_owner(
    db: &sqlx::PgPool,
    auth_user: Option<&AuthenticatedUser>,
    account_id: &str,
) -> Result<bool, AppError> {
    let Some(user) = auth_user else {
        return Ok(false);
    };
    let exists = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM linked_accounts \
         WHERE user_id = $1 AND account_id = $2 AND verification_status = 'verified')",
    )
    .bind(user.user_id)
    .bind(account_id)
    .fetch_one(db)
    .await?;
    Ok(exists)
}
