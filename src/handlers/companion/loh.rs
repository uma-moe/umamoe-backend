use crate::models::companion::LohResultEntry;
use sqlx::PgPool;

// Each team race contributes exactly three starts, even when runners change during the event.
// An incomplete or impossible record must leave both counts unknown.
pub(super) const TEAM_RECORD: &str = r#"
    LEFT JOIN LATERAL (
        SELECT SUM(rank_count_1) AS wins,
               (SUM(starts) / 3)::bigint - SUM(rank_count_1) AS losses
        FROM (
            SELECT rank_count_1, rank_count_2, rank_count_3, rank_count_unplaced,
                   rank_count_1::bigint + rank_count_2 + rank_count_3 + rank_count_unplaced AS starts
            FROM trainer_loh_chara_stats c
            WHERE c.account_id = page.account_id AND c.heroes_id = page.heroes_id
        ) runners
        HAVING COUNT(*) FILTER (WHERE starts > 0) >= 3
           AND COUNT(starts) = COUNT(*)
           AND MIN(LEAST(rank_count_1, rank_count_2, rank_count_3, rank_count_unplaced)) >= 0
           AND SUM(starts) % 3 = 0
           AND MAX(starts) <= SUM(starts) / 3
           AND GREATEST(SUM(rank_count_1), SUM(rank_count_2), SUM(rank_count_3)) <= SUM(starts) / 3
    ) team ON TRUE
"#;

pub(in crate::handlers) async fn account_results(
    db: &PgPool,
    account_id: &str,
    limit: Option<i64>,
) -> Result<Vec<LohResultEntry>, sqlx::Error> {
    let fast = sqlx::query_as::<_, LohResultEntry>(
        r#"
        SELECT account_id, heroes_id, region, stage, stage_step, league_rank,
               league_score, ranking, perfect_league_score,
               team_wins AS wins, team_losses AS losses,
               is_finalist, hero_gauge, hero_skill_id, honor_chara_id, team_name,
               own_team_json, final_info_json, updated_at
        FROM trainer_loh_results
        WHERE account_id = $1
        ORDER BY heroes_id DESC
        LIMIT $2
        "#,
    )
    .bind(account_id)
    .bind(limit)
    .fetch_all(db)
    .await;

    match fast {
        Ok(rows) => Ok(rows),
        Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42703") => {
            let sql = format!(
                r#"
                SELECT page.*, team.wins, team.losses
                FROM (
                    SELECT account_id, heroes_id, region, stage, stage_step, league_rank,
                           league_score, ranking, perfect_league_score, is_finalist,
                           hero_gauge, hero_skill_id, honor_chara_id, team_name,
                           own_team_json, final_info_json, updated_at
                    FROM trainer_loh_results
                    WHERE account_id = $1
                    ORDER BY heroes_id DESC
                    LIMIT $2
                ) page
                {TEAM_RECORD}
                ORDER BY page.heroes_id DESC
                "#
            );

            sqlx::query_as(&sql)
                .bind(account_id)
                .bind(limit)
                .fetch_all(db)
                .await
        }
        Err(err) => Err(err),
    }
}
