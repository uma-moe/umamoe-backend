use axum::{
    extract::{Query, State},
    Json,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Duration;

use super::community_stats::snapshot_optional;
use crate::{cache, errors::AppError, models::region::Region, AppState};

pub(super) const MIN_TRAINERS: i64 = 10;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Category {
    Title,
    Trophy,
    Mission,
    Trainee,
    Support,
}

#[derive(Deserialize)]
pub(super) struct PopulationQuery {
    kind: Category,
    #[serde(default)]
    region: Region,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Population {
    trainers: Option<i64>,
    owners: BTreeMap<i32, i64>,
}

impl Population {
    fn from_counts(rows: Vec<(Option<i32>, i64)>) -> Self {
        let total = rows
            .iter()
            .find(|(id, _)| id.is_none())
            .map(|(_, count)| *count);
        let trainers = total.filter(|n| *n >= MIN_TRAINERS);
        let mut owners = BTreeMap::new();

        if trainers.is_some() {
            for (id, count) in rows {
                if let Some(item) = id {
                    owners.insert(item, count);
                }
            }
        }

        Self { trainers, owners }
    }
}

pub(super) async fn get_population(
    _: super::RecordsViewer,
    State(state): State<AppState>,
    Query(query): Query<PopulationQuery>,
) -> Result<Json<Population>, AppError> {
    let region = match query.region {
        Region::Global => "global",
        Region::Jp => "jp",
    };
    let snapshot_name = match query.kind {
        Category::Title => "population-v1:title:all".to_string(),
        Category::Trophy => "population-v1:trophy:all".to_string(),
        Category::Mission => "population-v1:mission:all".to_string(),
        Category::Trainee => format!("population-v1:trainee:{region}"),
        Category::Support => format!("population-v1:support:{region}"),
    };

    if let Some(precomputed) = snapshot_optional::<Population>(&state, &snapshot_name).await? {
        return Ok(Json(precomputed));
    }

    let (source, filter) = match query.kind {
        Category::Title | Category::Trophy => (
            "SELECT account_id, item_id FROM trainer_achievements WHERE kind = $1",
            if matches!(query.kind, Category::Title) {
                "title"
            } else {
                "trophy"
            },
        ),
        Category::Mission => (
            r#"SELECT account_id,item_id,CASE
                WHEN meta_json ? 'completed' THEN meta_json->>'completed'='true'
                ELSE NOT (meta_json ? 'progress') END AS earned
               FROM trainer_achievements WHERE kind='achievement' AND meta_json->>'category'=$1"#,
            "mission",
        ),
        Category::Trainee => (
            "SELECT account_id, card_id AS item_id FROM trainer_trainees WHERE region = $1",
            region,
        ),
        Category::Support => (
            "SELECT account_id, support_card_id AS item_id FROM trainer_support_roster WHERE region = $1",
            region,
        ),
    };
    let key = format!("population:{:?}:{filter}", query.kind);
    if let Some(result) = cache::get(&key) {
        return Ok(Json(result));
    }

    let is_award = matches!(
        query.kind,
        Category::Title | Category::Trophy | Category::Mission
    );
    let item = if matches!(query.kind, Category::Mission) {
        "CASE WHEN earned THEN item_id END"
    } else {
        "item_id"
    };
    let sql = format!(
        r#"
        SELECT {item} AS item_id, COUNT(DISTINCT items.account_id)
        FROM ({source}) AS items
        LEFT JOIN companion_sync_prefs AS prefs USING (account_id)
        LEFT JOIN user_privacy_settings AS privacy USING (account_id)
        WHERE items.item_id > 0
          AND COALESCE(prefs.allow_anon_aggregates, TRUE)
          AND NOT COALESCE(privacy.profile_hidden, FALSE)
          AND (NOT $2 OR NOT COALESCE('achievements' = ANY(privacy.hidden_sections), FALSE))
        GROUP BY GROUPING SETS (({item}), ()) HAVING GROUPING({item})=1 OR {item} IS NOT NULL
    "#
    );
    let counts = sqlx::query_as(&sql)
        .bind(filter)
        .bind(is_award)
        .fetch_all(&state.db)
        .await?;

    let result = Population::from_counts(counts);
    if let Err(error) = cache::set(&key, &result, Duration::from_secs(300)) {
        tracing::warn!(%error, "Could not cache ownership counts");
    }

    Ok(Json(result))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn small_samples_have_no_visible_counts() {
        let population = Population::from_counts(vec![(None, MIN_TRAINERS - 1), (Some(7), 1)]);

        assert!(population.trainers.is_none());
        assert!(population.owners.is_empty());
    }

    #[test]
    fn uses_distinct_trainers_instead_of_the_sum_of_items() {
        let population = Population::from_counts(vec![(Some(7), 12), (None, 15), (Some(9), 10)]);

        assert_eq!(population.trainers, Some(15));
        assert_eq!(population.owners, BTreeMap::from([(7, 12), (9, 10)]));
    }
}
