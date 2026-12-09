use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{FromRow, PgPool};
use std::collections::HashMap;
use uuid::Uuid;

use crate::models::region::Region;

/// A stored career plan. Identity is `(account_id, region, card_id, scenario_id, style, name)`;
/// a plan carries no goal (contract D1), so it resolves on a cold account with the game closed.
#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct CareerPlanRow {
    pub plan_id: Uuid,
    pub account_id: String,
    pub region: Region,
    pub user_id_owner: Option<Uuid>,
    pub name: String,
    pub card_id: i32,
    pub scenario_id: i32,
    pub style: String,
    pub min_speed: i32,
    pub min_stamina: i32,
    pub min_power: i32,
    pub min_guts: i32,
    pub min_wiz: i32,
    pub skills_needed: Vec<i32>,
    pub skills_nice: Vec<i32>,
    pub skills_avoid: Vec<i32>,
    pub parent_blue: Vec<i32>,
    pub parent_pink: Vec<i32>,
    pub parent_white: Vec<i32>,
    pub parent_note: Option<String>,
    pub note: Option<String>,
    pub visibility: String,
    pub share_id: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Column list shared by every `career_plans` query that maps into `CareerPlanRow`.
/// The deck rows live in their own table and are loaded separately.
pub const CAREER_PLAN_COLUMNS: &str = "plan_id, account_id, region, user_id_owner, name, card_id, \
     scenario_id, style, min_speed, min_stamina, min_power, min_guts, min_wiz, \
     skills_needed, skills_nice, skills_avoid, parent_blue, parent_pink, parent_white, parent_note, note, visibility, \
     share_id, created_at, updated_at";

/// Body of `PUT /api/v4/career-plans/:account_id`. Upserts on
/// `(region, name, card_id, scenario_id, style)`; `region` defaults to Global.
/// `targets`, `deck` and `parents` stay raw JSON so validation can name the offending field.
#[derive(Debug, Clone, Deserialize)]
pub struct CareerPlanUpsertRequest {
    #[serde(default = "default_plan_name")]
    pub name: String,
    #[serde(default)]
    pub region: Region,
    pub card_id: i32,
    pub scenario_id: i32,
    #[serde(default = "default_style")]
    pub style: String,
    pub targets: Value,
    #[serde(default)]
    pub deck: Value,
    #[serde(default)]
    pub parents: Value,
    #[serde(default)]
    pub note: Option<String>,
}

/// Body of the `PATCH .../share` routes for plans and race schedules.
#[derive(Debug, Clone, Deserialize)]
pub struct ShareVisibilityRequest {
    pub visibility: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct CareerPlanResponse {
    pub plan_id: Uuid,
    pub account_id: String,
    pub region: Region,
    pub name: String,
    pub card_id: i32,
    pub scenario_id: i32,
    pub style: String,
    pub targets: CareerPlanTargets,
    pub deck: Vec<CareerPlanDeckSlot>,
    pub parents: Vec<CareerPlanParents>,
    pub note: Option<String>,
    pub visibility: String,
    pub share_id: Option<String>,
    pub share_path: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SharedCareerPlanResponse {
    pub plan: CareerPlanResponse,
    pub trainer_name: Option<String>,
    pub mine: bool,
}

impl CareerPlanRow {
    #[must_use]
    pub fn targets(&self) -> CareerPlanTargets {
        CareerPlanTargets {
            min_speed: self.min_speed,
            min_stamina: self.min_stamina,
            min_power: self.min_power,
            min_guts: self.min_guts,
            min_wiz: self.min_wiz,
            skills: CareerPlanSkills {
                needed: self.skills_needed.clone(),
                nice: self.skills_nice.clone(),
                avoid: self.skills_avoid.clone(),
            },
        }
    }

    #[must_use]
    pub fn parents(&self) -> Vec<CareerPlanParents> {
        vec![CareerPlanParents {
            blue: self.parent_blue.clone(),
            pink: self.parent_pink.clone(),
            white: self.parent_white.clone(),
            note: self.parent_note.clone(),
        }]
    }

    #[must_use]
    pub fn into_response(
        self,
        share_url_base: &str,
        deck: Vec<CareerPlanDeckSlot>,
    ) -> CareerPlanResponse {
        let share_path = self
            .share_id
            .as_ref()
            .map(|share_id| format!("{share_url_base}/{share_id}"));
        let targets = self.targets();
        let parents = self.parents();
        CareerPlanResponse {
            plan_id: self.plan_id,
            account_id: self.account_id,
            region: self.region,
            name: self.name,
            card_id: self.card_id,
            scenario_id: self.scenario_id,
            style: self.style,
            targets,
            deck,
            parents,
            note: self.note,
            visibility: self.visibility,
            share_id: self.share_id,
            share_path,
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
    }
}

/// Everything about a plan that lives in its own tables, in the shape the wire carries.
#[derive(Debug, Clone, Default)]
pub struct CareerPlanParts {
    pub targets: CareerPlanTargets,
    pub deck: Vec<CareerPlanDeckSlot>,
    pub parents: Vec<CareerPlanParents>,
}

impl CareerPlanParts {
    /// Reads the request body's validated JSON into the typed parts. A missing (null) `deck` or
    /// `parents` reads as an empty list.
    pub fn from_request(
        targets: &Value,
        deck: &Value,
        parents: &Value,
    ) -> Result<Self, serde_json::Error> {
        let targets: CareerPlanTargets = serde_json::from_value(targets.clone())?;
        let deck = serde_json::from_value::<Option<Vec<CareerPlanDeckSlot>>>(deck.clone())?
            .unwrap_or_default();
        let parents = serde_json::from_value::<Option<Vec<CareerPlanParents>>>(parents.clone())?
            .unwrap_or_default();
        Ok(Self {
            targets,
            deck,
            parents,
        })
    }
}

#[derive(Debug, Clone, FromRow)]
struct DeckRow {
    plan_id: Uuid,
    role: SlotRole,
    kind: Option<SlotKind>,
    support_card_ids: Vec<i32>,
    why: Option<String>,
}

/// Loads the deck slots for a set of plans, ordered by slot.
pub async fn load_deck_slots(
    db: &PgPool,
    plan_ids: &[Uuid],
) -> Result<HashMap<Uuid, Vec<CareerPlanDeckSlot>>, sqlx::Error> {
    let mut deck: HashMap<Uuid, Vec<CareerPlanDeckSlot>> = HashMap::new();
    if plan_ids.is_empty() {
        return Ok(deck);
    }

    let rows = sqlx::query_as::<_, DeckRow>(
        "SELECT plan_id, role, kind, support_card_ids, why FROM career_plan_deck_slots \
         WHERE plan_id = ANY($1) ORDER BY plan_id, position",
    )
    .bind(plan_ids)
    .fetch_all(db)
    .await?;

    for row in rows {
        deck.entry(row.plan_id)
            .or_default()
            .push(CareerPlanDeckSlot {
                role: row.role,
                kind: row.kind,
                picks: row.support_card_ids,
                why: row.why,
            });
    }
    Ok(deck)
}

/// Replaces a plan's deck rows in one statement. Call inside the transaction that wrote the
/// plan row.
pub async fn replace_deck_slots(
    tx: &mut sqlx::PgConnection,
    plan_id: Uuid,
    deck: &[CareerPlanDeckSlot],
) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM career_plan_deck_slots WHERE plan_id = $1")
        .bind(plan_id)
        .execute(&mut *tx)
        .await?;
    if deck.is_empty() {
        return Ok(());
    }

    let mut insert = sqlx::QueryBuilder::new(
        "INSERT INTO career_plan_deck_slots (plan_id, position, role, kind, support_card_ids, why) ",
    );
    insert.push_values(deck.iter().zip(0_i16..), |mut row, (slot, position)| {
        row.push_bind(plan_id)
            .push_bind(position)
            .push_bind(slot.role)
            .push_bind(slot.kind)
            .push_bind(&slot.picks)
            .push_bind(&slot.why);
    });
    insert.build().execute(&mut *tx).await?;
    Ok(())
}

// ── Typed plan parts ───────────────────────────────────────────────────────

/// `targets`: five minimum stat targets plus the desired skill list. A plan is a floor, not a
/// range, so reaching the number during a career is the check.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct CareerPlanTargets {
    #[serde(default)]
    pub min_speed: i32,
    #[serde(default)]
    pub min_stamina: i32,
    #[serde(default)]
    pub min_power: i32,
    #[serde(default)]
    pub min_guts: i32,
    #[serde(default)]
    pub min_wiz: i32,
    #[serde(default)]
    pub skills: CareerPlanSkills,
}

/// `targets.skills`: skill ids in the site's needed / nice-to-have / avoid buckets.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct CareerPlanSkills {
    #[serde(default)]
    pub needed: Vec<i32>,
    #[serde(default)]
    pub nice: Vec<i32>,
    #[serde(default)]
    pub avoid: Vec<i32>,
}

/// The bucket names `targets.skills` accepts.
pub const SKILL_BUCKETS: [&str; 3] = ["needed", "nice", "avoid"];

/// What a deck slot is for: one of the player's own cards, or the borrowed friend card.
/// Stored as `SMALLINT`; never renumber a variant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[serde(rename_all = "lowercase")]
#[repr(i16)]
pub enum SlotRole {
    Train = 1,
    Friend = 2,
}

/// The support card type a slot wants. Stored as `SMALLINT`; never renumber a variant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[serde(rename_all = "lowercase")]
#[repr(i16)]
pub enum SlotKind {
    Speed = 1,
    Stamina = 2,
    Power = 3,
    Guts = 4,
    Wiz = 5,
    Friend = 6,
    Group = 7,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CareerPlanDeckSlot {
    pub role: SlotRole,
    #[serde(default)]
    pub kind: Option<SlotKind>,
    #[serde(default)]
    pub picks: Vec<i32>,
    #[serde(default)]
    pub why: Option<String>,
}

/// One parent target. `blue`, `pink` and `white` are the game's factor ids.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct CareerPlanParents {
    #[serde(default)]
    pub blue: Vec<i32>,
    #[serde(default)]
    pub pink: Vec<i32>,
    #[serde(default)]
    pub white: Vec<i32>,
    #[serde(default)]
    pub note: Option<String>,
}

/// The factor arrays a parent target accepts.
pub const PARENT_FACTOR_KEYS: [&str; 3] = ["blue", "pink", "white"];

/// The name a plan gets when the client does not send one, and the second resolution step.
pub const DEFAULT_PLAN_NAME: &str = "default";

fn default_plan_name() -> String {
    DEFAULT_PLAN_NAME.to_owned()
}

fn default_style() -> String {
    "senko".to_owned()
}

#[must_use]
pub fn valid_visibility(value: &str) -> bool {
    matches!(value, "private" | "unlisted" | "public")
}

#[must_use]
pub fn valid_style(value: &str) -> bool {
    matches!(value, "nige" | "senko" | "sashi" | "oikomi")
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::PgPool;

    /// The migration chain is not self-contained: earlier migrations index tables the dev dump
    /// creates, so a test database applies only the migrations these tables come from, read from
    /// the migration files themselves.
    async fn apply_schema(pool: &PgPool) -> sqlx::Result<()> {
        sqlx::raw_sql(include_str!(
            "../../migrations/20261207010000_add_career_plans.sql"
        ))
        .execute(pool)
        .await?;
        sqlx::raw_sql(include_str!(
            "../../migrations/20261207020000_add_race_schedules.sql"
        ))
        .execute(pool)
        .await?;
        Ok(())
    }

    fn sample_parts() -> CareerPlanParts {
        CareerPlanParts {
            targets: CareerPlanTargets {
                min_speed: 1200,
                min_stamina: 700,
                min_power: 900,
                min_guts: 500,
                min_wiz: 1100,
                skills: CareerPlanSkills {
                    needed: vec![200331, 200341],
                    nice: vec![200351],
                    avoid: vec![200361],
                },
            },
            deck: vec![
                CareerPlanDeckSlot {
                    role: SlotRole::Train,
                    kind: Some(SlotKind::Speed),
                    picks: vec![30010, 30012],
                    why: None,
                },
                CareerPlanDeckSlot {
                    role: SlotRole::Friend,
                    kind: Some(SlotKind::Friend),
                    picks: vec![30057],
                    why: None,
                },
            ],
            parents: vec![CareerPlanParents {
                blue: vec![10],
                pink: vec![320],
                white: vec![200330],
                note: Some("mile with Teio".into()),
            }],
        }
    }

    async fn insert_plan(pool: &PgPool, parts: &CareerPlanParts) -> sqlx::Result<Uuid> {
        let parent = parts.parents.first().cloned().unwrap_or_default();
        let plan_id: Uuid = sqlx::query_scalar(
            "INSERT INTO career_plans (account_id, name, card_id, scenario_id, style, \
             min_speed, min_stamina, min_power, min_guts, min_wiz, \
             skills_needed, skills_nice, skills_avoid, \
             parent_blue, parent_pink, parent_white, parent_note) \
             VALUES ('900000000001', 'db test', 100602, 4, 'senko', \
             $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) \
             RETURNING plan_id",
        )
        .bind(parts.targets.min_speed)
        .bind(parts.targets.min_stamina)
        .bind(parts.targets.min_power)
        .bind(parts.targets.min_guts)
        .bind(parts.targets.min_wiz)
        .bind(&parts.targets.skills.needed)
        .bind(&parts.targets.skills.nice)
        .bind(&parts.targets.skills.avoid)
        .bind(&parent.blue)
        .bind(&parent.pink)
        .bind(&parent.white)
        .bind(&parent.note)
        .fetch_one(pool)
        .await?;

        let mut tx = pool.begin().await?;
        replace_deck_slots(&mut tx, plan_id, &parts.deck).await?;
        tx.commit().await?;
        Ok(plan_id)
    }

    async fn load_plan(pool: &PgPool, plan_id: Uuid) -> sqlx::Result<CareerPlanRow> {
        sqlx::query_as::<_, CareerPlanRow>(&format!(
            "SELECT {CAREER_PLAN_COLUMNS} FROM career_plans WHERE plan_id = $1"
        ))
        .bind(plan_id)
        .fetch_one(pool)
        .await
    }

    #[sqlx::test(migrations = false)]
    async fn plan_columns_carry_targets_and_parents(pool: PgPool) -> sqlx::Result<()> {
        apply_schema(&pool).await?;
        let plan_id = insert_plan(&pool, &sample_parts()).await?;

        let row = load_plan(&pool, plan_id).await?;
        let targets = row.targets();
        let parents = row.parents();

        assert_eq!(targets.min_speed, 1200);
        assert_eq!(targets.skills.needed, vec![200331, 200341]);
        assert_eq!(targets.skills.avoid, vec![200361]);
        assert_eq!(parents[0].pink, vec![320]);
        assert_eq!(parents[0].note.as_deref(), Some("mile with Teio"));
        Ok(())
    }

    #[sqlx::test(migrations = false)]
    async fn deck_slots_load_in_position_order(pool: PgPool) -> sqlx::Result<()> {
        apply_schema(&pool).await?;
        let plan_id = insert_plan(&pool, &sample_parts()).await?;

        let deck = load_deck_slots(&pool, &[plan_id]).await?;
        let slots = deck.get(&plan_id).expect("deck loaded for the plan");

        assert_eq!(slots.len(), 2);
        assert_eq!(slots[0].kind, Some(SlotKind::Speed));
        assert_eq!(slots[0].picks, vec![30010, 30012], "picks keep their order");
        assert_eq!(slots[1].role, SlotRole::Friend);
        Ok(())
    }

    #[sqlx::test(migrations = false)]
    async fn deck_slots_keep_their_reason(pool: PgPool) -> sqlx::Result<()> {
        apply_schema(&pool).await?;
        let mut parts = sample_parts();
        parts.deck[0].why = Some("bond at speed".into());
        let plan_id = insert_plan(&pool, &parts).await?;

        let deck = load_deck_slots(&pool, &[plan_id]).await?;
        let slots = deck.get(&plan_id).expect("deck loaded for the plan");
        assert_eq!(slots[0].why.as_deref(), Some("bond at speed"));
        assert_eq!(slots[1].why, None);
        Ok(())
    }

    #[sqlx::test(migrations = false)]
    async fn a_slot_without_a_kind_reads_back_without_one(pool: PgPool) -> sqlx::Result<()> {
        apply_schema(&pool).await?;
        let mut parts = sample_parts();
        parts.deck[1].kind = None;
        let plan_id = insert_plan(&pool, &parts).await?;

        let deck = load_deck_slots(&pool, &[plan_id]).await?;
        assert_eq!(deck[&plan_id][1].kind, None);
        Ok(())
    }

    #[sqlx::test(migrations = false)]
    async fn replacing_deck_slots_drops_what_was_there(pool: PgPool) -> sqlx::Result<()> {
        apply_schema(&pool).await?;
        let plan_id = insert_plan(&pool, &sample_parts()).await?;

        let mut tx = pool.begin().await?;
        replace_deck_slots(&mut tx, plan_id, &[]).await?;
        tx.commit().await?;

        let deck = load_deck_slots(&pool, &[plan_id]).await?;
        assert!(deck.get(&plan_id).map(Vec::is_empty).unwrap_or(true));
        Ok(())
    }

    #[sqlx::test(migrations = false)]
    async fn deleting_a_plan_takes_its_deck(pool: PgPool) -> sqlx::Result<()> {
        apply_schema(&pool).await?;
        let plan_id = insert_plan(&pool, &sample_parts()).await?;

        sqlx::query("DELETE FROM career_plans WHERE plan_id = $1")
            .bind(plan_id)
            .execute(&pool)
            .await?;

        let orphans: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM career_plan_deck_slots WHERE plan_id = $1")
                .bind(plan_id)
                .fetch_one(&pool)
                .await?;
        assert_eq!(orphans, 0, "the cascade removed the deck rows");
        Ok(())
    }
}
