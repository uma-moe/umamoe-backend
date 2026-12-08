use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{FromRow, PgPool};
use std::collections::HashMap;
use uuid::Uuid;

/// A stored career plan. Identity is `(account_id, card_id, scenario_id, style, name)`;
/// a plan carries no goal (contract D1), so it resolves on a cold account with the game closed.
#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct CareerPlanRow {
    pub plan_id: Uuid,
    pub account_id: String,
    pub user_id_owner: Option<Uuid>,
    pub name: String,
    pub card_id: i32,
    pub scenario_id: i32,
    pub style: String,
    pub speed: i32,
    pub stamina: i32,
    pub power: i32,
    pub guts: i32,
    pub wiz: i32,
    pub parent_note: Option<String>,
    pub note: Option<String>,
    pub visibility: String,
    pub share_id: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Column list shared by every `career_plans` query that maps into `CareerPlanRow`.
/// The skill, deck and parent rows live in their own tables and are loaded separately.
pub const CAREER_PLAN_COLUMNS: &str = "plan_id, account_id, user_id_owner, name, card_id, \
     scenario_id, style, speed, stamina, power, guts, wiz, parent_note, note, visibility, \
     share_id, created_at, updated_at";

/// Body of `PUT /api/v4/career-plans/:account_id`. Upserts on `(name, card_id, scenario_id, style)`.
/// `targets`, `deck` and `parents` stay raw JSON so validation can name the offending field.
#[derive(Debug, Clone, Deserialize)]
pub struct CareerPlanUpsertRequest {
    #[serde(default = "default_plan_name")]
    pub name: String,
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
    pub fn into_response(self, share_url_base: &str, parts: CareerPlanParts) -> CareerPlanResponse {
        let share_path = self
            .share_id
            .as_ref()
            .map(|share_id| format!("{share_url_base}/{share_id}"));
        // The note is a column; the wire carries it on the parent target, which is the only
        // field a plan has for it.
        let mut parents = parts.parents;
        match parents.first_mut() {
            Some(first) => first.note = self.parent_note.clone(),
            None if self.parent_note.is_some() => parents.push(CareerPlanParents {
                note: self.parent_note.clone(),
                ..CareerPlanParents::default()
            }),
            None => {}
        }
        CareerPlanResponse {
            plan_id: self.plan_id,
            account_id: self.account_id,
            name: self.name,
            card_id: self.card_id,
            scenario_id: self.scenario_id,
            style: self.style,
            targets: parts.targets,
            deck: parts.deck,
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
    /// Reads the request body's validated JSON into the typed parts.
    pub fn from_request(
        targets: &Value,
        deck: &Value,
        parents: &Value,
    ) -> Result<Self, serde_json::Error> {
        let targets: CareerPlanTargets = serde_json::from_value(targets.clone())?;
        let deck: Vec<CareerPlanDeckSlot> = serde_json::from_value(deck.clone())?;
        let parents: Vec<CareerPlanParents> = serde_json::from_value(parents.clone())?;
        Ok(Self {
            targets,
            deck,
            parents,
        })
    }

    #[must_use]
    pub fn parent_note(&self) -> Option<&str> {
        self.parents.first().and_then(|entry| entry.note.as_deref())
    }
}

#[derive(Debug, Clone, FromRow)]
struct SkillRow {
    plan_id: Uuid,
    bucket: String,
    skill_id: i32,
}

#[derive(Debug, Clone, FromRow)]
struct DeckRow {
    plan_id: Uuid,
    position: i16,
    role: String,
    kind: String,
    support_card_ids: Vec<i32>,
}

#[derive(Debug, Clone, FromRow)]
struct FactorRow {
    plan_id: Uuid,
    kind: String,
    factor_id: i32,
}

fn assemble(
    skills: Vec<SkillRow>,
    deck: Vec<DeckRow>,
    factors: Vec<FactorRow>,
) -> HashMap<Uuid, CareerPlanParts> {
    let mut parts: HashMap<Uuid, CareerPlanParts> = HashMap::new();
    for row in skills {
        let entry = parts.entry(row.plan_id).or_default();
        match row.bucket.as_str() {
            "needed" => entry.targets.skills.needed.push(row.skill_id),
            "nice" => entry.targets.skills.nice.push(row.skill_id),
            _ => entry.targets.skills.avoid.push(row.skill_id),
        }
    }
    for row in deck {
        let entry = parts.entry(row.plan_id).or_default();
        entry.deck.push(CareerPlanDeckSlot {
            role: row.role,
            kind: Some(row.kind),
            picks: row.support_card_ids,
            why: None,
        });
    }
    let mut notes: HashMap<Uuid, CareerPlanParents> = HashMap::new();
    for row in factors {
        let entry = notes
            .entry(row.plan_id)
            .or_insert_with(|| CareerPlanParents {
                blue: Vec::new(),
                pink: Vec::new(),
                white: Vec::new(),
                note: None,
            });
        match row.kind.as_str() {
            "blue" => entry.blue.push(row.factor_id),
            "pink" => entry.pink.push(row.factor_id),
            _ => entry.white.push(row.factor_id),
        }
    }
    for (plan_id, parents) in notes {
        parts.entry(plan_id).or_default().parents.push(parents);
    }
    parts
}

/// Loads the skill, deck and parent rows for a set of plans, keyed by plan id.
pub async fn load_plan_parts(
    db: &PgPool,
    plan_ids: &[Uuid],
) -> Result<HashMap<Uuid, CareerPlanParts>, sqlx::Error> {
    if plan_ids.is_empty() {
        return Ok(HashMap::new());
    }

    let skills = sqlx::query_as::<_, SkillRow>(
        "SELECT plan_id, bucket, skill_id FROM career_plan_skills \
         WHERE plan_id = ANY($1) ORDER BY plan_id, skill_id",
    )
    .bind(plan_ids)
    .fetch_all(db)
    .await?;
    let deck = sqlx::query_as::<_, DeckRow>(
        "SELECT plan_id, position, role, kind, support_card_ids FROM career_plan_deck_slots \
         WHERE plan_id = ANY($1) ORDER BY plan_id, position",
    )
    .bind(plan_ids)
    .fetch_all(db)
    .await?;
    let factors = sqlx::query_as::<_, FactorRow>(
        "SELECT plan_id, kind, factor_id FROM career_plan_parents \
         WHERE plan_id = ANY($1) ORDER BY plan_id, kind, factor_id",
    )
    .bind(plan_ids)
    .fetch_all(db)
    .await?;

    Ok(assemble(skills, deck, factors))
}

/// Replaces a plan's child rows. Call inside the transaction that wrote the plan row.
pub async fn replace_plan_parts(
    tx: &mut sqlx::PgConnection,
    plan_id: Uuid,
    parts: &CareerPlanParts,
) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM career_plan_skills WHERE plan_id = $1")
        .bind(plan_id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("DELETE FROM career_plan_deck_slots WHERE plan_id = $1")
        .bind(plan_id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("DELETE FROM career_plan_parents WHERE plan_id = $1")
        .bind(plan_id)
        .execute(&mut *tx)
        .await?;

    for (bucket, skills) in [
        ("needed", &parts.targets.skills.needed),
        ("nice", &parts.targets.skills.nice),
        ("avoid", &parts.targets.skills.avoid),
    ] {
        for skill_id in skills {
            sqlx::query(
                "INSERT INTO career_plan_skills (plan_id, bucket, skill_id) VALUES ($1, $2, $3)",
            )
            .bind(plan_id)
            .bind(bucket)
            .bind(skill_id)
            .execute(&mut *tx)
            .await?;
        }
    }

    for (position, slot) in parts.deck.iter().enumerate() {
        sqlx::query(
            "INSERT INTO career_plan_deck_slots \
             (plan_id, position, role, kind, support_card_ids) VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(plan_id)
        .bind(position as i16)
        .bind(&slot.role)
        .bind(slot.kind.clone().unwrap_or_default())
        .bind(&slot.picks)
        .execute(&mut *tx)
        .await?;
    }

    if let Some(parent) = parts.parents.first() {
        for (kind, factors) in [
            ("blue", &parent.blue),
            ("pink", &parent.pink),
            ("white", &parent.white),
        ] {
            for factor_id in factors {
                sqlx::query(
                    "INSERT INTO career_plan_parents (plan_id, kind, factor_id) \
                     VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
                )
                .bind(plan_id)
                .bind(kind)
                .bind(factor_id)
                .execute(&mut *tx)
                .await?;
            }
        }
    }

    Ok(())
}

// ── Typed plan parts, decoded from the JSONB columns ────────────────────────

/// `targets`: five stat goals plus the desired skill list.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct CareerPlanTargets {
    #[serde(default)]
    pub speed: i32,
    #[serde(default)]
    pub stamina: i32,
    #[serde(default)]
    pub power: i32,
    #[serde(default)]
    pub guts: i32,
    #[serde(default)]
    pub wiz: i32,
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CareerPlanDeckSlot {
    #[serde(default)]
    pub role: String,
    #[serde(default)]
    pub kind: Option<String>,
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
        sqlx::raw_sql(include_str!("../../migrations/20261207010000_add_career_plans.sql"))
            .execute(pool)
            .await?;
        sqlx::raw_sql(include_str!("../../migrations/20261207020000_add_race_schedules.sql"))
            .execute(pool)
            .await?;
        Ok(())
    }

    async fn new_plan(pool: &PgPool, parent_note: Option<&str>) -> sqlx::Result<Uuid> {
        let plan_id: Uuid = sqlx::query_scalar(
            "INSERT INTO career_plans \
             (account_id, name, card_id, scenario_id, style, parent_note) \
             VALUES ('900000000001', 'db test', 100602, 4, 'senko', $1) RETURNING plan_id",
        )
        .bind(parent_note)
        .fetch_one(pool)
        .await?;
        Ok(plan_id)
    }

    fn sample_parts() -> CareerPlanParts {
        CareerPlanParts {
            targets: CareerPlanTargets {
                speed: 1200,
                stamina: 700,
                power: 900,
                guts: 500,
                wiz: 1100,
                skills: CareerPlanSkills {
                    needed: vec![200331, 200341],
                    nice: vec![200351],
                    avoid: vec![200361],
                },
            },
            deck: vec![CareerPlanDeckSlot {
                role: "train".into(),
                kind: Some("speed".into()),
                picks: vec![30010, 30012],
                why: None,
            }],
            parents: vec![CareerPlanParents {
                blue: vec![10],
                pink: vec![320],
                white: vec![200330],
                note: None,
            }],
        }
    }

    #[sqlx::test(migrations = false)]
    async fn plan_parts_round_trip_through_their_tables(pool: PgPool) -> sqlx::Result<()> {
        apply_schema(&pool).await?;
        let plan_id = new_plan(&pool, Some("mile with Teio")).await?;
        let parts = sample_parts();

        let mut tx = pool.begin().await?;
        replace_plan_parts(&mut tx, plan_id, &parts).await?;
        tx.commit().await?;

        let loaded = load_plan_parts(&pool, &[plan_id]).await?;
        let loaded = loaded.get(&plan_id).expect("parts loaded for the plan");

        assert_eq!(loaded.targets.skills.needed, vec![200331, 200341], "buckets keep their own ids");
        assert_eq!(loaded.targets.skills.avoid, vec![200361]);
        assert_eq!(loaded.deck.len(), 1);
        assert_eq!(loaded.deck[0].picks, vec![30010, 30012], "picks keep their order");
        assert_eq!(loaded.parents[0].pink, vec![320]);
        Ok(())
    }

    #[sqlx::test(migrations = false)]
    async fn replacing_parts_drops_what_was_there(pool: PgPool) -> sqlx::Result<()> {
        apply_schema(&pool).await?;
        let plan_id = new_plan(&pool, None).await?;
        let mut tx = pool.begin().await?;
        replace_plan_parts(&mut tx, plan_id, &sample_parts()).await?;
        tx.commit().await?;

        let mut second = sample_parts();
        second.targets.skills.needed = vec![200399];
        second.deck.clear();
        let mut tx = pool.begin().await?;
        replace_plan_parts(&mut tx, plan_id, &second).await?;
        tx.commit().await?;

        let loaded = load_plan_parts(&pool, &[plan_id]).await?;
        let loaded = loaded.get(&plan_id).expect("parts loaded for the plan");
        assert_eq!(loaded.targets.skills.needed, vec![200399]);
        assert!(loaded.deck.is_empty(), "the old deck rows are gone");
        Ok(())
    }

    #[sqlx::test(migrations = false)]
    async fn deleting_a_plan_takes_its_rows(pool: PgPool) -> sqlx::Result<()> {
        apply_schema(&pool).await?;
        let plan_id = new_plan(&pool, None).await?;
        let mut tx = pool.begin().await?;
        replace_plan_parts(&mut tx, plan_id, &sample_parts()).await?;
        tx.commit().await?;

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

    #[sqlx::test(migrations = false)]
    async fn the_parent_note_returns_on_the_parent_target(pool: PgPool) -> sqlx::Result<()> {
        apply_schema(&pool).await?;
        let plan_id = new_plan(&pool, Some("mile with Teio")).await?;
        let mut tx = pool.begin().await?;
        replace_plan_parts(&mut tx, plan_id, &sample_parts()).await?;
        tx.commit().await?;

        let row = sqlx::query_as::<_, CareerPlanRow>(&format!(
            "SELECT {CAREER_PLAN_COLUMNS} FROM career_plans WHERE plan_id = $1"
        ))
        .bind(plan_id)
        .fetch_one(&pool)
        .await?;
        let mut loaded = load_plan_parts(&pool, &[plan_id]).await?;
        let response = row.into_response("/career-plans", loaded.remove(&plan_id).unwrap_or_default());

        assert_eq!(response.parents[0].note.as_deref(), Some("mile with Teio"));
        Ok(())
    }
}
