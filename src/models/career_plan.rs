use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::FromRow;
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
    pub targets: Value,
    pub deck: Value,
    pub parents: Value,
    pub note: Option<String>,
    pub visibility: String,
    pub share_id: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Column list shared by every `career_plans` query that maps into `CareerPlanRow`.
pub const CAREER_PLAN_COLUMNS: &str = "plan_id, account_id, user_id_owner, name, card_id, \
     scenario_id, style, targets, deck, parents, note, visibility, share_id, created_at, updated_at";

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
    pub targets: Value,
    pub deck: Value,
    pub parents: Value,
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
    pub fn into_response(self, share_url_base: &str) -> CareerPlanResponse {
        let share_path = self
            .share_id
            .as_ref()
            .map(|share_id| format!("{share_url_base}/{share_id}"));
        CareerPlanResponse {
            plan_id: self.plan_id,
            account_id: self.account_id,
            name: self.name,
            card_id: self.card_id,
            scenario_id: self.scenario_id,
            style: self.style,
            targets: self.targets,
            deck: self.deck,
            parents: self.parents,
            note: self.note,
            visibility: self.visibility,
            share_id: self.share_id,
            share_path,
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
    }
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
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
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
