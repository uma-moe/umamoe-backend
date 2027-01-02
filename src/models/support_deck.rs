use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

use crate::models::career_plan::{CareerPlanDeckSlot, SlotKind, SlotRole};
use crate::models::region::Region;

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct SupportDeckRow {
    pub deck_id: Uuid,
    pub account_id: String,
    pub region: Region,
    pub user_id_owner: Option<Uuid>,
    pub name: String,
    pub note: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

pub const SUPPORT_DECK_COLUMNS: &str =
    "deck_id, account_id, region, user_id_owner, name, note, created_at, updated_at";

#[derive(Debug, Clone, Deserialize)]
pub struct SupportDeckUpsertRequest {
    pub name: String,
    #[serde(default)]
    pub region: Region,
    #[serde(default)]
    pub slots: Value,
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SupportDeckResponse {
    pub deck_id: Uuid,
    pub account_id: String,
    pub region: Region,
    pub name: String,
    pub slots: Vec<CareerPlanDeckSlot>,
    pub note: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl SupportDeckRow {
    #[must_use]
    pub fn into_response(self, slots: Vec<CareerPlanDeckSlot>) -> SupportDeckResponse {
        SupportDeckResponse {
            deck_id: self.deck_id,
            account_id: self.account_id,
            region: self.region,
            name: self.name,
            slots,
            note: self.note,
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
    }
}

#[derive(Debug, Clone, FromRow)]
struct DeckSlotRow {
    deck_id: Uuid,
    role: SlotRole,
    kind: Option<SlotKind>,
    support_card_ids: Vec<i32>,
    why: Option<String>,
}

pub async fn load_support_deck_slots(
    db: &PgPool,
    deck_ids: &[Uuid],
) -> Result<HashMap<Uuid, Vec<CareerPlanDeckSlot>>, sqlx::Error> {
    let mut by_deck: HashMap<Uuid, Vec<CareerPlanDeckSlot>> = HashMap::new();
    if deck_ids.is_empty() {
        return Ok(by_deck);
    }

    let rows = sqlx::query_as::<_, DeckSlotRow>(
        "SELECT deck_id, role, kind, support_card_ids, why FROM support_deck_slots \
         WHERE deck_id = ANY($1) ORDER BY deck_id, position",
    )
    .bind(deck_ids)
    .fetch_all(db)
    .await?;

    for row in rows {
        by_deck
            .entry(row.deck_id)
            .or_default()
            .push(CareerPlanDeckSlot {
                role: row.role,
                kind: row.kind,
                picks: row.support_card_ids,
                why: row.why,
            });
    }
    Ok(by_deck)
}

pub async fn replace_support_deck_slots(
    tx: &mut sqlx::PgConnection,
    deck_id: Uuid,
    slots: &[CareerPlanDeckSlot],
) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM support_deck_slots WHERE deck_id = $1")
        .bind(deck_id)
        .execute(&mut *tx)
        .await?;
    if slots.is_empty() {
        return Ok(());
    }

    let mut insert = sqlx::QueryBuilder::new(
        "INSERT INTO support_deck_slots (deck_id, position, role, kind, support_card_ids, why) ",
    );
    insert.push_values(slots.iter().zip(0_i16..), |mut row, (slot, position)| {
        row.push_bind(deck_id)
            .push_bind(position)
            .push_bind(slot.role)
            .push_bind(slot.kind)
            .push_bind(&slot.picks)
            .push_bind(&slot.why);
    });
    insert.build().execute(&mut *tx).await?;
    Ok(())
}
