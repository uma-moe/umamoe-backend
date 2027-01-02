use axum::{
    extract::{Path, Query, State},
    routing::{delete, get},
    Json, Router,
};
use serde::Deserialize;
use serde_json::json;
use uuid::Uuid;

use crate::errors::AppError;
use crate::handlers::career_plans::{
    array_or_empty, validate_deck_slot, validate_name, MAX_DECK_SLOTS, MAX_NOTE_CHARS,
};
use crate::handlers::companion::require_owner;
use crate::middleware::auth::AuthenticatedUser;
use crate::models::career_plan::CareerPlanDeckSlot;
use crate::models::region::Region;
use crate::models::support_deck::{
    load_support_deck_slots, replace_support_deck_slots, SupportDeckResponse, SupportDeckRow,
    SupportDeckUpsertRequest, SUPPORT_DECK_COLUMNS,
};

const MAX_DECKS_PER_ACCOUNT: i64 = 100;

pub fn router() -> Router<crate::AppState> {
    Router::new()
        .route("/:account_id", get(list_decks).put(upsert_deck))
        .route("/:account_id/:deck_id", delete(delete_deck))
}

#[derive(Debug, Deserialize, Default)]
pub struct DeckListQuery {
    #[serde(default)]
    pub region: Option<Region>,
}

async fn list_decks(
    State(state): State<crate::AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<DeckListQuery>,
    auth_user: AuthenticatedUser,
) -> Result<Json<Vec<SupportDeckResponse>>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;

    let rows = sqlx::query_as::<_, SupportDeckRow>(&format!(
        r#"
        SELECT {SUPPORT_DECK_COLUMNS}
        FROM support_decks
        WHERE account_id = $1
          AND ($2::varchar IS NULL OR region = $2)
        ORDER BY updated_at DESC
        "#
    ))
    .bind(&account_id)
    .bind(query.region)
    .fetch_all(&state.db)
    .await?;

    let ids: Vec<Uuid> = rows.iter().map(|row| row.deck_id).collect();
    let mut slots_by_deck = load_support_deck_slots(&state.db, &ids).await?;

    Ok(Json(
        rows.into_iter()
            .map(|row| {
                let slots = slots_by_deck.remove(&row.deck_id).unwrap_or_default();
                row.into_response(slots)
            })
            .collect(),
    ))
}

async fn upsert_deck(
    State(state): State<crate::AppState>,
    Path(account_id): Path<String>,
    auth_user: AuthenticatedUser,
    Json(body): Json<SupportDeckUpsertRequest>,
) -> Result<Json<SupportDeckResponse>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    let (name, slots) = validate_deck(&body)?;

    let mut tx = state.db.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext('support_decks:' || $1))")
        .bind(&account_id)
        .execute(&mut *tx)
        .await?;

    let row = sqlx::query_as::<_, SupportDeckRow>(&format!(
        r#"
        INSERT INTO support_decks (account_id, region, user_id_owner, name, note)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (account_id, region, name) DO UPDATE SET
            note = EXCLUDED.note,
            updated_at = NOW()
        RETURNING {SUPPORT_DECK_COLUMNS}
        "#
    ))
    .bind(&account_id)
    .bind(body.region)
    .bind(auth_user.user_id)
    .bind(name)
    .bind(&body.note)
    .fetch_one(&mut *tx)
    .await?;

    let stored: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM support_decks WHERE account_id = $1")
            .bind(&account_id)
            .fetch_one(&mut *tx)
            .await?;
    if stored > MAX_DECKS_PER_ACCOUNT {
        return Err(AppError::BadRequest(format!(
            "an account holds at most {MAX_DECKS_PER_ACCOUNT} support decks"
        )));
    }

    replace_support_deck_slots(&mut tx, row.deck_id, &slots).await?;
    tx.commit().await?;

    Ok(Json(row.into_response(slots)))
}

async fn delete_deck(
    State(state): State<crate::AppState>,
    Path((account_id, deck_id)): Path<(String, Uuid)>,
    auth_user: AuthenticatedUser,
) -> Result<Json<serde_json::Value>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;

    let deleted = sqlx::query("DELETE FROM support_decks WHERE account_id = $1 AND deck_id = $2")
        .bind(&account_id)
        .bind(deck_id)
        .execute(&state.db)
        .await?
        .rows_affected();

    if deleted == 0 {
        return Err(AppError::NotFound("No such support deck".into()));
    }
    Ok(Json(json!({ "deleted": deleted })))
}

fn validate_deck(
    body: &SupportDeckUpsertRequest,
) -> Result<(&str, Vec<CareerPlanDeckSlot>), AppError> {
    let name = validate_name(&body.name)?;
    if body
        .note
        .as_deref()
        .is_some_and(|note| note.chars().count() > MAX_NOTE_CHARS)
    {
        return Err(AppError::BadRequest(format!(
            "note is at most {MAX_NOTE_CHARS} characters"
        )));
    }

    let raw_slots = array_or_empty(&body.slots, "slots")?;
    if raw_slots.len() > MAX_DECK_SLOTS {
        return Err(AppError::BadRequest(format!(
            "slots holds at most {MAX_DECK_SLOTS} slots"
        )));
    }
    for (index, slot) in raw_slots.iter().enumerate() {
        validate_deck_slot(slot, &format!("slots[{index}]"))?;
    }

    let slots = serde_json::from_value::<Option<Vec<CareerPlanDeckSlot>>>(body.slots.clone())
        .map_err(|err| AppError::BadRequest(format!("invalid deck slots: {err}")))?
        .unwrap_or_default();

    Ok((name, slots))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::career_plan::{SlotKind, SlotRole};
    use serde_json::Value;

    fn deck_body(slots: Value) -> SupportDeckUpsertRequest {
        SupportDeckUpsertRequest {
            name: "Mile Speed Core".to_owned(),
            region: Region::Global,
            slots,
            note: Some("Standard 2 spd 2 wit".to_owned()),
        }
    }

    #[test]
    fn valid_deck_trims_name_and_parses_slots() {
        let mut body = deck_body(json!([
            { "role": "train", "kind": "speed", "picks": [30028, 30010], "why": "Core" },
            { "role": "friend", "kind": "friend", "picks": [30057] }
        ]));
        body.name = "  Mile Speed Core  ".to_owned();

        let (name, slots) = validate_deck(&body).unwrap();
        assert_eq!(name, "Mile Speed Core");
        assert_eq!(slots.len(), 2);
        assert_eq!(slots[0].role, SlotRole::Train);
        assert_eq!(slots[0].kind, Some(SlotKind::Speed));
        assert_eq!(slots[0].picks, vec![30028, 30010]);
        assert_eq!(slots[1].role, SlotRole::Friend);
    }

    #[test]
    fn empty_or_overlong_names_and_notes_are_refused() {
        for bad_name in ["", "   ", &"x".repeat(65)] {
            let mut body = deck_body(json!([]));
            body.name = bad_name.to_owned();
            assert!(validate_deck(&body).is_err(), "{bad_name:?} was accepted");
        }

        let mut body = deck_body(json!([]));
        body.name = "\u{3042}".repeat(64);
        body.note = Some("\u{3042}".repeat(MAX_NOTE_CHARS));
        assert!(validate_deck(&body).is_ok());

        body.note = Some("x".repeat(MAX_NOTE_CHARS + 1));
        assert!(validate_deck(&body).is_err());
    }

    #[test]
    fn omitted_optional_fields_default_cleanly() {
        let body: SupportDeckUpsertRequest =
            serde_json::from_value(json!({ "name": "Minimal" })).unwrap();
        assert_eq!(body.region, Region::Global);
        assert_eq!(body.note, None);
        let (name, slots) = validate_deck(&body).unwrap();
        assert_eq!(name, "Minimal");
        assert!(slots.is_empty());
    }

    #[test]
    fn null_slots_mean_empty_deck_and_oversized_or_malformed_slots_are_refused() {
        let (_, slots) = validate_deck(&deck_body(Value::Null)).unwrap();
        assert!(slots.is_empty());

        let slot = json!({ "role": "train", "kind": "speed", "picks": [30028] });
        assert!(validate_deck(&deck_body(json!(vec![slot.clone(); MAX_DECK_SLOTS]))).is_ok());
        assert!(validate_deck(&deck_body(json!(vec![slot; MAX_DECK_SLOTS + 1]))).is_err());

        for bad in [
            json!("not-an-array"),
            json!([{ "role": "train", "picks": [30028, 30028] }]),
            json!([{ "role": "train", "picks": [0] }]),
            json!([{ "role": "train", "picks": [-1] }]),
            json!([{ "role": "train", "picks": [3_000_000_000_i64] }]),
            json!([{ "role": "train", "why": "x".repeat(201) }]),
            json!([{ "role": "unknown", "picks": [30028] }]),
            json!([{ "role": "train", "kind": "invalid" }]),
        ] {
            assert!(
                validate_deck(&deck_body(bad.clone())).is_err(),
                "{bad} was accepted"
            );
        }
    }

    #[tokio::test]
    async fn signed_out_requests_are_refused() {
        use crate::handlers::test_support::{send, state_with, unreachable_db};
        use axum::http::StatusCode;

        let app = router().with_state(state_with(unreachable_db()));
        let deck_id = Uuid::new_v4();

        for (method, path, body) in [
            ("GET", "/123456".to_owned(), None),
            (
                "PUT",
                "/123456".to_owned(),
                Some(json!({ "name": "Deck", "slots": [] })),
            ),
            ("DELETE", format!("/123456/{deck_id}"), None),
        ] {
            let reply = send(app.clone(), method, &path, None, body).await;
            assert_eq!(reply.status, StatusCode::UNAUTHORIZED, "{method} {path}");
        }
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL pointing to local PostgreSQL"]
    async fn decks_round_trip_and_delete_cascade() -> anyhow::Result<()> {
        use crate::handlers::test_support::{
            insert_user, send, session_of, state_with, TestSchema,
        };
        use axum::http::StatusCode;

        let schema = TestSchema::create().await?;
        let db = &schema.db;
        let result = async {
            let owner = insert_user(db, "deck-owner").await?;
            let stranger = insert_user(db, "deck-stranger").await?;
            sqlx::query(
                "INSERT INTO linked_accounts (user_id, account_id, verification_status)
                 VALUES ($1, '123456', 'verified')",
            )
            .bind(owner)
            .execute(db)
            .await?;

            let app = router().with_state(state_with(db.clone()));
            let body = json!({
                "name": "CM Mile Deck",
                "region": "global",
                "slots": [
                    { "role": "train", "kind": "speed", "picks": [30028, 30010], "why": "Top speed" },
                    { "role": "friend", "kind": "friend", "picks": [30057] }
                ],
                "note": "Borrow MLB friend"
            });

            let forbidden = send(
                app.clone(),
                "PUT",
                "/123456",
                session_of(stranger),
                Some(body.clone()),
            )
            .await;
            assert_eq!(forbidden.status, StatusCode::FORBIDDEN);

            let saved = send(app.clone(), "PUT", "/123456", session_of(owner), Some(body)).await;
            assert_eq!(saved.status, StatusCode::OK);
            let deck_id = saved.body["deck_id"].as_str().unwrap().to_owned();
            assert_eq!(saved.body["slots"].as_array().unwrap().len(), 2);

            // Conflict update preserves deck_id and replaces slots (including clearing them).
            let updated = send(
                app.clone(),
                "PUT",
                "/123456",
                session_of(owner),
                Some(json!({
                    "name": "CM Mile Deck",
                    "region": "global",
                    "slots": [],
                    "note": "Cleared"
                })),
            )
            .await;
            assert_eq!(updated.status, StatusCode::OK);
            assert_eq!(updated.body["deck_id"], deck_id);
            assert_eq!(updated.body["note"], "Cleared");
            assert!(updated.body["slots"].as_array().unwrap().is_empty());

            // Same name in JP is stored separately.
            let jp = send(
                app.clone(),
                "PUT",
                "/123456",
                session_of(owner),
                Some(json!({ "name": "CM Mile Deck", "region": "jp", "slots": [] })),
            )
            .await;
            assert_eq!(jp.status, StatusCode::OK);
            assert_ne!(jp.body["deck_id"], deck_id);

            let listed = send(
                app.clone(),
                "GET",
                "/123456?region=global",
                session_of(owner),
                None,
            )
            .await;
            assert_eq!(listed.status, StatusCode::OK);
            assert_eq!(listed.body.as_array().unwrap().len(), 1);
            assert_eq!(listed.body[0]["deck_id"], deck_id);

            let missing = send(
                app.clone(),
                "DELETE",
                &format!("/123456/{}", Uuid::new_v4()),
                session_of(owner),
                None,
            )
            .await;
            assert_eq!(missing.status, StatusCode::NOT_FOUND);

            let removed = send(
                app.clone(),
                "DELETE",
                &format!("/123456/{deck_id}"),
                session_of(owner),
                None,
            )
            .await;
            assert_eq!(removed.status, StatusCode::OK);

            let orphan_slots: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM support_deck_slots WHERE deck_id = $1::uuid",
            )
            .bind(&deck_id)
            .fetch_one(db)
            .await?;
            assert_eq!(orphan_slots, 0);

            Ok::<_, anyhow::Error>(())
        }
        .await;

        schema.drop().await?;
        result
    }
}
