use axum::{
    extract::{DefaultBodyLimit, Path, State},
    http::{header::CACHE_CONTROL, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, MethodRouter},
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{
    errors::AppError, handlers::companion::require_owner, middleware::auth::AuthenticatedUser,
    AppState,
};

const MAX_REQUEST_BYTES: usize = 128 * 1024;

pub(super) fn route() -> MethodRouter<AppState> {
    get(read_selection)
        .put(write_selection)
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BYTES))
}

#[derive(Default, Serialize, sqlx::FromRow)]
struct HelperState {
    revision: i64,
    selection: Value,
}

impl IntoResponse for HelperState {
    fn into_response(self) -> Response {
        ([(CACHE_CONTROL, "private, no-store")], Json(self)).into_response()
    }
}

#[derive(Deserialize)]
struct Update {
    base_revision: i64,
    selection: Value,
}

// Keep the resolved setup and its pins together, separate from shareable career plans.
fn validate_selection(selection: &Value) -> Result<(), AppError> {
    if selection["version"].as_u64() != Some(1) {
        return Err(AppError::BadRequest(
            "Unsupported helper selection version".into(),
        ));
    }

    let Some(plan) = selection.get("plan") else {
        return Err(AppError::BadRequest("Missing active career plan".into()));
    };

    if !plan.is_null() {
        let has_id = plan["id"].as_str().is_some_and(|id| !id.is_empty());
        let valid_goal = matches!(plan["runGoal"].as_str(), Some("run" | "loop"));
        let valid_region = matches!(plan["region"].as_str(), Some("global" | "jp"));
        if !has_id || !plan["name"].is_string() || !valid_goal || !valid_region {
            return Err(AppError::BadRequest("Invalid active career plan".into()));
        }
    }

    let pins = &selection["pins"];
    for slot in ["slot1", "slot2"] {
        if !matches!(pins.get(slot), Some(Value::Object(_) | Value::Null)) {
            return Err(AppError::BadRequest(format!(
                "pins.{slot} must be an object or null"
            )));
        }
    }

    if !pins["highlightEnabled"].is_boolean() || !pins["updatedAt"].is_string() {
        return Err(AppError::BadRequest("Invalid parent pin settings".into()));
    }

    Ok(())
}

async fn read_selection(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    user: AuthenticatedUser,
) -> Result<HelperState, AppError> {
    require_owner(&state, &user, &account_id).await?;

    let current = sqlx::query_as::<_, HelperState>(
        "SELECT revision, selection FROM career_helper_selections
         WHERE user_id = $1 AND account_id = $2",
    )
    .bind(user.user_id)
    .bind(account_id)
    .fetch_optional(&state.db)
    .await?;

    Ok(current.unwrap_or_default())
}

async fn write_selection(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    user: AuthenticatedUser,
    Json(update): Json<Update>,
) -> Result<Response, AppError> {
    require_owner(&state, &user, &account_id).await?;
    if update.base_revision < 0 {
        return Err(AppError::BadRequest(
            "base_revision cannot be negative".into(),
        ));
    }

    validate_selection(&update.selection)?;

    // Only revision zero can create a selection, including after a trainer is unlinked.
    let saved = if update.base_revision == 0 {
        sqlx::query_as::<_, HelperState>(
            "INSERT INTO career_helper_selections (user_id, account_id, revision, selection)
             VALUES ($1, $2, 1, $3)
             ON CONFLICT (user_id, account_id) DO NOTHING
             RETURNING revision, selection",
        )
        .bind(user.user_id)
        .bind(account_id)
        .bind(update.selection)
        .fetch_optional(&state.db)
        .await
    } else {
        sqlx::query_as::<_, HelperState>(
            "UPDATE career_helper_selections
             SET selection = $3, revision = revision + 1, updated_at = NOW()
             WHERE user_id = $1 AND account_id = $2 AND revision = $4
             RETURNING revision, selection",
        )
        .bind(user.user_id)
        .bind(account_id)
        .bind(update.selection)
        .bind(update.base_revision)
        .fetch_optional(&state.db)
        .await
    };

    match saved {
        Ok(Some(state)) => Ok(state.into_response()),
        Err(sqlx::Error::Database(error))
            if error.constraint() == Some("career_helper_selection_size") =>
        {
            Err(AppError::BadRequest(
                "Career Helper selection is too large".into(),
            ))
        }
        Err(error) => Err(error.into()),
        Ok(None) => Ok((
            StatusCode::CONFLICT,
            Json(json!({ "status": 409, "error": "Career Helper selection has changed" })),
        )
            .into_response()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::{
        account_deletion::delete_user_account,
        test_support::{insert_user, send, session_of, state_with, unreachable_db, TestSchema},
    };
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    const URL: &str = "/123456/helper/active";

    fn selection() -> Value {
        json!({
            "version": 1,
            "plan": {
                "id": "local-plan",
                "name": "Agnes Digital",
                "runGoal": "loop",
                "region": "global",
                "deck": {"mode": "override", "data": {"slots": []}}
            },
            "pins": {
                "slot1": {"cardId": 100101},
                "slot2": null,
                "highlightEnabled": false,
                "updatedAt": "2026-12-12T12:00:00Z"
            }
        })
    }

    #[test]
    fn validates_both_parts_and_allows_clearing() {
        let mut cleared = selection();
        cleared["plan"] = Value::Null;
        cleared["pins"]["slot1"] = Value::Null;
        assert!(validate_selection(&cleared).is_ok());

        for (path, value) in [
            ("/version", json!(2)),
            ("/plan/id", json!(123)),
            ("/plan/id", json!("")),
            ("/plan/name", Value::Null),
            ("/plan/region", json!("unknown")),
            ("/plan/runGoal", json!("other")),
            ("/pins/slot2", json!([])),
            ("/pins/highlightEnabled", json!(0)),
            ("/pins/updatedAt", Value::Null),
        ] {
            let mut invalid = selection();
            *invalid.pointer_mut(path).unwrap() = value;
            assert!(validate_selection(&invalid).is_err(), "{path}");
        }

        let mut missing = selection();
        missing.as_object_mut().unwrap().remove("plan");
        assert!(validate_selection(&missing).is_err());
    }

    #[tokio::test]
    async fn anonymous_requests_cannot_read_or_change_a_selection() {
        let app = super::super::router().with_state(state_with(unreachable_db()));
        for method in ["GET", "PUT"] {
            let reply = send(app.clone(), method, URL, None, None).await;
            assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
        }
    }

    #[tokio::test]
    async fn rejects_oversized_requests_before_database_access() {
        let app = super::super::router().with_state(state_with(unreachable_db()));
        let (header, value) = session_of(uuid::Uuid::new_v4()).unwrap();
        let request = Request::put(URL)
            .header(header, value)
            .header("Content-Type", "application/json")
            .body(Body::from(" ".repeat(MAX_REQUEST_BYTES + 1)))
            .unwrap();

        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL pointing to local PostgreSQL"]
    async fn private_revisioned_selection_follows_the_verified_link() -> anyhow::Result<()> {
        let schema = TestSchema::create().await?;
        let db = &schema.db;
        let result = async {
            let owner = insert_user(db, "owner").await?;
            let other = insert_user(db, "other").await?;
            let app = super::super::router().with_state(state_with(db.clone()));
            let get = |id| send(app.clone(), "GET", URL, session_of(id), None);
            let put = |id, base_revision: i64, data: Value| {
                let body = json!({"base_revision": base_revision, "selection": data});
                send(app.clone(), "PUT", URL, session_of(id), Some(body))
            };

            assert_eq!(get(owner).await.status, StatusCode::FORBIDDEN);
            assert_eq!(
                put(owner, 0, selection()).await.status,
                StatusCode::FORBIDDEN
            );

            sqlx::query(
                "INSERT INTO linked_accounts (user_id, account_id, verification_status)
                         VALUES ($1, '123456', 'verified'), ($2, '123456', 'verified')",
            )
            .bind(owner)
            .bind(other)
            .execute(db)
            .await?;

            let empty = json!({"revision": 0, "selection": null});
            assert_eq!(get(owner).await.body, empty);
            assert_eq!(
                put(owner, 3, selection()).await.status,
                StatusCode::CONFLICT
            );
            // PostgreSQL expands scientific notation when enforcing its JSONB limit.
            let mut large = selection();
            large["extra"] = json!(vec![1.0e300; 700]);
            assert_eq!(put(owner, 0, large).await.status, StatusCode::BAD_REQUEST);

            let first = put(owner, 0, selection()).await;
            assert_eq!(first.body, json!({"revision": 1, "selection": selection()}));
            assert_eq!(get(owner).await.body, first.body);
            assert_eq!(get(other).await.body, empty);
            assert_eq!(
                put(owner, 0, selection()).await.status,
                StatusCode::CONFLICT
            );

            let mut next = selection();
            next["plan"] = Value::Null;
            next["pins"]["slot1"] = Value::Null;
            let updated = put(owner, 1, next.clone()).await;
            assert_eq!(updated.body, json!({"revision": 2, "selection": next}));
            assert_eq!(
                put(owner, 1, selection()).await.status,
                StatusCode::CONFLICT
            );
            assert_eq!(get(owner).await.body, updated.body);

            let separate = put(other, 0, selection()).await;
            delete_user_account(db, owner).await?;
            let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM career_helper_selections")
                .fetch_one(db)
                .await?;
            assert_eq!(count, 1);
            assert_eq!(get(other).await.body, separate.body);
            Ok::<_, anyhow::Error>(())
        }
        .await;

        schema.drop().await?;
        result
    }
}
