use serde_json::Value;

// A share can contain a snapshot, an archive payload or a reconstructed log with nested turns.
pub(super) fn redact_trainer(value: &mut Value) {
    redact_fields(value, false);
}

fn redact_fields(value: &mut Value, identity_record: bool) {
    match value {
        Value::Array(entries) => {
            for entry in entries {
                redact_fields(entry, identity_record);
            }
        }
        Value::Object(fields) => {
            fields.retain(|key, field| {
                if identifies_trainer(key, identity_record) {
                    return false;
                }

                let nested_identity = matches!(
                    key.as_str(),
                    "trainer" | "player" | "account" | "user" | "owner"
                );
                if nested_identity && !field.is_object() && !field.is_array() {
                    return false;
                }

                redact_fields(field, nested_identity);
                true
            });
        }
        _ => {}
    }
}

fn identifies_trainer(key: &str, identity_record: bool) -> bool {
    if identity_record
        && matches!(
            key,
            "id" | "name" | "label" | "nickname" | "display_name" | "displayName"
        )
    {
        return true;
    }

    matches!(
        key,
        "account_id"
            | "accountId"
            | "player_id"
            | "playerId"
            | "viewer_id"
            | "viewerId"
            | "trainer_id"
            | "trainerId"
            | "user_id"
            | "userId"
            | "player_label"
            | "playerLabel"
            | "trainer_label"
            | "trainerLabel"
            | "trainer_name"
            | "trainerName"
            | "player_name"
            | "playerName"
            | "user_name"
            | "userName"
            | "username"
            | "account_name"
            | "accountName"
    ) || key.ends_with("_account_id")
        || key.ends_with("AccountId")
        || key.ends_with("_viewer_id")
        || key.ends_with("ViewerId")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn legacy_turn_logs_keep_game_data_without_identity_fields() {
        let mut log = json!({
            "account_id": "123",
            "turns": [{
                "trainer": {"name": "Hidden", "id": 123, "rank": 4},
                "playerLabel": "Hidden",
                "chara_info": {
                    "card_id": 321,
                    "name": "Special Week",
                    "owner_viewer_id": 123,
                    "support_card_array": [{"lender_account_id": "456", "support_card_id": 100}]
                }
            }]
        });

        redact_trainer(&mut log);

        assert_eq!(
            log,
            json!({
                "turns": [{
                    "trainer": {"rank": 4},
                    "chara_info": {
                        "card_id": 321,
                        "name": "Special Week",
                        "support_card_array": [{"support_card_id": 100}]
                    }
                }]
            })
        );
    }
}
