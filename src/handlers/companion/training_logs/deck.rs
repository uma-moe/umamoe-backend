use serde_json::{json, Value};

const DECK_SIZE: usize = 6;

#[derive(sqlx::FromRow)]
pub struct DeckSources {
    support_card_list: Option<Value>,
    captured_supports: Option<Value>,
}

fn card_id(slot: &Value) -> Option<i32> {
    let value = slot
        .get("support_card_id")
        .or_else(|| slot.get("card_id"))
        .or_else(|| slot.get("id"))
        .unwrap_or(slot);
    i32::try_from(value.as_u64()?).ok().filter(|id| *id > 0)
}

fn limit_break(slot: &Value) -> Option<u64> {
    slot.get("limit_break_count")
        .or_else(|| slot.get("limit_break"))
        .or_else(|| slot.get("lb"))?
        .as_u64()
        .filter(|level| *level <= 4)
}

fn slots(deck: &Value) -> &[Value] {
    deck.as_array()
        .filter(|array| array.len() <= DECK_SIZE)
        .map(Vec::as_slice)
        .unwrap_or_default()
}

fn recorded_level(source: Option<&Value>, id: i32) -> Option<u64> {
    let mut matching = slots(source?)
        .iter()
        .filter(|card| card.get("support_card_id").and_then(Value::as_i64) == Some(i64::from(id)));
    let card = matching.next()?;
    if matching.next().is_some() {
        return None;
    }

    card.get("limit_break_count")?
        .as_u64()
        .filter(|level| *level <= 4)
}

impl DeckSources {
    // Capture order can differ from deck order. Only enrich cards already present in the run.
    fn known_slot(&self, deck: &[Value], id: i32) -> Option<Value> {
        if deck.iter().filter(|slot| card_id(slot) == Some(id)).count() != 1 {
            return None;
        }

        let level = recorded_level(self.support_card_list.as_ref(), id)
            .or_else(|| recorded_level(self.captured_supports.as_ref(), id))?;
        Some(json!({"support_card_id": id, "limit_break_count": level}))
    }

    pub fn public_deck(&self, deck: &Value) -> Value {
        let deck = slots(deck);
        deck.iter()
            .filter_map(|slot| {
                let id = card_id(slot)?;
                if let Some(recorded) = self.known_slot(deck, id) {
                    return Some(recorded);
                }

                Some(match limit_break(slot) {
                    Some(level) => json!({"support_card_id": id, "limit_break_count": level}),
                    None => Value::from(id),
                })
            })
            .collect()
    }

    // Existing Companion clients expect numeric deck IDs in run history and detail responses.
    pub(in crate::handlers::companion) fn known_levels(&self, deck: &Value) -> Option<Value> {
        let deck = slots(deck);
        let levels: Vec<_> = deck
            .iter()
            .filter_map(|slot| self.known_slot(deck, card_id(slot)?))
            .collect();
        (!levels.is_empty()).then_some(Value::Array(levels))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_veteran_wins_and_captured_slots_fill_gaps_by_id() {
        let sources = DeckSources {
            support_card_list: Some(json!([
                {"support_card_id": 30001, "limit_break_count": 0, "exp": 55},
                {"support_card_id": 30004, "limit_break_count": 2}
            ])),
            captured_supports: Some(json!([
                {"support_card_id": 30002, "limit_break_count": 4, "owner_viewer_id": 42},
                {"support_card_id": 30001, "limit_break_count": 1}
            ])),
        };
        let deck = json!([30001, 30003, 30002, {"id": 30008, "lb": 3, "extra": 7}]);
        let veteran = json!({"support_card_id": 30001, "limit_break_count": 0});
        let captured = json!({"support_card_id": 30002, "limit_break_count": 4});

        assert_eq!(
            sources.public_deck(&deck),
            json!([
                veteran, 30003, captured, {"support_card_id": 30008, "limit_break_count": 3}
            ])
        );
        assert_eq!(
            sources.known_levels(&deck),
            Some(json!([veteran, captured]))
        );
    }

    #[test]
    fn malformed_or_ambiguous_evidence_does_not_assign_a_level() {
        let sources = DeckSources {
            support_card_list: Some(json!([
                {"support_card_id": 11, "limit_break_count": 5},
                {"support_card_id": 12, "limit_break_count": -1},
                {"support_card_id": 13, "limit_break_count": "3"},
                {"support_card_id": 14, "limit_break_count": 1.5},
                {"support_card_id": 15, "limit_break_count": 0},
                {"support_card_id": 15, "limit_break_count": 3}
            ])),
            captured_supports: Some(json!([
                {"support_card_id": 17, "limit_break_count": 2},
                {"support_card_id": "16", "limit_break_count": 3}
            ])),
        };

        for deck in [json!([11, 12, 13, 14, 15, 16]), json!([17, 17])] {
            assert_eq!(sources.public_deck(&deck), deck);
            assert_eq!(sources.known_levels(&deck), None);
        }
    }
}
