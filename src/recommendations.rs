use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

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
    pub skills: Vec<i32>,
}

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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CareerPlanParents {
    #[serde(default)]
    pub blue: Vec<String>,
    #[serde(default)]
    pub pink: Vec<String>,
    #[serde(default)]
    pub white: Vec<String>,
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Debug, Clone)]
pub struct CareerPlan {
    pub plan_id: String,
    pub champions_id: i32,
    pub ordinal: Option<i32>,
    pub card_id: i32,
    pub scenario_id: i32,
    pub style: String,
    pub targets: CareerPlanTargets,
    pub deck: Vec<CareerPlanDeckSlot>,
    pub parents: Vec<CareerPlanParents>,
    pub note: Option<String>,
    pub owner_account_id: String,
    pub share_id: Option<String>,
    pub mine: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PlanSource {
    Own,
    Community,
    None,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct OwnedCard {
    pub support_card_id: i32,
    pub limit_break: i16,
    pub level: i16,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ResolvedPick {
    pub support_card_id: i32,
    pub owned: bool,
    pub limit_break: Option<i16>,
    pub level: Option<i16>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ResolvedSlot {
    pub role: String,
    pub kind: Option<String>,
    pub why: Option<String>,
    pub pick: Option<ResolvedPick>,
    pub missing: Vec<i32>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RecommendationWarning {
    pub code: &'static str,
    pub message: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct CareerRecommendation {
    pub plan_id: Option<String>,
    pub source: PlanSource,
    pub owner_account_id: Option<String>,
    pub share_id: Option<String>,
    pub can_edit: bool,
    pub champions_id: i32,
    pub ordinal: Option<i32>,
    pub card_id: i32,
    pub scenario_id: i32,
    pub style: String,
    pub targets: CareerPlanTargets,
    pub parent_targets: Vec<CareerPlanParents>,
    pub note: Option<String>,
    pub slots: Vec<ResolvedSlot>,
    pub missing: Vec<i32>,
    pub friend_candidates: Vec<i32>,
    pub inventory_state: &'static str,
    pub warnings: Vec<RecommendationWarning>,
}

pub fn decode_targets(value: &Value) -> CareerPlanTargets {
    serde_json::from_value(value.clone()).unwrap_or_default()
}

pub fn decode_deck(value: &Value) -> Vec<CareerPlanDeckSlot> {
    serde_json::from_value(value.clone()).unwrap_or_default()
}

pub fn decode_parents(value: &Value) -> Vec<CareerPlanParents> {
    serde_json::from_value(value.clone()).unwrap_or_default()
}

pub fn resolve(
    plan: &CareerPlan,
    owned: &[OwnedCard],
    owned_characters: &[i32],
) -> CareerRecommendation {
    let owned_by_id: HashMap<i32, &OwnedCard> = owned
        .iter()
        .map(|card| (card.support_card_id, card))
        .collect();
    let owned_ids: HashSet<i32> = owned_by_id.keys().copied().collect();

    let mut slots = Vec::with_capacity(plan.deck.len());
    let mut missing = Vec::new();
    let mut warnings = Vec::new();
    let mut friend_candidates = Vec::new();

    for slot in &plan.deck {
        let chosen = slot
            .picks
            .iter()
            .copied()
            .find(|card_id| owned_ids.contains(card_id));
        let pick = match chosen {
            Some(card_id) => Some(ResolvedPick {
                support_card_id: card_id,
                owned: true,
                limit_break: owned_by_id.get(&card_id).map(|card| card.limit_break),
                level: owned_by_id.get(&card_id).map(|card| card.level),
            }),
            None => slot.picks.first().copied().map(|card_id| ResolvedPick {
                support_card_id: card_id,
                owned: false,
                limit_break: None,
                level: None,
            }),
        };
        let missing_here: Vec<i32> = slot
            .picks
            .iter()
            .copied()
            .filter(|card_id| !owned_ids.contains(card_id))
            .collect();
        missing.extend(missing_here.iter().copied());

        if slot.role == "friend" {
            friend_candidates.extend(
                slot.picks
                    .iter()
                    .copied()
                    .filter(|card_id| !owned_ids.contains(card_id)),
            );
        }

        if pick.is_none() {
            warnings.push(RecommendationWarning {
                code: "slot_without_pick",
                message: format!("The {} slot lists no support card", slot.role),
            });
        }

        slots.push(ResolvedSlot {
            role: slot.role.clone(),
            kind: slot.kind.clone(),
            why: slot.why.clone(),
            pick,
            missing: missing_here,
        });
    }

    missing.sort_unstable();
    missing.dedup();

    if !owned.is_empty() && friend_candidates.is_empty() {
        warnings.push(RecommendationWarning {
            code: "friend_slot_owned",
            message: "The player owns every card listed for the friend slot".to_owned(),
        });
    }

    if !owned_characters.is_empty() && !owned_characters.contains(&plan.card_id) {
        warnings.push(RecommendationWarning {
            code: "trainee_not_owned",
            message: format!(
                "The plan's trainee {} is not in the uploaded character list",
                plan.card_id
            ),
        });
    }

    if owned.is_empty() {
        warnings.push(RecommendationWarning {
            code: "inventory_missing",
            message: "No owned support cards were uploaded yet, so nothing can be marked as owned"
                .to_owned(),
        });
    }

    CareerRecommendation {
        plan_id: Some(plan.plan_id.clone()),
        source: if plan.mine {
            PlanSource::Own
        } else {
            PlanSource::Community
        },
        owner_account_id: Some(plan.owner_account_id.clone()),
        share_id: plan.share_id.clone(),
        can_edit: plan.mine,
        champions_id: plan.champions_id,
        ordinal: plan.ordinal,
        card_id: plan.card_id,
        scenario_id: plan.scenario_id,
        style: plan.style.clone(),
        targets: plan.targets.clone(),
        parent_targets: plan.parents.clone(),
        note: plan.note.clone(),
        slots,
        missing,
        friend_candidates,
        inventory_state: if owned.is_empty() { "none" } else { "memory" },
        warnings,
    }
}

pub fn no_plan(
    champions_id: i32,
    ordinal: Option<i32>,
    card_id: i32,
    scenario_id: i32,
    style: &str,
    owned: &[OwnedCard],
) -> CareerRecommendation {
    CareerRecommendation {
        plan_id: None,
        source: PlanSource::None,
        owner_account_id: None,
        share_id: None,
        can_edit: false,
        champions_id,
        ordinal,
        card_id,
        scenario_id,
        style: style.to_owned(),
        targets: CareerPlanTargets::default(),
        parent_targets: Vec::new(),
        note: None,
        slots: Vec::new(),
        missing: Vec::new(),
        friend_candidates: Vec::new(),
        inventory_state: if owned.is_empty() { "none" } else { "memory" },
        warnings: vec![RecommendationWarning {
            code: "plan_missing",
            message: "No plan for this trainee and round yet. Write one and share it for the next trainer."
                .to_owned(),
        }],
    }
}

#[cfg(test)]
fn plan(id: &str, card_id: i32, style: &str, mine: bool) -> CareerPlan {
    CareerPlan {
        plan_id: id.to_owned(),
        champions_id: 23,
        ordinal: Some(23),
        card_id,
        scenario_id: 4,
        style: style.to_owned(),
        targets: CareerPlanTargets {
            speed: 1200,
            stamina: 700,
            power: 900,
            guts: 500,
            wiz: 1100,
            skills: vec![200_331],
        },
        deck: vec![
            CareerPlanDeckSlot {
                role: "train".to_owned(),
                kind: Some("speed".to_owned()),
                picks: vec![30_135, 30_131],
                why: Some("speed".to_owned()),
            },
            CareerPlanDeckSlot {
                role: "friend".to_owned(),
                kind: Some("speed".to_owned()),
                picks: vec![30_137],
                why: None,
            },
        ],
        parents: vec![CareerPlanParents {
            blue: vec!["speed".to_owned()],
            pink: vec!["mile".to_owned()],
            white: Vec::new(),
            note: None,
        }],
        note: None,
        owner_account_id: "123456789012".to_owned(),
        share_id: Some("abcdefgh12345678".to_owned()),
        mine,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_own_plan_is_marked_own_and_editable() {
        let recommendation = resolve(&plan("p1", 100_602, "senko", true), &[], &[]);

        assert_eq!(recommendation.source, PlanSource::Own);
        assert!(recommendation.can_edit);
        assert_eq!(recommendation.plan_id.as_deref(), Some("p1"));
        assert_eq!(
            recommendation.owner_account_id.as_deref(),
            Some("123456789012")
        );
        assert_eq!(recommendation.share_id.as_deref(), Some("abcdefgh12345678"));
    }

    #[test]
    fn someone_elses_shared_plan_is_community_and_read_only() {
        let recommendation = resolve(&plan("p2", 100_602, "senko", false), &[], &[]);

        assert_eq!(recommendation.source, PlanSource::Community);
        assert!(!recommendation.can_edit);
    }

    #[test]
    fn an_owned_pick_wins_and_the_rest_are_reported_missing() {
        let owned = vec![OwnedCard {
            support_card_id: 30_131,
            limit_break: 4,
            level: 50,
        }];

        let recommendation = resolve(&plan("p1", 100_602, "senko", true), &owned, &[100_602]);

        let first = &recommendation.slots[0];
        assert_eq!(first.pick.as_ref().unwrap().support_card_id, 30_131);
        assert_eq!(first.pick.as_ref().unwrap().limit_break, Some(4));
        assert_eq!(first.missing, vec![30_135]);
        assert_eq!(recommendation.inventory_state, "memory");
    }

    #[test]
    fn the_friend_slot_offers_what_the_player_does_not_own() {
        let owned = vec![OwnedCard {
            support_card_id: 30_135,
            limit_break: 1,
            level: 20,
        }];

        let recommendation = resolve(&plan("p1", 100_602, "senko", true), &owned, &[]);

        assert_eq!(recommendation.friend_candidates, vec![30_137]);
        assert!(recommendation
            .warnings
            .iter()
            .all(|warning| warning.code != "friend_slot_owned"));
    }

    #[test]
    fn a_missing_plan_asks_the_trainer_to_write_one() {
        let recommendation = no_plan(23, Some(23), 100_602, 4, "senko", &[]);

        assert_eq!(recommendation.source, PlanSource::None);
        assert_eq!(recommendation.plan_id, None);
        assert!(!recommendation.can_edit);
        assert_eq!(recommendation.warnings[0].code, "plan_missing");
        assert_eq!(recommendation.inventory_state, "none");
    }

    #[test]
    fn stored_json_decodes_into_plan_parts_and_survives_junk() {
        let targets = decode_targets(&serde_json::json!({
            "speed": 1200, "stamina": 700, "power": 900, "guts": 500, "wiz": 1100, "skills": [1]
        }));
        assert_eq!(targets.speed, 1200);
        assert_eq!(targets.skills, vec![1]);

        assert_eq!(
            decode_targets(&serde_json::json!("junk")),
            CareerPlanTargets::default()
        );
        assert!(
            decode_deck(&serde_json::json!([{ "role": "train", "picks": [1, 2] }]))[0]
                .picks
                .eq(&vec![1, 2])
        );
        assert!(decode_deck(&serde_json::json!({})).is_empty());
        assert_eq!(
            decode_parents(&serde_json::json!([{ "blue": ["speed"] }]))[0].blue,
            vec!["speed"]
        );
        assert!(decode_parents(&serde_json::json!(3)).is_empty());
    }

    #[test]
    fn a_trainee_missing_from_the_character_list_is_named() {
        let owned = vec![OwnedCard {
            support_card_id: 30_131,
            limit_break: 1,
            level: 20,
        }];

        let recommendation = resolve(&plan("p1", 100_602, "senko", true), &owned, &[100_101]);

        assert!(recommendation
            .warnings
            .iter()
            .any(|warning| warning.code == "trainee_not_owned"));
    }
}
