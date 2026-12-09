use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Duration, Utc};
use serde::Serialize;

use crate::models::career_plan::{
    CareerPlanDeckSlot, CareerPlanParents, CareerPlanRow, CareerPlanTargets, SlotKind, SlotRole,
    DEFAULT_PLAN_NAME,
};
use crate::models::race_schedule::RaceScheduleEntry;

/// A memory roster whose last full upload is older than this is stale.
pub const STALE_AFTER_HOURS: i64 = 3;

/// A career plan decoded for resolution. Carries no goal: trainee, scenario, style and name.
#[derive(Debug, Clone)]
pub struct CareerPlan {
    pub plan_id: String,
    pub name: String,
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

/// Where the uploaded support roster came from: a live memory read, a login payload, or nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InventoryState {
    Memory,
    Login,
    None,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct OwnedCard {
    pub support_card_id: i32,
    pub limit_break: i16,
    pub level: i16,
}

/// What the account owns, plus how far it can be trusted.
#[derive(Debug, Clone)]
pub struct Inventory {
    pub cards: Vec<OwnedCard>,
    pub characters: Vec<i32>,
    pub state: InventoryState,
    pub stale: bool,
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
    pub role: SlotRole,
    pub kind: Option<SlotKind>,
    pub why: Option<String>,
    pub pick: Option<ResolvedPick>,
    pub missing: Vec<i32>,
}

/// The race schedule the player picked, as the panel renders it.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ResolvedSchedule {
    pub schedule_id: String,
    pub name: String,
    pub entries: Vec<RaceScheduleEntry>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RecommendationWarning {
    pub code: &'static str,
    pub message: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct CareerRecommendation {
    pub plan_id: Option<String>,
    pub name: Option<String>,
    pub source: PlanSource,
    pub owner_account_id: Option<String>,
    pub share_id: Option<String>,
    pub can_edit: bool,
    pub card_id: i32,
    pub scenario_id: i32,
    pub style: String,
    pub targets: CareerPlanTargets,
    pub parent_targets: Vec<CareerPlanParents>,
    pub note: Option<String>,
    pub slots: Vec<ResolvedSlot>,
    pub missing: Vec<i32>,
    pub friend_candidates: Vec<i32>,
    pub schedule: Option<ResolvedSchedule>,
    pub inventory_state: InventoryState,
    pub stale: bool,
    pub warnings: Vec<RecommendationWarning>,
}

/// Picks the plan that answers a recommendation, in the contract's order: the player's plan
/// with the requested name, then the player's `default`, then the player's most recently
/// updated plan, then the community plan, then none.
///
/// `own` holds the caller's plans for the requested trainee, scenario and style, in any order.
pub fn choose_plan<'a>(
    own: &'a [CareerPlanRow],
    community: Option<&'a CareerPlanRow>,
    requested_name: Option<&str>,
) -> Option<&'a CareerPlanRow> {
    let named = |name: &str| own.iter().find(|plan| plan.name == name);
    requested_name
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .and_then(named)
        .or_else(|| named(DEFAULT_PLAN_NAME))
        .or_else(|| own.iter().max_by_key(|plan| plan.updated_at))
        .or(community)
}

/// Reads the roster's state from the account's last full upload (`roster_source`).
/// Cards with no full upload on record count as `login`, so they are never shown as live, and
/// an unknown source is treated the same way.
pub fn inventory_state(roster_source: Option<&str>, has_cards: bool) -> InventoryState {
    match roster_source {
        Some("memory") => InventoryState::Memory,
        Some(_) => InventoryState::Login,
        None if has_cards => InventoryState::Login,
        None => InventoryState::None,
    }
}

/// `stale` for the response: a login roster is stale by definition, no roster is not stale
/// (there is nothing to distrust), and a memory roster is stale once its last full upload is
/// more than `STALE_AFTER_HOURS` old.
///
/// The backend has no signal for "the game ran again since", so age is the only check.
pub fn roster_stale(
    state: InventoryState,
    synced_at: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> bool {
    match (state, synced_at) {
        (InventoryState::None, _) => false,
        (InventoryState::Login, _) => true,
        (InventoryState::Memory, Some(synced_at)) => {
            now - synced_at > Duration::hours(STALE_AFTER_HOURS)
        }
        (InventoryState::Memory, None) => true,
    }
}

pub fn resolve(
    plan: &CareerPlan,
    inventory: &Inventory,
    schedule: Option<ResolvedSchedule>,
) -> CareerRecommendation {
    let owned = &inventory.cards;
    let owned_by_id: HashMap<i32, &OwnedCard> = owned
        .iter()
        .map(|card| (card.support_card_id, card))
        .collect();
    let owned_ids: HashSet<i32> = owned_by_id.keys().copied().collect();

    let mut slots = Vec::with_capacity(plan.deck.len());
    let mut missing = Vec::new();
    let mut warnings = Vec::new();
    let mut friend_candidates = Vec::new();

    // A card can sit in one slot only, so each slot skips cards an earlier slot took.
    let mut used: HashSet<i32> = HashSet::new();
    for (index, slot) in plan.deck.iter().enumerate() {
        let owned_pick = slot
            .picks
            .iter()
            .copied()
            .find(|card_id| !used.contains(card_id) && owned_ids.contains(card_id));
        let pick = match owned_pick {
            Some(card_id) => Some(ResolvedPick {
                support_card_id: card_id,
                owned: true,
                limit_break: owned_by_id.get(&card_id).map(|card| card.limit_break),
                level: owned_by_id.get(&card_id).map(|card| card.level),
            }),
            None => slot
                .picks
                .iter()
                .copied()
                .find(|card_id| !used.contains(card_id))
                .map(|card_id| ResolvedPick {
                    support_card_id: card_id,
                    owned: false,
                    limit_break: None,
                    level: None,
                }),
        };
        if let Some(pick) = &pick {
            used.insert(pick.support_card_id);
        }

        // Substitutes only cover an unowned first choice, so a slot with an owned pick misses
        // nothing.
        let missing_here: Vec<i32> = if owned_pick.is_some() {
            Vec::new()
        } else {
            slot.picks
                .iter()
                .copied()
                .filter(|card_id| !owned_ids.contains(card_id))
                .collect()
        };
        missing.extend(missing_here.iter().copied());

        if slot.role == SlotRole::Friend {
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
                message: format!("Deck slot {} lists no support card", index + 1),
            });
        }

        slots.push(ResolvedSlot {
            role: slot.role,
            kind: slot.kind,
            why: slot.why.clone(),
            pick,
            missing: missing_here,
        });
    }

    missing.sort_unstable();
    missing.dedup();

    if plan
        .deck
        .iter()
        .any(|slot| slot.role == SlotRole::Friend && !slot.picks.is_empty())
        && !owned.is_empty()
        && friend_candidates.is_empty()
    {
        warnings.push(RecommendationWarning {
            code: "friend_slot_owned",
            message: "The player owns every card listed for the friend slot".to_owned(),
        });
    }

    let characters = &inventory.characters;
    if !characters.is_empty() && !characters.contains(&plan.card_id) {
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
        name: Some(plan.name.clone()),
        source: if plan.mine {
            PlanSource::Own
        } else {
            PlanSource::Community
        },
        owner_account_id: Some(plan.owner_account_id.clone()),
        share_id: plan.share_id.clone(),
        can_edit: plan.mine,
        card_id: plan.card_id,
        scenario_id: plan.scenario_id,
        style: plan.style.clone(),
        targets: plan.targets.clone(),
        parent_targets: plan.parents.clone(),
        note: plan.note.clone(),
        slots,
        missing,
        friend_candidates,
        schedule,
        inventory_state: inventory.state,
        stale: inventory.stale,
        warnings,
    }
}

pub fn no_plan(
    card_id: i32,
    scenario_id: i32,
    style: &str,
    inventory: &Inventory,
    schedule: Option<ResolvedSchedule>,
) -> CareerRecommendation {
    CareerRecommendation {
        plan_id: None,
        name: None,
        source: PlanSource::None,
        owner_account_id: None,
        share_id: None,
        can_edit: false,
        card_id,
        scenario_id,
        style: style.to_owned(),
        targets: CareerPlanTargets::default(),
        parent_targets: Vec::new(),
        note: None,
        slots: Vec::new(),
        missing: Vec::new(),
        friend_candidates: Vec::new(),
        schedule,
        inventory_state: inventory.state,
        stale: inventory.stale,
        warnings: vec![RecommendationWarning {
            code: "plan_missing",
            message: "No plan for this trainee and style yet. Write one and share it for the next trainer."
                .to_owned(),
        }],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::career_plan::CareerPlanSkills;
    use chrono::TimeZone;
    use uuid::Uuid;

    fn plan(id: &str, card_id: i32, style: &str, mine: bool) -> CareerPlan {
        CareerPlan {
            plan_id: id.to_owned(),
            name: "default".to_owned(),
            card_id,
            scenario_id: 4,
            style: style.to_owned(),
            targets: CareerPlanTargets {
                min_speed: 1200,
                min_stamina: 700,
                min_power: 900,
                min_guts: 500,
                min_wiz: 1100,
                skills: CareerPlanSkills {
                    needed: vec![200_331],
                    ..CareerPlanSkills::default()
                },
            },
            deck: vec![
                CareerPlanDeckSlot {
                    role: SlotRole::Train,
                    kind: Some(SlotKind::Speed),
                    picks: vec![30_135, 30_131],
                    why: Some("speed".to_owned()),
                },
                CareerPlanDeckSlot {
                    role: SlotRole::Friend,
                    kind: Some(SlotKind::Speed),
                    picks: vec![30_137],
                    why: None,
                },
            ],
            parents: vec![CareerPlanParents {
                blue: vec![1],
                pink: vec![14],
                white: Vec::new(),
                note: None,
            }],
            note: None,
            owner_account_id: "123456789012".to_owned(),
            share_id: Some("abcdefgh12345678".to_owned()),
            mine,
        }
    }

    fn inventory(cards: Vec<OwnedCard>, characters: Vec<i32>) -> Inventory {
        let state = if cards.is_empty() {
            InventoryState::None
        } else {
            InventoryState::Memory
        };
        Inventory {
            cards,
            characters,
            state,
            stale: false,
        }
    }

    fn card(support_card_id: i32, limit_break: i16, level: i16) -> OwnedCard {
        OwnedCard {
            support_card_id,
            limit_break,
            level,
        }
    }

    fn at(hour: u32, minute: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 7, hour, minute, 0).unwrap()
    }

    fn row(name: &str, account_id: &str, updated_at: DateTime<Utc>) -> CareerPlanRow {
        CareerPlanRow {
            plan_id: Uuid::new_v4(),
            account_id: account_id.to_owned(),
            user_id_owner: None,
            name: name.to_owned(),
            card_id: 100_602,
            scenario_id: 4,
            style: "senko".to_owned(),
            min_speed: 0,
            min_stamina: 0,
            min_power: 0,
            min_guts: 0,
            min_wiz: 0,
            parent_blue: Vec::new(),
            parent_pink: Vec::new(),
            parent_white: Vec::new(),
            skills_needed: Vec::new(),
            skills_nice: Vec::new(),
            skills_avoid: Vec::new(),
            parent_note: None,
            note: None,
            visibility: "private".to_owned(),
            share_id: None,
            created_at: updated_at,
            updated_at,
        }
    }

    #[test]
    fn an_own_plan_is_marked_own_and_editable() {
        let recommendation = resolve(
            &plan("p1", 100_602, "senko", true),
            &inventory(vec![], vec![]),
            None,
        );

        assert_eq!(recommendation.source, PlanSource::Own);
        assert!(recommendation.can_edit);
        assert_eq!(recommendation.plan_id.as_deref(), Some("p1"));
        assert_eq!(recommendation.name.as_deref(), Some("default"));
        assert_eq!(
            recommendation.owner_account_id.as_deref(),
            Some("123456789012")
        );
        assert_eq!(recommendation.share_id.as_deref(), Some("abcdefgh12345678"));
    }

    #[test]
    fn someone_elses_shared_plan_is_community_and_read_only() {
        let recommendation = resolve(
            &plan("p2", 100_602, "senko", false),
            &inventory(vec![], vec![]),
            None,
        );

        assert_eq!(recommendation.source, PlanSource::Community);
        assert!(!recommendation.can_edit);
    }

    #[test]
    fn an_owned_substitute_wins_and_the_slot_misses_nothing() {
        let recommendation = resolve(
            &plan("p1", 100_602, "senko", true),
            &inventory(vec![card(30_131, 4, 50)], vec![100_602]),
            None,
        );

        let first = &recommendation.slots[0];
        assert_eq!(first.pick.as_ref().unwrap().support_card_id, 30_131);
        assert_eq!(first.pick.as_ref().unwrap().limit_break, Some(4));
        assert!(
            first.missing.is_empty(),
            "30135 is not needed once 30131 fills the slot"
        );
        assert!(!recommendation.missing.contains(&30_135));
        assert_eq!(recommendation.inventory_state, InventoryState::Memory);
    }

    #[test]
    fn a_slot_with_no_owned_pick_misses_its_unowned_picks() {
        let recommendation = resolve(
            &plan("p1", 100_602, "senko", true),
            &inventory(vec![card(1, 4, 50)], vec![]),
            None,
        );

        let first = &recommendation.slots[0];
        assert!(!first.pick.as_ref().unwrap().owned);
        assert_eq!(first.missing, vec![30_135, 30_131]);
    }

    #[test]
    fn two_slots_never_resolve_to_the_same_card() {
        let mut shared = plan("p1", 100_602, "senko", true);
        shared.deck[1] = CareerPlanDeckSlot {
            role: SlotRole::Train,
            kind: Some(SlotKind::Speed),
            picks: vec![30_131, 30_140],
            why: None,
        };
        let recommendation = resolve(
            &shared,
            &inventory(vec![card(30_131, 4, 50), card(30_140, 2, 40)], vec![]),
            None,
        );

        let picked: Vec<i32> = recommendation
            .slots
            .iter()
            .filter_map(|slot| slot.pick.as_ref().map(|pick| pick.support_card_id))
            .collect();
        assert_eq!(picked, vec![30_131, 30_140]);
    }

    #[test]
    fn the_friend_slot_offers_what_the_player_does_not_own() {
        let recommendation = resolve(
            &plan("p1", 100_602, "senko", true),
            &inventory(vec![card(30_135, 1, 20)], vec![]),
            None,
        );

        assert_eq!(recommendation.friend_candidates, vec![30_137]);
        assert!(recommendation
            .warnings
            .iter()
            .all(|warning| warning.code != "friend_slot_owned"));
    }

    #[test]
    fn a_missing_plan_asks_the_trainer_to_write_one() {
        let recommendation = no_plan(100_602, 4, "senko", &inventory(vec![], vec![]), None);

        assert_eq!(recommendation.source, PlanSource::None);
        assert_eq!(recommendation.plan_id, None);
        assert!(!recommendation.can_edit);
        assert_eq!(recommendation.warnings[0].code, "plan_missing");
        assert_eq!(recommendation.inventory_state, InventoryState::None);
        assert!(recommendation.schedule.is_none());
    }

    #[test]
    fn the_picked_schedule_and_staleness_are_carried_through() {
        let schedule = ResolvedSchedule {
            schedule_id: "s1".to_owned(),
            name: "mile g1".to_owned(),
            entries: vec![RaceScheduleEntry {
                year: 2,
                program_id: 100_201,
                turn: Some("05_02".to_owned()),
                name: None,
                grade: Some("G1".to_owned()),
            }],
        };
        let mut owned = inventory(vec![card(30_131, 4, 50)], vec![]);
        owned.state = InventoryState::Login;
        owned.stale = true;

        let recommendation = resolve(
            &plan("p1", 100_602, "senko", true),
            &owned,
            Some(schedule.clone()),
        );

        assert_eq!(recommendation.schedule, Some(schedule));
        assert_eq!(recommendation.inventory_state, InventoryState::Login);
        assert!(recommendation.stale);
    }

    #[test]
    fn a_trainee_missing_from_the_character_list_is_named() {
        let recommendation = resolve(
            &plan("p1", 100_602, "senko", true),
            &inventory(vec![card(30_131, 1, 20)], vec![100_101]),
            None,
        );

        assert!(recommendation
            .warnings
            .iter()
            .any(|warning| warning.code == "trainee_not_owned"));
    }

    #[test]
    fn plan_choice_follows_the_contract_order() {
        let community = row("theirs", "999999999999", at(12, 0));
        let mine = "123456789012";
        let own = vec![
            row("cm23 mile", mine, at(9, 0)),
            row("default", mine, at(8, 0)),
            row("newest", mine, at(11, 0)),
        ];

        // 1. the requested name, even when trimmed and older than the rest
        let chosen = choose_plan(&own, Some(&community), Some(" cm23 mile ")).unwrap();
        assert_eq!(chosen.name, "cm23 mile");

        // 2. an unknown or blank name falls back to `default`
        for requested in [Some("gone"), Some("  "), None] {
            let chosen = choose_plan(&own, Some(&community), requested).unwrap();
            assert_eq!(chosen.name, "default");
        }

        // 3. without a `default`, the most recently updated own plan
        let without_default: Vec<_> = own
            .iter()
            .filter(|plan| plan.name != "default")
            .cloned()
            .collect();
        let chosen = choose_plan(&without_default, Some(&community), Some("gone")).unwrap();
        assert_eq!(chosen.name, "newest");

        // 4. no own plans: the community plan
        let chosen = choose_plan(&[], Some(&community), Some("cm23 mile")).unwrap();
        assert_eq!(chosen.name, "theirs");

        // 5. nothing at all
        assert!(choose_plan(&[], None, Some("cm23 mile")).is_none());
    }

    #[test]
    fn a_memory_roster_goes_stale_three_hours_after_its_last_full_upload() {
        let state = InventoryState::Memory;
        assert!(!roster_stale(state, Some(at(7, 0)), at(10, 0)));
        assert!(roster_stale(state, Some(at(7, 0)), at(10, 1)));
        assert!(roster_stale(state, None, at(10, 0)));
    }

    #[test]
    fn inventory_state_comes_from_the_last_full_upload() {
        assert_eq!(inventory_state(None, false), InventoryState::None);
        assert_eq!(
            inventory_state(Some("memory"), true),
            InventoryState::Memory
        );
        assert_eq!(inventory_state(Some("login"), true), InventoryState::Login);
        assert_eq!(inventory_state(Some("other"), true), InventoryState::Login);
        assert_eq!(
            inventory_state(None, true),
            InventoryState::Login,
            "cards with no full upload on record are never live"
        );
    }

    #[test]
    fn a_login_roster_is_always_stale_and_no_roster_never_is() {
        let fresh = Some(at(9, 59));
        assert!(roster_stale(InventoryState::Login, fresh, at(10, 0)));
        assert!(!roster_stale(InventoryState::None, None, at(10, 0)));
    }
}
