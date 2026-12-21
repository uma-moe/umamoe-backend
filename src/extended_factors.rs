use serde_json::Value;

use crate::models::{profile::VeteranCharacter, Inheritance};

pub const EXTENDED_FACTOR_POSITION_STRIDE: i32 = 500_000_000;

/// Overlays compact `inheritance.extended_factors` entries onto an `Inheritance`
/// row so API responses always expose the effective upgraded spark IDs (`303`
/// instead of `302`) while Postgres keeps raw spark columns plus upgrade history.
///
/// Encoding per element:
/// `slot * 500_000_000 + original_base_factor_id * 10 + (final_factor_id % 10)`
/// where `slot` is `0` = main (`position_id 1`), `1` = left (`position_id 10`),
/// `2` = right (`position_id 20`).
pub fn apply_extended_factors(inheritance: &mut Inheritance, extended_factors: &[i32]) {
    if extended_factors.is_empty() {
        return;
    }

    let mut blue_changed = false;
    let mut pink_changed = false;
    let mut green_changed = false;
    let mut white_changed = false;

    for &encoded in extended_factors {
        let Some((slot, old_factor_id, new_factor_id)) = decode_extended_factor(encoded) else {
            continue;
        };

        match digit_count(old_factor_id) {
            3 => {
                let target = match slot {
                    0 => &mut inheritance.main_blue_factors,
                    1 => &mut inheritance.left_blue_factors,
                    2 => &mut inheritance.right_blue_factors,
                    _ => continue,
                };
                if apply_scalar_extend(target, old_factor_id, new_factor_id) {
                    blue_changed = true;
                }
            }
            4 => {
                let target = match slot {
                    0 => &mut inheritance.main_pink_factors,
                    1 => &mut inheritance.left_pink_factors,
                    2 => &mut inheritance.right_pink_factors,
                    _ => continue,
                };
                if apply_scalar_extend(target, old_factor_id, new_factor_id) {
                    pink_changed = true;
                }
            }
            8 => {
                let target = match slot {
                    0 => &mut inheritance.main_green_factors,
                    1 => &mut inheritance.left_green_factors,
                    2 => &mut inheritance.right_green_factors,
                    _ => continue,
                };
                if apply_scalar_extend(target, old_factor_id, new_factor_id) {
                    green_changed = true;
                }
            }
            _ => {
                let target = match slot {
                    0 => &mut inheritance.main_white_factors,
                    1 => &mut inheritance.left_white_factors,
                    2 => &mut inheritance.right_white_factors,
                    _ => continue,
                };
                if apply_vec_extend(target, old_factor_id, new_factor_id) {
                    white_changed = true;
                }
            }
        }
    }

    if blue_changed {
        inheritance.blue_sparks = merge_sparks([
            inheritance.main_blue_factors,
            inheritance.left_blue_factors,
            inheritance.right_blue_factors,
        ]);
        inheritance.blue_stars_sum = star_sum(&inheritance.blue_sparks);
    }
    if pink_changed {
        inheritance.pink_sparks = merge_sparks([
            inheritance.main_pink_factors,
            inheritance.left_pink_factors,
            inheritance.right_pink_factors,
        ]);
        inheritance.pink_stars_sum = star_sum(&inheritance.pink_sparks);
    }
    if green_changed {
        inheritance.green_sparks = merge_sparks([
            inheritance.main_green_factors,
            inheritance.left_green_factors,
            inheritance.right_green_factors,
        ]);
        inheritance.green_stars_sum = star_sum(&inheritance.green_sparks);
    }
    if white_changed {
        inheritance.white_sparks = merge_sparks(
            inheritance
                .main_white_factors
                .iter()
                .chain(&inheritance.left_white_factors)
                .chain(&inheritance.right_white_factors)
                .copied(),
        );
        inheritance.white_count = inheritance.white_sparks.len() as i32;
        inheritance.white_stars_sum = star_sum(&inheritance.white_sparks);
    }
}

/// Applies raw game `factor_extend_array` entries for a given `position_id`
/// onto one spark ID, matching the game client (`Gallop.c`) rule:
/// `extend.position_id == position_id` and same spark base / `base_factor_id`.
pub fn apply_raw_factor_extends(base_factor_id: i64, position_id: i64, extends: &[Value]) -> i64 {
    if base_factor_id <= 0 || extends.is_empty() {
        return base_factor_id;
    }

    let mut resolved = base_factor_id;
    let target_base = base_factor_id / 10;

    for entry in extends {
        let Some(obj) = entry.as_object() else {
            continue;
        };
        let entry_pos = obj.get("position_id").and_then(Value::as_i64);
        if let Some(pos) = entry_pos {
            if pos > 0 && pos != position_id {
                continue;
            }
        } else if position_id != 1 {
            continue;
        }
        let Some(next_id) = obj.get("factor_id").and_then(Value::as_i64) else {
            continue;
        };
        if next_id <= 0 {
            continue;
        }
        let entry_base = obj
            .get("base_factor_id")
            .and_then(Value::as_i64)
            .unwrap_or_default();
        if entry_base == resolved
            || (next_id / 10 == target_base && (entry_base == 0 || entry_base / 10 == target_base))
        {
            if next_id > resolved {
                resolved = next_id;
            }
        }
    }

    resolved
}

/// Applies any embedded `factor_extend_array` entries on a veteran's
/// `succession_chara_array` items into their `factor_info_array` entries so
/// profile/veteran API responses expose upgraded spark IDs (`303` instead of `302`).
pub fn normalize_veteran_factors(veteran: &mut VeteranCharacter) {
    let Some(parents) = veteran.succession_chara_array.as_array_mut() else {
        return;
    };
    for parent in parents {
        let Some(obj) = parent.as_object_mut() else {
            continue;
        };
        let pos = obj.get("position_id").and_then(Value::as_i64).unwrap_or(1);
        let extends = obj
            .get("factor_extend_array")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        if extends.is_empty() {
            continue;
        }
        if let Some(factors) = obj
            .get_mut("factor_info_array")
            .and_then(Value::as_array_mut)
        {
            for factor in factors {
                let Some(fobj) = factor.as_object_mut() else {
                    continue;
                };
                let Some(raw_fid) = fobj.get("factor_id").and_then(Value::as_i64) else {
                    continue;
                };
                let resolved = apply_raw_factor_extends(raw_fid, pos, &extends);
                if resolved != raw_fid {
                    fobj.insert("factor_id".to_string(), Value::from(resolved));
                }
            }
        }
    }
}

fn decode_extended_factor(encoded: i32) -> Option<(i32, i32, i32)> {
    if encoded <= 0 {
        return None;
    }
    let slot = encoded / EXTENDED_FACTOR_POSITION_STRIDE;
    if !(0..=2).contains(&slot) {
        return None;
    }
    let core = encoded % EXTENDED_FACTOR_POSITION_STRIDE;
    let old_factor_id = core / 10;
    let new_star = core % 10;
    if old_factor_id <= 0 || !(1..=9).contains(&new_star) {
        return None;
    }
    let new_factor_id = (old_factor_id / 10) * 10 + new_star;
    if new_factor_id <= 0 {
        return None;
    }
    Some((slot, old_factor_id, new_factor_id))
}

fn apply_scalar_extend(target: &mut i32, old_factor_id: i32, new_factor_id: i32) -> bool {
    let current = *target;
    if current == old_factor_id
        || (current > 0 && (current / 10) == (new_factor_id / 10) && new_factor_id > current)
    {
        if *target != new_factor_id {
            *target = new_factor_id;
            return true;
        }
    }
    false
}

fn apply_vec_extend(target: &mut [i32], old_factor_id: i32, new_factor_id: i32) -> bool {
    if let Some(slot) = target
        .iter_mut()
        .find(|existing| **existing == old_factor_id)
    {
        if *slot != new_factor_id {
            *slot = new_factor_id;
            return true;
        }
        return false;
    }
    let factor_base = new_factor_id / 10;
    if let Some(slot) = target
        .iter_mut()
        .find(|existing| **existing > 0 && (**existing / 10) == factor_base)
    {
        if new_factor_id > *slot {
            *slot = new_factor_id;
            return true;
        }
    }
    false
}

fn merge_sparks(factors: impl IntoIterator<Item = i32>) -> Vec<i32> {
    let mut merged: Vec<(i32, i32)> = Vec::new();
    for factor in factors {
        if factor <= 0 {
            continue;
        }
        let factor_base = factor / 10;
        let star = factor % 10;
        if let Some((_, existing_star)) = merged
            .iter_mut()
            .find(|(existing_base, _)| *existing_base == factor_base)
        {
            *existing_star = (*existing_star + star).min(9);
        } else {
            merged.push((factor_base, star.min(9)));
        }
    }
    merged
        .into_iter()
        .map(|(factor_base, star)| factor_base * 10 + star)
        .collect()
}

fn star_sum(factors: &[i32]) -> i32 {
    factors.iter().map(|factor| factor.rem_euclid(10)).sum()
}

fn digit_count(value: i32) -> usize {
    let mut n = value.unsigned_abs();
    let mut digits = 1;
    while n >= 10 {
        n /= 10;
        digits += 1;
    }
    digits
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{apply_extended_factors, apply_raw_factor_extends};
    use crate::models::Inheritance;

    fn sample_inheritance() -> Inheritance {
        Inheritance {
            inheritance_id: 1,
            account_id: "123456789012".into(),
            main_parent_id: 100101,
            parent_left_id: 100201,
            parent_right_id: 100301,
            parent_rank: 15000,
            parent_rarity: 3,
            blue_sparks: vec![505],
            pink_sparks: vec![3404, 2202],
            green_sparks: vec![10150202, 10020102],
            white_sparks: vec![1000802, 2001302],
            win_count: 10,
            white_count: 2,
            main_blue_factors: 501,
            main_pink_factors: 3402,
            main_green_factors: 10150202,
            main_white_factors: vec![1000801, 2001302],
            main_white_count: 2,
            left_blue_factors: 502,
            left_pink_factors: 3402,
            left_green_factors: 10020102,
            left_white_factors: vec![1000801],
            left_white_count: 1,
            right_blue_factors: 502,
            right_pink_factors: 2202,
            right_green_factors: 0,
            right_white_factors: vec![],
            right_white_count: 0,
            main_win_saddles: vec![],
            left_win_saddles: vec![],
            right_win_saddles: vec![],
            race_results: vec![],
            blue_stars_sum: 5,
            pink_stars_sum: 6,
            green_stars_sum: 4,
            white_stars_sum: 4,
            affinity_score: Some(100),
            extended_factors: Some(vec![
                5013,          // main Guts 1* -> 3* (2 reports)
                34023,         // main pink 2* -> 3*
                10008013,      // main white 1* -> 3*
                101502023,     // main green 2* -> 3*
                500_005_023,   // left Guts 2* -> 3*
                1_000_005_023, // right Guts 2* -> 3*
            ]),
        }
    }

    #[test]
    fn apply_extended_factors_resolves_all_slots_and_hides_metadata_from_json() {
        let mut inh = sample_inheritance();
        inh.apply_extended_factors();

        assert_eq!(inh.main_blue_factors, 503);
        assert_eq!(inh.left_blue_factors, 503);
        assert_eq!(inh.right_blue_factors, 503);
        assert_eq!(inh.blue_sparks, vec![509]);
        assert_eq!(inh.blue_stars_sum, 9);

        assert_eq!(inh.main_pink_factors, 3403);
        assert_eq!(inh.pink_sparks, vec![3405, 2202]);
        assert_eq!(inh.pink_stars_sum, 7);

        assert_eq!(inh.main_green_factors, 10150203);
        assert_eq!(inh.green_sparks, vec![10150203, 10020102]);
        assert_eq!(inh.green_stars_sum, 5);

        assert_eq!(inh.main_white_factors, vec![1000803, 2001302]);
        assert_eq!(inh.white_sparks, vec![1000804, 2001302]);
        assert_eq!(inh.white_count, 2);
        assert_eq!(inh.white_stars_sum, 6);

        let serialized = serde_json::to_value(&inh).unwrap();
        assert!(serialized.get("extended_factors").is_none());
    }

    #[test]
    fn apply_extended_factors_handles_uncollapsed_chains_and_is_idempotent() {
        let mut inh = sample_inheritance();
        inh.extended_factors = None;
        apply_extended_factors(&mut inh, &[5012, 5023]);
        assert_eq!(inh.main_blue_factors, 503);
        assert_eq!(inh.blue_sparks, vec![507]);
        assert_eq!(inh.blue_stars_sum, 7);

        apply_extended_factors(&mut inh, &[5013]);
        assert_eq!(inh.main_blue_factors, 503);
        assert_eq!(inh.blue_sparks, vec![507]);
        assert_eq!(inh.blue_stars_sum, 7);
    }

    #[test]
    fn apply_raw_factor_extends_matches_position_and_chained_upgrades() {
        let extends = vec![
            json!({"position_id": 1, "base_factor_id": 501, "factor_id": 503}),
            json!({"position_id": 10, "base_factor_id": 501, "factor_id": 502}),
            json!({"position_id": 10, "base_factor_id": 501, "factor_id": 503}),
            json!({"position_id": 20, "base_factor_id": 302, "factor_id": 303}),
        ];

        assert_eq!(apply_raw_factor_extends(501, 10, &extends), 503);
        assert_eq!(apply_raw_factor_extends(302, 10, &extends), 302);
        assert_eq!(apply_raw_factor_extends(302, 20, &extends), 303);
    }

    #[test]
    fn normalize_veteran_factors_upgrades_embedded_succession_extends() {
        let mut vet = crate::models::profile::VeteranCharacter {
            id: uuid::Uuid::nil(),
            account_id: "123456789012".into(),
            trained_chara_id: 1,
            card_id: Some(100101),
            scenario_id: Some(2),
            route_id: None,
            rarity: Some(3),
            succession_trained_chara_id_1: None,
            succession_trained_chara_id_2: None,
            succession_num: Some(2),
            speed: Some(1200),
            stamina: Some(900),
            power: Some(1100),
            wiz: Some(800),
            guts: Some(700),
            fans: Some(100_000),
            rank_score: Some(15_000),
            rank: Some(12),
            chara_grade: None,
            talent_level: None,
            running_style: None,
            race_cloth_id: None,
            nickname_id: None,
            wins: Some(10),
            proper_ground_turf: None,
            proper_ground_dirt: None,
            proper_running_style_nige: None,
            proper_running_style_senko: None,
            proper_running_style_sashi: None,
            proper_running_style_oikomi: None,
            proper_distance_short: None,
            proper_distance_mile: None,
            proper_distance_middle: None,
            proper_distance_long: None,
            skill_array: json!([]),
            support_card_list: json!([]),
            factor_info_array: json!([{"factor_id": 303, "level": 0}]),
            win_saddle_id_array: json!([]),
            succession_chara_array: json!([
                {
                    "position_id": 10,
                    "factor_info_array": [{"factor_id": 501, "level": 0}],
                    "factor_extend_array": [
                        {"position_id": 10, "base_factor_id": 501, "factor_id": 502},
                        {"position_id": 10, "base_factor_id": 501, "factor_id": 503}
                    ]
                }
            ]),
            register_time: None,
            create_time: None,
            ingested_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
            is_pinned: false,
        };

        super::normalize_veteran_factors(&mut vet);
        assert_eq!(
            vet.succession_chara_array[0]["factor_info_array"][0]["factor_id"],
            json!(503)
        );
    }
}
