use hmac::{Hmac, Mac};
use rand::{rngs::StdRng, Rng, SeedableRng};
use sha2::Sha256;
use std::sync::OnceLock;
use tracing::warn;
use uuid::Uuid;

use crate::{
    handlers::{
        circles::{compute_club_rank, CircleListParams, CircleListResponse, CircleResponse},
        shame::{HallResponse, ViewerReport},
    },
    models::{
        profile::{ProfileResponse, VeteranCharacter},
        AlltimeRankingsResponse, ArchivedUma, GainsRankingsResponse, MonthlyRankingsResponse,
        SearchResponse, UmaRankingsResponse, UnifiedAccountRecord,
    },
};

type HmacSha256 = Hmac<Sha256>;

pub const WATERMARK_MODULUS: i64 = 997;
const MIN_TRAINER_ID: i64 = 100_000_000_000;
const MAX_TRAINER_ID: i64 = 999_999_999_999;
const MIN_CIRCLE_ID: i64 = 100_000_000;
const MAX_CIRCLE_ID: i64 = 999_999_999;

fn shadow_secret() -> String {
    static WARNED_DEFAULT: OnceLock<()> = OnceLock::new();

    if let Ok(secret) = std::env::var("SHADOW_SECRET") {
        let trimmed = secret.trim();
        if !trimmed.is_empty() {
            if trimmed == "change-me" {
                WARNED_DEFAULT.get_or_init(|| {
                    warn!("⚠️ SHADOW_SECRET is set to placeholder 'change-me'; set a strong secret in production");
                });
            }
            return trimmed.to_string();
        }
    }

    if let Ok(jwt_secret) = std::env::var("JWT_SECRET") {
        let trimmed = jwt_secret.trim();
        if !trimmed.is_empty() {
            WARNED_DEFAULT.get_or_init(|| {
                warn!("⚠️ SHADOW_SECRET not set; deriving shadow-mode HMAC key from JWT_SECRET");
            });
            return format!("shadow:{trimmed}");
        }
    }

    WARNED_DEFAULT.get_or_init(|| {
        warn!("⚠️ SHADOW_SECRET not set; using fallback development secret for shadow mode");
    });
    "umamoe-shadow-dev-fallback-secret".to_string()
}

fn hmac_bytes(secret: &str, message: &str) -> [u8; 32] {
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC-SHA256 accepts any key size");
    mac.update(message.as_bytes());
    mac.finalize().into_bytes().into()
}

const ANONYMOUS_ID_BYTES: usize = 12;

fn anonymous_id_mask(tag: &str) -> [u8; 32] {
    hmac_bytes(&shadow_secret(), &format!("anonymous-uma:mask:{tag}"))
}

fn anonymous_id_tag(plain: &[u8]) -> String {
    let tag = hmac_bytes(
        &shadow_secret(),
        &format!("anonymous-uma:tag:{}", hex::encode(plain)),
    );
    hex::encode(&tag[..ANONYMOUS_ID_BYTES])
}

/// Names one uma of a trainer without telling whose she is. The trainer and outfit are
/// encrypted, and the tag in front rejects ids that did not come from here. Two umas of the
/// same trainer get unrelated ids.
pub fn anonymous_uma_id(viewer_id: i64, card_id: i32) -> String {
    let mut bytes = [viewer_id.to_be_bytes().as_slice(), &card_id.to_be_bytes()].concat();
    let tag = anonymous_id_tag(&bytes);
    for (byte, mask) in bytes.iter_mut().zip(anonymous_id_mask(&tag)) {
        *byte ^= mask;
    }
    tag + &hex::encode(bytes)
}

/// The trainer and outfit behind an id from `anonymous_uma_id`.
pub fn open_anonymous_uma_id(id: &str) -> Option<(i64, i32)> {
    let (tag, encrypted) = id.split_at_checked(ANONYMOUS_ID_BYTES * 2)?;
    let mut bytes = hex::decode(encrypted).ok()?;
    for (byte, mask) in bytes.iter_mut().zip(anonymous_id_mask(tag)) {
        *byte ^= mask;
    }
    if bytes.len() != ANONYMOUS_ID_BYTES || anonymous_id_tag(&bytes) != tag {
        return None;
    }
    let (viewer_id, card_id) = bytes.split_at(8);
    Some((
        i64::from_be_bytes(viewer_id.try_into().ok()?),
        i32::from_be_bytes(card_id.try_into().ok()?),
    ))
}

fn rng_for(seed_key: &str, scope: &str) -> StdRng {
    let secret = shadow_secret();
    let seed = hmac_bytes(&secret, &format!("{seed_key}:{scope}"));
    StdRng::from_seed(seed)
}

pub fn compute_watermark(seed_key: &str, circle_id: i64, year: i32, month: i32) -> i64 {
    let secret = shadow_secret();
    let bytes = hmac_bytes(
        &secret,
        &format!("wm:{seed_key}:{circle_id}:{year}:{month}"),
    );
    let value = u64::from_be_bytes(bytes[..8].try_into().expect("8-byte slice"));
    (value % (WATERMARK_MODULUS as u64)) as i64
}

pub fn apply_watermark(value: i64, target_rem: i64) -> i64 {
    let base = value.max(WATERMARK_MODULUS);
    let rem = base.rem_euclid(WATERMARK_MODULUS);
    let target = target_rem.rem_euclid(WATERMARK_MODULUS);
    let delta = (target - rem).rem_euclid(WATERMARK_MODULUS);
    base.saturating_add(delta)
}

#[allow(dead_code)]
pub fn verify_watermark(
    monthly_point: i64,
    seed_key: &str,
    circle_id: i64,
    year: i32,
    month: i32,
) -> bool {
    monthly_point >= 0
        && monthly_point.rem_euclid(WATERMARK_MODULUS)
            == compute_watermark(seed_key, circle_id, year, month)
}

fn synthetic_trainer_id(rng: &mut StdRng, avoid: Option<i64>) -> i64 {
    loop {
        let candidate = rng.gen_range(MIN_TRAINER_ID..=MAX_TRAINER_ID);
        if Some(candidate) != avoid {
            return candidate;
        }
    }
}

fn synthetic_circle_id(rng: &mut StdRng, avoid: Option<i64>) -> i64 {
    loop {
        let candidate = rng.gen_range(MIN_CIRCLE_ID..=MAX_CIRCLE_ID);
        if Some(candidate) != avoid {
            return candidate;
        }
    }
}

fn synthetic_row_id(rng: &mut StdRng, avoid: i64) -> i64 {
    loop {
        let candidate = rng.gen_range(1_000_000_i64..=999_999_999_i64);
        if candidate != avoid {
            return candidate;
        }
    }
}

fn synthetic_trained_chara_id(rng: &mut StdRng, avoid: i64) -> i64 {
    loop {
        let candidate = rng.gen_range(100_000_000_i64..=9_999_999_999_i64);
        if candidate != avoid {
            return candidate;
        }
    }
}

fn synthetic_i32_id(rng: &mut StdRng, avoid: i32) -> i32 {
    loop {
        let candidate = rng.gen_range(100_000_i32..=999_999_999_i32);
        if candidate != avoid {
            return candidate;
        }
    }
}

fn synthetic_uuid(rng: &mut StdRng, avoid: Uuid) -> Uuid {
    loop {
        let mut bytes: [u8; 16] = rng.gen();
        // Set RFC 4122 version 4 and variant bits so synthetic UUIDs look authentic.
        bytes[6] = (bytes[6] & 0x0f) | 0x40;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        let candidate = Uuid::from_bytes(bytes);
        if candidate != avoid {
            return candidate;
        }
    }
}

fn scramble_positive_i64(rng: &mut StdRng, orig: i64, min_floor: i64) -> i64 {
    if orig <= 0 {
        return orig;
    }
    let factor: f64 = rng.gen_range(0.55..=1.55);
    let mut candidate = ((orig as f64) * factor).round() as i64;
    candidate = candidate.max(min_floor);
    if candidate == orig {
        candidate = candidate.saturating_add(rng.gen_range(1_000..=50_000));
    }
    candidate
}

fn scramble_i32_fans(rng: &mut StdRng, orig: i32) -> i32 {
    if orig <= 0 {
        return orig;
    }
    let factor: f64 = rng.gen_range(0.55..=1.55);
    let mut candidate = ((orig as f64) * factor).round() as i32;
    candidate = candidate.max(10_000);
    if candidate == orig {
        candidate = candidate.saturating_add(rng.gen_range(1_000..=25_000));
    }
    candidate
}

fn scramble_rank(rng: &mut StdRng, orig_rank: i32, point_ratio: f64) -> i32 {
    if orig_rank <= 0 {
        return orig_rank;
    }
    // Shift rank inversely with point ratio plus plausible jitter.
    let inv = (1.0 / point_ratio.clamp(0.45, 2.0)).clamp(0.55, 1.85);
    let jitter: f64 = rng.gen_range(0.85..=1.18);
    let mut candidate = ((orig_rank as f64) * inv * jitter).round() as i32;
    candidate = candidate.max(1);
    if candidate == orig_rank && orig_rank > 1 {
        let delta = if rng.gen_bool(0.5) { 1 } else { -1 };
        candidate = (orig_rank + delta).max(1);
    }
    candidate
}

/// Synthesize a fresh, deterministic, strictly non-decreasing cumulative fan curve
/// preserving vector length, zero-placeholder days (`0`), and negative-sign markers
/// used for previous-circle days on mid-month movers.
///
/// Returns `(current_circle_monthly_gain, last_cumulative_abs_fans)`.
fn scramble_daily_fans(
    rng: &mut StdRng,
    daily_fans: &mut [i64],
    bracket_daily_pace: i64,
) -> (i64, i64) {
    let non_zero_indices: Vec<usize> = daily_fans
        .iter()
        .enumerate()
        .filter_map(|(idx, &v)| (v != 0).then_some(idx))
        .collect();

    if non_zero_indices.is_empty() {
        return (0, 0);
    }

    let first_idx = non_zero_indices[0];
    let last_idx = *non_zero_indices.last().unwrap();
    let orig_first_abs = daily_fans[first_idx].abs();
    let orig_last_abs = daily_fans[last_idx].abs();
    let orig_span = orig_last_abs.saturating_sub(orig_first_abs).max(0);
    let active_steps = non_zero_indices.len().saturating_sub(1).max(1) as i64;
    let orig_daily_pace = orig_span / active_steps;

    // Pick a fresh starting fan count in a plausible bracket (not a tiny tweak).
    let base_start = orig_first_abs.clamp(1_000_000, 8_000_000_000);
    let start_mult: f64 = rng.gen_range(0.45..=1.75);
    let start_jitter: i64 = rng.gen_range(-2_500_000..=2_500_000);
    let mut start_fans = (((base_start as f64) * start_mult).round() as i64)
        .saturating_add(start_jitter)
        .max(500_000);
    if start_fans == orig_first_abs {
        start_fans = start_fans.saturating_add(rng.gen_range(120_000..=950_000));
    }

    // Choose a fresh randomized daily gain pace in the circle's rough bracket.
    let reference_pace = if orig_daily_pace > 0 && bracket_daily_pace > 0 {
        (orig_daily_pace + bracket_daily_pace) / 2
    } else {
        orig_daily_pace.max(bracket_daily_pace).max(150_000)
    };
    let pace_mult: f64 = rng.gen_range(0.40..=1.65);
    let pace = (((reference_pace as f64) * pace_mult).round() as i64).clamp(50_000, 60_000_000);

    let mut cum = start_fans;
    let mut first_pos: Option<i64> = None;
    let mut last_pos: Option<i64> = None;

    for (pos_in_nz, &day_idx) in non_zero_indices.iter().enumerate() {
        let orig = daily_fans[day_idx];
        if pos_in_nz > 0 {
            let step = if rng.gen_bool(0.15) {
                // Occasional lighter/rest day (still non-negative).
                rng.gen_range(0..=(pace / 4).max(1))
            } else {
                let low = (pace / 3).max(1);
                let high = (pace.saturating_mul(5) / 3).max(low + 1);
                rng.gen_range(low..=high)
            };
            cum = cum.saturating_add(step);
        }

        if day_idx == last_idx && cum == orig.abs() {
            cum = cum.saturating_add(rng.gen_range(25_000..=350_000));
        }

        if orig < 0 {
            daily_fans[day_idx] = -cum;
        } else {
            daily_fans[day_idx] = cum;
            if first_pos.is_none() {
                first_pos = Some(cum);
            }
            last_pos = Some(cum);
        }
    }

    let monthly_gain = match (first_pos, last_pos) {
        (Some(f), Some(l)) => l.saturating_sub(f).max(0),
        _ => 0,
    };
    (monthly_gain, cum)
}

/// Scramble `GET /api/v4/circles` (`CircleResponse`).
///
/// Preserves:
/// - `circle.name`, `circle.leader_name`, `members[].trainer_name`, `members[].previous_circle_name`
/// - Explicitly requested `circle_id` (both on `circle` and every `members[].circle_id`)
/// - Explicitly requested `viewer_id` if queried by `viewer_id` without `circle_id`
/// - `circle.leader_viewer_id` matching the leader's scrambled `members[].viewer_id` when present
/// - Zero-placeholder days, vector lengths, strictly non-decreasing non-zero `daily_fans`
/// - `live_points >= monthly_point >= yesterday_points` when present
/// - Verifiable modulo-997 watermark on `circle.monthly_point`
pub fn scramble_circle_response(
    response: &mut CircleResponse,
    seed_key: &str,
    requested_circle_id: Option<i64>,
    requested_viewer_id: Option<i64>,
    year: i32,
    month: i32,
) {
    let orig_circle_id = response.circle.circle_id;
    let orig_leader_id = response.circle.leader_viewer_id;
    let orig_monthly_point = response.circle.monthly_point;
    let orig_monthly_rank = response.circle.monthly_rank;

    let scope_id = requested_circle_id.unwrap_or(orig_circle_id);
    let mut meta_rng = rng_for(seed_key, &format!("circle:{scope_id}:{year}:{month}:meta"));

    // Keep explicitly requested circle_id; if queried only by viewer_id, hide the real circle_id.
    let target_circle_id = if let Some(req_cid) = requested_circle_id {
        req_cid
    } else {
        synthetic_circle_id(&mut meta_rng, Some(orig_circle_id))
    };
    response.circle.circle_id = target_circle_id;

    // Rough bracket daily gain per member for realistic curve synthesis.
    let member_denom = response.members.len().max(1) as i64;
    let bracket_daily_pace =
        orig_monthly_point.unwrap_or(150_000_000).max(10_000_000) / member_denom / 20;

    let mut new_leader_viewer_id: Option<i64> = None;
    let mut total_member_gain: i64 = 0;

    for (idx, member) in response.members.iter_mut().enumerate() {
        let mut m_rng = rng_for(
            seed_key,
            &format!("circle:{scope_id}:{year}:{month}:m:{idx}"),
        );

        let orig_viewer_id = member.viewer_id;
        member.id = synthetic_row_id(&mut m_rng, member.id);
        member.circle_id = target_circle_id;

        if requested_circle_id.is_none() && requested_viewer_id == Some(orig_viewer_id) {
            member.viewer_id = orig_viewer_id;
        } else {
            member.viewer_id = synthetic_trainer_id(&mut m_rng, Some(orig_viewer_id));
        }

        if orig_leader_id == Some(orig_viewer_id) {
            new_leader_viewer_id = Some(member.viewer_id);
        }

        if let Some(prev_cid) = member.previous_circle_id {
            member.previous_circle_id = Some(synthetic_circle_id(&mut m_rng, Some(prev_cid)));
        }

        let (gain, last_cum) =
            scramble_daily_fans(&mut m_rng, &mut member.daily_fans, bracket_daily_pace);
        total_member_gain = total_member_gain.saturating_add(gain);

        if member.next_month_start.is_some() {
            let next_delta = m_rng.gen_range(0..=bracket_daily_pace.max(150_000));
            member.next_month_start = Some(last_cum.saturating_add(next_delta));
        }
    }

    if response.circle.leader_viewer_id.is_some() {
        response.circle.leader_viewer_id = Some(
            new_leader_viewer_id
                .unwrap_or_else(|| synthetic_trainer_id(&mut meta_rng, orig_leader_id)),
        );
    }

    // Derive watermarked monthly_point and consistent live/yesterday/last_month points.
    let target_wm = compute_watermark(seed_key, response.circle.circle_id, year, month);
    let mut point_ratio = 1.0_f64;

    if let Some(orig_mp) = orig_monthly_point {
        let raw_mp = if !response.members.is_empty() && total_member_gain > 0 {
            total_member_gain
        } else {
            scramble_positive_i64(&mut meta_rng, orig_mp.max(100_000), 100_000)
        };
        let mut mp = apply_watermark(raw_mp, target_wm);
        if mp == orig_mp {
            mp = mp.saturating_add(WATERMARK_MODULUS);
        }
        if orig_mp > 0 {
            point_ratio = (mp as f64) / (orig_mp as f64);
        }
        response.circle.monthly_point = Some(mp);

        if response.circle.yesterday_points.is_some() {
            let max_drop = (mp / 8).max(500_000);
            let min_drop = (mp / 40).min(max_drop).max(1);
            let drop = meta_rng.gen_range(min_drop..=max_drop);
            response.circle.yesterday_points = Some(mp.saturating_sub(drop).max(0));
        }
        if response.circle.live_points.is_some() {
            let max_add = (mp / 15).max(100_000);
            let add = meta_rng.gen_range(0..=max_add);
            response.circle.live_points = Some(mp.saturating_add(add));
        }
        if let Some(orig_lmp) = response.circle.last_month_point {
            response.circle.last_month_point = Some(scramble_positive_i64(
                &mut meta_rng,
                orig_lmp.max(100_000),
                100_000,
            ));
        }
    } else {
        if let Some(orig_yp) = response.circle.yesterday_points {
            response.circle.yesterday_points =
                Some(scramble_positive_i64(&mut meta_rng, orig_yp, 10_000));
        }
        if let Some(orig_lp) = response.circle.live_points {
            let floor = response.circle.yesterday_points.unwrap_or(10_000);
            response.circle.live_points =
                Some(scramble_positive_i64(&mut meta_rng, orig_lp, floor).max(floor));
        }
        if let Some(orig_lmp) = response.circle.last_month_point {
            response.circle.last_month_point =
                Some(scramble_positive_i64(&mut meta_rng, orig_lmp, 10_000));
        }
    }

    // Ranks & club_rank
    if let Some(orig_r) = orig_monthly_rank {
        let new_rank = scramble_rank(&mut meta_rng, orig_r, point_ratio);
        response.circle.monthly_rank = Some(new_rank);
        if response.circle.live_rank.is_some() {
            let delta = meta_rng.gen_range(-3..=3);
            response.circle.live_rank = Some((new_rank + delta).max(1));
        }
        if response.circle.yesterday_rank.is_some() {
            let delta = meta_rng.gen_range(-10..=10);
            response.circle.yesterday_rank = Some((new_rank + delta).max(1));
        }
    }
    if let Some(orig_lmr) = response.circle.last_month_rank {
        let jitter = meta_rng.gen_range(0.8..=1.25);
        response.circle.last_month_rank = Some(scramble_rank(&mut meta_rng, orig_lmr, jitter));
    }

    let eff_points = response
        .circle
        .live_points
        .unwrap_or(0)
        .max(response.circle.monthly_point.unwrap_or(0));
    let new_club_rank = compute_club_rank(response.circle.monthly_rank, Some(eff_points));
    response.club_rank = Some(new_club_rank);

    // Tier gaps: keep None as None (e.g. historical responses), synthesize plausible values when Some.
    let gap_scale = eff_points.max(10_000_000);
    if response.fans_to_next_tier.is_some() {
        response.fans_to_next_tier = Some(if new_club_rank >= 11 {
            0
        } else {
            meta_rng.gen_range((gap_scale / 50).max(10_000)..=(gap_scale / 4).max(100_000))
        });
    }
    if response.fans_to_lower_tier.is_some() {
        response.fans_to_lower_tier = Some(if new_club_rank <= 1 {
            0
        } else {
            meta_rng.gen_range((gap_scale / 50).max(10_000)..=(gap_scale / 4).max(100_000))
        });
    }
    if response.yesterday_fans_to_next_tier.is_some() {
        response.yesterday_fans_to_next_tier = Some(if new_club_rank >= 11 {
            0
        } else {
            meta_rng.gen_range((gap_scale / 50).max(10_000)..=(gap_scale / 4).max(100_000))
        });
    }
    if response.yesterday_fans_to_lower_tier.is_some() {
        response.yesterday_fans_to_lower_tier = Some(if new_club_rank <= 1 {
            0
        } else {
            meta_rng.gen_range((gap_scale / 50).max(10_000)..=(gap_scale / 4).max(100_000))
        });
    }
}

/// Scramble `GET /api/v4/circles/list` (`CircleListResponse`).
/// Keeps `circle.name` and `leader_name`; scrambles `circle_id` (unless caller queried
/// an exact numeric `circle_id`), `leader_viewer_id`, and points/ranks while keeping
/// point/rank ordering consistent with the requested sort.
pub fn scramble_circle_list_response(
    response: &mut CircleListResponse,
    seed_key: &str,
    params: &CircleListParams,
    year: i32,
    month: i32,
) {
    let exact_query_id = params
        .query
        .as_deref()
        .and_then(|q| q.trim().parse::<i64>().ok());
    let sort_by = params.sort_by.as_deref().unwrap_or("rank");
    let sort_dir = params.sort_dir.as_deref().unwrap_or("asc");
    let sort_points_desc = matches!(sort_by, "rank" | "monthly_rank")
        || (matches!(sort_by, "monthly_point" | "fans" | "daily")
            && sort_dir.eq_ignore_ascii_case("desc"));
    let sort_points_asc = matches!(sort_by, "monthly_point" | "fans" | "daily")
        && !sort_dir.eq_ignore_ascii_case("desc");

    let mut generated_points: Vec<Option<i64>> = Vec::with_capacity(response.circles.len());

    for (idx, item) in response.circles.iter_mut().enumerate() {
        let mut rng = rng_for(
            seed_key,
            &format!(
                "circle_list:{year}:{month}:p{}:s{}:d{}:r{idx}",
                response.page, sort_by, sort_dir
            ),
        );

        let orig_cid = item.circle.circle_id;
        if exact_query_id != Some(orig_cid) {
            item.circle.circle_id = synthetic_circle_id(&mut rng, Some(orig_cid));
        }

        if let Some(lid) = item.circle.leader_viewer_id {
            item.circle.leader_viewer_id = Some(synthetic_trainer_id(&mut rng, Some(lid)));
        }

        let mp = item
            .circle
            .monthly_point
            .map(|p| scramble_positive_i64(&mut rng, p, 100_000));
        generated_points.push(mp);

        if let Some(lmp) = item.circle.last_month_point {
            item.circle.last_month_point = Some(scramble_positive_i64(&mut rng, lmp, 100_000));
        }
    }

    if sort_points_desc || sort_points_asc {
        let mut non_null: Vec<i64> = generated_points.iter().filter_map(|&p| p).collect();
        if sort_points_desc {
            non_null.sort_unstable_by(|a, b| b.cmp(a));
        } else {
            non_null.sort_unstable();
        }
        let mut iter = non_null.into_iter();
        for slot in &mut generated_points {
            if slot.is_some() {
                *slot = iter.next();
            }
        }
    }

    // Apply per-circle watermark while preserving sorted order across adjacent entries.
    let mut prev_mp: Option<i64> = None;
    for (idx, (item, mp_opt)) in response
        .circles
        .iter_mut()
        .zip(generated_points.into_iter())
        .enumerate()
    {
        let mut rng = rng_for(
            seed_key,
            &format!(
                "circle_list_post:{year}:{month}:p{}:s{}:d{}:r{idx}",
                response.page, sort_by, sort_dir
            ),
        );

        if let Some(raw_mp) = mp_opt {
            let wm = compute_watermark(seed_key, item.circle.circle_id, year, month);
            let mut mp = apply_watermark(raw_mp, wm);
            if let Some(prev) = prev_mp {
                if sort_points_desc && mp > prev {
                    let steps = (mp - prev + WATERMARK_MODULUS - 1) / WATERMARK_MODULUS;
                    let candidate = mp - steps * WATERMARK_MODULUS;
                    if candidate >= 0 {
                        mp = candidate;
                    }
                } else if sort_points_asc && mp < prev {
                    let steps = (prev - mp + WATERMARK_MODULUS - 1) / WATERMARK_MODULUS;
                    mp = mp.saturating_add(steps * WATERMARK_MODULUS);
                }
            }
            prev_mp = Some(mp);
            item.circle.monthly_point = Some(mp);

            if item.circle.yesterday_points.is_some() {
                let drop = rng.gen_range(1..=(mp / 10).max(2));
                item.circle.yesterday_points = Some(mp.saturating_sub(drop).max(0));
            }
            if item.circle.live_points.is_some() {
                let add = rng.gen_range(0..=(mp / 20).max(1));
                item.circle.live_points = Some(mp.saturating_add(add));
            }
        }

        let eff_points = item
            .circle
            .live_points
            .unwrap_or(0)
            .max(item.circle.monthly_point.unwrap_or(0));
        item.club_rank = Some(compute_club_rank(
            item.circle.monthly_rank,
            Some(eff_points),
        ));
    }
}

/// Scramble `GET /api/v4/rankings/monthly` (`MonthlyRankingsResponse`).
/// Keeps `trainer_name` and `circle_name`; scrambles `viewer_id` (12-digit),
/// `circle_id` (9-digit), and all fan/gain/avg totals while preserving sort order.
pub fn scramble_monthly_rankings_response(
    response: &mut MonthlyRankingsResponse,
    seed_key: &str,
    sort_by: &str,
    exact_query_id: Option<i64>,
) {
    let n = response.rankings.len();
    if n == 0 {
        return;
    }

    let mut gains: Vec<i64> = Vec::with_capacity(n);
    let mut totals: Vec<i64> = Vec::with_capacity(n);
    let mut avgs_daily: Vec<Option<f64>> = Vec::with_capacity(n);
    let mut avgs_3d: Vec<Option<f64>> = Vec::with_capacity(n);
    let mut avgs_7d: Vec<Option<f64>> = Vec::with_capacity(n);
    let mut avgs_monthly: Vec<Option<f64>> = Vec::with_capacity(n);

    for (idx, row) in response.rankings.iter_mut().enumerate() {
        let mut rng = rng_for(
            seed_key,
            &format!(
                "rank_monthly:{}:{}:p{}:s{}:r{idx}",
                response.year, response.month, response.page, sort_by
            ),
        );

        if exact_query_id != Some(row.viewer_id) {
            row.viewer_id = synthetic_trainer_id(&mut rng, Some(row.viewer_id));
        }
        if let Some(cid) = row.circle_id {
            row.circle_id = Some(synthetic_circle_id(&mut rng, Some(cid)));
        }

        let g = scramble_positive_i64(&mut rng, row.monthly_gain, 50_000);
        let t = scramble_positive_i64(&mut rng, row.total_fans.max(g), g.max(100_000));
        gains.push(g);
        totals.push(t);
        avgs_daily.push(row.avg_daily.map(|v| scramble_f64(&mut rng, v)));
        avgs_3d.push(row.avg_3d.map(|v| scramble_f64(&mut rng, v)));
        avgs_7d.push(row.avg_7d.map(|v| scramble_f64(&mut rng, v)));
        avgs_monthly.push(row.avg_monthly.map(|v| scramble_f64(&mut rng, v)));
    }

    match sort_by {
        "total_fans" => {
            totals.sort_unstable_by(|a, b| b.cmp(a));
            for i in 0..n {
                gains[i] = gains[i].min(totals[i]);
            }
        }
        "avg_daily" => {
            sort_option_f64_desc_nulls_last(&mut avgs_daily);
        }
        "avg_3d" => {
            sort_option_f64_desc_nulls_last(&mut avgs_3d);
        }
        "avg_7d" => {
            sort_option_f64_desc_nulls_last(&mut avgs_7d);
        }
        "avg_monthly" => {
            sort_option_f64_desc_nulls_last(&mut avgs_monthly);
        }
        "active_days" => {
            // active_days stays intact so SQL ordering is preserved.
        }
        _ => {
            // Default: monthly_gain DESC / rank ASC
            gains.sort_unstable_by(|a, b| b.cmp(a));
            for i in 0..n {
                totals[i] = totals[i].max(gains[i]);
            }
        }
    }

    for (idx, row) in response.rankings.iter_mut().enumerate() {
        let mut rng = rng_for(
            seed_key,
            &format!(
                "rank_monthly_post:{}:{}:p{}:s{}:r{idx}",
                response.year, response.month, response.page, sort_by
            ),
        );

        let active_days = row.active_days.max(1) as f64;
        row.monthly_gain = gains[idx];
        row.total_fans = totals[idx].max(row.monthly_gain);

        // Keep averages consistent with monthly_gain unless they are the primary sort key.
        row.avg_daily = match sort_by {
            "avg_daily" => avgs_daily[idx],
            _ => row
                .avg_daily
                .map(|_| (row.monthly_gain as f64) / active_days),
        };
        row.avg_3d = match sort_by {
            "avg_3d" => avgs_3d[idx],
            _ => avgs_3d[idx],
        };
        row.avg_7d = match sort_by {
            "avg_7d" => avgs_7d[idx],
            _ => avgs_7d[idx],
        };
        row.avg_monthly = match sort_by {
            "avg_monthly" => avgs_monthly[idx],
            _ => row.avg_monthly.map(|_| (row.monthly_gain as f64) / 30.0),
        };

        if row.next_month_start.is_some() {
            let delta = rng.gen_range(0..=2_500_000_i64);
            row.next_month_start = Some(row.total_fans.saturating_add(delta));
        }
    }
}

/// Scramble `GET /api/v4/rankings/alltime` (`AlltimeRankingsResponse`).
pub fn scramble_alltime_rankings_response(
    response: &mut AlltimeRankingsResponse,
    seed_key: &str,
    sort_by: &str,
    exact_query_id: Option<i64>,
) {
    let n = response.rankings.len();
    if n == 0 {
        return;
    }

    let mut total_fans: Vec<i64> = Vec::with_capacity(n);
    let mut total_gains: Vec<i64> = Vec::with_capacity(n);
    let mut avg_days: Vec<Option<f64>> = Vec::with_capacity(n);
    let mut avg_weeks: Vec<Option<f64>> = Vec::with_capacity(n);
    let mut avg_months: Vec<Option<f64>> = Vec::with_capacity(n);

    for (idx, row) in response.rankings.iter_mut().enumerate() {
        let mut rng = rng_for(
            seed_key,
            &format!("rank_alltime:p{}:s{}:r{idx}", response.page, sort_by),
        );

        if exact_query_id != Some(row.viewer_id) {
            row.viewer_id = synthetic_trainer_id(&mut rng, Some(row.viewer_id));
        }
        if let Some(cid) = row.circle_id {
            row.circle_id = Some(synthetic_circle_id(&mut rng, Some(cid)));
        }

        let g = scramble_positive_i64(&mut rng, row.total_gain, 50_000);
        let f = scramble_positive_i64(&mut rng, row.total_fans.max(g), g.max(100_000));
        total_gains.push(g);
        total_fans.push(f);
        avg_days.push(row.avg_day.map(|v| scramble_f64(&mut rng, v)));
        avg_weeks.push(row.avg_week.map(|v| scramble_f64(&mut rng, v)));
        avg_months.push(row.avg_month.map(|v| scramble_f64(&mut rng, v)));
    }

    match sort_by {
        "total_fans" => {
            total_fans.sort_unstable_by(|a, b| b.cmp(a));
            for i in 0..n {
                total_gains[i] = total_gains[i].min(total_fans[i]);
            }
        }
        "avg_day" => sort_option_f64_desc_nulls_last(&mut avg_days),
        "avg_week" => sort_option_f64_desc_nulls_last(&mut avg_weeks),
        "avg_month" => sort_option_f64_desc_nulls_last(&mut avg_months),
        _ => {
            total_gains.sort_unstable_by(|a, b| b.cmp(a));
            for i in 0..n {
                total_fans[i] = total_fans[i].max(total_gains[i]);
            }
        }
    }

    for (idx, row) in response.rankings.iter_mut().enumerate() {
        row.total_gain = total_gains[idx];
        row.total_fans = total_fans[idx].max(row.total_gain);
        row.avg_day = avg_days[idx];
        row.avg_week = avg_weeks[idx];
        row.avg_month = avg_months[idx];
    }
}

/// Scramble `GET /api/v4/rankings/gains` (`GainsRankingsResponse`).
pub fn scramble_gains_rankings_response(
    response: &mut GainsRankingsResponse,
    seed_key: &str,
    exact_query_id: Option<i64>,
) {
    let n = response.rankings.len();
    if n == 0 {
        return;
    }

    let sort_by = response.sort_by.clone();
    let mut g3: Vec<i64> = Vec::with_capacity(n);
    let mut g7: Vec<i64> = Vec::with_capacity(n);
    let mut g30: Vec<i64> = Vec::with_capacity(n);

    for (idx, row) in response.rankings.iter_mut().enumerate() {
        let mut rng = rng_for(
            seed_key,
            &format!("rank_gains:p{}:s{}:r{idx}", response.page, sort_by),
        );

        if exact_query_id != Some(row.viewer_id) {
            row.viewer_id = synthetic_trainer_id(&mut rng, Some(row.viewer_id));
        }
        if let Some(cid) = row.circle_id {
            row.circle_id = Some(synthetic_circle_id(&mut rng, Some(cid)));
        }

        let v3 = scramble_positive_i64(&mut rng, row.gain_3d, 10_000);
        let v7 = scramble_positive_i64(&mut rng, row.gain_7d.max(v3), v3);
        let v30 = scramble_positive_i64(&mut rng, row.gain_30d.max(v7), v7);
        g3.push(v3);
        g7.push(v7);
        g30.push(v30);
    }

    match sort_by.as_str() {
        "gain_3d" => {
            g3.sort_unstable_by(|a, b| b.cmp(a));
            for i in 0..n {
                g7[i] = g7[i].max(g3[i]);
                g30[i] = g30[i].max(g7[i]);
            }
        }
        "gain_7d" => {
            g7.sort_unstable_by(|a, b| b.cmp(a));
            for i in 0..n {
                g3[i] = g3[i].min(g7[i]);
                g30[i] = g30[i].max(g7[i]);
            }
        }
        _ => {
            g30.sort_unstable_by(|a, b| b.cmp(a));
            for i in 0..n {
                g7[i] = g7[i].min(g30[i]);
                g3[i] = g3[i].min(g7[i]);
            }
        }
    }

    for (idx, row) in response.rankings.iter_mut().enumerate() {
        row.gain_3d = g3[idx];
        row.gain_7d = g7[idx];
        row.gain_30d = g30[idx];
    }
}

/// Scramble `GET /api/v4/rankings/umas` (`UmaRankingsResponse`).
pub fn scramble_uma_rankings_response(
    response: &mut UmaRankingsResponse,
    seed_key: &str,
    exact_query_id: Option<i64>,
) {
    let board = response.card_id.unwrap_or_default();
    let mut scores = Vec::with_capacity(response.rankings.len());

    for (idx, row) in response.rankings.iter_mut().enumerate() {
        let mut rng = rng_for(
            seed_key,
            &format!("rank_umas:p{}:c{board}:r{idx}", response.page),
        );

        if let Some(viewer_id) = row.viewer_id.filter(|id| exact_query_id != Some(*id)) {
            row.viewer_id = Some(synthetic_trainer_id(&mut rng, Some(viewer_id)));
        }
        if let Some(cid) = row.circle_id {
            row.circle_id = Some(synthetic_circle_id(&mut rng, Some(cid)));
        }

        // Ratings and stats stay close to the originals so they remain plausible.
        let factor = rng.gen_range(0.93..=1.03);
        let vary = |value: i32| (f64::from(value) * factor).round() as i32;
        scores.push(vary(row.rank_score));
        for stat in [
            &mut row.effective_sp,
            &mut row.speed,
            &mut row.stamina,
            &mut row.power,
            &mut row.guts,
            &mut row.wiz,
        ] {
            *stat = stat.map(vary);
        }
    }

    scores.sort_unstable_by(|a, b| b.cmp(a));
    for (row, score) in response.rankings.iter_mut().zip(scores) {
        row.rank_score = score;
    }
}

/// Scramble `GET /api/v4/rankings/umas/:viewer_id/:card_id` (`ArchivedUma`).
pub fn scramble_archived_uma(uma: &mut ArchivedUma, seed_key: &str, viewer_id: i64) {
    let mut rng = rng_for(seed_key, &format!("rank_uma:{viewer_id}:{}", uma.card_id));
    uma.trained_chara_id = rng.gen_range(1..=9_999);
    uma.fans = scramble_i32_fans(&mut rng, uma.fans);

    let factor = rng.gen_range(0.93..=1.03);
    for value in [
        &mut uma.rank_score,
        &mut uma.speed,
        &mut uma.stamina,
        &mut uma.power,
        &mut uma.guts,
        &mut uma.wiz,
    ] {
        *value = (f64::from(*value) * factor).round() as i32;
    }
}

/// Scramble `GET /api/v4/user/profile/:account_id` (`ProfileResponse`).
/// Keeps explicitly requested `trainer.account_id` and `trainer.name`; scrambles
/// `circle.circle_id`, `circle_history`, `fan_history` IDs & fans, `veterans` IDs & fans,
/// `team_stadium` IDs & fans, and `inheritance.inheritance_id`.
pub fn scramble_profile_response(
    response: &mut ProfileResponse,
    seed_key: &str,
    requested_account_id: &str,
) {
    let mut rng = rng_for(seed_key, &format!("profile:{requested_account_id}"));

    // Keep explicitly requested trainer account_id and name intact.
    response.trainer.account_id = requested_account_id.to_string();

    if let Some(circle) = response.circle.as_mut() {
        let orig_cid = circle.circle_id;
        circle.circle_id = synthetic_circle_id(&mut rng, Some(orig_cid));
        let mut ratio = 1.0_f64;
        if let Some(mp) = circle.monthly_point {
            let new_mp = scramble_positive_i64(&mut rng, mp, 100_000);
            if mp > 0 {
                ratio = (new_mp as f64) / (mp as f64);
            }
            circle.monthly_point = Some(new_mp);
            if circle.live_points.is_some() {
                circle.live_points =
                    Some(new_mp.saturating_add(rng.gen_range(0..=(new_mp / 15).max(10_000))));
            }
        } else if let Some(lp) = circle.live_points {
            circle.live_points = Some(scramble_positive_i64(&mut rng, lp, 100_000));
        }
        if let Some(lmp) = circle.last_month_point {
            circle.last_month_point = Some(scramble_positive_i64(&mut rng, lmp, 100_000));
        }
        if let Some(mr) = circle.monthly_rank {
            let nr = scramble_rank(&mut rng, mr, ratio);
            circle.monthly_rank = Some(nr);
            if circle.live_rank.is_some() {
                circle.live_rank = Some((nr + rng.gen_range(-3..=3)).max(1));
            }
        }
        if let Some(lmr) = circle.last_month_rank {
            let jitter = rng.gen_range(0.8..=1.25);
            circle.last_month_rank = Some(scramble_rank(&mut rng, lmr, jitter));
        }
    }

    for (idx, hist) in response.circle_history.iter_mut().enumerate() {
        let mut h_rng = rng_for(
            seed_key,
            &format!(
                "profile:{requested_account_id}:ch:{}:{}:{idx}",
                hist.year, hist.month
            ),
        );
        hist.circle_id = synthetic_circle_id(&mut h_rng, Some(hist.circle_id));
        if let Some(pts) = hist.circle_points {
            let new_pts = scramble_positive_i64(&mut h_rng, pts, 100_000);
            let ratio = if pts > 0 {
                (new_pts as f64) / (pts as f64)
            } else {
                1.0
            };
            hist.circle_points = Some(new_pts);
            if let Some(rank) = hist.circle_rank {
                hist.circle_rank = Some(scramble_rank(&mut h_rng, rank, ratio));
            }
        } else if let Some(rank) = hist.circle_rank {
            hist.circle_rank = Some(scramble_rank(&mut h_rng, rank, 1.0));
        }
    }

    // Fan history — monthly is ordered newest-first (year DESC, month DESC).
    let mut prev_total_fans: Option<i64> = None;
    for (idx, row) in response.fan_history.monthly.iter_mut().enumerate() {
        let mut f_rng = rng_for(
            seed_key,
            &format!(
                "profile:{requested_account_id}:fh:{}:{}:{idx}",
                row.year, row.month
            ),
        );
        row.viewer_id = synthetic_trainer_id(&mut f_rng, Some(row.viewer_id));
        if let Some(cid) = row.circle_id {
            row.circle_id = Some(synthetic_circle_id(&mut f_rng, Some(cid)));
        }
        let gain = scramble_positive_i64(&mut f_rng, row.monthly_gain, 50_000);
        let mut total =
            scramble_positive_i64(&mut f_rng, row.total_fans.max(gain), gain.max(100_000));
        if let Some(newer_total) = prev_total_fans {
            total = total.min(newer_total.saturating_sub(gain.min(newer_total / 4)).max(0));
        }
        let eff_gain = gain.min(total);
        prev_total_fans = Some(total);
        row.monthly_gain = eff_gain;
        row.total_fans = total;
        let active_days = row.active_days.max(1) as f64;
        row.avg_daily = row.avg_daily.map(|_| (eff_gain as f64) / active_days);
        row.avg_3d = row.avg_3d.map(|v| scramble_f64(&mut f_rng, v));
        row.avg_7d = row.avg_7d.map(|v| scramble_f64(&mut f_rng, v));
        row.avg_monthly = row.avg_monthly.map(|_| (eff_gain as f64) / 30.0);
        if row.next_month_start.is_some() {
            row.next_month_start = Some(total.saturating_add(f_rng.gen_range(0..=1_500_000)));
        }
    }

    if let Some(rolling) = response.fan_history.rolling.as_mut() {
        let mut r_rng = rng_for(seed_key, &format!("profile:{requested_account_id}:rolling"));
        rolling.viewer_id = synthetic_trainer_id(&mut r_rng, Some(rolling.viewer_id));
        if let Some(cid) = rolling.circle_id {
            rolling.circle_id = Some(synthetic_circle_id(&mut r_rng, Some(cid)));
        }
        let g3 = scramble_positive_i64(&mut r_rng, rolling.gain_3d, 10_000);
        let g7 = scramble_positive_i64(&mut r_rng, rolling.gain_7d.max(g3), g3);
        let g30 = scramble_positive_i64(&mut r_rng, rolling.gain_30d.max(g7), g7);
        rolling.gain_3d = g3;
        rolling.gain_7d = g7;
        rolling.gain_30d = g30;
    }

    if let Some(alltime) = response.fan_history.alltime.as_mut() {
        let mut a_rng = rng_for(seed_key, &format!("profile:{requested_account_id}:alltime"));
        alltime.viewer_id = synthetic_trainer_id(&mut a_rng, Some(alltime.viewer_id));
        if let Some(cid) = alltime.circle_id {
            alltime.circle_id = Some(synthetic_circle_id(&mut a_rng, Some(cid)));
        }
        let tg = scramble_positive_i64(&mut a_rng, alltime.total_gain, 50_000);
        let tf = scramble_positive_i64(&mut a_rng, alltime.total_fans.max(tg), tg);
        alltime.total_gain = tg;
        alltime.total_fans = tf;
        alltime.avg_day = alltime.avg_day.map(|v| scramble_f64(&mut a_rng, v));
        alltime.avg_week = alltime.avg_week.map(|v| scramble_f64(&mut a_rng, v));
        alltime.avg_month = alltime.avg_month.map(|v| scramble_f64(&mut a_rng, v));
    }

    let mut new_inheritance_id: Option<i64> = None;
    if let Some(inh) = response.inheritance.as_mut() {
        inh.inheritance_id = synthetic_i32_id(&mut rng, inh.inheritance_id);
        new_inheritance_id = Some(inh.inheritance_id as i64);
    }
    if let Some(bs) = response.borrow_stats.as_mut() {
        if let Some(nid) = new_inheritance_id {
            bs.inheritance_id = nid;
        } else if bs.inheritance_id > 0 {
            bs.inheritance_id = synthetic_row_id(&mut rng, bs.inheritance_id);
        }
    }

    for (idx, member) in response.team_stadium.iter_mut().enumerate() {
        let mut ts_rng = rng_for(
            seed_key,
            &format!("profile:{requested_account_id}:ts:{idx}"),
        );
        member.id = synthetic_i32_id(&mut ts_rng, member.id);
        if let Some(tcid) = member.trained_chara_id {
            member.trained_chara_id = Some(synthetic_i32_id(&mut ts_rng, tcid));
        }
        if let Some(fans) = member.fans {
            member.fans = Some(scramble_i32_fans(&mut ts_rng, fans));
        }
    }

    for (idx, veteran) in response.veterans.iter_mut().enumerate() {
        let mut v_rng = rng_for(
            seed_key,
            &format!("profile:{requested_account_id}:vet:{idx}"),
        );
        veteran.id = synthetic_uuid(&mut v_rng, veteran.id);
        veteran.trained_chara_id = synthetic_trained_chara_id(&mut v_rng, veteran.trained_chara_id);
        if let Some(p1) = veteran.succession_trained_chara_id_1 {
            veteran.succession_trained_chara_id_1 =
                Some(synthetic_trained_chara_id(&mut v_rng, p1));
        }
        if let Some(p2) = veteran.succession_trained_chara_id_2 {
            veteran.succession_trained_chara_id_2 =
                Some(synthetic_trained_chara_id(&mut v_rng, p2));
        }
        if let Some(fans) = veteran.fans {
            veteran.fans = Some(scramble_i32_fans(&mut v_rng, fans));
        }
    }
}

/// Scramble standalone `GET /api/v4/user/profile/veterans/:veteran_id`.
/// Preserves the requested `veteran.id` UUID, hides `account_id`, `trained_chara_id`, and `fans`.
pub fn scramble_veteran_character(veteran: &mut VeteranCharacter, seed_key: &str) {
    let mut rng = rng_for(seed_key, &format!("veteran:{}", veteran.id));
    let orig_aid = veteran.account_id.parse::<i64>().ok();
    veteran.account_id = synthetic_trainer_id(&mut rng, orig_aid).to_string();
    veteran.trained_chara_id = synthetic_trained_chara_id(&mut rng, veteran.trained_chara_id);
    if let Some(p1) = veteran.succession_trained_chara_id_1 {
        veteran.succession_trained_chara_id_1 = Some(synthetic_trained_chara_id(&mut rng, p1));
    }
    if let Some(p2) = veteran.succession_trained_chara_id_2 {
        veteran.succession_trained_chara_id_2 = Some(synthetic_trained_chara_id(&mut rng, p2));
    }
    if let Some(fans) = veteran.fans {
        veteran.fans = Some(scramble_i32_fans(&mut rng, fans));
    }
}

/// Scramble `GET /api/v3/search` (`SearchResponse<UnifiedAccountRecord>`).
/// Keeps `trainer_name`; scrambles `account_id` (12-digit string) plus nested
/// `inheritance.account_id`, `inheritance.inheritance_id`, and `support_card.account_id`
/// unless the caller explicitly filtered by an exact `trainer_id`.
pub fn scramble_search_response(
    response: &mut SearchResponse<UnifiedAccountRecord>,
    seed_key: &str,
    query_scope: &str,
    exact_trainer_id: Option<&str>,
) {
    let exact_tid = exact_trainer_id.map(str::trim).filter(|s| !s.is_empty());

    for (idx, item) in response.items.iter_mut().enumerate() {
        let mut rng = rng_for(
            seed_key,
            &format!("search:{query_scope}:p{}:r{idx}", response.page),
        );

        let keep_account_id = exact_tid.is_some_and(|tid| tid == item.account_id);
        let target_account_id = if keep_account_id {
            item.account_id.clone()
        } else {
            let orig_num = item.account_id.parse::<i64>().ok();
            let mut fake = synthetic_trainer_id(&mut rng, orig_num).to_string();
            if fake == item.account_id {
                fake = synthetic_trainer_id(&mut rng, orig_num).to_string();
            }
            fake
        };

        item.account_id = target_account_id.clone();

        if let Some(inh) = item.inheritance.as_mut() {
            inh.account_id = target_account_id.clone();
            inh.inheritance_id = synthetic_i32_id(&mut rng, inh.inheritance_id);
        }
        if let Some(sc) = item.support_card.as_mut() {
            sc.account_id = target_account_id;
        }
    }
}

/// Scramble `GET /api/v4/shame/hall` (`HallResponse`).
/// Keeps `trainer_name`, `circle_name`, and sort metrics; scrambles `viewer_id` (12-digit)
/// and `circle_id` (9-digit).
pub fn scramble_hall_response(
    response: &mut HallResponse,
    seed_key: &str,
    exact_query_id: Option<i64>,
) {
    for (idx, entry) in response.entries.iter_mut().enumerate() {
        let mut rng = rng_for(seed_key, &format!("shame_hall:p{}:r{idx}", response.page));

        if exact_query_id != Some(entry.viewer_id) {
            entry.viewer_id = synthetic_trainer_id(&mut rng, Some(entry.viewer_id));
        }
        if let Some(cid) = entry.circle_id {
            if exact_query_id != Some(cid) {
                entry.circle_id = Some(synthetic_circle_id(&mut rng, Some(cid)));
            }
        }
    }
}

/// Scramble `GET /api/v4/shame/viewer/:viewer_id` (`ViewerReport`).
/// Preserves the explicitly requested `viewer_id` and names; scrambles nested `circle_id`s
/// and snapshot IDs so circle/snapshot harvesting is blocked.
pub fn scramble_viewer_report(report: &mut ViewerReport, seed_key: &str, requested_viewer_id: i64) {
    let mut rng = rng_for(seed_key, &format!("shame_viewer:{requested_viewer_id}"));

    if let Some(score) = report.score.as_mut() {
        score.viewer_id = requested_viewer_id;
        if let Some(cid) = score.circle_id {
            score.circle_id = Some(synthetic_circle_id(&mut rng, Some(cid)));
        }
    }

    for (idx, snap) in report.short_career_snapshots.iter_mut().enumerate() {
        let mut s_rng = rng_for(
            seed_key,
            &format!("shame_viewer:{requested_viewer_id}:snap:{idx}"),
        );
        snap.snapshot_id = synthetic_row_id(&mut s_rng, snap.snapshot_id);
        snap.previous_snapshot_id = synthetic_row_id(&mut s_rng, snap.previous_snapshot_id);
        snap.circle_id = synthetic_circle_id(&mut s_rng, Some(snap.circle_id));

        for p in &mut snap.prior_snapshots {
            p.snapshot_id = synthetic_row_id(&mut s_rng, p.snapshot_id);
            p.circle_id = synthetic_circle_id(&mut s_rng, Some(p.circle_id));
        }
        for n in &mut snap.next_snapshots {
            n.snapshot_id = synthetic_row_id(&mut s_rng, n.snapshot_id);
            n.circle_id = synthetic_circle_id(&mut s_rng, Some(n.circle_id));
        }
    }
}

fn scramble_f64(rng: &mut StdRng, orig: f64) -> f64 {
    if !orig.is_finite() || orig <= 0.0 {
        return orig;
    }
    let factor: f64 = rng.gen_range(0.55..=1.55);
    let candidate = (orig * factor).max(1.0);
    if (candidate - orig).abs() < 1.0 {
        candidate + rng.gen_range(100.0..=5_000.0)
    } else {
        candidate
    }
}

fn sort_option_f64_desc_nulls_last(values: &mut [Option<f64>]) {
    let mut non_null: Vec<f64> = values.iter().filter_map(|&v| v).collect();
    non_null.sort_by(|a, b| b.total_cmp(a));
    let mut iter = non_null.into_iter();
    for slot in values.iter_mut() {
        if slot.is_some() {
            *slot = iter.next();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        cheat_analysis::{CareerRateBreakdown, SuspicionProbeMetrics},
        handlers::{
            circles::CircleWithRank,
            shame::{EvidenceSummary, HallEntry, ShortCareerSnapshot, ShortCareerTimelineSnapshot},
        },
        models::{
            profile::{
                BorrowStats, CircleHistoryEntry, CircleInfo, FanHistory, TeamStadiumMember,
                TrainerInfo,
            },
            Circle, CircleMemberFansMonthly, Inheritance, SupportCard, UmaRanking,
            UserFanRankingAlltime, UserFanRankingGains, UserFanRankingMonthly,
        },
    };
    use chrono::Utc;

    fn sample_circle(circle_id: i64, leader_id: i64, monthly_point: i64, rank: i32) -> Circle {
        Circle {
            circle_id,
            name: format!("Circle {circle_id}"),
            comment: Some("hello".into()),
            leader_viewer_id: Some(leader_id),
            leader_name: Some("LeaderName".into()),
            member_count: Some(30),
            join_style: Some(1),
            policy: Some(2),
            created_at: None,
            last_updated: None,
            monthly_rank: Some(rank),
            monthly_point: Some(monthly_point),
            last_month_rank: Some(rank + 5),
            last_month_point: Some(monthly_point - 5_000_000),
            archived: Some(false),
            yesterday_updated: None,
            yesterday_points: Some(monthly_point - 10_000_000),
            yesterday_rank: Some(rank + 2),
            live_points: Some(monthly_point + 3_000_000),
            live_rank: Some(rank),
            last_live_update: None,
        }
    }

    fn sample_circle_response() -> CircleResponse {
        let mut leader_fans = vec![0; 32];
        leader_fans[0] = 100_000_000;
        leader_fans[1] = 105_000_000;
        leader_fans[2] = 112_000_000;
        leader_fans[5] = 125_000_000;

        // Mid-month mover: negative previous-circle days, then positive current-circle days, then trailing zeros
        let mut mover_fans = vec![0; 32];
        mover_fans[0] = -40_000_000;
        mover_fans[1] = -42_000_000;
        mover_fans[2] = 45_000_000;
        mover_fans[3] = 48_000_000;

        let all_zero = vec![0; 32];

        CircleResponse {
            circle: sample_circle(123456789, 111222333444, 500_000_000, 42),
            members: vec![
                CircleMemberFansMonthly {
                    id: 9001,
                    circle_id: 123456789,
                    viewer_id: 111222333444,
                    trainer_name: Some("AliceLeader".into()),
                    shame_score: None,
                    year: 2026,
                    month: 10,
                    daily_fans: leader_fans,
                    last_updated: None,
                    previous_circle_id: None,
                    previous_circle_name: None,
                    next_month_start: Some(130_000_000),
                },
                CircleMemberFansMonthly {
                    id: 9002,
                    circle_id: 123456789,
                    viewer_id: 222333444555,
                    trainer_name: Some("BobMover".into()),
                    shame_score: Some(12),
                    year: 2026,
                    month: 10,
                    daily_fans: mover_fans,
                    last_updated: None,
                    previous_circle_id: Some(987654321),
                    previous_circle_name: Some("OldClub".into()),
                    next_month_start: Some(52_000_000),
                },
                CircleMemberFansMonthly {
                    id: 9003,
                    circle_id: 123456789,
                    viewer_id: 333444555666,
                    trainer_name: Some("ZeroMember".into()),
                    shame_score: None,
                    year: 2026,
                    month: 10,
                    daily_fans: all_zero,
                    last_updated: None,
                    previous_circle_id: None,
                    previous_circle_name: None,
                    next_month_start: None,
                },
            ],
            club_rank: Some(9),
            fans_to_next_tier: Some(20_000_000),
            fans_to_lower_tier: Some(15_000_000),
            yesterday_fans_to_next_tier: Some(25_000_000),
            yesterday_fans_to_lower_tier: Some(12_000_000),
        }
    }

    #[test]
    fn anonymous_uma_ids_open_only_unchanged() {
        let id = anonymous_uma_id(558_085_442_644, 101_401);
        assert_eq!(open_anonymous_uma_id(&id), Some((558_085_442_644, 101_401)));
        assert_ne!(id[..24], anonymous_uma_id(558_085_442_644, 101_402)[..24]);

        let last = if id.ends_with('0') { "1" } else { "0" };
        for damaged in [
            "",
            "zz",
            &id[..24],
            &id[..47],
            &format!("{}{last}", &id[..47]),
        ] {
            assert_eq!(open_anonymous_uma_id(damaged), None);
        }
    }

    #[test]
    fn circle_response_scrambling_is_deterministic_preserves_invariants_and_watermarks() {
        let real = sample_circle_response();
        let mut a = sample_circle_response();
        let mut b = sample_circle_response();
        let mut other_actor = sample_circle_response();

        scramble_circle_response(&mut a, "user:actor-1", Some(123456789), None, 2026, 10);
        scramble_circle_response(&mut b, "user:actor-1", Some(123456789), None, 2026, 10);
        scramble_circle_response(
            &mut other_actor,
            "user:actor-2",
            Some(123456789),
            None,
            2026,
            10,
        );

        // Deterministic for identical (seed_key, scope)
        assert_eq!(
            serde_json::to_value(&a).unwrap(),
            serde_json::to_value(&b).unwrap()
        );
        // Distinct seed_key produces distinct output
        assert_ne!(
            serde_json::to_value(&a).unwrap(),
            serde_json::to_value(&other_actor).unwrap()
        );

        // Explicitly requested circle_id preserved everywhere; names preserved
        assert_eq!(a.circle.circle_id, 123456789);
        assert_eq!(a.circle.name, real.circle.name);
        assert_eq!(a.circle.leader_name, real.circle.leader_name);

        // Leader viewer_id matches leader's scrambled member viewer_id
        assert_eq!(a.circle.leader_viewer_id, Some(a.members[0].viewer_id));
        assert_ne!(a.members[0].viewer_id, real.members[0].viewer_id);

        for (real_m, fake_m) in real.members.iter().zip(a.members.iter()) {
            assert_eq!(fake_m.circle_id, 123456789);
            assert_eq!(fake_m.trainer_name, real_m.trainer_name);
            assert_eq!(fake_m.previous_circle_name, real_m.previous_circle_name);
            assert_ne!(fake_m.id, real_m.id);
            assert_ne!(fake_m.viewer_id, real_m.viewer_id);
            assert!(
                (MIN_TRAINER_ID..=MAX_TRAINER_ID).contains(&fake_m.viewer_id),
                "viewer_id must be 12-digit: {}",
                fake_m.viewer_id
            );
            assert_eq!(fake_m.daily_fans.len(), real_m.daily_fans.len());

            // Zero days preserved, sign preserved, non-zero magnitudes strictly non-decreasing
            let mut prev_abs: Option<i64> = None;
            for (&rv, &fv) in real_m.daily_fans.iter().zip(fake_m.daily_fans.iter()) {
                if rv == 0 {
                    assert_eq!(fv, 0);
                } else {
                    assert_eq!(rv.signum(), fv.signum());
                    let cur = fv.abs();
                    if let Some(p) = prev_abs {
                        assert!(cur >= p, "daily_fans went backwards: {cur} < {p}");
                    }
                    prev_abs = Some(cur);
                }
            }
            if real_m.daily_fans.iter().any(|&v| v != 0) {
                assert_ne!(fake_m.daily_fans, real_m.daily_fans);
            }
            if let (Some(nms), Some(last_abs)) = (fake_m.next_month_start, prev_abs) {
                assert!(nms >= last_abs);
            }
        }

        // Previous circle ID scrambled to 9-digit
        let prev_cid = a.members[1].previous_circle_id.unwrap();
        assert_ne!(prev_cid, 987654321);
        assert!((MIN_CIRCLE_ID..=MAX_CIRCLE_ID).contains(&prev_cid));

        // Circle points ordering & verifiable watermark
        let mp = a.circle.monthly_point.unwrap();
        let lp = a.circle.live_points.unwrap();
        let yp = a.circle.yesterday_points.unwrap();
        assert!(lp >= mp && mp >= yp);
        assert!(verify_watermark(mp, "user:actor-1", 123456789, 2026, 10));
        assert!(!verify_watermark(
            mp + 1,
            "user:actor-1",
            123456789,
            2026,
            10
        ));
    }

    #[test]
    fn circle_list_scrambling_hides_ids_preserves_order_and_respects_exact_query() {
        let mk = || CircleListResponse {
            circles: vec![
                CircleWithRank {
                    circle: sample_circle(1001, 111000000001, 900_000_000, 1),
                    club_rank: Some(11),
                },
                CircleWithRank {
                    circle: sample_circle(1002, 111000000002, 800_000_000, 2),
                    club_rank: Some(11),
                },
                CircleWithRank {
                    circle: sample_circle(1003, 111000000003, 700_000_000, 3),
                    club_rank: Some(11),
                },
            ],
            total: 3,
            page: 0,
            limit: 100,
            total_pages: 1,
        };
        let params = CircleListParams {
            page: Some(0),
            limit: Some(100),
            name: None,
            min_members: None,
            max_rank: None,
            sort_by: Some("rank".into()),
            sort_dir: Some("asc".into()),
            query: None,
            year: None,
            month: None,
        };

        let mut list = mk();
        scramble_circle_list_response(&mut list, "user:scraper", &params, 2026, 11);

        let mut prev_pts = i64::MAX;
        for (idx, item) in list.circles.iter().enumerate() {
            assert_eq!(item.circle.name, format!("Circle {}", 1001 + idx as i64));
            assert_eq!(item.circle.leader_name.as_deref(), Some("LeaderName"));
            assert!((MIN_CIRCLE_ID..=MAX_CIRCLE_ID).contains(&item.circle.circle_id));
            assert_ne!(item.circle.circle_id, 1001 + idx as i64);
            let lid = item.circle.leader_viewer_id.unwrap();
            assert!((MIN_TRAINER_ID..=MAX_TRAINER_ID).contains(&lid));
            let mp = item.circle.monthly_point.unwrap();
            assert!(mp <= prev_pts, "circle list points must remain descending");
            assert!(verify_watermark(
                mp,
                "user:scraper",
                item.circle.circle_id,
                2026,
                11
            ));
            prev_pts = mp;
        }

        // Exact numeric circle_id query keeps that queried circle_id
        let mut exact_params = params;
        exact_params.query = Some("1002".into());
        let mut exact_list = mk();
        scramble_circle_list_response(&mut exact_list, "user:scraper", &exact_params, 2026, 11);
        assert_eq!(exact_list.circles[1].circle_id_for_test(), 1002);
        assert_ne!(exact_list.circles[0].circle_id_for_test(), 1001);
    }

    trait CircleIdExt {
        fn circle_id_for_test(&self) -> i64;
    }
    impl CircleIdExt for CircleWithRank {
        fn circle_id_for_test(&self) -> i64 {
            self.circle.circle_id
        }
    }

    #[test]
    fn rankings_scrambling_preserves_sort_order_across_all_endpoints() {
        let mut monthly = MonthlyRankingsResponse {
            rankings: (0..5)
                .map(|i| UserFanRankingMonthly {
                    viewer_id: 100_000_000_000 + i,
                    trainer_name: Some(format!("Trainer {i}")),
                    shame_score: None,
                    year: 2026,
                    month: 11,
                    total_fans: 500_000_000 - i * 20_000_000,
                    monthly_gain: 100_000_000 - i * 10_000_000,
                    active_days: 20,
                    avg_daily: Some(5_000_000.0 - (i as f64) * 500_000.0),
                    avg_3d: Some(4_000_000.0),
                    avg_7d: Some(4_500_000.0),
                    avg_monthly: Some(3_000_000.0),
                    rank: (i + 1) as i32,
                    circle_id: Some(200_000_000 + i),
                    circle_name: Some(format!("Club {i}")),
                    club_rank: Some(10),
                    club_rank_name: Some("S+".into()),
                    next_month_start: Some(510_000_000 - i * 20_000_000),
                })
                .collect(),
            total: 5,
            page: 0,
            limit: 100,
            total_pages: 1,
            year: 2026,
            month: 11,
        };
        scramble_monthly_rankings_response(&mut monthly, "user:s1", "monthly_gain", None);
        for w in monthly.rankings.windows(2) {
            assert!(w[0].monthly_gain >= w[1].monthly_gain);
        }
        for (i, r) in monthly.rankings.iter().enumerate() {
            assert_eq!(
                r.trainer_name.as_deref(),
                Some(format!("Trainer {i}").as_str())
            );
            assert_eq!(r.circle_name.as_deref(), Some(format!("Club {i}").as_str()));
            assert!((MIN_TRAINER_ID..=MAX_TRAINER_ID).contains(&r.viewer_id));
            assert_ne!(r.viewer_id, 100_000_000_000 + i as i64);
            assert!((MIN_CIRCLE_ID..=MAX_CIRCLE_ID).contains(&r.circle_id.unwrap()));
            assert!(r.total_fans >= r.monthly_gain);
        }

        let mut alltime = AlltimeRankingsResponse {
            rankings: (0..4)
                .map(|i| UserFanRankingAlltime {
                    viewer_id: 200_000_000_000 + i,
                    trainer_name: Some(format!("AT {i}")),
                    shame_score: None,
                    total_fans: 2_000_000_000 - i * 100_000_000,
                    total_gain: 1_000_000_000 - i * 50_000_000,
                    active_days: 100,
                    avg_day: Some(10_000_000.0),
                    avg_week: Some(70_000_000.0),
                    avg_month: Some(300_000_000.0),
                    rank: (i + 1) as i32,
                    rank_total_fans: (i + 1) as i32,
                    rank_total_gain: (i + 1) as i32,
                    rank_avg_day: (i + 1) as i32,
                    rank_avg_week: (i + 1) as i32,
                    rank_avg_month: (i + 1) as i32,
                    circle_id: Some(300_000_000 + i),
                    circle_name: Some("TopClub".into()),
                })
                .collect(),
            total: 4,
            page: 0,
            limit: 100,
            total_pages: 1,
        };
        scramble_alltime_rankings_response(&mut alltime, "user:s1", "total_fans", None);
        for w in alltime.rankings.windows(2) {
            assert!(w[0].total_fans >= w[1].total_fans);
        }

        let mut gains = GainsRankingsResponse {
            rankings: (0..4)
                .map(|i| UserFanRankingGains {
                    viewer_id: 300_000_000_000 + i,
                    trainer_name: Some(format!("G {i}")),
                    shame_score: None,
                    gain_3d: 10_000_000 - i * 1_000_000,
                    gain_7d: 25_000_000 - i * 2_000_000,
                    gain_30d: 90_000_000 - i * 5_000_000,
                    rank_3d: (i + 1) as i32,
                    rank_7d: (i + 1) as i32,
                    rank_30d: (i + 1) as i32,
                    circle_id: Some(400_000_000 + i),
                    circle_name: Some("GainClub".into()),
                })
                .collect(),
            total: 4,
            page: 0,
            limit: 100,
            total_pages: 1,
            sort_by: "gain_7d".into(),
        };
        scramble_gains_rankings_response(&mut gains, "user:s1", None);
        for w in gains.rankings.windows(2) {
            assert!(w[0].gain_7d >= w[1].gain_7d);
        }
        for row in &gains.rankings {
            assert!(row.gain_30d >= row.gain_7d && row.gain_7d >= row.gain_3d);
        }

        let mut umas = UmaRankingsResponse {
            rankings: (0..4)
                .map(|i| UmaRanking {
                    viewer_id: Some(500_000_000_000 + i),
                    anonymous_id: None,
                    trainer_name: Some(format!("U {i}")),
                    circle_id: None,
                    circle_name: None,
                    rank: (i + 1) as i32,
                    card_id: 100101,
                    rank_score: 21_000 - i as i32 * 50,
                    effective_sp: Some(3_000),
                    speed: Some(1_600),
                    stamina: Some(900),
                    power: Some(1_100),
                    guts: Some(500),
                    wiz: None,
                    skills: None,
                })
                .collect(),
            total: 4,
            page: 0,
            limit: 100,
            total_pages: 1,
            card_id: Some(100101),
            refreshed_at: None,
        };
        scramble_uma_rankings_response(&mut umas, "user:s1", Some(500_000_000_002));
        for w in umas.rankings.windows(2) {
            assert!(w[0].rank_score >= w[1].rank_score);
        }
        assert_ne!(umas.rankings[0].viewer_id, Some(500_000_000_000));
        assert_eq!(umas.rankings[2].viewer_id, Some(500_000_000_002));
    }

    #[test]
    fn profile_and_search_and_shame_scrambling_seal_discovered_ids() {
        let req_aid = "123456789012";
        let orig_vet_uuid = Uuid::new_v4();
        let mut profile = ProfileResponse {
            trainer: TrainerInfo {
                account_id: req_aid.into(),
                name: "ProfileTrainer".into(),
                shame_score: None,
                follower_num: Some(42),
                best_team_class: Some(6),
                team_class: Some(6),
                team_evaluation_point: Some(150_000),
                leader_chara_dress_id: Some(100101),
                rank_score: Some(25_000),
                release_num_info: None,
                trophy_num_info: None,
                team_stadium_user: None,
                own_follow_num: Some(10),
                enable_circle_scout: Some(1),
                comment: Some("hi".into()),
            },
            circle: Some(CircleInfo {
                circle_id: 555_555_555,
                name: "ProfileClub".into(),
                member_count: Some(30),
                monthly_rank: Some(50),
                monthly_point: Some(400_000_000),
                last_month_rank: Some(45),
                last_month_point: Some(410_000_000),
                live_points: Some(405_000_000),
                live_rank: Some(49),
            }),
            circle_history: vec![CircleHistoryEntry {
                year: 2026,
                month: 10,
                circle_id: 555_555_555,
                circle_name: Some("ProfileClub".into()),
                circle_rank: Some(45),
                circle_points: Some(410_000_000),
            }],
            fan_history: FanHistory {
                monthly: vec![UserFanRankingMonthly {
                    viewer_id: 123_456_789_012,
                    trainer_name: Some("ProfileTrainer".into()),
                    shame_score: None,
                    year: 2026,
                    month: 10,
                    total_fans: 300_000_000,
                    monthly_gain: 40_000_000,
                    active_days: 28,
                    avg_daily: Some(1_428_571.0),
                    avg_3d: Some(1_500_000.0),
                    avg_7d: Some(1_400_000.0),
                    avg_monthly: Some(1_333_333.0),
                    rank: 500,
                    circle_id: Some(555_555_555),
                    circle_name: Some("ProfileClub".into()),
                    club_rank: Some(9),
                    club_rank_name: Some("S".into()),
                    next_month_start: Some(301_000_000),
                }],
                rolling: None,
                alltime: None,
            },
            inheritance: Some(Inheritance {
                inheritance_id: 7777,
                account_id: req_aid.into(),
                main_parent_id: 1001,
                parent_left_id: 1002,
                parent_right_id: 1003,
                parent_rank: 10,
                parent_rarity: 3,
                blue_sparks: vec![13],
                pink_sparks: vec![23],
                green_sparks: vec![33],
                white_sparks: vec![],
                win_count: 15,
                white_count: 10,
                main_blue_factors: 13,
                main_pink_factors: 23,
                main_green_factors: 33,
                main_white_factors: vec![],
                main_white_count: 5,
                left_blue_factors: 0,
                left_pink_factors: 0,
                left_green_factors: 0,
                left_white_factors: vec![],
                left_white_count: 0,
                right_blue_factors: 0,
                right_pink_factors: 0,
                right_green_factors: 0,
                right_white_factors: vec![],
                right_white_count: 0,
                main_win_saddles: vec![],
                left_win_saddles: vec![],
                right_win_saddles: vec![],
                race_results: vec![],
                blue_stars_sum: 9,
                pink_stars_sum: 9,
                green_stars_sum: 9,
                white_stars_sum: 20,
                affinity_score: Some(100),
                extended_factors: None,
            }),
            support_card: Some(SupportCard {
                account_id: req_aid.into(),
                support_card_id: 30028,
                limit_break_count: Some(4),
                experience: 100_000,
            }),
            borrow_stats: Some(BorrowStats {
                trainer_id: req_aid.into(),
                borrow_key: "bk1:abc".into(),
                inheritance_id: 7777,
                support_card_id: 30028,
                view_count: 5,
                copy_count: 2,
                theoretical_copy_count: 2,
                last_known_follower_num: Some(42),
                last_viewed_at: None,
                last_copied_at: None,
                last_recheck_at: None,
            }),
            team_stadium: vec![TeamStadiumMember {
                id: 11,
                trainer_id: req_aid.into(),
                distance_type: Some(1),
                member_id: Some(1),
                trained_chara_id: Some(99999),
                running_style: Some(1),
                card_id: Some(100101),
                speed: Some(1200),
                power: Some(1200),
                stamina: Some(1000),
                wiz: Some(1100),
                guts: Some(900),
                fans: Some(500_000),
                rank_score: Some(25_000),
                skills: None,
                creation_time: None,
                scenario_id: Some(1),
                factors: None,
                support_cards: None,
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
                rarity: None,
                talent_level: None,
                team_rating: None,
            }],
            veterans: vec![VeteranCharacter {
                id: orig_vet_uuid,
                account_id: req_aid.into(),
                trained_chara_id: 424242,
                card_id: Some(100101),
                scenario_id: Some(1),
                route_id: None,
                rarity: Some(3),
                succession_trained_chara_id_1: Some(111111),
                succession_trained_chara_id_2: Some(222222),
                succession_num: Some(2),
                speed: Some(1200),
                stamina: Some(1000),
                power: Some(1200),
                wiz: Some(1100),
                guts: Some(900),
                fans: Some(800_000),
                rank_score: Some(25_000),
                rank: Some(20),
                chara_grade: Some(1),
                talent_level: Some(5),
                running_style: Some(1),
                race_cloth_id: None,
                nickname_id: None,
                wins: Some(20),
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
                skill_array: serde_json::json!([]),
                support_card_list: serde_json::json!([]),
                factor_info_array: serde_json::json!([]),
                win_saddle_id_array: serde_json::json!([]),
                succession_chara_array: serde_json::json!([]),
                register_time: None,
                create_time: None,
                ingested_at: Utc::now(),
                updated_at: Utc::now(),
                is_pinned: false,
            }],
            cm_results: None,
            achievements: None,
            companion_summary: None,
            loh_results: None,
        };

        scramble_profile_response(&mut profile, "user:p1", req_aid);
        assert_eq!(profile.trainer.account_id, req_aid);
        assert_eq!(profile.trainer.name, "ProfileTrainer");
        assert_ne!(profile.circle.as_ref().unwrap().circle_id, 555_555_555);
        assert_eq!(profile.circle.as_ref().unwrap().name, "ProfileClub");
        assert_ne!(profile.circle_history[0].circle_id, 555_555_555);
        assert_ne!(profile.fan_history.monthly[0].viewer_id, 123_456_789_012);
        assert_ne!(profile.fan_history.monthly[0].total_fans, 300_000_000);
        let new_inh_id = profile.inheritance.as_ref().unwrap().inheritance_id;
        assert_ne!(new_inh_id, 7777);
        assert_eq!(
            profile.borrow_stats.as_ref().unwrap().inheritance_id,
            new_inh_id as i64
        );
        assert_ne!(profile.veterans[0].id, orig_vet_uuid);
        assert_ne!(profile.veterans[0].trained_chara_id, 424242);
        assert_ne!(profile.veterans[0].fans, Some(800_000));

        // Search response scrambling
        let make_search = || SearchResponse {
            items: vec![UnifiedAccountRecord {
                account_id: "987654321098".into(),
                trainer_name: "SearchTarget".into(),
                follower_num: Some(12),
                borrow_view_count: 1,
                borrow_copy_count: 1,
                last_updated: None,
                inheritance: Some(Inheritance {
                    inheritance_id: 1234,
                    account_id: "987654321098".into(),
                    main_parent_id: 1001,
                    parent_left_id: 1002,
                    parent_right_id: 1003,
                    parent_rank: 10,
                    parent_rarity: 3,
                    blue_sparks: vec![],
                    pink_sparks: vec![],
                    green_sparks: vec![],
                    white_sparks: vec![],
                    win_count: 1,
                    white_count: 1,
                    main_blue_factors: 1,
                    main_pink_factors: 1,
                    main_green_factors: 1,
                    main_white_factors: vec![],
                    main_white_count: 1,
                    left_blue_factors: 0,
                    left_pink_factors: 0,
                    left_green_factors: 0,
                    left_white_factors: vec![],
                    left_white_count: 0,
                    right_blue_factors: 0,
                    right_pink_factors: 0,
                    right_green_factors: 0,
                    right_white_factors: vec![],
                    right_white_count: 0,
                    main_win_saddles: vec![],
                    left_win_saddles: vec![],
                    right_win_saddles: vec![],
                    race_results: vec![],
                    blue_stars_sum: 9,
                    pink_stars_sum: 9,
                    green_stars_sum: 9,
                    white_stars_sum: 10,
                    affinity_score: None,
                    extended_factors: None,
                }),
                support_card: Some(SupportCard {
                    account_id: "987654321098".into(),
                    support_card_id: 30028,
                    limit_break_count: Some(4),
                    experience: 100,
                }),
                is_stale: None,
            }],
            total: "1".into(),
            page: 0,
            limit: 20,
            total_pages: 1,
        };

        let mut sr = make_search();
        scramble_search_response(&mut sr, "user:s1", "support_card_id=30028", None);
        let item = &sr.items[0];
        assert_eq!(item.trainer_name, "SearchTarget");
        assert_ne!(item.account_id, "987654321098");
        assert_eq!(item.account_id.len(), 12);
        assert_eq!(
            item.inheritance.as_ref().unwrap().account_id,
            item.account_id
        );
        assert_ne!(item.inheritance.as_ref().unwrap().inheritance_id, 1234);
        assert_eq!(
            item.support_card.as_ref().unwrap().account_id,
            item.account_id
        );

        // Exact trainer_id filter preserves account_id
        let mut sr_exact = make_search();
        scramble_search_response(
            &mut sr_exact,
            "user:s1",
            "trainer_id=987654321098",
            Some("987654321098"),
        );
        assert_eq!(sr_exact.items[0].account_id, "987654321098");

        // Shame hall & viewer report
        let entry = HallEntry {
            viewer_id: 444_555_666_777,
            trainer_name: Some("ShameUser".into()),
            circle_id: Some(777_888_999),
            circle_name: Some("ShameClub".into()),
            circle_monthly_rank: Some(10),
            is_banned: false,
            is_abandoned: false,
            last_active_at: Some(Utc::now()),
            last_login_at: Some(Utc::now()),
            first_seen: Utc::now(),
            last_seen: Utc::now(),
            days_observed: 10,
            days_active: 10,
            total_active_seconds: 10_000,
            total_fan_gain: 50_000_000,
            total_careers: 20,
            avg_careers_per_day: 2.0,
            careers_per_active_hour: 2.0,
            career_rate_sample_count: 20,
            career_rate_sample_seconds: 10_000,
            career_rate_breakdown: CareerRateBreakdown::default(),
            avg_career_length_last20_seconds: 1800.0,
            career_length_buckets: vec![0; 12],
            short_high_fan_careers: 0,
            short_fan_gain_score: 0.0,
            short_fan_gain_score_buckets: vec![0.0; 12],
            short_career_avg_fan_gain: 0.0,
            short_career_p50_fan_gain: 0.0,
            short_career_p90_fan_gain: 0.0,
            short_career_p95_fan_gain: 0.0,
            short_career_max_fan_gain: 0.0,
            recent_fan_gain_3d: 0,
            baseline_fan_gain_14d: 0,
            recent_fans_per_day: 0.0,
            baseline_fans_per_day: 0.0,
            fan_gain_spike_ratio: 0.0,
            behavior_change_score: 0.0,
            fans_per_active_minute: 0.0,
            peak_fans_per_minute: 0.0,
            high_fan_rate_windows: 0,
            high_fan_rate_total_fan_gain: 0,
            high_fan_rate_total_seconds: 0,
            max_daily_active_seconds: 3600,
            max_daily_careers: 2,
            max_session_seconds: 3600,
            days_over_16h: 0,
            days_over_20h: 0,
            reset_recovery_windows: 0,
            reset_breaks: 0,
            max_reset_recovery_seconds: 0,
            reset_break_score: 0.0,
            probe_score: 0.0,
            probe_metrics: SuspicionProbeMetrics::default(),
            distinct_weekly_hour_buckets: 10,
            flag_no_sleep: false,
            flag_extreme_session: false,
            flag_inhuman_career_rate: false,
            flag_247: false,
            flag_marathon: false,
            suspicion_score: 80,
            is_suspicious: true,
            evidence: EvidenceSummary::default(),
        };

        let mut hall = HallResponse {
            entries: vec![entry.clone()],
            total: 1,
            page: 0,
            limit: 50,
            total_pages: 1,
            suspicion_score_threshold: 50,
            last_refreshed_at: None,
        };
        scramble_hall_response(&mut hall, "user:s1", None);
        assert_eq!(hall.entries[0].trainer_name.as_deref(), Some("ShameUser"));
        assert_eq!(hall.entries[0].circle_name.as_deref(), Some("ShameClub"));
        assert_ne!(hall.entries[0].viewer_id, 444_555_666_777);
        assert!((MIN_TRAINER_ID..=MAX_TRAINER_ID).contains(&hall.entries[0].viewer_id));
        let new_cid = hall.entries[0].circle_id.unwrap();
        assert_ne!(new_cid, 777_888_999);
        assert!((MIN_CIRCLE_ID..=MAX_CIRCLE_ID).contains(&new_cid));

        let mut report = ViewerReport {
            score: Some(entry),
            daily: vec![],
            heatmap: vec![],
            top_sessions: vec![],
            short_career_snapshots: vec![ShortCareerSnapshot {
                rank: 1,
                total_count: 1,
                snapshot_id: 500,
                circle_id: 777_888_999,
                snapshot_time: Utc::now(),
                previous_snapshot_id: 499,
                previous_snapshot_time: Utc::now(),
                previous_snapshot_fans: 100,
                current_fans: 200,
                fan_gain: 100,
                snapshot_gap_seconds: 60,
                previous_career_snapshot_time: Utc::now(),
                previous_career_gap_seconds: 60,
                career_length_seconds: 60,
                fans_per_minute: 100.0,
                short_training_score: 1.0,
                is_high_fan_short: true,
                prior_snapshots: vec![ShortCareerTimelineSnapshot {
                    snapshot_id: 498,
                    circle_id: 777_888_999,
                    snapshot_time: Utc::now(),
                    fans: 50,
                    last_login: Utc::now(),
                    fan_delta: 50,
                    gap_seconds: 60,
                    login_changed: false,
                    tight_gap: false,
                    career_count: 1,
                    active_seconds: 60,
                    observed_runtime_seconds: 60,
                }],
                next_snapshots: vec![],
            }],
            short_career_snapshots_total: 1,
            last_refreshed_at: None,
        };
        scramble_viewer_report(&mut report, "user:s1", 444_555_666_777);
        assert_eq!(report.score.as_ref().unwrap().viewer_id, 444_555_666_777);
        assert_ne!(report.score.as_ref().unwrap().circle_id, Some(777_888_999));
        assert_ne!(report.short_career_snapshots[0].circle_id, 777_888_999);
        assert_ne!(report.short_career_snapshots[0].snapshot_id, 500);
        assert_ne!(
            report.short_career_snapshots[0].prior_snapshots[0].circle_id,
            777_888_999
        );
    }
}
