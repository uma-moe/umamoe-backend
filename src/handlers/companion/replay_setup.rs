use crate::{errors::AppError, handlers::simulator::Simulator};
use axum::http::StatusCode;
use serde_json::{json, Value};
use std::time::Duration;

const SCENARIO_KEYS: &[&str] = &[
    "race_scenario",
    "raceScenario",
    "simDataBase64",
    "<SimDataBase64>k__BackingField",
];

const MAX_SIM_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone)]
pub(in crate::handlers::companion) struct ExtractedMeta {
    pub course_id: Option<i32>,
    pub race_instance_id: Option<i64>,
    pub random_seed: Option<i32>,
    pub room_id: Option<i64>,
    pub cm_id: Option<i32>,
    pub round_no: Option<i16>,
    pub race_num: Option<i16>,
    pub has_scenario: bool,
    pub is_team_trial: bool,
}

#[derive(Debug, Clone)]
pub(in crate::handlers::companion) struct ExtractedRaceSetup {
    pub setup_json: Value,
    pub meta: ExtractedMeta,
}

#[derive(Debug)]
pub(in crate::handlers::companion) enum VerifyOutcome {
    Verified {
        engine_build: Option<String>,
    },
    Mismatch {
        engine_build: Option<String>,
        validation: Value,
    },
    Unverifiable {
        reason: String,
        sim_archived: bool,
    },
    RetryLater,
}

fn first<'a>(value: &'a Value, keys: &[&str]) -> Option<&'a Value> {
    keys.iter()
        .find_map(|key| value.get(*key).filter(|v| !v.is_null()))
}

fn number(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .or_else(|| value.as_str()?.trim().parse().ok())
}

fn signed_seed(value: &Value) -> Option<i32> {
    let raw = value
        .as_i64()
        .or_else(|| value.as_str()?.trim().parse::<i64>().ok())?;
    i32::try_from(raw)
        .ok()
        .or_else(|| u32::try_from(raw).ok().map(|v| v as i32))
}

fn positive_i32(value: &Value) -> Option<i32> {
    number(value)
        .and_then(|v| i32::try_from(v).ok())
        .filter(|&v| v > 0)
}

fn positive_i64(value: &Value) -> Option<i64> {
    number(value)
        .and_then(|v| i64::try_from(v).ok())
        .filter(|&v| v > 0)
}

fn positive_u32(value: &Value) -> Option<u32> {
    number(value)
        .and_then(|v| u32::try_from(v).ok())
        .filter(|&v| v > 0)
}

fn non_empty_str<'a>(value: &'a Value) -> Option<&'a str> {
    value.as_str().map(str::trim).filter(|s| !s.is_empty())
}

pub(in crate::handlers::companion) fn strip_scenarios(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for key in SCENARIO_KEYS {
                map.remove(*key);
            }
            for child in map.values_mut() {
                strip_scenarios(child);
            }
        }
        Value::Array(items) => {
            for item in items {
                strip_scenarios(item);
            }
        }
        _ => {}
    }
}

fn has_any_scenario(value: &Value) -> bool {
    match value {
        Value::Object(map) => {
            if SCENARIO_KEYS
                .iter()
                .any(|key| map.get(*key).and_then(non_empty_str).is_some())
            {
                return true;
            }
            map.values().any(has_any_scenario)
        }
        Value::Array(items) => items.iter().any(has_any_scenario),
        _ => false,
    }
}

fn is_team_trial_object(value: &Value) -> bool {
    let source = value
        .get("capture")
        .filter(|v| v.is_object())
        .unwrap_or(value);
    let data = first(source, &["data", "race"]).unwrap_or(source);
    data.get("race_start_params_array")
        .and_then(Value::as_array)
        .is_some_and(|a| !a.is_empty())
        && data
            .get("race_result_array")
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty())
}

fn single_sources<'a>(payload: &'a Value, summary: &'a Value) -> [&'a Value; 7] {
    let capture = payload
        .get("capture")
        .filter(|v| v.is_object())
        .unwrap_or(payload);
    let race = first(capture, &["data", "race"]).unwrap_or(capture);
    let start_info = first(race, &["race_start_info", "raceStartInfo"]).unwrap_or(&Value::Null);
    let room = first(race, &["room_info", "roomInfo"]).unwrap_or(&Value::Null);
    let replay = capture
        .get("replay")
        .filter(|v| v.is_object())
        .unwrap_or(&Value::Null);
    [race, start_info, replay, room, capture, payload, summary]
}

fn find_in<'a>(sources: &[&'a Value], keys: &[&str]) -> Option<&'a Value> {
    sources.iter().find_map(|obj| first(obj, keys))
}

fn extract_course_id(sources: &[&Value]) -> Option<u32> {
    if let Some(course_set) = find_in(
        sources,
        &[
            "race_course_set",
            "raceCourseSet",
            "RaceCourseSet",
            "<RaceCourseSet>k__BackingField",
        ],
    ) {
        if let Some(id) =
            first(course_set, &["id", "Id", "<Id>k__BackingField"]).and_then(positive_u32)
        {
            return Some(id);
        }
    }
    find_in(
        sources,
        &[
            "course_id",
            "courseId",
            "CourseId",
            "<CourseId>k__BackingField",
        ],
    )
    .and_then(positive_u32)
}

fn extract_race_instance_id(sources: &[&Value]) -> Option<u32> {
    find_in(
        sources,
        &[
            "race_instance_id",
            "raceInstanceId",
            "RaceInstanceId",
            "<RaceInstanceId>k__BackingField",
        ],
    )
    .and_then(positive_u32)
}

pub(in crate::handlers::companion) fn extract_setup_and_meta(
    payload: &Value,
    summary: &Value,
    resolved_course_id: Option<u32>,
    extra_own_gates: Option<&[u8]>,
) -> ExtractedRaceSetup {
    let is_team_trial = is_team_trial_object(payload);
    let has_scenario = has_any_scenario(payload);

    let sources = single_sources(payload, summary);
    let course_id = extract_course_id(&sources)
        .or(resolved_course_id.filter(|&id| id > 0))
        .and_then(|v| i32::try_from(v).ok());
    let race_instance_id = extract_race_instance_id(&sources).map(i64::from);
    let random_seed = find_in(
        &sources,
        &["random_seed", "randomSeed", "<RandomSeed>k__BackingField"],
    )
    .and_then(signed_seed);
    let room_id = find_in(&sources, &["room_id", "roomId"]).and_then(positive_i64);
    let cm_id =
        find_in(&sources, &["cm_id", "cmId", "champions_id", "championsId"]).and_then(positive_i32);
    let round_no = find_in(&sources, &["round_no", "roundNo"])
        .and_then(positive_i32)
        .filter(|&r| (1..=3).contains(&r))
        .and_then(|r| i16::try_from(r).ok());
    let race_num = find_in(&sources, &["race_num", "raceNum"])
        .and_then(positive_i32)
        .filter(|&n| (1..=40).contains(&n))
        .and_then(|n| i16::try_from(n).ok());
    let race_type = find_in(&sources, &["race_type", "raceType"]).and_then(positive_i32);

    let decoded_ranks = if !is_team_trial {
        let runner_count = find_in(
            &sources,
            &[
                "race_horse_data_array",
                "raceHorseDataArray",
                "raceHorse",
                "<RaceHorse>k__BackingField",
                "runners",
            ],
        )
        .and_then(Value::as_array)
        .map(Vec::len)
        .filter(|&n| (1..=18).contains(&n));
        let scenario = find_in(&sources, SCENARIO_KEYS).and_then(non_empty_str);
        match (scenario, runner_count) {
            (Some(s), Some(count)) => {
                super::cm_win_rates::scenario::finish(s, count).map(|f| f.ranks)
            }
            _ => None,
        }
    } else {
        None
    };

    let mut setup_json = if let Some(inner) = payload.get("capture").filter(|v| v.is_object()) {
        inner.clone()
    } else {
        payload.clone()
    };
    strip_scenarios(&mut setup_json);

    if !is_team_trial {
        if let Some(root) = setup_json.as_object_mut() {
            let has_data_obj = root.get("data").is_some_and(Value::is_object);
            let target = if has_data_obj {
                root.get_mut("data").and_then(Value::as_object_mut).unwrap()
            } else {
                root
            };
            if let Some(cid) = course_id {
                if !target.contains_key("course_id") && !target.contains_key("courseId") {
                    target.insert("course_id".into(), json!(cid));
                }
            }
            if let Some(rid) = race_instance_id {
                if !target.contains_key("race_instance_id")
                    && !target.contains_key("raceInstanceId")
                {
                    target.insert("race_instance_id".into(), json!(rid));
                }
            }
            if let Some(seed) = random_seed {
                if !target.contains_key("random_seed") && !target.contains_key("randomSeed") {
                    target.insert("random_seed".into(), json!(seed));
                }
            }
            if let Some(rt) = race_type {
                if !target.contains_key("race_type") && !target.contains_key("raceType") {
                    target.insert("race_type".into(), json!(rt));
                }
            }
            if let Some(gates) = extra_own_gates.filter(|g| !g.is_empty()) {
                if !target.contains_key("own_gates") {
                    target.insert("own_gates".into(), json!(gates));
                }
            }
            if let Some(ranks) = decoded_ranks.as_ref() {
                if !target.contains_key("ranks") {
                    target.insert("ranks".into(), json!(ranks));
                }
                if !target.contains_key("winner_gate") && !target.contains_key("winnerGate") {
                    if let Some(idx) = ranks.iter().position(|&r| r == 1) {
                        target.insert("winner_gate".into(), json!(idx + 1));
                    }
                }
            }
        }
    }

    ExtractedRaceSetup {
        setup_json,
        meta: ExtractedMeta {
            course_id,
            race_instance_id,
            random_seed,
            room_id,
            cm_id,
            round_no,
            race_num,
            has_scenario,
            is_team_trial,
        },
    }
}

/// Uploads carry no viewer IDs, and the simulator takes a nonzero one as a player: the game records extra frames
/// while a player is near the goal. NPCs must therefore get 0, including the named rivals of a career race, who
/// have no `mob_id` but an `npc_type` of 0 or 3.
fn ensure_sentinel_viewer_ids(capture: &mut Value) {
    let Some(obj) = capture.as_object_mut() else {
        return;
    };
    for key in ["race_horse_data_array", "raceHorseDataArray"] {
        if let Some(horses) = obj.get_mut(key).and_then(Value::as_array_mut) {
            for horse in horses {
                let Some(h) = horse.as_object_mut() else {
                    continue;
                };
                if h.get("viewer_id").is_none_or(Value::is_null)
                    && h.get("viewerId").is_none_or(Value::is_null)
                {
                    let field = |keys: [&str; 2]| {
                        keys.iter()
                            .find_map(|key| h.get(*key).filter(|v| !v.is_null()))
                            .and_then(number)
                    };
                    let is_npc = field(["mob_id", "mobId"]).is_some_and(|id| id > 0)
                        || matches!(field(["npc_type", "npcType"]), Some(0 | 3));
                    h.insert("viewer_id".into(), json!(if is_npc { 0 } else { 1 }));
                }
            }
        }
    }
    if let Some(data) = obj.get_mut("data") {
        ensure_sentinel_viewer_ids(data);
    }
    if let Some(replay) = obj.get_mut("replay") {
        ensure_sentinel_viewer_ids(replay);
    }
}

pub(in crate::handlers::companion) fn prepare_single_sim_request(
    payload: &Value,
    course_id_hint: Option<u32>,
    race_instance_id_hint: Option<u32>,
    keep_scenario: bool,
    is_career: bool,
    source_tag: &str,
) -> Option<Value> {
    let empty = Value::Null;
    let sources = single_sources(payload, &empty);
    let course_id = extract_course_id(&sources).or(course_id_hint.filter(|&id| id > 0))?;
    let race_instance_id =
        extract_race_instance_id(&sources).or(race_instance_id_hint.filter(|&id| id > 0));
    let seed = find_in(
        &sources,
        &["random_seed", "randomSeed", "<RandomSeed>k__BackingField"],
    )
    .and_then(signed_seed)?;

    let mut inner = if let Some(wrapped) = payload.get("capture").filter(|v| v.is_object()) {
        wrapped.clone()
    } else {
        payload.clone()
    };
    if !keep_scenario {
        strip_scenarios(&mut inner);
    }
    ensure_sentinel_viewer_ids(&mut inner);

    let mut req = json!({
        "capture": inner,
        "courseId": course_id,
        "seed": seed,
        "isCareer": is_career,
        "source": source_tag,
    });
    if let Some(instance_id) = race_instance_id {
        req["raceInstanceId"] = json!(instance_id);
    }
    Some(json!({ "capture": req }))
}

fn has_runners_array(obj: &Value) -> bool {
    for key in [
        "race_horse_data_array",
        "raceHorseDataArray",
        "raceHorse",
        "<RaceHorse>k__BackingField",
    ] {
        if obj
            .get(key)
            .and_then(Value::as_array)
            .is_some_and(|arr| !arr.is_empty())
        {
            return true;
        }
    }
    false
}

pub(in crate::handlers::companion) fn has_playable_setup(setup: &Value) -> bool {
    let source = setup
        .get("capture")
        .filter(|v| v.is_object())
        .unwrap_or(setup);
    let data = first(source, &["data", "race"]).unwrap_or(source);
    if let (Some(starts), Some(results)) = (
        data.get("race_start_params_array")
            .and_then(Value::as_array),
        data.get("race_result_array").and_then(Value::as_array),
    ) {
        let count = starts.len().min(results.len());
        return count > 0
            && starts[..count].iter().all(|start| {
                has_runners_array(start)
                    && first(start, &["random_seed", "randomSeed"])
                        .and_then(signed_seed)
                        .is_some()
            });
    }

    let race = source
        .get("replay")
        .filter(|v| v.is_object())
        .unwrap_or(data);
    let empty = Value::Null;
    let sources = single_sources(setup, &empty);
    has_runners_array(race)
        && find_in(
            &sources,
            &["random_seed", "randomSeed", "<RandomSeed>k__BackingField"],
        )
        .and_then(signed_seed)
        .is_some()
        && (extract_course_id(&sources).is_some() || extract_race_instance_id(&sources).is_some())
}

enum SimCallResult {
    Ok(Value),
    Rejected(u16),
    Transient,
}

async fn call_sim_race(simulator: &Simulator, request: &Value) -> SimCallResult {
    let mut url = simulator.baseUrl.clone();
    url.set_path("/sim/race");
    let mut response = match simulator
        .client
        .post(url)
        .timeout(Duration::from_secs(60))
        .json(request)
        .send()
        .await
    {
        Ok(resp) => resp,
        Err(_) => return SimCallResult::Transient,
    };
    let status = response.status();
    if matches!(
        status,
        StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY
    ) {
        return SimCallResult::Rejected(status.as_u16());
    }
    if !status.is_success() {
        return SimCallResult::Transient;
    }
    let mut bytes = Vec::new();
    while let Ok(Some(chunk)) = response.chunk().await {
        if bytes.len() + chunk.len() > MAX_SIM_RESPONSE_BYTES {
            return SimCallResult::Transient;
        }
        bytes.extend_from_slice(&chunk);
    }
    match serde_json::from_slice::<Value>(&bytes) {
        Ok(val) => SimCallResult::Ok(val),
        Err(_) => SimCallResult::Transient,
    }
}

pub(in crate::handlers::companion) fn check_validation_response(response: &Value) -> VerifyOutcome {
    let engine_build = response
        .get("engineBuild")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let Some(validation) = response.get("validation").filter(|v| v.is_object()) else {
        return VerifyOutcome::Unverifiable {
            reason: "missing_validation".into(),
            sim_archived: false,
        };
    };
    match validation.get("status").and_then(Value::as_str) {
        Some("matched") => {
            let has_data = response
                .pointer("/replay/data")
                .and_then(non_empty_str)
                .is_some();
            if has_data {
                VerifyOutcome::Verified { engine_build }
            } else {
                VerifyOutcome::Unverifiable {
                    reason: "empty_sim_replay".into(),
                    sim_archived: false,
                }
            }
        }
        Some("mismatch") => VerifyOutcome::Mismatch {
            engine_build,
            validation: validation.clone(),
        },
        Some(status @ ("unsupported" | "input_conflict")) => VerifyOutcome::Unverifiable {
            reason: format!("validation_status:{status}"),
            sim_archived: true,
        },
        Some(other) => VerifyOutcome::Unverifiable {
            reason: format!("validation_status:{other}"),
            sim_archived: false,
        },
        None => VerifyOutcome::Unverifiable {
            reason: "missing_validation_status".into(),
            sim_archived: false,
        },
    }
}

async fn resolve_round_course_id(round_obj: &Value) -> Option<u32> {
    let empty = Value::Null;
    let sources = single_sources(round_obj, &empty);
    if let Some(cid) = extract_course_id(&sources) {
        return Some(cid);
    }
    let instance_id = extract_race_instance_id(&sources)?;
    super::cm_win_rates::resolve_course_id(instance_id).await
}

pub(in crate::handlers::companion) async fn verify_recording(
    simulator: &Simulator,
    payload: &Value,
    resolved_course_id: Option<u32>,
) -> VerifyOutcome {
    verify_recording_with_career(simulator, payload, resolved_course_id, false).await
}

pub(in crate::handlers::companion) async fn verify_career_recording(
    simulator: &Simulator,
    payload: &Value,
    resolved_course_id: Option<u32>,
) -> VerifyOutcome {
    verify_recording_with_career(simulator, payload, resolved_course_id, true).await
}

async fn verify_recording_with_career(
    simulator: &Simulator,
    payload: &Value,
    resolved_course_id: Option<u32>,
    is_career: bool,
) -> VerifyOutcome {
    if !has_any_scenario(payload) {
        return VerifyOutcome::Unverifiable {
            reason: "no_scenario".into(),
            sim_archived: false,
        };
    }

    let source = payload
        .get("capture")
        .filter(|v| v.is_object())
        .unwrap_or(payload);
    let data = first(source, &["data", "race"]).unwrap_or(source);

    if let (Some(starts), Some(results)) = (
        data.get("race_start_params_array")
            .and_then(Value::as_array),
        data.get("race_result_array").and_then(Value::as_array),
    ) {
        let count = starts.len().min(results.len());
        if count == 0 {
            return VerifyOutcome::Unverifiable {
                reason: "empty_trial_rounds".into(),
                sim_archived: false,
            };
        }
        let mut last_engine_build = None;
        let mut verified_rounds = 0usize;
        for i in 0..count {
            let Some(scenario) = first(&results[i], SCENARIO_KEYS)
                .or_else(|| first(&starts[i], SCENARIO_KEYS))
                .and_then(non_empty_str)
            else {
                return VerifyOutcome::Unverifiable {
                    reason: format!("trial_round_{}_missing_scenario", i + 1),
                    sim_archived: false,
                };
            };
            let mut round_payload = starts[i].clone();
            if let Some(obj) = round_payload.as_object_mut() {
                obj.insert("race_scenario".into(), json!(scenario));
            }
            let round_course = resolve_round_course_id(&round_payload).await;
            let Some(req) = prepare_single_sim_request(
                &round_payload,
                round_course,
                None,
                true,
                is_career,
                "uma.moe/replay-verify",
            ) else {
                return VerifyOutcome::Unverifiable {
                    reason: format!("trial_round_{}_missing_course_or_seed", i + 1),
                    sim_archived: false,
                };
            };
            match call_sim_race(simulator, &req).await {
                SimCallResult::Ok(resp) => match check_validation_response(&resp) {
                    VerifyOutcome::Verified { engine_build } => {
                        verified_rounds += 1;
                        if engine_build.is_some() {
                            last_engine_build = engine_build;
                        }
                    }
                    VerifyOutcome::Mismatch {
                        engine_build,
                        validation,
                    } => {
                        return VerifyOutcome::Mismatch {
                            engine_build,
                            validation: json!({
                                "round": i + 1,
                                "validation": validation,
                            }),
                        };
                    }
                    other => return other,
                },
                SimCallResult::Rejected(code) => {
                    return VerifyOutcome::Unverifiable {
                        reason: format!("trial_round_{}_sim_rejected_{code}", i + 1),
                        sim_archived: false,
                    };
                }
                SimCallResult::Transient => return VerifyOutcome::RetryLater,
            }
        }
        if verified_rounds == count {
            return VerifyOutcome::Verified {
                engine_build: last_engine_build,
            };
        }
        return VerifyOutcome::Unverifiable {
            reason: "incomplete_trial_verification".into(),
            sim_archived: false,
        };
    }

    let course_hint = if resolved_course_id.is_some() {
        resolved_course_id
    } else {
        resolve_round_course_id(payload).await
    };
    let Some(req) = prepare_single_sim_request(
        payload,
        course_hint,
        None,
        true,
        is_career,
        "uma.moe/replay-verify",
    ) else {
        return VerifyOutcome::Unverifiable {
            reason: "missing_course_or_seed".into(),
            sim_archived: false,
        };
    };

    match call_sim_race(simulator, &req).await {
        SimCallResult::Ok(resp) => check_validation_response(&resp),
        SimCallResult::Rejected(code) => VerifyOutcome::Unverifiable {
            reason: format!("sim_rejected_{code}"),
            sim_archived: false,
        },
        SimCallResult::Transient => VerifyOutcome::RetryLater,
    }
}

fn inject_single_scenario(payload: &mut Value, scenario_b64: &str, course_id: Option<u32>) {
    if let Some(obj) = payload.as_object_mut() {
        if let Some(data) = obj.get_mut("data").and_then(Value::as_object_mut) {
            data.insert("race_scenario".into(), json!(scenario_b64));
            if let Some(cid) = course_id {
                if !data.contains_key("course_id") && !data.contains_key("courseId") {
                    data.insert("course_id".into(), json!(cid));
                }
            }
            return;
        }
        if let Some(replay) = obj.get_mut("replay").and_then(Value::as_object_mut) {
            if replay.contains_key("raceHorseDataArray") {
                replay.insert("raceScenario".into(), json!(scenario_b64));
                return;
            }
        }
        obj.insert("race_scenario".into(), json!(scenario_b64));
        if let Some(cid) = course_id {
            if !obj.contains_key("course_id") && !obj.contains_key("courseId") {
                obj.insert("course_id".into(), json!(cid));
            }
        }
    }
}

pub(in crate::handlers::companion) async fn reconstruct_payload(
    simulator: &Simulator,
    setup_json: &Value,
    course_id_hint: Option<u32>,
    race_instance_id_hint: Option<u32>,
) -> Result<Value, AppError> {
    reconstruct_payload_with_career(
        simulator,
        setup_json,
        course_id_hint,
        race_instance_id_hint,
        false,
    )
    .await
}

pub(in crate::handlers::companion) async fn reconstruct_career_payload(
    simulator: &Simulator,
    setup_json: &Value,
    course_id_hint: Option<u32>,
    race_instance_id_hint: Option<u32>,
) -> Result<Value, AppError> {
    reconstruct_payload_with_career(
        simulator,
        setup_json,
        course_id_hint,
        race_instance_id_hint,
        true,
    )
    .await
}

async fn reconstruct_payload_with_career(
    simulator: &Simulator,
    setup_json: &Value,
    course_id_hint: Option<u32>,
    race_instance_id_hint: Option<u32>,
    is_career: bool,
) -> Result<Value, AppError> {
    let mut reconstructed = setup_json.clone();

    let is_tt = is_team_trial_object(&reconstructed);
    if is_tt {
        let has_data_obj = reconstructed.get("data").is_some_and(Value::is_object);
        let target = if has_data_obj {
            reconstructed.get_mut("data").unwrap()
        } else {
            &mut reconstructed
        };
        let starts = target
            .get("race_start_params_array")
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| AppError::BadRequest("Incomplete Team Trials setup".into()))?;
        let results_len = target
            .get("race_result_array")
            .and_then(Value::as_array)
            .map_or(0, Vec::len);
        let count = starts.len().min(results_len);
        if count == 0 {
            return Err(AppError::BadRequest("Incomplete Team Trials setup".into()));
        }

        let mut scenarios = Vec::with_capacity(count);
        for start in &starts[..count] {
            let round_course = resolve_round_course_id(start).await;
            let req = prepare_single_sim_request(
                start,
                round_course,
                None,
                false,
                false,
                "uma.moe/replay-playback",
            )
            .ok_or_else(|| AppError::BadRequest("Incomplete Team Trials round setup".into()))?;
            let resp = match call_sim_race(simulator, &req).await {
                SimCallResult::Ok(val) => val,
                SimCallResult::Rejected(_) => {
                    return Err(AppError::BadRequest(
                        "Simulator could not reconstruct this Team Trials race".into(),
                    ))
                }
                SimCallResult::Transient => {
                    return Err(AppError::ServiceUnavailable(
                        "Simulator unavailable for replay reconstruction".into(),
                    ))
                }
            };
            let b64 = resp
                .pointer("/replay/data")
                .and_then(non_empty_str)
                .ok_or_else(|| {
                    AppError::ServiceUnavailable("Simulator returned an empty replay".into())
                })?;
            scenarios.push(b64.to_owned());
        }

        if let Some(results) = target
            .get_mut("race_result_array")
            .and_then(Value::as_array_mut)
        {
            for (result, b64) in results.iter_mut().zip(scenarios) {
                if let Some(obj) = result.as_object_mut() {
                    obj.insert("race_scenario".into(), json!(b64));
                }
            }
        }
        return Ok(reconstructed);
    }

    let course_hint = if course_id_hint.is_some_and(|id| id > 0) {
        course_id_hint
    } else {
        resolve_round_course_id(&reconstructed).await
    };
    let req = prepare_single_sim_request(
        &reconstructed,
        course_hint,
        race_instance_id_hint,
        false,
        is_career,
        "uma.moe/replay-playback",
    )
    .ok_or_else(|| AppError::BadRequest("Incomplete race setup".into()))?;

    let resp = match call_sim_race(simulator, &req).await {
        SimCallResult::Ok(val) => val,
        SimCallResult::Rejected(_) => {
            return Err(AppError::BadRequest(
                "Simulator could not reconstruct this race".into(),
            ))
        }
        SimCallResult::Transient => {
            return Err(AppError::ServiceUnavailable(
                "Simulator unavailable for replay reconstruction".into(),
            ))
        }
    };
    let b64 = resp
        .pointer("/replay/data")
        .and_then(non_empty_str)
        .ok_or_else(|| AppError::ServiceUnavailable("Simulator returned an empty replay".into()))?;
    let resolved_course = req["capture"]["courseId"]
        .as_u64()
        .and_then(|v| u32::try_from(v).ok());
    inject_single_scenario(&mut reconstructed, b64, resolved_course);
    Ok(reconstructed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_setup_strips_scenario_and_preserves_metadata() {
        let payload = json!({
            "room_info": {
                "room_id": 777123,
                "race_instance_id": 600027,
                "random_seed": -42,
                "race_scenario": "H4sIAAAAAAAA/fake"
            },
            "race_horse_data_array": [
                {"frame_order": 1, "card_id": 100101, "team_id": 0},
                {"frame_order": 2, "card_id": 100201, "team_id": 1}
            ]
        });
        let summary = json!({"cm_id": 23, "round_no": 2, "race_num": 5});
        let extracted = extract_setup_and_meta(&payload, &summary, Some(10504), Some(&[1, 2, 3]));
        assert!(extracted.meta.has_scenario);
        assert!(!extracted.meta.is_team_trial);
        assert_eq!(extracted.meta.course_id, Some(10504));
        assert_eq!(extracted.meta.race_instance_id, Some(600027));
        assert_eq!(extracted.meta.random_seed, Some(-42));
        assert_eq!(extracted.meta.room_id, Some(777123));
        assert_eq!(extracted.meta.cm_id, Some(23));
        assert_eq!(extracted.meta.round_no, Some(2));
        assert_eq!(extracted.meta.race_num, Some(5));
        assert!(!has_any_scenario(&extracted.setup_json));
        assert_eq!(extracted.setup_json["course_id"], 10504);
        assert_eq!(extracted.setup_json["own_gates"], json!([1, 2, 3]));
        assert!(has_playable_setup(&extracted.setup_json));
    }

    #[test]
    fn sentinel_viewer_ids_distinguish_players_from_npcs() {
        let payload = json!({
            "course_id": 10504,
            "random_seed": 99,
            "race_horse_data_array": [
                {"frame_order": 1, "card_id": 100101},
                {"frame_order": 2, "card_id": 100201, "mob_id": 8001},
                {"frame_order": 3, "card_id": 100301, "mob_id": 0, "npc_type": 11},
                {"frame_order": 4, "card_id": 100401, "mob_id": 0, "npc_type": 0},
                {"frame_order": 5, "card_id": 100501, "mob_id": 0, "npc_type": 3}
            ]
        });
        let req = prepare_single_sim_request(&payload, None, None, false, false, "test").unwrap();
        assert_eq!(req["capture"]["isCareer"], false);
        let horses = req["capture"]["capture"]["race_horse_data_array"]
            .as_array()
            .unwrap();
        let viewer_ids: Vec<_> = horses.iter().map(|h| h["viewer_id"].as_u64()).collect();
        assert_eq!(viewer_ids, [Some(1), Some(0), Some(1), Some(0), Some(0)]);
    }

    #[test]
    fn strips_team_trial_scenarios_but_keeps_scores() {
        let payload = json!({
            "race_start_params_array": [
                {
                    "course_id": 10101,
                    "random_seed": 123,
                    "race_horse_data_array": [{"frame_order": 1, "team_id": 1, "card_id": 100101}]
                }
            ],
            "race_result_array": [
                {"team_total_score": 98765, "race_scenario": "H4sIAAAAAAAA/tt"}
            ]
        });
        let extracted = extract_setup_and_meta(&payload, &Value::Null, None, None);
        assert!(extracted.meta.is_team_trial);
        assert!(extracted.meta.has_scenario);
        assert!(!has_any_scenario(&extracted.setup_json));
        assert_eq!(
            extracted.setup_json["race_result_array"][0]["team_total_score"],
            98765
        );
        assert!(has_playable_setup(&extracted.setup_json));
    }

    #[tokio::test]
    async fn verify_and_reconstruct_round_trip_with_mock_simulator() {
        use axum::{routing::post, Json, Router};
        let app = Router::new().route(
            "/sim/race",
            post(|Json(body): Json<Value>| async move {
                let seed = body["capture"]["seed"].as_i64().unwrap_or(0);
                let has_scenario = body
                    .pointer("/capture/capture/race_scenario")
                    .and_then(Value::as_str)
                    .is_some();
                if seed == -1 {
                    Json(json!({
                        "engineBuild": "test-build",
                        "seed": seed,
                        "replay": { "data": "SIMULATED_MISMATCH" },
                        "validation": {
                            "status": "mismatch",
                            "framesMatch": false,
                            "resultsMatch": true,
                            "firstMismatch": { "section": "frames", "field": "distance" }
                        }
                    }))
                } else if has_scenario {
                    Json(json!({
                        "engineBuild": "test-build",
                        "seed": seed,
                        "replay": { "data": "SIMULATED_EXACT_MATCH" },
                        "validation": {
                            "status": "matched",
                            "framesMatch": true,
                            "resultsMatch": true
                        }
                    }))
                } else {
                    Json(json!({
                        "engineBuild": "test-build",
                        "seed": seed,
                        "replay": { "data": "RECONSTRUCTED_1_TO_1" }
                    }))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let sim = Simulator::new(&format!("http://{addr}"), "unused").unwrap();

        let matched_payload = json!({
            "course_id": 10504,
            "random_seed": 42,
            "race_scenario": "ORIGINAL_B64",
            "race_horse_data_array": [{"frame_order": 1, "card_id": 100101}]
        });
        match verify_recording(&sim, &matched_payload, None).await {
            VerifyOutcome::Verified { engine_build } => {
                assert_eq!(engine_build.as_deref(), Some("test-build"));
            }
            other => panic!("expected Verified, got {other:?}"),
        }

        let extracted = extract_setup_and_meta(&matched_payload, &Value::Null, None, None);
        assert!(!has_any_scenario(&extracted.setup_json));
        let rebuilt = reconstruct_payload(&sim, &extracted.setup_json, None, None)
            .await
            .unwrap();
        assert_eq!(rebuilt["race_scenario"], "RECONSTRUCTED_1_TO_1");

        let mismatch_payload = json!({
            "course_id": 10504,
            "random_seed": -1,
            "race_scenario": "ORIGINAL_B64",
            "race_horse_data_array": [{"frame_order": 1, "card_id": 100101}]
        });
        match verify_recording(&sim, &mismatch_payload, None).await {
            VerifyOutcome::Mismatch {
                engine_build,
                validation,
            } => {
                assert_eq!(engine_build.as_deref(), Some("test-build"));
                assert_eq!(validation["status"], "mismatch");
            }
            other => panic!("expected Mismatch, got {other:?}"),
        }

        server.abort();
    }

    #[test]
    fn check_validation_response_matches_matched_and_archives_unsupported_and_input_conflict() {
        let matched = json!({
            "engineBuild": "b1",
            "replay": { "data": "ok" },
            "validation": { "status": "matched" }
        });
        assert!(matches!(
            check_validation_response(&matched),
            VerifyOutcome::Verified { engine_build: Some(ref b) } if b == "b1"
        ));

        let legacy_match = json!({
            "engineBuild": "b1",
            "replay": { "data": "ok" },
            "validation": { "status": "match" }
        });
        assert!(matches!(
            check_validation_response(&legacy_match),
            VerifyOutcome::Unverifiable { ref reason, sim_archived: false } if reason == "validation_status:match"
        ));

        let unsupported = json!({
            "validation": { "status": "unsupported" }
        });
        assert!(matches!(
            check_validation_response(&unsupported),
            VerifyOutcome::Unverifiable { ref reason, sim_archived: true } if reason == "validation_status:unsupported"
        ));

        let input_conflict = json!({
            "validation": { "status": "input_conflict" }
        });
        assert!(matches!(
            check_validation_response(&input_conflict),
            VerifyOutcome::Unverifiable { ref reason, sim_archived: true } if reason == "validation_status:input_conflict"
        ));

        let empty_replay = json!({
            "validation": { "status": "matched" }
        });
        assert!(matches!(
            check_validation_response(&empty_replay),
            VerifyOutcome::Unverifiable { ref reason, sim_archived: false } if reason == "empty_sim_replay"
        ));
    }

    #[test]
    fn prepare_single_sim_request_sets_is_career_and_extract_preserves_race_type() {
        let career_payload = json!({
            "course_id": 10809,
            "random_seed": 77,
            "race_type": 6,
            "race_scenario": "H4sIAAAAAAAA/career",
            "race_horse_data_array": [{"frame_order": 1, "card_id": 100101}]
        });
        let extracted = extract_setup_and_meta(&career_payload, &Value::Null, None, None);
        assert_eq!(extracted.setup_json["race_type"], 6);
        assert!(!has_any_scenario(&extracted.setup_json));

        let summary_only_type = extract_setup_and_meta(
            &json!({
                "course_id": 10809,
                "random_seed": 77,
                "race_horse_data_array": [{"frame_order": 1, "card_id": 100101}]
            }),
            &json!({"race_type": 7}),
            None,
            None,
        );
        assert_eq!(summary_only_type.setup_json["race_type"], 7);

        let career_req =
            prepare_single_sim_request(&extracted.setup_json, None, None, false, true, "career")
                .unwrap();
        assert_eq!(career_req["capture"]["isCareer"], true);
        assert_eq!(career_req["capture"]["capture"]["race_type"], 6);

        let stripped_without_type = json!({
            "course_id": 10809,
            "random_seed": 77,
            "race_horse_data_array": [{"frame_order": 1, "card_id": 100101}]
        });
        let stripped_career_req =
            prepare_single_sim_request(&stripped_without_type, None, None, false, true, "career")
                .unwrap();
        assert_eq!(stripped_career_req["capture"]["isCareer"], true);

        let non_career_req =
            prepare_single_sim_request(&stripped_without_type, None, None, false, false, "cm")
                .unwrap();
        assert_eq!(non_career_req["capture"]["isCareer"], false);
    }
}
