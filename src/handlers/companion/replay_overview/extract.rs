use super::super::cm_win_rates::scenario;
use serde_json::{json, Value};

const MAX_RUNNERS: usize = 18;
const PREVIEW_SIZE: usize = 5;

fn first<'a>(value: &'a Value, keys: &[&str]) -> Option<&'a Value> {
    keys.iter()
        .find_map(|key| value.get(key).filter(|v| !v.is_null()))
}

fn number(value: &Value) -> Option<u64> {
    value.as_u64().or_else(|| value.as_str()?.parse().ok())
}

fn positive(value: &Value) -> Option<u32> {
    u32::try_from(number(value)?).ok().filter(|n| *n > 0)
}

fn add_lineup(out: &mut Value, entries: impl Iterator<Item = (u32, Option<u32>)>) {
    let (cards, ranks): (Vec<_>, Vec<_>) = entries.take(PREVIEW_SIZE).unzip();
    if cards.is_empty() {
        return;
    }

    out["lineup_card_ids"] = json!(cards);
    if ranks.iter().any(Option::is_some) {
        out["lineup_ranks"] = json!(ranks);
    }
}

fn trial_runner(start: &Value) -> Option<u32> {
    let field = start["race_horse_data_array"].as_array()?;
    if field.len() > MAX_RUNNERS {
        return None;
    }

    field
        .iter()
        .filter(|horse| number(&horse["team_id"]) == Some(1))
        .find_map(|horse| positive(&horse["card_id"]))
}

fn trials(starts: &[Value], results: &[Value], account_id: &str) -> Value {
    let count = starts.len().min(results.len());
    if !(1..=5).contains(&count) {
        return json!({});
    }

    let mut out = if let ([start], [result]) = (starts, results) {
        let race = Race {
            sources: &[start, result],
            team_trial: true,
        };
        let mut out = race.course();
        race.standings(&mut out, account_id, None);
        out
    } else {
        // Each round has its own course and clock. Preview one home runner per round.
        let mut out = json!({});
        let home_runners = starts[..count].iter().filter_map(trial_runner);
        add_lineup(&mut out, home_runners.map(|card| (card, None)));
        out
    };

    out["rounds"] = json!(count);
    let score = results[..count].iter().try_fold(0_u32, |sum, result| {
        sum.checked_add(u32::try_from(number(&result["team_total_score"])?).ok()?)
    });
    if let Some(total) = score {
        out["total_score"] = json!(total);
    }
    out
}

fn own_runner(runner: &Value, account: Option<u64>, team_trial: bool) -> Option<bool> {
    // A replay can be recorded from a different player's perspective.
    let trainer = [
        "trainer_id",
        "trainerId",
        "viewer_id",
        "viewerId",
        "owner_viewer_id",
        "ownerViewerId",
    ]
    .iter()
    .find_map(|key| number(&runner[*key]).filter(|id| *id != 0));
    if let (Some(trainer), Some(account)) = (trainer, account) {
        return Some(trainer == account);
    }

    if let Some(own) = first(runner, &["is_self", "isSelf"]).and_then(Value::as_bool) {
        return Some(own);
    }

    if team_trial {
        return first(runner, &["team_id", "teamId"])
            .and_then(positive)
            .map(|id| id == 1);
    }

    None
}

fn player_gates(own: Option<&Value>, members: Option<&Value>, count: usize) -> Vec<u32> {
    let mut gates = Vec::new();
    if let Some(items) = own
        .and_then(Value::as_array)
        .filter(|items| items.len() <= count)
    {
        gates.extend(items.iter().filter_map(positive));
    }
    if let Some(items) = members
        .and_then(Value::as_array)
        .filter(|items| items.len() <= count)
    {
        for member in items {
            // Horse indices start at zero, while frame orders start at one.
            let gate = match first(member, &["horseIndex", "horse_index"]) {
                Some(index) => number(index)
                    .filter(|n| *n < count as u64)
                    .map(|n| n as u32 + 1),
                None => first(member, &["frame_order", "frameOrder"]).and_then(positive),
            };
            gates.extend(gate);
        }
    }
    gates
}

struct Runner {
    gate: Option<u32>,
    card: Option<u32>,
    own: Option<bool>,
    rank: Option<u32>,
}

fn add_results(out: &mut Value, runners: &mut [Runner]) {
    let mut seen = [false; MAX_RUNNERS + 1];
    for rank in runners.iter().filter_map(|r| r.rank) {
        if rank as usize > runners.len() || seen[rank as usize] {
            return;
        }
        seen[rank as usize] = true;
    }

    runners.sort_by_key(|r| r.rank.unwrap_or(u32::MAX));
    let others = runners
        .iter()
        .filter(|r| r.rank != Some(1))
        .filter_map(|r| Some((r.card?, r.rank)));
    add_lineup(out, others);

    let mut owned = runners.iter().filter(|r| r.own == Some(true));
    let incomplete = owned.clone().any(|r| r.rank.is_none());
    let best = owned.find_map(|r| Some((r.rank?, r.card)));
    if let Some((rank, card)) = best.filter(|(rank, _)| *rank == 1 || !incomplete) {
        out["best_rank"] = json!(rank);
        if let Some(id) = card {
            out["best_card_id"] = json!(id);
        }
    }

    if let Some(winner) = runners.iter().find(|r| r.rank == Some(1)) {
        if let Some(id) = winner.card {
            out["winner_card_id"] = json!(id);
        }
        if runners.iter().any(|r| r.own == Some(true)) {
            out["won"] = json!(winner.own == Some(true));
        }
    }
}

struct Race<'a> {
    sources: &'a [&'a Value],
    team_trial: bool,
}

impl<'a> Race<'a> {
    fn lookup(&self, names: &[&str]) -> Option<&'a Value> {
        self.sources.iter().find_map(|source| first(source, names))
    }

    fn course(&self) -> Value {
        let mut out = json!({});
        let course = self.lookup(&[
            "race_course_set",
            "raceCourseSet",
            "RaceCourseSet",
            "<RaceCourseSet>k__BackingField",
        ]);
        let course_id = course
            .and_then(|c| first(c, &["id", "Id", "<Id>k__BackingField"]))
            .and_then(positive)
            .or_else(|| {
                self.lookup(&[
                    "course_id",
                    "courseId",
                    "CourseId",
                    "<CourseId>k__BackingField",
                ])
                .and_then(positive)
            });
        if let Some(id) = course_id {
            out["course_id"] = json!(id);
        } else if let Some(id) = self
            .lookup(&[
                "race_instance_id",
                "raceInstanceId",
                "RaceInstanceId",
                "<RaceInstanceId>k__BackingField",
            ])
            .and_then(positive)
        {
            out["race_instance_id"] = json!(id);
        }
        let distance = course
            .and_then(|c| c.get("distance"))
            .or_else(|| self.lookup(&["race_distance", "raceDistance", "distance"]))
            .and_then(positive);
        if let Some(distance) = distance.filter(|m| (800..=4000).contains(m)) {
            out["distance"] = json!(distance);
        }

        out
    }

    fn standings(&self, out: &mut Value, account_id: &str, extra_own_gates: Option<&[u8]>) {
        let capture = self.lookup(&[
            "race_horse_data_array",
            "raceHorseDataArray",
            "raceHorse",
            "<RaceHorse>k__BackingField",
        ]);
        let Some(horses) = capture
            .or_else(|| self.lookup(&["runners"]))
            .and_then(Value::as_array)
            .filter(|rows| (1..=MAX_RUNNERS).contains(&rows.len()))
        else {
            return;
        };
        let account = account_id.parse::<u64>().ok().filter(|id| *id != 0);
        let count = horses.len();
        let mut runners = Vec::with_capacity(count);
        let mut implicit_order = capture.is_some();
        for wrapper in horses {
            let runner =
                first(wrapper, &["_responseHorseData", "responseHorseData"]).unwrap_or(wrapper);
            if !runner.is_object() {
                return;
            }
            let frame = first(runner, &["frame_order", "frameOrder"]);
            implicit_order &= frame.is_none();
            runners.push(Runner {
                gate: frame.and_then(positive),
                card: first(runner, &["card_id", "cardId"]).and_then(positive),
                own: own_runner(runner, account, self.team_trial),
                rank: first(runner, &["finish_order", "finishOrder", "rank"]).and_then(positive),
            });
        }
        out["runner_count"] = json!(count);

        // The viewer uses capture order when the recording omits all gate numbers.
        if implicit_order {
            for (index, runner) in runners.iter_mut().enumerate() {
                runner.gate = Some(index as u32 + 1);
            }
        }

        self.apply_gates(out, &mut runners, extra_own_gates);
        add_results(out, &mut runners);
    }

    fn apply_gates(&self, out: &mut Value, runners: &mut [Runner], extra_own_gates: Option<&[u8]>) {
        if runners.iter().any(|r| r.gate.is_none()) {
            return;
        }

        let count = runners.len();
        runners.sort_by_key(|r| r.gate);
        if runners
            .iter()
            .enumerate()
            .any(|(i, r)| r.gate != Some(i as u32 + 1))
        {
            return;
        }
        let mut gates = player_gates(
            self.lookup(&["own_gates"]),
            self.lookup(&[
                "player_team_member_array",
                "playerTeamMemberArray",
                "PlayerTeamMemberArray",
                "<PlayerTeamMemberArray>k__BackingField",
            ]),
            count,
        );
        if gates.is_empty() {
            if let Some(extra) = extra_own_gates {
                for &gate in extra {
                    let g = u32::from(gate);
                    if g >= 1 && (g as usize) <= count && !gates.contains(&g) {
                        gates.push(g);
                    }
                }
            }
        }
        let finish = self
            .lookup(&[
                "race_scenario",
                "raceScenario",
                "<SimDataBase64>k__BackingField",
                "simDataBase64",
            ])
            .and_then(Value::as_str)
            .and_then(|s| scenario::finish(s, count));
        let winner = self
            .lookup(&["winner_gate", "winnerGate"])
            .and_then(positive);
        for (i, runner) in runners.iter_mut().enumerate() {
            runner
                .own
                .get_or_insert_with(|| gates.contains(&(i as u32 + 1)));
            if let Some(finish) = &finish {
                runner.rank = Some(u32::from(finish.ranks[i]));
            } else if runner.rank.is_none() && winner == Some(i as u32 + 1) {
                runner.rank = Some(1);
            }
        }
        if let Some(finish) = finish {
            if let Some(ms) = finish.margin_ms {
                out["margin_ms"] = json!(ms);
            }
            if let Some(ms) = finish.average_finish_ms {
                out["average_finish_ms"] = json!(ms);
            }
            if let Some(distance) = finish.distance {
                out["distance"] = json!(distance);
            }
        }
    }
}

pub(super) fn overview(payload: &Value, account_id: &str) -> Value {
    overview_with_hints(payload, account_id, None, None)
}

pub(super) fn overview_with_hints(
    payload: &Value,
    account_id: &str,
    extra_own_gates: Option<&[u8]>,
    resolved_course_id: Option<u32>,
) -> Value {
    // Replays exported with a resimulation still describe the original recorded finish.
    let capture = payload.get("capture").filter(|value| value.is_object());
    let source = capture.unwrap_or(payload);
    let race = first(source, &["data", "race"]).unwrap_or(source);
    if let (Some(starts), Some(results)) = (
        race["race_start_params_array"].as_array(),
        race["race_result_array"].as_array(),
    ) {
        return trials(starts, results, account_id);
    }
    let start_info = first(race, &["race_start_info", "raceStartInfo"]).unwrap_or(&Value::Null);
    let room = first(race, &["room_info", "roomInfo"]).unwrap_or(&Value::Null);
    let race = Race {
        sources: &[race, start_info, &source["replay"], room, source],
        team_trial: false,
    };
    let mut out = race.course();
    if let Some(id) = capture.and_then(|_| positive(&payload["courseId"])) {
        out["course_id"] = json!(id);
    } else if out.get("course_id").is_none() {
        if let Some(id) = resolved_course_id.filter(|&id| id > 0) {
            out["course_id"] = json!(id);
        }
    }

    race.standings(&mut out, account_id, extra_own_gates);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};

    fn two_runner_scenario() -> String {
        let mut bytes = vec![0_u8; 68 + 2 * 31];
        for (offset, value) in [
            (0, 4_u32),
            (12, 2),
            (16, 12),
            (20, 31),
            (28, 1),
            (32, 28),
            (68, 1),
        ] {
            bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
        }
        for (offset, value) in [
            (8, 108.0_f32),
            (40, 1689.0),
            (52, 1708.0),
            (95, 92.125),
            (126, 92.0),
        ] {
            bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
        }
        STANDARD.encode(crate::r2::gzip_bytes(&bytes).unwrap())
    }

    #[test]
    fn gate_order_links_the_actual_winner_player_and_margin() {
        let payload = json!({"data":{
            "race_horse_data_array": [
                {"frame_order":2,"card_id":100201,"trainer_name":"Opponent"},
                {"frame_order":1,"card_id":100101,"trainer_name":"Owner"}
            ],
            "player_team_member_array":[{"horse_index":0}],
            "room_info":{"race_course_set":{"id":10301},"race_scenario":two_runner_scenario()}
        }});

        assert_eq!(
            overview(&payload, "42"),
            json!({
                "course_id":10301,"distance":1600,"runner_count":2,"margin_ms":125,
                "winner_card_id":100201,"best_card_id":100101,"best_rank":2,"won":false,
                "lineup_card_ids":[100101],"lineup_ranks":[2],"average_finish_ms":92063
            })
        );
    }

    #[test]
    fn gate_free_captures_use_recording_order_but_partial_gates_are_ambiguous() {
        let mut payload = json!({
            "race_horse_data_array":[{"card_id":100101},{"card_id":100201}],
            "player_team_member_array":[{"horse_index":1}],
            "race_scenario":two_runner_scenario()
        });
        let result = overview(&payload, "42");
        assert_eq!(result["winner_card_id"], 100201);
        assert_eq!(result["best_rank"], 1);
        assert_eq!(result["won"], true);

        payload["race_horse_data_array"][0]["frame_order"] = json!(2);
        let unranked = json!({"runner_count":2,"lineup_card_ids":[100101,100201]});
        assert_eq!(overview(&payload, "42"), unranked);

        payload["race_horse_data_array"][1]["frame_order"] = json!(2);
        assert_eq!(overview(&payload, "42"), unranked);
    }

    #[test]
    fn wrapped_recordings_keep_the_original_result_and_viewer_course() {
        let payload = json!({
            "courseId":10606,
            "capture":{"data":{"race_horse_data_array":[{"rank":1,"card_id":100101}]}},
            "resimulation":{"runners":[{"rank":1,"card_id":100201}]}
        });

        assert_eq!(
            overview(&payload, "42"),
            json!({"course_id":10606,"runner_count":1,"winner_card_id":100101})
        );
    }

    #[test]
    fn missing_finish_information_does_not_fabricate_a_winner() {
        let payload = json!({"raceHorse":[{"_responseHorseData":{"cardId":100101,"isSelf":true}}]});
        assert_eq!(
            overview(&payload, "42"),
            json!({"runner_count":1,"lineup_card_ids":[100101]})
        );
    }

    #[test]
    fn explicit_results_keep_the_best_owned_card_and_omit_private_data() {
        let payload = json!({"raceInstanceId":10001,"runners":[
            {"trainer_id":"42","card_id":100201,"finish_order":2,"skills":[1,2]},
            {"viewer_id":42,"card_id":100101,"rank":1,"trainer_name":"Name"},
            {"trainer_id":55,"card_id":100301,"rank":3}
        ]});
        assert_eq!(
            overview(&payload, "42"),
            json!({
                "race_instance_id":10001,"runner_count":3,"winner_card_id":100101,
                "best_card_id":100101,"best_rank":1,"won":true,
                "lineup_card_ids":[100201,100301],"lineup_ranks":[2,3]
            })
        );
    }

    #[test]
    fn lineup_shows_five_next_finishers_and_keeps_repeated_outfits() {
        let payload = json!({"runners":[
            {"card_id":100101,"rank":2},{"card_id":100201,"rank":7},
            {"card_id":100301,"rank":4},{"card_id":100101,"rank":1},
            {"card_id":100401,"rank":6},{"card_id":100501,"rank":3},
            {"card_id":100301,"rank":5}
        ]});

        let result = overview(&payload, "42");

        assert_eq!(result["winner_card_id"], 100101);
        assert_eq!(
            result["lineup_card_ids"],
            json!([100101, 100501, 100301, 100301, 100401])
        );
        assert_eq!(result["lineup_ranks"], json!([2, 3, 4, 5, 6]));
        assert!(result.get("average_finish_ms").is_none());
    }

    #[test]
    fn missing_cards_and_places_never_shift_a_podium_rank() {
        let payload = json!({"runners":[
            {"card_id":100201},
            {"card_id":100101, "rank":1},
            {"rank":2},
            {"card_id":100101, "rank":3}
        ]});

        let result = overview(&payload, "42");

        assert_eq!(result["winner_card_id"], 100101);
        assert_eq!(result["lineup_card_ids"], json!([100101, 100201]));
        assert_eq!(result["lineup_ranks"], json!([3, null]));
        assert!(result.get("best_rank").is_none());
    }

    #[test]
    fn best_finish_uses_the_stored_owner_even_if_player_flags_disagree() {
        let payload = json!({
            "own_gates":[1],
            "race_horse_data_array":[
                {"viewer_id":12, "card_id":100101, "rank":1, "is_self":true},
                {"viewer_id":"42", "card_id":100201, "rank":4},
                {"ownerViewerId":42, "card_id":100101, "rank":3},
                {"trainer_id":15, "card_id":100301, "rank":2}
            ]
        });

        let result = overview(&payload, "42");

        assert_eq!(result["best_rank"], 3);
        assert_eq!(result["best_card_id"], 100101);
        assert_eq!(result["won"], false);
        assert_eq!(result["lineup_ranks"], json!([2, 3, 4]));
    }

    #[test]
    fn unknown_placement_for_another_owned_runner_prevents_an_unconfirmed_best() {
        let payload = json!({"runners":[
            {"trainer_id":42, "card_id":100101, "rank":2},
            {"trainer_id":42, "card_id":100201},
            {"trainer_id":12, "card_id":100301, "rank":1}
        ]});

        let result = overview(&payload, "42");

        assert!(result.get("best_rank").is_none());
        assert!(result.get("best_card_id").is_none());
        assert_eq!(result["lineup_ranks"], json!([2, null]));
    }

    #[test]
    fn an_unknown_team_is_not_a_loss() {
        let payload = json!({"raceHorse":[
            {"_responseHorseData":{"frameOrder":1,"cardId":101001}},
            {"_responseHorseData":{"frameOrder":2,"cardId":101101}}
        ],"winner_gate":2});
        assert_eq!(
            overview(&payload, "42"),
            json!({"runner_count":2,"winner_card_id":101101,"lineup_card_ids":[101001]})
        );
    }

    #[test]
    fn conflicting_places_do_not_identify_a_winner() {
        let payload = json!({"race_horse_data_array":[
            {"frame_order":1,"card_id":101001,"rank":1,"is_self":true},
            {"frame_order":1,"card_id":101101,"rank":1}
        ],"race_scenario":two_runner_scenario()});
        assert_eq!(overview(&payload, "42"), json!({"runner_count":2}));
    }

    #[test]
    fn oversized_and_missing_replays_have_no_outcome() {
        assert_eq!(
            overview(&json!({"runners":vec![json!({});19]}), "42"),
            json!({})
        );
        assert_eq!(overview(&Value::Null, "42"), json!({}));
    }

    #[test]
    fn trial_bundles_preview_one_home_runner_per_round_without_mixing_finish_times() {
        let start = json!({"race_horse_data_array":[
            {"team_id":2,"card_id":100101},{"team_id":1,"card_id":100201}
        ]});
        let finish = json!({"race_scenario":two_runner_scenario()});
        let single = json!({"race_start_params_array":[start], "race_result_array":[finish]});
        let bundle = json!({
            "race_start_params_array":[start, {"race_horse_data_array":[
                {"team_id":1,"card_id":100301},{"team_id":1,"card_id":100401}
            ]}],
            "race_result_array":[finish, finish]
        });

        let single_result = overview(&single, "42");
        let bundle_result = overview(&bundle, "42");

        assert_eq!(single_result["winner_card_id"], 100201);
        assert_eq!(single_result["average_finish_ms"], 92063);
        assert_eq!(single_result["best_rank"], 1);
        assert_eq!(single_result["lineup_ranks"], json!([2]));
        assert_eq!(
            bundle_result,
            json!({"rounds":2, "lineup_card_ids":[100201,100301]})
        );
    }

    #[test]
    fn trials_show_only_paired_rounds_and_a_complete_score() {
        let mut payload = json!({"data":{
            "race_start_params_array":[{},{}],
            "race_result_array":[{"team_total_score":12345},{"team_total_score":0}],
            "course_id":123,"opponent":"Private"
        }});
        assert_eq!(
            overview(&payload, "42"),
            json!({"rounds":2,"total_score":12345})
        );
        payload["data"]["race_result_array"][1] = json!({});
        assert_eq!(overview(&payload, "42"), json!({"rounds":2}));
    }

    #[test]
    fn overview_with_hints_recovers_course_and_owner_finish_on_scrubbed_cm_replay() {
        let payload = json!({
            "room_info": {
                "room_id": 888111,
                "race_instance_id": 600027,
                "race_scenario": two_runner_scenario()
            },
            "race_horse_data_array": [
                {"frame_order": 1, "team_id": 0, "card_id": 100101},
                {"frame_order": 2, "team_id": 1, "card_id": 100201}
            ]
        });

        let without_hints = overview(&payload, "280420104509");
        assert_eq!(without_hints["race_instance_id"], 600027);
        assert!(without_hints.get("course_id").is_none());
        assert!(without_hints.get("won").is_none());

        let with_hints = overview_with_hints(&payload, "280420104509", Some(&[2]), Some(10606));
        assert_eq!(with_hints["course_id"], 10606);
        assert_eq!(with_hints["winner_card_id"], 100201);
        assert_eq!(with_hints["best_card_id"], 100201);
        assert_eq!(with_hints["best_rank"], 1);
        assert_eq!(with_hints["won"], true);
    }
}
