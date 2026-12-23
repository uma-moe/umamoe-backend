use super::{AppError, RUNNERS, RUNS};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::handlers::companion) struct Lineup {
    pub(super) cm_id: i32,
    pub(super) round_no: i16,
    pub(super) race_num: i16,
    #[serde(rename = "courseId")]
    pub(super) course: u32,
    #[serde(rename = "raceInstanceId")]
    pub(super) instance: Option<u32>,
    pub(super) season: u8,
    pub(super) weather: u8,
    pub(super) ground_condition: u8,
    pub(super) runners: [Runner; RUNNERS],
    pub(super) own_gates: [u8; 3],
    grade: Option<u32>,
    time: Option<u8>,
    is_dirt_grade: Option<u8>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Upload {
    // Preserve the wire format of existing replay inputs stored in PostgreSQL.
    #[serde(flatten)]
    pub(super) lineup: Lineup,
    winner_gate: u8,
    pub(super) recorded_seed: Option<i32>,
    #[serde(default, skip_serializing)]
    ranks: [Option<u8>; RUNNERS],
}

#[derive(Deserialize, Serialize)]
pub(super) struct Runner {
    pub(super) frame_order: u8,
    pub(super) card_id: u32,
    pub(super) team_id: u8,
    team_member_id: Option<u8>,
    speed: u16,
    stamina: u16,
    pow: u16,
    guts: u16,
    wiz: u16,
    running_style: u8,
    motivation: u8,
    proper_distance_short: u8,
    proper_distance_mile: u8,
    proper_distance_middle: u8,
    proper_distance_long: u8,
    proper_running_style_nige: u8,
    proper_running_style_senko: u8,
    proper_running_style_sashi: u8,
    proper_running_style_oikomi: u8,
    proper_ground_turf: u8,
    proper_ground_dirt: u8,
    single_mode_win_count: Option<u16>,
    team_rank: Option<u8>,
    fan_count: Option<u32>,
    skill_array: Vec<Skill>,
}

#[derive(Deserialize, Serialize)]
struct Skill {
    #[serde(alias = "skillId")]
    skill_id: u32,
    level: u8,
}

pub(super) struct Field {
    pub request: Value,
    pub own: [bool; RUNNERS],
}

impl Runner {
    fn valid(&self) -> bool {
        let aptitudes = [
            self.proper_distance_short,
            self.proper_distance_mile,
            self.proper_distance_middle,
            self.proper_distance_long,
            self.proper_running_style_nige,
            self.proper_running_style_senko,
            self.proper_running_style_sashi,
            self.proper_running_style_oikomi,
            self.proper_ground_turf,
            self.proper_ground_dirt,
        ];
        self.card_id > 0
            && (1..=3).contains(&self.team_id)
            && (1..=5).contains(&self.motivation)
            && (1..=4).contains(&self.running_style)
            && self.team_member_id.is_none_or(|id| id <= 3)
            && [self.speed, self.stamina, self.pow, self.guts, self.wiz]
                .iter()
                .all(|stat| *stat > 0)
            && aptitudes.iter().all(|grade| (1..=8).contains(grade))
            && (1..=256).contains(&self.skill_array.len())
            && self
                .skill_array
                .iter()
                .all(|skill| skill.skill_id > 0 && skill.level > 0)
    }
}

impl Lineup {
    fn validate(&mut self) -> Result<[bool; RUNNERS], AppError> {
        let last = if self.round_no == 3 { 1 } else { 40 };
        if self.cm_id <= 0
            || !(1..=3).contains(&self.round_no)
            || !(1..=last).contains(&self.race_num)
        {
            return Err(AppError::BadRequest(
                "Choose a valid meeting, round and race.".into(),
            ));
        }
        if self.course == 0
            || self.instance == Some(0)
            || !(1..=5).contains(&self.season)
            || !(1..=4).contains(&self.weather)
            || !(1..=4).contains(&self.ground_condition)
        {
            return Err(AppError::BadRequest(
                "Missing or invalid race conditions.".into(),
            ));
        }

        // The simulator returns zero-based indices into the submitted field.
        self.runners.sort_by_key(|r| r.frame_order);
        let mut own = [false; RUNNERS];
        let mut counts = [0; 3];
        let mut team = None;
        for (index, runner) in self.runners.iter().enumerate() {
            if usize::from(runner.frame_order) != index + 1 || !runner.valid() {
                return Err(AppError::BadRequest("A full CM field with nine unique gates, stats, aptitudes and skills is required.".into()));
            }
            counts[usize::from(runner.team_id - 1)] += 1;
            if self.own_gates.contains(&runner.frame_order) {
                if team
                    .replace(runner.team_id)
                    .is_some_and(|id| id != runner.team_id)
                {
                    return Err(AppError::BadRequest(
                        "Your runners must all be on one team.".into(),
                    ));
                }
                own[index] = true;
            }
        }
        if counts != [3, 3, 3] || own.iter().filter(|&&b| b).count() != 3 {
            return Err(AppError::BadRequest(
                "Select three runners on one team.".into(),
            ));
        }

        Ok(own)
    }

    fn capture(&self, seed: i32) -> Value {
        let mut runners = json!(self.runners);
        if let Some(horses) = runners.as_array_mut() {
            for horse in horses {
                // A fixed nonzero sentinel tells the engine these are player-trained runners.
                horse["viewer_id"] = json!(1);
            }
        }
        json!({
            "seed":seed,
            "grade":self.grade,
            "time":self.time,
            "isDirtGrade":self.is_dirt_grade,
            "courseId": self.course,
            "raceInstanceId": self.instance,
            "capture": {
                "race_type": 5,
                "season": self.season,
                "weather": self.weather,
                "ground_condition": self.ground_condition,
                "race_horse_data_array": runners,
            },
        })
    }

    pub(super) fn prepare(&mut self) -> Result<Field, AppError> {
        let own = self.validate()?;
        let capture = self.capture(rand::random::<i32>());
        let request = json!({
            "capture":capture, "isCareer":false,
            "runs":RUNS, "gateOrder":"sent", "moodDeal":"sent",
            "output_mode":"results", "output_format":"json"
        });

        Ok(Field { request, own })
    }
}

impl Upload {
    pub(super) fn won(&self) -> bool {
        self.lineup.own_gates.contains(&self.winner_gate)
    }

    pub(super) fn prepare(&mut self) -> Result<Field, AppError> {
        if !(1..=9).contains(&self.winner_gate) {
            return Err(AppError::BadRequest("Select a valid winning gate.".into()));
        }
        self.lineup.prepare()
    }

    pub(super) fn results(&self) -> Vec<crate::models::companion::CmRunnerResult> {
        self.lineup
            .runners
            .iter()
            .map(|runner| {
                let frame = runner.frame_order;
                let rank = if frame == self.winner_gate {
                    Some(1)
                } else {
                    self.ranks[usize::from(frame - 1)]
                };
                crate::models::companion::CmRunnerResult {
                    frame_order: frame,
                    card_id: runner.card_id,
                    chara_id: runner.card_id / 100,
                    team_id: runner.team_id,
                    rank,
                    is_self: self.lineup.own_gates.contains(&frame),
                    running_style: runner.running_style,
                }
            })
            .collect()
    }

    pub(super) fn replay_request(&mut self) -> Result<Value, AppError> {
        self.lineup.validate()?;
        let seed = self
            .recorded_seed
            .ok_or_else(|| AppError::NotFound("No recorded race seed.".into()))?;
        Ok(json!({"capture":self.lineup.capture(seed)}))
    }
}
