use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use uuid::Uuid;

use crate::models::region::Region;

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct CompanionSyncPrefs {
    pub account_id: String,
    pub sync_support_roster: bool,
    pub sync_cm_results: bool,
    pub sync_achievements: bool,
    pub sync_gacha_pulls: bool,
    pub sync_training_runs: bool,
    pub sync_replays: bool,
    pub sync_profile_live: bool,
    pub sync_loh_results: bool,
    pub sync_events: bool,
    #[serde(default = "default_true")]
    pub sync_trainees: bool,
    #[serde(default = "default_true")]
    #[sqlx(default)]
    pub sync_economy: bool,
    pub allow_anon_aggregates: bool,
    pub updated_at: DateTime<Utc>,
}

impl CompanionSyncPrefs {
    pub fn default_for(account_id: &str) -> Self {
        Self {
            account_id: account_id.to_string(),
            sync_support_roster: true,
            sync_cm_results: true,
            sync_achievements: true,
            sync_gacha_pulls: true,
            sync_training_runs: true,
            sync_replays: true,
            sync_profile_live: true,
            sync_loh_results: true,
            sync_events: true,
            sync_trainees: true,
            sync_economy: true,
            allow_anon_aggregates: true,
            updated_at: Utc::now(),
        }
    }
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize)]
pub struct UpdateCompanionSyncPrefsRequest {
    pub sync_support_roster: bool,
    pub sync_cm_results: bool,
    pub sync_achievements: bool,
    pub sync_gacha_pulls: bool,
    pub sync_training_runs: bool,
    pub sync_replays: bool,
    pub sync_profile_live: bool,
    #[serde(default = "default_true")]
    pub sync_loh_results: bool,
    #[serde(default = "default_true")]
    pub sync_events: bool,
    #[serde(default = "default_true")]
    pub sync_trainees: bool,
    #[serde(default = "default_true")]
    pub sync_economy: bool,
    pub allow_anon_aggregates: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct SupportRosterEntry {
    pub account_id: String,
    pub region: Region,
    pub support_card_id: i32,
    pub limit_break: i16,
    pub level: i16,
    pub experience: i32,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TraineeHintLevel {
    pub skill_id: i32,
    pub level: i16,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct TrainerTraineeEntry {
    pub account_id: String,
    pub region: Region,
    pub card_id: i32,
    pub talent_level: i16,
    pub rarity: Option<i16>,
    pub hint_levels: Option<sqlx::types::Json<Vec<TraineeHintLevel>>>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct CmResultEntry {
    pub region: Option<Region>,
    pub account_id: String,
    pub cm_id: i32,
    pub round_no: i16,
    pub league: String,
    pub group_id: Option<String>,
    pub wins: i16,
    pub losses: i16,
    pub final_rank: Option<i16>,
    pub team_json: serde_json::Value,
    pub recorded_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct AchievementEntry {
    pub account_id: String,
    pub kind: String,
    pub item_id: i32,
    pub meta_json: serde_json::Value,
    pub unlocked_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct GachaPullEntry {
    pub account_id: String,
    pub pull_uid: String,
    pub banner_id: i32,
    pub gacha_type: String,
    pub rarity: i16,
    pub item_id: i32,
    pub is_pickup: bool,
    pub is_free: bool,
    pub pity_count: Option<i32>,
    pub pulled_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize, Default)]
pub struct GachaListQuery {
    pub banner_id: Option<i32>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Serialize, FromRow)]
pub struct GachaSummary {
    pub total_pulls: i64,
    pub ssr_or_3star_pulls: i64,
    pub sr_or_2star_pulls: i64,
    pub pickup_pulls: i64,
    pub free_pulls: i64,
}

#[derive(Debug, Serialize)]
pub struct GachaListResponse {
    pub account_id: String,
    pub summary: GachaSummary,
    pub pulls: Vec<GachaPullEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct TrainingRunRow {
    pub run_id: Uuid,
    pub account_id: String,
    pub trained_chara_id: Option<i64>,
    pub card_id: Option<i32>,
    pub scenario_id: i32,
    pub region: String,
    pub run_mode: String,
    pub status: String,
    pub has_turn_log: bool,
    pub turn_count: i32,
    pub last_turn: Option<i32>,
    pub r2_key: Option<String>,
    pub r2_prefix: Option<String>,
    pub r2_turns_prefix: Option<String>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub r2_log_key: Option<String>,
    pub r2_archived_key: Option<String>,
    pub r2_size_bytes: Option<i64>,
    pub rank_score: Option<i64>,
    pub luck_score: Option<f64>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub historical_log_score: Option<i16>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub historical_log_score_runs: Option<i32>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_log_score: Option<i16>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log_score_locked_at: Option<DateTime<Utc>>,
    pub final_stats: serde_json::Value,
    pub deck: serde_json::Value,
    pub parents: serde_json::Value,
    pub sparks: serde_json::Value,
    pub summary_metrics: serde_json::Value,
    #[serde(skip)]
    #[sqlx(default)]
    pub auto_shared: bool,
    pub share_id: Option<String>,
    pub visibility: String,
    pub share_scope: String,
    pub redact_trainer: bool,
    /// What our bots saw on the official server: `verified`, `mismatch` or `unseen`.
    /// It only goes into `verification`.
    #[sqlx(default)]
    #[serde(skip)]
    pub bot_verification: Option<String>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(skip)]
    #[sqlx(default)]
    pub signed: bool,
    #[serde(skip)]
    #[sqlx(default)]
    pub log_verdict: Option<String>,
    #[serde(skip)]
    #[sqlx(default)]
    pub log_findings: Option<Vec<String>>,
    #[serde(skip)]
    #[sqlx(default)]
    pub received_at: Option<DateTime<Utc>>,
    /// `verified` or `unverified`. Missing for runs from before the check existed.
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verification: Option<String>,
    /// Why a run is not verified.
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verification_reason: Option<String>,
    /// When an unverified run is removed.
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kept_until: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize, Default)]
pub struct RunListQuery {
    pub scenario_id: Option<i32>,
    pub region: Option<String>,
    pub run_mode: Option<String>,
    pub status: Option<String>,
    pub visibility: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Deserialize, Default)]
pub struct IncludeLogQuery {
    pub include_log: Option<bool>,
}

#[derive(Debug, Clone)]
pub enum TurnLogPayload {
    Raw(Box<serde_json::value::RawValue>),
    Value(serde_json::Value),
}

impl TurnLogPayload {
    #[cfg(test)]
    pub fn into_value(self) -> Result<serde_json::Value, serde_json::Error> {
        match self {
            Self::Raw(raw) => serde_json::from_str(raw.get()),
            Self::Value(val) => Ok(val),
        }
    }

    pub fn redact_with(
        &mut self,
        redact: impl FnOnce(&mut serde_json::Value),
    ) -> Result<(), serde_json::Error> {
        let val = match self {
            Self::Value(v) => {
                redact(v);
                return Ok(());
            }
            Self::Raw(raw) => serde_json::from_str::<serde_json::Value>(raw.get())?,
        };
        let mut owned = val;
        redact(&mut owned);
        *self = Self::Value(owned);
        Ok(())
    }
}

impl Serialize for TurnLogPayload {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::Raw(raw) => raw.serialize(serializer),
            Self::Value(val) => val.serialize(serializer),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct TrainingRunDetailResponse {
    #[serde(flatten)]
    pub run: TrainingRunRow,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_log: Option<TurnLogPayload>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub share_cdn_url: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct UpdateRunShareRequest {
    pub visibility: String,
    #[serde(default)]
    pub share_scope: Option<String>,
    #[serde(default)]
    pub redact_trainer: Option<bool>,
}

#[derive(Debug, Serialize)]
pub struct RunShareResponse {
    pub run_id: Uuid,
    pub visibility: String,
    pub share_scope: String,
    pub redact_trainer: bool,
    pub share_id: Option<String>,
    pub share_cdn_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct RaceReplayRow {
    pub replay_id: Uuid,
    pub account_id: String,
    pub race_kind: String,
    pub race_id: Option<i64>,
    pub cm_id: Option<i32>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub round_no: Option<i16>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub race_num: Option<i16>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub room_id: Option<i64>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub course_id: Option<i32>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub random_seed: Option<i32>,
    pub r2_key: Option<String>,
    pub r2_size_bytes: Option<i64>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sim_status: Option<String>,
    #[sqlx(default)]
    #[serde(skip)]
    pub signed: bool,
    /// `None` for races from before the check existed.
    #[sqlx(default)]
    #[serde(skip)]
    pub race_findings: Option<Vec<String>>,
    #[sqlx(default)]
    #[serde(skip)]
    pub race_confirmed: bool,
    /// `verified` or `unverified`. Missing for races from before the check existed.
    #[sqlx(skip)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification: Option<String>,
    /// Why a race is not verified.
    #[sqlx(skip)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification_reason: Option<String>,
    pub summary: serde_json::Value,
    #[serde(skip)]
    #[sqlx(default)]
    pub auto_shared: bool,
    pub share_id: Option<String>,
    pub visibility: String,
    pub redact_trainer: bool,
    pub recorded_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize, Default)]
pub struct ReplayListQuery {
    pub race_kind: Option<String>,
    pub cm_id: Option<i32>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Deserialize, Default)]
pub struct IncludePayloadQuery {
    pub include_payload: Option<bool>,
}

#[derive(Debug, Serialize)]
pub struct RaceReplayDetailResponse {
    #[serde(flatten)]
    pub replay: RaceReplayRow,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub share_cdn_url: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct UpdateReplayShareRequest {
    pub visibility: String,
    #[serde(default)]
    pub redact_trainer: Option<bool>,
}

#[derive(Debug, Serialize)]
pub struct ReplayShareResponse {
    pub replay_id: Uuid,
    pub visibility: String,
    pub redact_trainer: bool,
    pub share_id: Option<String>,
    pub share_cdn_url: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct PublicRunShareResponse {
    pub share_id: String,
    pub run_id: Uuid,
    pub account_id: Option<String>,
    pub trained_chara_id: Option<i64>,
    pub card_id: Option<i32>,
    pub scenario_id: i32,
    pub region: String,
    pub run_mode: String,
    pub status: String,
    pub has_turn_log: bool,
    pub turn_count: i32,
    pub visibility: String,
    pub share_scope: String,
    pub redact_trainer: bool,
    pub rank_score: Option<i64>,
    pub luck_score: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub historical_log_score: Option<i16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub historical_log_score_runs: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_log_score: Option<i16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log_score_locked_at: Option<DateTime<Utc>>,
    pub final_stats: serde_json::Value,
    pub deck: serde_json::Value,
    pub parents: serde_json::Value,
    pub sparks: serde_json::Value,
    pub summary_metrics: serde_json::Value,
    pub completed_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verification: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verification_reason: Option<String>,
    pub cdn_url: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_owner: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_log: Option<TurnLogPayload>,
}

#[derive(Debug, Serialize)]
pub struct PublicReplayShareResponse {
    pub share_id: String,
    pub replay_id: Uuid,
    pub account_id: Option<String>,
    pub race_kind: String,
    pub race_id: Option<i64>,
    pub cm_id: Option<i32>,
    pub visibility: String,
    pub redact_trainer: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verification: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verification_reason: Option<String>,
    pub summary: serde_json::Value,
    pub recorded_at: DateTime<Utc>,
    pub cdn_url: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_owner: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct AnalyticsRollupRow {
    pub account_id: String,
    pub scenario_id: i32,
    pub run_mode: String,
    pub run_count: i64,
    pub best_rank_score: i64,
    pub rank_score_sum: i64,
    pub total_sparks_3star: i64,
    pub luck_score_sum: f64,
    pub luck_score_count: i64,
    pub last_run_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct AnalyticsRollupEntry {
    pub scenario_id: i32,
    pub run_mode: String,
    pub run_count: i64,
    pub best_rank_score: i64,
    pub avg_rank_score: f64,
    pub total_sparks_3star: i64,
    pub avg_luck_score: Option<f64>,
    pub last_run_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize)]
pub struct AnalyticsSummaryResponse {
    pub account_id: String,
    pub manual: Vec<AnalyticsRollupEntry>,
    pub independent: Vec<AnalyticsRollupEntry>,
}

#[derive(Debug, Serialize, FromRow)]
pub struct ProfileCompanionSummary {
    pub manual_runs: i64,
    pub independent_runs: i64,
    pub best_manual_rank_score: Option<i64>,
    pub total_sparks_3star: i64,
    pub last_run_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize)]
pub struct AutomationAttestationStatus {
    pub attested: bool,
    pub policy_version: Option<String>,
    pub accepted_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
pub struct RecordAutomationAttestationRequest {
    pub policy_version: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CmRunnerResult {
    pub frame_order: u8,
    pub card_id: u32,
    pub chara_id: u32,
    pub team_id: u8,
    pub is_self: bool,
    pub rank: Option<u8>,
    pub running_style: u8,
}

#[derive(Debug, Serialize, FromRow)]
pub struct CmWinRate {
    pub replay_available: bool,
    #[serde(default)]
    #[sqlx(default)]
    pub race_details_visible: bool,
    pub runners: sqlx::types::Json<Vec<CmRunnerResult>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replay_id: Option<Uuid>,
    pub cm_id: i32,
    pub round_no: i16,
    pub race_num: i16,
    pub team_wins: i16,
    pub dealt_team_wins: Option<i16>,
    pub can_draw_moods: bool,
    pub runs: i16,
    pub won: bool,
}

#[derive(Debug, Serialize)]
pub struct CompanionExportBundle {
    pub account_id: String,
    pub exported_at: DateTime<Utc>,
    pub prefs: CompanionSyncPrefs,
    pub support_roster: Vec<SupportRosterEntry>,
    pub trainees: Vec<TrainerTraineeEntry>,
    pub cm_results: Vec<CmResultEntry>,
    pub cm_win_rates: Vec<CmWinRate>,
    pub achievements: Vec<AchievementEntry>,
    pub gacha_pulls: Vec<GachaPullEntry>,
    pub training_runs: Vec<TrainingRunRow>,
    pub race_replays: Vec<RaceReplayRow>,
    pub analytics_rollup: Vec<AnalyticsRollupRow>,
    pub loh_results: Vec<LohResultEntry>,
    pub loh_chara_stats: Vec<LohCharaStatEntry>,
    pub cm_chara_stats: Vec<CmCharaStatEntry>,
    pub event_records: Vec<TrainerEventRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub career_race_sets: Vec<CareerRaceSetSummary>,
    pub automation_attested: bool,
    pub r2_objects: CompanionR2Manifest,
}

#[derive(Debug, Serialize)]
pub struct CompanionR2Manifest {
    pub runs_prefix: String,
    pub replays_prefix: String,
    pub raw_run_keys: Vec<String>,
    pub archived_run_keys: Vec<String>,
    pub replay_keys: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct CompanionDeleteSummary {
    pub account_id: String,
    pub deleted_postgres_rows: u64,
    pub deleted_r2_objects: usize,
    pub r2_cleanup_performed: bool,
}

#[derive(Debug, Deserialize, Default)]
pub struct RegionQuery {
    pub region: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Debug, Deserialize, Default)]
pub struct TtCutoffsQuery {
    pub region: Option<String>,
    pub term_id: Option<i32>,
}

#[derive(Debug, Deserialize, Default)]
pub struct TtVolumeQuery {
    pub region: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Debug, Deserialize, Default)]
pub struct EventListQuery {
    pub event_type: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
pub struct EventRankingQuery {
    pub region: Option<String>,
    pub board_key: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct LohResultEntry {
    pub account_id: String,
    pub heroes_id: i32,
    pub region: String,
    pub stage: Option<i16>,
    pub stage_step: Option<i16>,
    pub league_rank: Option<i32>,
    pub league_score: i32,
    pub ranking: Option<i32>,
    pub perfect_league_score: Option<i32>,
    pub wins: Option<i64>,
    pub losses: Option<i64>,
    pub is_finalist: bool,
    pub hero_gauge: Option<i32>,
    pub hero_skill_id: Option<i32>,
    pub honor_chara_id: Option<i32>,
    pub team_name: Option<String>,
    pub own_team_json: serde_json::Value,
    pub final_info_json: serde_json::Value,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct LohCharaStatEntry {
    pub account_id: String,
    pub heroes_id: i32,
    pub trained_chara_id: i64,
    pub card_id: Option<i32>,
    pub running_style: Option<i16>,
    pub rank_count_1: i32,
    pub rank_count_2: i32,
    pub rank_count_3: i32,
    pub rank_count_unplaced: i32,
    pub race_history_json: serde_json::Value,
    pub trained_chara_json: serde_json::Value,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct LohAccountResponse {
    pub results: Vec<LohResultEntry>,
    pub chara_stats: Vec<LohCharaStatEntry>,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct LohBorderPoint {
    pub region: String,
    pub heroes_id: i32,
    pub ranking_range_id: i32,
    pub observed_bucket: DateTime<Utc>,
    pub league_score: i32,
    pub sample_count: i32,
    pub observed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct LohRankingEntry {
    pub region: String,
    pub heroes_id: i32,
    pub viewer_id: i64,
    pub snapshot_id: i64,
    pub rank: i32,
    pub league_score: i32,
    pub team_name: Option<String>,
    pub leader_chara_id: Option<i32>,
    pub leader_chara_dress_id: Option<i32>,
    pub team_member_array: serde_json::Value,
    pub honor_data: serde_json::Value,
    pub inspected_charas_json: serde_json::Value,
    pub observed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct TtCutoffRow {
    pub region: String,
    pub term_id: i32,
    pub team_class: i16,
    pub observed_bucket: DateTime<Utc>,
    pub promotion_rank: i32,
    pub keep_rank: i32,
    pub demotion_rank: i32,
    pub promotion_point: i32,
    pub keep_point: i32,
    pub demotion_point: i32,
    pub max_observed_rank: i32,
    pub estimated_class_players: Option<i64>,
    pub sample_count: i32,
    pub observed_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct TtClassCutoffSummary {
    pub team_class: i16,
    pub promotion_rank: i32,
    pub keep_rank: i32,
    pub demotion_rank: i32,
    pub promotion_point: i32,
    pub keep_point: i32,
    pub demotion_point: i32,
    pub max_observed_rank: i32,
    pub estimated_class_players: Option<i64>,
    pub sample_count: i32,
    pub observed_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct TtCutoffsResponse {
    pub region: String,
    pub term_id: Option<i32>,
    pub estimated_total_players: Option<i64>,
    pub classes: Vec<TtClassCutoffSummary>,
    pub history: Vec<TtCutoffRow>,
}

#[derive(Debug, Serialize)]
pub struct TtVolumeTermSummary {
    pub term_id: i32,
    pub estimated_total_players: Option<i64>,
    pub classes: Vec<TtClassCutoffSummary>,
}

#[derive(Debug, Serialize)]
pub struct TtVolumeResponse {
    pub region: String,
    pub terms: Vec<TtVolumeTermSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct CmCharaStatEntry {
    pub account_id: String,
    pub cm_id: i32,
    pub trained_chara_id: i64,
    pub card_id: Option<i32>,
    pub race_count: i32,
    pub win_count: i32,
    pub second_count: i32,
    pub third_count: i32,
    pub history_json: serde_json::Value,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct TrainerEventRecord {
    pub account_id: String,
    pub event_type: String,
    pub event_id: i32,
    pub score: Option<i64>,
    pub rank: Option<i32>,
    pub win_count: Option<i32>,
    pub clear_count: Option<i32>,
    pub details_json: serde_json::Value,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct EventRankingEntry {
    pub region: String,
    pub event_type: String,
    pub event_id: i32,
    pub board_key: String,
    pub viewer_id: i64,
    pub rank: i32,
    pub score: i64,
    pub payload_json: serde_json::Value,
    pub observed_at: DateTime<Utc>,
}

#[derive(Debug, Default, Deserialize)]
pub struct CreateCompanionSessionRequest {
    pub device_name: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct CreateCompanionSessionResponse {
    pub session_id: Uuid,
    pub device_name: String,
    pub token: String,
    pub token_prefix: String,
    pub scopes: Vec<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, FromRow)]
pub struct CompanionSessionSummary {
    pub session_id: Uuid,
    pub device_name: String,
    pub token_prefix: String,
    pub scopes: Vec<String>,
    pub last_used_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Default, Deserialize)]
pub struct ListCompanionSessionsQuery {
    pub include_revoked: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct TrainingRunDerivedEntry {
    pub run_id: Uuid,
    pub schema_version: i16,
    pub luck_summary: serde_json::Value,
    pub race_receipts: serde_json::Value,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Default, Deserialize)]
pub struct EconomyQuery {
    pub region: Option<String>,
    pub days: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct EconomyBalancesRow {
    pub account_id: String,
    pub region: String,
    pub carats_free: Option<i64>,
    pub carats_paid: Option<i64>,
    pub monies: Option<i64>,
    pub support_points: Option<i64>,
    pub friend_points: Option<i64>,
    pub club_points: Option<i64>,
    pub tp: Option<i32>,
    pub max_tp: Option<i32>,
    pub tp_max_recovery_time: Option<i64>,
    pub rp: Option<i32>,
    pub max_rp: Option<i32>,
    pub rp_max_recovery_time: Option<i64>,
    pub fans: Option<i64>,
    pub items_json: serde_json::Value,
    pub observed_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct EconomyDailyRow {
    pub day: chrono::NaiveDate,
    pub carats_free_in: i64,
    pub carats_free_out: i64,
    pub carats_paid_in: i64,
    pub carats_paid_out: i64,
    pub monies_in: i64,
    pub monies_out: i64,
    pub support_points_in: i64,
    pub support_points_out: i64,
    pub friend_points_in: i64,
    pub friend_points_out: i64,
    pub club_points_in: i64,
    pub club_points_out: i64,
    pub tp_used: i64,
    pub tp_recovered: i64,
    pub tp_resets: i32,
    pub tp_resets_carats: i32,
    pub tp_resets_item: i32,
    pub rp_used: i64,
    pub rp_recovered: i64,
    pub rp_resets: i32,
    pub rp_resets_carats: i32,
    pub rp_resets_item: i32,
    pub fans_gained: i64,
    pub items_in_json: serde_json::Value,
    pub items_out_json: serde_json::Value,
    pub carat_deltas_json: serde_json::Value,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct EconomyResponse {
    pub account_id: String,
    pub region: String,
    pub balances: Option<EconomyBalancesRow>,
    pub daily: Vec<EconomyDailyRow>,
}

#[derive(Debug, Deserialize, Default)]
pub struct CareerRaceSetListQuery {
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct CareerRaceSetSummary {
    pub set_id: Uuid,
    pub account_id: String,
    pub is_career_known: bool,
    pub region: String,
    pub recorded_at: DateTime<Utc>,
    pub signed: bool,
    pub replay_ids: Vec<Uuid>,
    pub turns: Vec<i16>,
    pub race_ids: Vec<i32>,
    pub ranks: Vec<i16>,
    pub visibility: String,
    pub redact_trainer: bool,
    pub packed: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct CareerRaceItem {
    pub replay_id: Uuid,
    pub turn: i16,
    pub race_id: i32,
    pub rank: i16,
}

#[derive(Debug, Serialize)]
pub struct CareerRaceSetDetailResponse {
    #[serde(flatten)]
    pub set: CareerRaceSetSummary,
    pub races: Vec<CareerRaceItem>,
}

#[derive(Debug, Serialize)]
pub struct CareerRaceDetailResponse {
    pub set_id: Uuid,
    pub replay_id: Uuid,
    pub account_id: String,
    pub region: String,
    pub turn: Option<i16>,
    pub race_id: Option<i32>,
    pub rank: Option<i16>,
    pub visibility: String,
    pub redact_trainer: bool,
    pub recorded_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sim_status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sim_engine_build: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<serde_json::Value>,
}

#[derive(Debug, Serialize)]
pub struct CareerRaceShareResponse {
    pub set_id: Uuid,
    pub visibility: String,
    pub redact_trainer: bool,
}

#[derive(Debug, Serialize)]
pub struct PublicCareerRaceShareResponse {
    pub set_id: Uuid,
    pub replay_id: Uuid,
    pub account_id: Option<String>,
    pub region: String,
    pub turn: Option<i16>,
    pub race_id: Option<i32>,
    pub rank: Option<i16>,
    pub visibility: String,
    pub redact_trainer: bool,
    pub recorded_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sim_status: Option<String>,
    pub is_owner: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<serde_json::Value>,
}
