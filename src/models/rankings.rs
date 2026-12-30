use serde::{Deserialize, Serialize};
use sqlx::FromRow;

/// A user's monthly fan ranking with gain and averages
#[derive(Debug, Serialize, Deserialize, FromRow, Clone)]
pub struct UserFanRankingMonthly {
    pub viewer_id: i64,
    pub trainer_name: Option<String>,
    pub shame_score: Option<i32>,
    pub year: i32,
    pub month: i32,
    /// Cumulative fan count at end of month
    pub total_fans: i64,
    /// Fans gained this month (last - first cumulative)
    pub monthly_gain: i64,
    pub active_days: i32,
    /// Average daily fan gain (monthly_gain / active_days)
    pub avg_daily: Option<f64>,
    /// Average daily gain over last 3 days of month
    pub avg_3d: Option<f64>,
    /// Average daily gain over last 7 days of month
    pub avg_7d: Option<f64>,
    /// Average daily gain over the full month (monthly_gain / days_in_month)
    pub avg_monthly: Option<f64>,
    pub rank: i32,
    /// Circle the user was in at end of month
    pub circle_id: Option<i64>,
    pub circle_name: Option<String>,
    /// Circle tier index at that month (1=D, 11=SS)
    pub club_rank: Option<i32>,
    /// Circle tier label at that month (D, D+, C, C+, B, B+, A, A+, S, S+, SS)
    pub club_rank_name: Option<String>,
    /// Cumulative fans at start of next month (daily_fans[1] of M+1)
    pub next_month_start: Option<i64>,
}

/// A user's all-time fan ranking with gain and averages
#[derive(Debug, Serialize, Deserialize, FromRow, Clone)]
pub struct UserFanRankingAlltime {
    pub viewer_id: i64,
    pub trainer_name: Option<String>,
    pub shame_score: Option<i32>,
    /// Latest (current) cumulative fan count
    pub total_fans: i64,
    /// All-time gain (latest - earliest cumulative)
    pub total_gain: i64,
    pub active_days: i32,
    /// Average daily fan gain (total_gain / active_days)
    pub avg_day: Option<f64>,
    /// Total fan gain over last 7 days
    pub avg_week: Option<f64>,
    /// Average monthly gain (total_gain / months_active)
    pub avg_month: Option<f64>,
    /// Legacy rank (same as rank_total_gain)
    pub rank: i32,
    pub rank_total_fans: i32,
    pub rank_total_gain: i32,
    pub rank_avg_day: i32,
    pub rank_avg_week: i32,
    pub rank_avg_month: i32,
    /// User's current circle (most recent month)
    pub circle_id: Option<i64>,
    pub circle_name: Option<String>,
}

/// A user's rolling gain totals with ranks
#[derive(Debug, Serialize, Deserialize, FromRow, Clone)]
pub struct UserFanRankingGains {
    pub viewer_id: i64,
    pub trainer_name: Option<String>,
    pub shame_score: Option<i32>,
    pub gain_3d: i64,
    pub gain_7d: i64,
    pub gain_30d: i64,
    pub rank_3d: i32,
    pub rank_7d: i32,
    pub rank_30d: i32,
    /// User's current circle (most recent data point)
    pub circle_id: Option<i64>,
    pub circle_name: Option<String>,
}

/// Response for monthly rankings endpoint
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct MonthlyRankingsResponse {
    pub rankings: Vec<UserFanRankingMonthly>,
    pub total: i64,
    pub page: i64,
    pub limit: i64,
    pub total_pages: i64,
    pub year: i32,
    pub month: i32,
}

/// Response for all-time rankings endpoint
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct AlltimeRankingsResponse {
    pub rankings: Vec<UserFanRankingAlltime>,
    pub total: i64,
    pub page: i64,
    pub limit: i64,
    pub total_pages: i64,
}

/// Response for gains rankings endpoint
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct GainsRankingsResponse {
    pub rankings: Vec<UserFanRankingGains>,
    pub total: i64,
    pub page: i64,
    pub limit: i64,
    pub total_pages: i64,
    pub sort_by: String,
}

/// One entry of an uma rating leaderboard
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct UmaRanking {
    /// Null together with the name and circle when the trainer hides their profile or veterans
    pub viewer_id: Option<i64>,
    /// Set instead of the viewer id, opens the details at `/umas/anonymous/{anonymous_id}`
    pub anonymous_id: Option<String>,
    pub trainer_name: Option<String>,
    pub circle_id: Option<i64>,
    pub circle_name: Option<String>,
    /// Rank on the board; equal values share a rank
    pub rank: i32,
    /// Outfit (card) of the rated uma
    pub card_id: i32,
    pub rank_score: i32,
    /// Skill points her learned skills cost without discounts, null together with the stats or
    /// while the prices are unknown
    pub effective_sp: Option<i32>,
    /// Stats are null when the archive cannot be read. The details are then unavailable too.
    pub speed: Option<i32>,
    pub stamina: Option<i32>,
    pub power: Option<i32>,
    pub guts: Option<i32>,
    pub wiz: Option<i32>,
    /// Learned skills as skill_id * 10 + level, null together with the stats
    pub skills: Option<Vec<i32>>,
}

/// Response for uma rating leaderboards
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct UmaRankingsResponse {
    pub rankings: Vec<UmaRanking>,
    pub total: i64,
    pub page: i64,
    pub limit: i64,
    pub total_pages: i64,
    /// Outfit the board ranks, or null for the global board
    pub card_id: Option<i32>,
    /// When the leaderboards were last updated
    pub refreshed_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// One archived uma with everything the archive keeps, under the field names of uploaded
/// veterans so clients can treat both alike
#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct ArchivedUma {
    pub card_id: i32,
    pub rank_score: i32,
    pub trained_chara_id: i32,
    pub scenario_id: i32,
    pub create_time: Option<String>,
    pub speed: i32,
    pub stamina: i32,
    pub power: i32,
    pub guts: i32,
    pub wiz: i32,
    pub fans: i32,
    pub rarity: i32,
    pub talent_level: i32,
    pub running_style: i32,
    pub nickname_id: i32,
    pub wins: i32,
    pub proper_distance_short: i32,
    pub proper_distance_mile: i32,
    pub proper_distance_middle: i32,
    pub proper_distance_long: i32,
    pub proper_running_style_nige: i32,
    pub proper_running_style_senko: i32,
    pub proper_running_style_sashi: i32,
    pub proper_running_style_oikomi: i32,
    pub proper_ground_turf: i32,
    pub proper_ground_dirt: i32,
    pub skill_array: Vec<ArchivedSkill>,
    pub support_card_list: Vec<ArchivedSupportCard>,
    /// Every race she ran as program_id * 100 + placement
    pub race_results: Vec<i32>,
    pub win_saddle_id_array: Vec<i32>,
    pub factor_info_array: Vec<ArchivedFactor>,
    /// The parents at positions 10 and 20, their parents at 11, 12 and 21, 22
    pub succession_chara_array: Vec<ArchivedParent>,
}

#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct ArchivedSkill {
    pub skill_id: i32,
    pub level: i32,
}

#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct ArchivedSupportCard {
    pub position: i32,
    pub support_card_id: i32,
    pub limit_break_count: i32,
}

#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct ArchivedFactor {
    pub factor_id: i32,
}

#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct ArchivedParent {
    pub position_id: i32,
    pub card_id: i32,
    pub rank: i32,
    pub rarity: i32,
    pub talent_level: i32,
    pub factor_info_array: Vec<ArchivedFactor>,
    pub win_saddle_id_array: Vec<i32>,
}
