//! Request and response types for `GET /api/v4/cm/teams`.

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Default, Deserialize)]
pub struct CmTeamsQuery {
    /// Specific enabled SimData snapshot ID (for example `cm23-2026-12-06`).
    pub snapshot_id: Option<String>,
    /// Campaign / CM slug (for example `cm23`); resolves to the latest enabled snapshot for it.
    #[serde(alias = "cm_id")]
    pub campaign_id: Option<String>,
    /// Game trainer / viewer ID. Required for simulator API keys; optional for signed-in users
    /// (restricted to their own verified linked accounts).
    pub viewer_id: Option<String>,
    /// Whether to join `cm_analytics.simulation_builds` and return full SimData-compatible member
    /// build objects (`true`, default) or lean member stubs (`false`).
    pub include_builds: Option<bool>,
    /// Whether to also check `public.roombot_lobby_teams` for Roombot-captured teams queued for
    /// the next daily run (`true`, default).
    pub include_pending: Option<bool>,
}

/// Public anonymous owner projection matching `/api/simdata/snapshots/{id}/teams`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CmOwner {
    pub id: String,
    pub names: Vec<String>,
}

/// SimData-compatible team projection matching `/api/simdata/snapshots/{id}/teams`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CmTeam {
    pub id: String,
    pub owner: CmOwner,
    pub members: Vec<Value>,
    pub wins: i32,
    pub n: i32,
    pub ci: [f64; 2],
    pub member_wins: Vec<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_today: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub historical: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub benched: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bench_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bench_date: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub evaluated_snapshot_id: Option<String>,
}

/// Roombot-captured team present in `public.roombot_lobby_teams` that has not yet been
/// evaluated and published into `cm_analytics.cm_known_teams` / `simulation_teams`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CmPendingTeam {
    pub signature: String,
    pub viewer_id: String,
    pub first_observed_at: String,
    pub last_observed_at: String,
    pub observation_count: i32,
    pub first_room_id: i64,
    pub members: Vec<Value>,
}

/// Per-linked-account mapping between a real `viewerId` and its anonymous snapshot `ownerKey`,
/// evaluated `teamIds`, and queued Roombot `pendingTeams`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CmAccountTeams {
    pub viewer_id: String,
    pub owner_key: Option<String>,
    pub owner: Option<CmOwner>,
    pub team_ids: Vec<String>,
    pub teams: Vec<CmTeam>,
    pub pending_teams: Vec<CmPendingTeam>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CmTeamsResponse {
    pub snapshot_id: String,
    pub campaign_id: String,
    pub viewer_ids: Vec<String>,
    pub include_builds: bool,
    pub include_pending: bool,
    pub accounts: Vec<CmAccountTeams>,
    pub team_ids: Vec<String>,
    pub teams: Vec<CmTeam>,
    pub pending_teams: Vec<CmPendingTeam>,
}
