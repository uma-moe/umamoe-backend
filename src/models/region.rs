use serde::{Deserialize, Serialize};

/// The game server a row belongs to. Stored as `'global'` or `'jp'`, the same values the
/// `region` CHECK constraints allow. A Global and a JP account can share an id, so inventory
/// and plan lookups filter on it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[serde(rename_all = "lowercase")]
#[sqlx(type_name = "varchar", rename_all = "lowercase")]
pub enum Region {
    #[default]
    Global,
    Jp,
}

/// `?region=` on inventory routes. Leaving it out means Global.
#[derive(Debug, Default, Deserialize)]
pub struct RegionParam {
    #[serde(default)]
    pub region: Region,
}
