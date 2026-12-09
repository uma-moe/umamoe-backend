use serde::{Deserialize, Deserializer, Serialize};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, sqlx::Type)]
#[serde(rename_all = "lowercase")]
#[sqlx(type_name = "varchar", rename_all = "lowercase")]
pub enum Region {
    #[default]
    Global,
    Jp,
}

impl<'de> Deserialize<'de> for Region {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "global" => Ok(Self::Global),
            "jp" => Ok(Self::Jp),
            _ => Err(serde::de::Error::custom("region must be 'global' or 'jp'")),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct RegionParam {
    #[serde(default)]
    pub region: Region,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn region_deserializes_case_insensitively_and_defaults_blank_to_global() {
        for (raw, expected) in [
            ("\"\"", Region::Global),
            ("\"  \"", Region::Global),
            ("\"global\"", Region::Global),
            ("\"GLOBAL\"", Region::Global),
            ("\" Global \"", Region::Global),
            ("\"jp\"", Region::Jp),
            ("\"JP\"", Region::Jp),
            ("\" Jp \"", Region::Jp),
        ] {
            let parsed: Region = serde_json::from_str(raw).unwrap();
            assert_eq!(parsed, expected);
        }
        assert!(serde_json::from_str::<Region>("\"kr\"").is_err());
    }
}
