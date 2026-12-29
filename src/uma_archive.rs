//! Reads the compressed `uma_archives.data` column.
//!
//! The workers write the format and document it in
//! `umamoe-workers/crates/umamoe-core/src/uma_archive.rs`: a version byte, then a DEFLATE
//! stream of LEB128 integers stored column by column over all umas of a trainer. The stats
//! and skills are the first columns, so leaderboard rows only ever inflate the start of the
//! stream.

use flate2::bufread::DeflateDecoder;
use std::io::{BufReader, Read};

use crate::models::{
    ArchivedFactor, ArchivedParent, ArchivedSkill, ArchivedSupportCard, ArchivedUma,
};

/// Versions 1 and 2 share the columns. 2 adds the grandparents to the parents.
const UMA_ARCHIVE_VERSIONS: std::ops::RangeInclusive<u8> = 1..=2;
/// Column order: trained_chara_id, scenario_id, speed, stamina, power, guts, wiz.
const COLUMNS_BEFORE_STATS: usize = 2;
const STAT_COLUMNS: usize = 5;
/// From `fans` to `proper_ground_dirt`, then the creation time.
const COLUMNS_BETWEEN_STATS_AND_SKILLS: usize = 17;
/// Far above any real list, so a damaged length cannot allocate much.
const MAX_LIST_LENGTH: usize = 4_096;
/// `factor_extend_array` position of the uma's own sparks. Parents use their position id.
const OWN_SPARKS_POSITION: i32 = 1;

/// What a leaderboard row shows of an archived uma.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchivedStats {
    pub speed: i32,
    pub stamina: i32,
    pub power: i32,
    pub guts: i32,
    pub wiz: i32,
    /// Learned skills as `skill_id * 10 + level`, like Team Stadium members.
    pub skills: Vec<i32>,
}

/// Stats and skills of the uma at `index` in an archive of `uma_count` umas. `None` when the archive has
/// another version or is damaged.
pub fn read_archived_stats(data: &[u8], uma_count: usize, index: usize) -> Option<ArchivedStats> {
    if index >= uma_count {
        return None;
    }
    let mut reader = ArchiveReader::open(data)?;
    reader.skip(COLUMNS_BEFORE_STATS * uma_count + index)?;

    let mut stats = [0_i32; STAT_COLUMNS];
    for (column, stat) in stats.iter_mut().enumerate() {
        if column > 0 {
            reader.skip(uma_count - 1)?;
        }
        *stat = reader.integer()?;
    }
    reader.skip(uma_count - 1 - index)?;

    reader.skip(COLUMNS_BETWEEN_STATS_AND_SKILLS * uma_count)?;
    let skill_ids = reader.id_lists(uma_count)?;
    reader.skip(skill_ids[..index].iter().map(Vec::len).sum())?;
    let skills = skill_ids[index]
        .iter()
        .map(|skill_id| {
            skill_id
                .checked_mul(10)?
                .checked_add(reader.integer()?.min(9))
        })
        .collect::<Option<Vec<i32>>>()?;

    let [speed, stamina, power, guts, wiz] = stats;
    Some(ArchivedStats {
        speed,
        stamina,
        power,
        guts,
        wiz,
        skills,
    })
}

/// Every uma of an archive. `card_ids` and `rank_scores` are the columns stored beside `data`.
/// Spark upgrades are applied, as everywhere else in the API.
pub fn decode_archive(
    card_ids: &[i32],
    rank_scores: &[i32],
    data: &[u8],
) -> Option<Vec<ArchivedUma>> {
    let mut reader = ArchiveReader::open(data)?;
    let mut umas: Vec<ArchivedUma> = card_ids
        .iter()
        .zip(rank_scores)
        .map(|(&card_id, &rank_score)| ArchivedUma {
            card_id,
            rank_score,
            ..ArchivedUma::default()
        })
        .collect();

    macro_rules! read_columns {
        ($($field:ident),+ $(,)?) => {
            $(for uma in &mut umas {
                uma.$field = reader.integer()?;
            })+
        };
    }
    read_columns!(
        trained_chara_id,
        scenario_id,
        speed,
        stamina,
        power,
        guts,
        wiz,
        fans,
        rarity,
        talent_level,
        running_style,
        nickname_id,
        wins,
        proper_distance_short,
        proper_distance_mile,
        proper_distance_middle,
        proper_distance_long,
        proper_running_style_nige,
        proper_running_style_senko,
        proper_running_style_sashi,
        proper_running_style_oikomi,
        proper_ground_turf,
        proper_ground_dirt,
    );
    for uma in &mut umas {
        uma.create_time = create_time(reader.wide_integer()?);
    }

    read_skills(&mut reader, &mut umas)?;
    read_support_cards(&mut reader, &mut umas)?;
    read_races(&mut reader, &mut umas)?;

    for (uma, ids) in umas.iter_mut().zip(reader.id_lists(card_ids.len())?) {
        uma.win_saddle_id_array = ids;
    }
    for (uma, ids) in umas.iter_mut().zip(reader.id_lists(card_ids.len())?) {
        uma.factor_info_array = factors(ids);
    }

    let upgrades = read_spark_upgrades(&mut reader, card_ids.len())?;
    read_parents(&mut reader, &mut umas)?;
    for (uma, upgrades) in umas.iter_mut().zip(&upgrades) {
        apply_spark_upgrades(uma, upgrades);
    }
    Some(umas)
}

struct SparkUpgrade {
    position_id: i32,
    base_factor_id: i32,
    factor_id: i32,
}

fn read_skills(reader: &mut ArchiveReader<'_>, umas: &mut [ArchivedUma]) -> Option<()> {
    let skill_ids = reader.id_lists(umas.len())?;
    for (uma, ids) in umas.iter_mut().zip(skill_ids) {
        uma.skill_array = ids
            .into_iter()
            .map(|skill_id| ArchivedSkill { skill_id, level: 0 })
            .collect();
    }
    for skill in umas.iter_mut().flat_map(|uma| &mut uma.skill_array) {
        skill.level = reader.integer()?;
    }
    Some(())
}

fn read_support_cards(reader: &mut ArchiveReader<'_>, umas: &mut [ArchivedUma]) -> Option<()> {
    for uma in umas.iter_mut() {
        uma.support_card_list = vec![ArchivedSupportCard::default(); reader.length()?];
    }
    for card in umas.iter_mut().flat_map(|uma| &mut uma.support_card_list) {
        card.position = reader.integer()?;
    }
    for card in umas.iter_mut().flat_map(|uma| &mut uma.support_card_list) {
        card.support_card_id = reader.integer()?;
    }
    for card in umas.iter_mut().flat_map(|uma| &mut uma.support_card_list) {
        card.limit_break_count = reader.integer()?;
    }
    Some(())
}

/// Packs every race as `program_id * 100 + placement`, like uploaded veterans. The turns
/// only matter for the order, which the archive already has.
fn read_races(reader: &mut ArchiveReader<'_>, umas: &mut [ArchivedUma]) -> Option<()> {
    let turns = reader.id_lists(umas.len())?;
    for (uma, turns) in umas.iter_mut().zip(&turns) {
        uma.race_results = vec![0; turns.len()];
    }
    for race in umas.iter_mut().flat_map(|uma| &mut uma.race_results) {
        *race = reader.integer()?.checked_mul(100)?;
    }
    for race in umas.iter_mut().flat_map(|uma| &mut uma.race_results) {
        *race = race.checked_add(reader.integer()?.min(99))?;
    }
    Some(())
}

fn read_spark_upgrades(
    reader: &mut ArchiveReader<'_>,
    uma_count: usize,
) -> Option<Vec<Vec<SparkUpgrade>>> {
    reader
        .lengths(uma_count)?
        .into_iter()
        .map(|length| {
            (0..length)
                .map(|_| {
                    Some(SparkUpgrade {
                        position_id: reader.integer()?,
                        base_factor_id: reader.integer()?,
                        factor_id: reader.integer()?,
                    })
                })
                .collect()
        })
        .collect()
}

fn read_parents(reader: &mut ArchiveReader<'_>, umas: &mut [ArchivedUma]) -> Option<()> {
    for uma in umas.iter_mut() {
        uma.succession_chara_array = vec![ArchivedParent::default(); reader.length()?];
    }
    let mut parents: Vec<&mut ArchivedParent> = umas
        .iter_mut()
        .flat_map(|uma| &mut uma.succession_chara_array)
        .collect();
    for parent in &mut parents {
        parent.position_id = reader.integer()?;
    }
    for parent in &mut parents {
        parent.card_id = reader.integer()?;
    }
    for parent in &mut parents {
        parent.rank = reader.integer()?;
    }
    for parent in &mut parents {
        parent.rarity = reader.integer()?;
    }
    for parent in &mut parents {
        parent.talent_level = reader.integer()?;
    }
    // The owner of a borrowed parent is another trainer, so the API leaves the id out.
    reader.skip(parents.len())?;

    let factor_ids = reader.id_lists(parents.len())?;
    let win_saddle_ids = reader.id_lists(parents.len())?;
    for (parent, ids) in parents.iter_mut().zip(factor_ids) {
        parent.factor_info_array = factors(ids);
    }
    for (parent, ids) in parents.iter_mut().zip(win_saddle_ids) {
        parent.win_saddle_id_array = ids;
    }
    Some(())
}

fn factors(ids: Vec<i32>) -> Vec<ArchivedFactor> {
    ids.into_iter()
        .map(|factor_id| ArchivedFactor { factor_id })
        .collect()
}

/// Upgrades may chain (302 to 303 after 301 to 302), so they apply in recorded order.
fn apply_spark_upgrades(uma: &mut ArchivedUma, upgrades: &[SparkUpgrade]) {
    for upgrade in upgrades {
        let sparks = if upgrade.position_id == OWN_SPARKS_POSITION {
            Some(&mut uma.factor_info_array)
        } else {
            uma.succession_chara_array
                .iter_mut()
                .find(|parent| parent.position_id == upgrade.position_id)
                .map(|parent| &mut parent.factor_info_array)
        };

        let spark = sparks.and_then(|sparks| {
            sparks
                .iter_mut()
                .find(|spark| spark.factor_id == upgrade.base_factor_id)
        });
        if let Some(spark) = spark {
            spark.factor_id = upgrade.factor_id;
        }
    }
}

fn create_time(seconds: u64) -> Option<String> {
    let seconds = i64::try_from(seconds).ok().filter(|seconds| *seconds > 0)?;
    chrono::DateTime::from_timestamp(seconds, 0)
        .map(|time| time.format("%Y-%m-%d %H:%M:%S").to_string())
}

struct ArchiveReader<'a> {
    body: BufReader<DeflateDecoder<&'a [u8]>>,
}

impl<'a> ArchiveReader<'a> {
    fn open(data: &'a [u8]) -> Option<Self> {
        let (&version, compressed) = data.split_first()?;
        UMA_ARCHIVE_VERSIONS.contains(&version).then(|| Self {
            body: BufReader::new(DeflateDecoder::new(compressed)),
        })
    }

    fn wide_integer(&mut self) -> Option<u64> {
        let mut value = 0_u64;
        for shift in (0..64).step_by(7) {
            let mut byte = [0_u8];
            self.body.read_exact(&mut byte).ok()?;
            value |= u64::from(byte[0] & 0x7f) << shift;
            if byte[0] & 0x80 == 0 {
                return Some(value);
            }
        }
        None
    }

    fn integer(&mut self) -> Option<i32> {
        i32::try_from(self.wide_integer()?).ok()
    }

    fn skip(&mut self, count: usize) -> Option<()> {
        for _ in 0..count {
            self.wide_integer()?;
        }
        Some(())
    }

    fn length(&mut self) -> Option<usize> {
        usize::try_from(self.integer()?)
            .ok()
            .filter(|length| *length <= MAX_LIST_LENGTH)
    }

    fn lengths(&mut self, count: usize) -> Option<Vec<usize>> {
        (0..count).map(|_| self.length()).collect()
    }

    /// `count` ascending lists, each stored as differences between neighbours.
    fn id_lists(&mut self, count: usize) -> Option<Vec<Vec<i32>>> {
        self.lengths(count)?
            .into_iter()
            .map(|length| {
                let mut id = 0_i32;
                (0..length)
                    .map(|_| {
                        id = id.checked_add(self.integer()?)?;
                        Some(id)
                    })
                    .collect()
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    /// The same files umamoe-workers tests its encoder against.
    const FIXTURE_V1: &str = include_str!("../fixtures/uma_archive_v1.json");
    const FIXTURE_V2: &str = include_str!("../fixtures/uma_archive_v2.json");

    fn read_fixture(file: &str) -> (Value, Vec<u8>) {
        let fixture: Value = serde_json::from_str(file).unwrap();
        let data = hex::decode(fixture["data_hex"].as_str().unwrap()).unwrap();
        (fixture, data)
    }

    fn fixture() -> (Value, Vec<u8>) {
        read_fixture(FIXTURE_V2)
    }

    #[test]
    fn grandparents_are_read_and_missing_in_the_first_version() {
        for (file, expected_positions) in [
            (FIXTURE_V1, vec![10, 20]),
            (FIXTURE_V2, vec![10, 11, 12, 20, 21, 22]),
        ] {
            let (fixture, data) = read_fixture(file);
            let decoded = decode_archive(
                &integers(&fixture["card_ids"]),
                &integers(&fixture["rank_scores"]),
                &data,
            )
            .unwrap();

            let ancestors = &decoded[0].succession_chara_array;
            let positions: Vec<i32> = ancestors.iter().map(|a| a.position_id).collect();
            assert_eq!(positions, expected_positions);
            let expected = &fixture["umas"][0]["succession_chara_array"];
            for (ancestor, expected) in ancestors.iter().zip(expected.as_array().unwrap()) {
                assert_eq!(ancestor.card_id, expected["card_id"]);
                assert_eq!(
                    serde_json::to_value(&ancestor.factor_info_array).unwrap(),
                    expected["factor_info_array"]
                );
                assert_eq!(
                    json!(ancestor.win_saddle_id_array),
                    expected["win_saddle_id_array"]
                );
            }
        }
    }

    fn integers(value: &Value) -> Vec<i32> {
        serde_json::from_value(value.clone()).unwrap()
    }

    #[test]
    fn stats_match_every_uma_of_the_workers_fixture() {
        let (fixture, data) = fixture();
        let umas = fixture["umas"].as_array().unwrap();

        for (index, uma) in umas.iter().enumerate() {
            let stats = read_archived_stats(&data, umas.len(), index).unwrap();

            assert_eq!(stats.speed, uma["speed"]);
            assert_eq!(stats.stamina, uma["stamina"]);
            assert_eq!(stats.power, uma["power"]);
            assert_eq!(stats.guts, uma["guts"]);
            assert_eq!(stats.wiz, uma["wiz"]);

            let skills: Vec<i64> = uma["skill_array"]
                .as_array()
                .unwrap()
                .iter()
                .map(|skill| {
                    skill["skill_id"].as_i64().unwrap() * 10 + skill["level"].as_i64().unwrap()
                })
                .collect();
            assert_eq!(json!(stats.skills), json!(skills));
        }
    }

    #[test]
    fn decoded_umas_match_the_workers_fixture() {
        let (fixture, data) = fixture();
        let decoded = decode_archive(
            &integers(&fixture["card_ids"]),
            &integers(&fixture["rank_scores"]),
            &data,
        )
        .unwrap();

        let expected_umas = fixture["umas"].as_array().unwrap();
        assert_eq!(decoded.len(), expected_umas.len());
        for (uma, expected) in decoded.iter().zip(expected_umas) {
            let actual = serde_json::to_value(uma).unwrap();
            for (field, value) in expected.as_object().unwrap() {
                match field.as_str() {
                    // Checked below: the API reshapes these.
                    "race_result_list"
                    | "factor_info_array"
                    | "factor_extend_array"
                    | "succession_chara_array"
                    | "create_time" => {}
                    _ => assert_eq!(&actual[field], value, "{field}"),
                }
            }
        }

        let upgraded = &decoded[1];
        assert_eq!(upgraded.race_results, [7501, 8703, 9401]);
        assert_eq!(upgraded.create_time.as_deref(), Some("2026-12-01 18:30:05"));
        assert_eq!(
            serde_json::to_value(&upgraded.factor_info_array).unwrap()[0],
            json!({"factor_id": 303}),
            "the upgrade from 302 is applied"
        );
        assert_eq!(decoded[0].factor_info_array[0].factor_id, 302);
        assert_eq!(decoded[2].create_time, None);

        let parent = serde_json::to_value(&decoded[0].succession_chara_array[3]).unwrap();
        assert_eq!(
            parent,
            json!({
                "position_id": 20, "card_id": 101401, "rank": 16, "rarity": 5, "talent_level": 5,
                "factor_info_array": [{"factor_id": 203}, {"factor_id": 1103}],
                "win_saddle_id_array": [10]
            })
        );
    }

    #[test]
    fn unknown_versions_and_damaged_archives_are_rejected() {
        let (fixture, data) = fixture();
        let card_ids = integers(&fixture["card_ids"]);
        let rank_scores = integers(&fixture["rank_scores"]);

        assert_eq!(read_archived_stats(&[], 1, 0), None);
        assert_eq!(read_archived_stats(&[3, 3, 0], 1, 0), None);
        assert_eq!(read_archived_stats(&[1, 0xff, 0xff], 1, 0), None);
        assert!(decode_archive(&card_ids, &rank_scores, &data[..data.len() / 2]).is_none());
    }
}
