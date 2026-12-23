use super::RUNNERS;
use base64::{engine::general_purpose::STANDARD, Engine};
use flate2::read::{GzDecoder, ZlibDecoder};
use std::io::Read;

const MAX_BYTES: u64 = 8 * 1024 * 1024;
const RACE_CLOCK: usize = 4;
const RAW_CLOCK: usize = 27;

pub(super) fn expand(input: &[u8]) -> Option<Vec<u8>> {
    let decoder: Box<dyn Read + '_> = if input.starts_with(&[0x1f, 0x8b]) {
        Box::new(GzDecoder::new(input))
    } else {
        Box::new(ZlibDecoder::new(input))
    };
    let mut expanded = Vec::new();
    decoder
        .take(MAX_BYTES + 1)
        .read_to_end(&mut expanded)
        .ok()?;
    (expanded.len() as u64 <= MAX_BYTES).then_some(expanded)
}

pub(in crate::handlers::companion) struct Finish {
    pub ranks: Vec<u8>,
    pub distance: Option<u32>,
    pub margin_ms: Option<u32>,
    pub average_finish_ms: Option<u32>,
}

pub(super) fn ranks(scenario: &str) -> Option<[u8; RUNNERS]> {
    finish(scenario, RUNNERS)?.ranks.try_into().ok()
}

fn finish_seconds(row: &[u8], offset: usize) -> Option<f32> {
    let time = f32::from_le_bytes(row.get(offset..offset + 4)?.try_into().ok()?);
    (time > 0.0).then_some(time)
}

fn average_finish_ms(records: &[&[u8]]) -> Option<u32> {
    // Match the viewer's per-runner clock without averaging a partial field.
    let total = records.iter().try_fold(0.0_f64, |sum, row| {
        let time = finish_seconds(row, RAW_CLOCK)
            .or_else(|| finish_seconds(row, RACE_CLOCK))
            .filter(|seconds| seconds.is_finite())?;
        Some(sum + f64::from(time))
    })?;
    let mean = (total * 1000.0 / records.len() as f64).round();
    (1.0..=f64::from(u32::MAX))
        .contains(&mean)
        .then_some(mean as u32)
}

fn seconds_gap(records: &[&[u8]], offset: usize) -> Option<u32> {
    let gap = finish_seconds(records.get(1)?, offset)? - finish_seconds(records.first()?, offset)?;
    (0.0..=300.0)
        .contains(&gap)
        .then(|| (gap * 1000.0).round() as u32)
}

fn race_distance(last_frame: &[u8], frame_size: usize, overshoot: f32) -> Option<u32> {
    let mut furthest = 0.0_f32;
    for horse in last_frame.chunks_exact(frame_size) {
        let position = f32::from_le_bytes(horse[..4].try_into().ok()?);
        if !position.is_finite() {
            return None;
        }
        furthest = furthest.max(position);
    }
    let meters = ((f64::from(furthest) - f64::from(overshoot)) / 100.0).round_ties_even() * 100.0;
    (furthest > 0.0 && (800.0..=4000.0).contains(&meters)).then_some(meters as u32)
}

// Global scenarios store zero-based finishing places in gate order after the frame block.
pub(in crate::handlers::companion) fn finish(scenario: &str, count: usize) -> Option<Finish> {
    if !(1..=18).contains(&count) || scenario.len() > (MAX_BYTES as usize).div_ceil(3) * 4 {
        return None;
    }
    let bytes = expand(&STANDARD.decode(scenario).ok()?)?;
    let word = |offset: usize| -> Option<[u8; 4]> {
        bytes.get(offset..offset.checked_add(4)?)?.try_into().ok()
    };
    let read = |offset| {
        usize::try_from(u32::from_le_bytes(word(offset)?))
            .ok()
            .filter(|v| *v <= bytes.len())
    };
    let header = 4 + read(0)?;
    let stride = read(header + 12)?;
    let frame = read(header + 8)?;
    if header < 8 || read(header + 4)? != count || stride < 31 || frame < 12 {
        return None;
    }
    let start = header + 20 + read(header + 16)?;
    let frames = read(start)?;
    let size = read(start + 4)?;
    if !(1..=100_000).contains(&frames) || size < 4 + count * frame {
        return None;
    }
    let end = (start + 8).checked_add(frames.checked_mul(size)?)?;
    let results = end + 4 + read(end)?;
    let rows = bytes.get(results..results + stride * count)?;
    let mut ordered: Vec<&[u8]> = vec![&[]; count];
    let mut ranks = Vec::with_capacity(count);
    for row in rows.chunks_exact(stride) {
        let place = u32::from_le_bytes(row[..4].try_into().ok()?) as usize;
        let slot = ordered.get_mut(place)?;
        if !slot.is_empty() {
            return None;
        }
        *slot = row;
        ranks.push(place as u8 + 1);
    }

    // Use the same clock for first and second. Raw times precede the rounded race clock.
    let margin_ms = seconds_gap(&ordered, RAW_CLOCK).or_else(|| seconds_gap(&ordered, RACE_CLOCK));
    let last = end - size + 4;
    let distance = race_distance(
        &bytes[last..last + count * frame],
        frame,
        f32::from_le_bytes(word(header)?),
    );

    Some(Finish {
        ranks,
        distance,
        margin_ms,
        average_finish_ms: average_finish_ms(&ordered),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn timing(raw: f32, rounded: f32) -> [u8; 31] {
        let mut row = [0; 31];
        row[RAW_CLOCK..RAW_CLOCK + 4].copy_from_slice(&raw.to_le_bytes());
        row[RACE_CLOCK..RACE_CLOCK + 4].copy_from_slice(&rounded.to_le_bytes());
        row
    }

    #[test]
    fn field_average_prefers_each_runners_raw_time_and_rounds_once() {
        let winner = timing(90.12435, 90.1);
        let second = timing(0.0, 90.5);
        let third = timing(91.00035, 91.0);
        let times: [&[u8]; 3] = [&winner, &second, &third];

        assert_eq!(average_finish_ms(&times), Some(90_542));
    }

    #[test]
    fn field_average_requires_a_valid_clock_for_every_runner() {
        let winner = timing(92.0, 92.0);
        let invalid_raw_clock = timing(f32::INFINITY, 92.1);
        assert_eq!(average_finish_ms(&[&winner, &invalid_raw_clock]), None);

        for missing in [0.0, -1.0, f32::NAN, f32::INFINITY, f32::MAX] {
            let second = timing(missing, 0.0);
            assert_eq!(average_finish_ms(&[&winner, &second]), None);
        }
    }

    #[test]
    fn finish_places_must_be_a_permutation() {
        let mut bytes = vec![0u8; 152 + RUNNERS * 31];
        for (offset, value) in [(0, 4u32), (12, 9), (16, 12), (20, 31), (28, 1), (32, 112)] {
            bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
        }
        let encode = |bytes: &[u8]| STANDARD.encode(crate::r2::gzip_bytes(bytes).unwrap());
        for index in 0..RUNNERS {
            bytes[152 + 31 * index] = ((index + 6) % 9) as u8;
        }
        assert_eq!(ranks(&encode(&bytes)), Some([7, 8, 9, 1, 2, 3, 4, 5, 6]));
        bytes[152] = 0;
        assert_eq!(ranks(&encode(&bytes)), None);
        assert_eq!(ranks(&encode(&bytes[..100])), None);
    }
}
