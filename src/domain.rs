use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error, PartialEq)]
pub enum SettingsError {
    #[error("enter a size such as 20 MB or 20 MiB")]
    InvalidSize,
    #[error("CRF must be a whole number from 0 to 51")]
    InvalidCrf,
    #[error("fixed frame rate must be 24, 30, or 60 fps")]
    InvalidFrameRate,
    #[error("the size is too small to encode usefully")]
    SizeTooSmall,
    #[error("the size is larger than the configured output limit")]
    SizeTooLarge,
    #[error("invalid timestamp; use seconds or HH:MM:SS[.fraction]")]
    InvalidTimestamp,
    #[error("trim end must be after start and no later than the video duration")]
    InvalidTrim,
    #[error("the requested output-size budget cannot cover container reserve and audio")]
    InsufficientBudget,
    #[error("invalid dimensions or aspect ratio")]
    InvalidDimensions,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RateMode {
    Quality,
    TargetSize,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Resolution {
    Source,
    P1080,
    P720,
    P480,
    P360,
}

impl Resolution {
    pub fn bound(self) -> Option<(u32, u32)> {
        match self {
            Self::Source => None,
            Self::P1080 => Some((1920, 1080)),
            Self::P720 => Some((1280, 720)),
            Self::P480 => Some((854, 480)),
            Self::P360 => Some((640, 360)),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EncoderPreset {
    VeryFast,
    Fast,
    Medium,
    Slow,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FrameRate {
    Fps24,
    Fps30,
    Fps60,
}

impl FrameRate {
    pub const fn as_u32(self) -> u32 {
        match self {
            Self::Fps24 => 24,
            Self::Fps30 => 30,
            Self::Fps60 => 60,
        }
    }
}

pub fn parse_fixed_frame_rate(input: &str) -> Result<FrameRate, SettingsError> {
    match input.trim() {
        "24" => Ok(FrameRate::Fps24),
        "30" => Ok(FrameRate::Fps30),
        "60" => Ok(FrameRate::Fps60),
        _ => Err(SettingsError::InvalidFrameRate),
    }
}

impl EncoderPreset {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::VeryFast => "veryfast",
            Self::Fast => "fast",
            Self::Medium => "medium",
            Self::Slow => "slow",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Settings {
    pub mode: RateMode,
    pub crf: u8,
    #[serde(default)]
    pub frame_rate: Option<FrameRate>,
    pub target_bytes: Option<u64>,
    pub resolution: Resolution,
    pub audio_bitrate_kbps: Option<u16>,
    pub speed: EncoderPreset,
    pub trim_start_ms: Option<u64>,
    pub trim_end_ms: Option<u64>,
    pub delivery_as_document: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            mode: RateMode::Quality,
            crf: 23,
            frame_rate: None,
            target_bytes: None,
            resolution: Resolution::P1080,
            audio_bitrate_kbps: Some(128),
            speed: EncoderPreset::Medium,
            trim_start_ms: None,
            trim_end_ms: None,
            delivery_as_document: false,
        }
    }
}

impl Settings {
    pub fn fast() -> Self {
        Self {
            crf: 24,
            speed: EncoderPreset::VeryFast,
            ..Self::default()
        }
    }

    pub fn smaller() -> Self {
        Self {
            crf: 28,
            resolution: Resolution::P720,
            audio_bitrate_kbps: Some(96),
            ..Self::default()
        }
    }

    pub fn target(target_bytes: u64) -> Self {
        Self {
            mode: RateMode::TargetSize,
            target_bytes: Some(target_bytes),
            ..Self::default()
        }
    }

    pub fn validate(&self, max_output_bytes: u64) -> Result<(), SettingsError> {
        if self.crf > 51 {
            return Err(SettingsError::InvalidCrf);
        }
        match (self.trim_start_ms, self.trim_end_ms) {
            (Some(start), Some(end)) if start < end => {}
            (None, None) => {}
            _ => return Err(SettingsError::InvalidTrim),
        }
        if let Some(audio) = self.audio_bitrate_kbps
            && ![64, 96, 128, 192].contains(&audio)
        {
            return Err(SettingsError::InvalidSize);
        }
        match self.mode {
            RateMode::Quality if self.target_bytes.is_some() => {
                return Err(SettingsError::InvalidSize);
            }
            RateMode::TargetSize => {
                let target = self.target_bytes.ok_or(SettingsError::InvalidSize)?;
                if target < 1_048_576 {
                    return Err(SettingsError::SizeTooSmall);
                }
                if target > max_output_bytes {
                    return Err(SettingsError::SizeTooLarge);
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub fn display_name(&self) -> &'static str {
        match (self.mode, self.crf, self.resolution, self.speed) {
            (RateMode::Quality, 24, Resolution::P1080, EncoderPreset::VeryFast) => "Fast",
            (RateMode::Quality, 28, Resolution::P720, _) => "Smaller file",
            (RateMode::TargetSize, _, _, _) => "Maximum file size",
            _ => "Balanced quality",
        }
    }
}

pub fn parse_crf(input: &str) -> Result<u8, SettingsError> {
    let value = input.trim();
    if value.is_empty() || value.len() > 2 || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(SettingsError::InvalidCrf);
    }
    let crf = value.parse::<u8>().map_err(|_| SettingsError::InvalidCrf)?;
    if crf > 51 {
        return Err(SettingsError::InvalidCrf);
    }
    Ok(crf)
}

pub fn parse_byte_limit(input: &str, max_bytes: u64) -> Result<u64, SettingsError> {
    let compact: String = input
        .chars()
        .filter(|character| !character.is_ascii_whitespace())
        .collect();
    if compact.is_empty() {
        return Err(SettingsError::InvalidSize);
    }
    let split = compact
        .find(|character: char| !character.is_ascii_digit() && character != '.')
        .ok_or(SettingsError::InvalidSize)?;
    let (number, unit) = compact.split_at(split);
    if number.is_empty()
        || number.matches('.').count() > 1
        || number.starts_with('.')
        || number.ends_with('.')
    {
        return Err(SettingsError::InvalidSize);
    }
    let amount: f64 = number.parse().map_err(|_| SettingsError::InvalidSize)?;
    if !amount.is_finite() || amount <= 0.0 {
        return Err(SettingsError::InvalidSize);
    }
    let multiplier: u64 = match unit.to_ascii_lowercase().as_str() {
        "b" | "byte" | "bytes" => 1,
        "kb" => 1_000,
        "kib" => 1_024,
        "mb" => 1_000_000,
        "mib" => 1_048_576,
        "gb" => 1_000_000_000,
        "gib" => 1_073_741_824,
        _ => return Err(SettingsError::InvalidSize),
    };
    let exact = amount * multiplier as f64;
    if !exact.is_finite() || exact > u64::MAX as f64 {
        return Err(SettingsError::InvalidSize);
    }
    let bytes = exact.floor() as u64;
    if bytes < 1_048_576 {
        return Err(SettingsError::SizeTooSmall);
    }
    if bytes > max_bytes {
        return Err(SettingsError::SizeTooLarge);
    }
    Ok(bytes)
}

pub fn parse_timestamp(input: &str) -> Result<u64, SettingsError> {
    let value = input.trim();
    if value.is_empty() || value.starts_with('-') {
        return Err(SettingsError::InvalidTimestamp);
    }
    let parts: Vec<&str> = value.split(':').collect();
    let seconds = match parts.as_slice() {
        [seconds] => seconds
            .parse::<f64>()
            .map_err(|_| SettingsError::InvalidTimestamp)?,
        [minutes, seconds] => {
            let m = minutes
                .parse::<u64>()
                .map_err(|_| SettingsError::InvalidTimestamp)?;
            let s = seconds
                .parse::<f64>()
                .map_err(|_| SettingsError::InvalidTimestamp)?;
            if s >= 60.0 {
                return Err(SettingsError::InvalidTimestamp);
            }
            m as f64 * 60.0 + s
        }
        [hours, minutes, seconds] => {
            let h = hours
                .parse::<u64>()
                .map_err(|_| SettingsError::InvalidTimestamp)?;
            let m = minutes
                .parse::<u32>()
                .map_err(|_| SettingsError::InvalidTimestamp)?;
            let s = seconds
                .parse::<f64>()
                .map_err(|_| SettingsError::InvalidTimestamp)?;
            if m >= 60 || s >= 60.0 {
                return Err(SettingsError::InvalidTimestamp);
            }
            h as f64 * 3600.0 + m as f64 * 60.0 + s
        }
        _ => return Err(SettingsError::InvalidTimestamp),
    };
    if !seconds.is_finite() || seconds < 0.0 || seconds > (u64::MAX / 1000) as f64 {
        return Err(SettingsError::InvalidTimestamp);
    }
    Ok((seconds * 1000.0).round() as u64)
}

pub fn parse_trim_range(input: &str) -> Result<(u64, u64), SettingsError> {
    if input.len() > 64 {
        return Err(SettingsError::InvalidTimestamp);
    }
    let mut parts = input.split_whitespace();
    let start = parse_timestamp(parts.next().ok_or(SettingsError::InvalidTimestamp)?)?;
    let end = parse_timestamp(parts.next().ok_or(SettingsError::InvalidTimestamp)?)?;
    if parts.next().is_some() || start >= end {
        return Err(SettingsError::InvalidTrim);
    }
    Ok((start, end))
}

pub fn validate_trim(
    start_ms: u64,
    end_ms: u64,
    duration_seconds: f64,
) -> Result<f64, SettingsError> {
    if !duration_seconds.is_finite() || duration_seconds <= 0.0 || start_ms >= end_ms {
        return Err(SettingsError::InvalidTrim);
    }
    let duration_ms = duration_seconds * 1000.0;
    if end_ms as f64 > duration_ms {
        return Err(SettingsError::InvalidTrim);
    }
    let end = end_ms as f64 / 1000.0;
    let start = start_ms as f64 / 1000.0;
    if start >= end {
        return Err(SettingsError::InvalidTrim);
    }
    Ok(end - start)
}

pub fn plan_dimensions(
    width: u32,
    height: u32,
    bound: Option<(u32, u32)>,
) -> Result<(u32, u32), SettingsError> {
    if width == 0 || height == 0 {
        return Err(SettingsError::InvalidDimensions);
    }
    let Some((max_width, max_height)) = bound else {
        return Ok((width & !1, height & !1));
    };
    let scale = (max_width as f64 / width as f64)
        .min(max_height as f64 / height as f64)
        .min(1.0);
    let out_width = ((width as f64 * scale).floor() as u32) & !1;
    let out_height = ((height as f64 * scale).floor() as u32) & !1;
    if out_width < 2 || out_height < 2 {
        return Err(SettingsError::InvalidDimensions);
    }
    Ok((out_width, out_height))
}

pub fn effective_target_bytes(target: u64, app_limit: u64, transport_limit: u64) -> u64 {
    target.min(app_limit).min(transport_limit)
}

pub fn target_video_bitrate(
    target_bytes: u64,
    duration_seconds: f64,
    audio_bitrate_bits_per_second: u64,
    overhead_reserve_bytes: u64,
) -> Result<u64, SettingsError> {
    if !duration_seconds.is_finite() || duration_seconds <= 0.0 {
        return Err(SettingsError::InsufficientBudget);
    }
    let available_bytes = target_bytes
        .checked_sub(overhead_reserve_bytes)
        .ok_or(SettingsError::InsufficientBudget)?;
    let total_bits = available_bytes
        .checked_mul(8)
        .ok_or(SettingsError::InsufficientBudget)?;
    let total_bitrate = (total_bits as f64 / duration_seconds).floor();
    if !total_bitrate.is_finite() || total_bitrate < 0.0 || total_bitrate > u64::MAX as f64 {
        return Err(SettingsError::InsufficientBudget);
    }
    let video = (total_bitrate as u64)
        .checked_sub(audio_bitrate_bits_per_second)
        .ok_or(SettingsError::InsufficientBudget)?;
    if video == 0 {
        return Err(SettingsError::InsufficientBudget);
    }
    Ok(video)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_decimal_and_binary_units_without_confusing_them() {
        assert_eq!(parse_byte_limit("20 MB", 30_000_000), Ok(20_000_000));
        assert_eq!(parse_byte_limit("20 MiB", 30_000_000), Ok(20 * 1_048_576));
        assert_eq!(parse_byte_limit("1.5 MB", 2_000_000), Ok(1_500_000));
        assert_eq!(parse_byte_limit("1.5 MiB", 2_000_000), Ok(1_572_864));
    }

    #[test]
    fn rejects_ambiguous_invalid_overflow_and_small_sizes() {
        for input in ["20", "-1 MB", "NaN MB", "1e9 MB", "1..0 MB", "1 TB", "0 MB"] {
            assert!(parse_byte_limit(input, u64::MAX).is_err(), "{input}");
        }
        assert_eq!(
            parse_byte_limit("1 GB", 100),
            Err(SettingsError::SizeTooLarge)
        );
        assert_eq!(
            parse_byte_limit("500 KB", 10_000_000),
            Err(SettingsError::SizeTooSmall)
        );
    }

    #[test]
    fn timestamp_and_trim_boundaries_are_validated() {
        assert_eq!(parse_timestamp("01:02:03.250"), Ok(3_723_250));
        assert_eq!(parse_timestamp("1:59.5"), Ok(119_500));
        assert!(parse_timestamp("1:75").is_err());
        assert!(parse_timestamp("00:60:00").is_err());
        assert_eq!(validate_trim(1_000, 9_000, 9.0), Ok(8.0));
        assert!(validate_trim(1_000, 9_001, 9.0).is_err());
        assert!(validate_trim(9_001, 9_500, 9.0).is_err());
    }

    #[test]
    fn custom_crf_and_trim_replies_are_strictly_bounded() {
        assert_eq!(parse_crf("0"), Ok(0));
        assert_eq!(parse_crf(" 51 "), Ok(51));
        for input in ["", "-1", "+23", "23.0", "1e1", "52", "999"] {
            assert_eq!(parse_crf(input), Err(SettingsError::InvalidCrf), "{input}");
        }
        assert_eq!(parse_trim_range("00:00:02.5 10"), Ok((2_500, 10_000)));
        assert_eq!(parse_trim_range("1 1"), Err(SettingsError::InvalidTrim));
        assert_eq!(parse_trim_range("3 2"), Err(SettingsError::InvalidTrim));
        assert!(parse_trim_range("1").is_err());
        assert!(parse_trim_range("1 2 extra").is_err());
        assert!(parse_trim_range(&"1 ".repeat(40)).is_err());
    }

    #[test]
    fn settings_validate_per_video_invariants_and_read_legacy_json() {
        let settings = Settings {
            crf: 52,
            ..Settings::default()
        };
        assert_eq!(
            settings.validate(50_000_000),
            Err(SettingsError::InvalidCrf)
        );
        let settings = Settings {
            trim_start_ms: Some(2_000),
            ..Settings::default()
        };
        assert_eq!(
            settings.validate(50_000_000),
            Err(SettingsError::InvalidTrim)
        );
        let settings = Settings {
            trim_start_ms: Some(2_000),
            trim_end_ms: Some(1_000),
            ..Settings::default()
        };
        assert_eq!(
            settings.validate(50_000_000),
            Err(SettingsError::InvalidTrim)
        );

        assert_eq!(FrameRate::Fps24.as_u32(), 24);
        assert_eq!(FrameRate::Fps30.as_u32(), 30);
        assert_eq!(FrameRate::Fps60.as_u32(), 60);
        assert_eq!(parse_fixed_frame_rate("24"), Ok(FrameRate::Fps24));
        assert_eq!(parse_fixed_frame_rate("30"), Ok(FrameRate::Fps30));
        assert_eq!(parse_fixed_frame_rate("60"), Ok(FrameRate::Fps60));
        for input in ["", "source", "23", "120", "30.0", "1e1"] {
            assert_eq!(
                parse_fixed_frame_rate(input),
                Err(SettingsError::InvalidFrameRate),
                "{input}"
            );
        }
        let legacy = r#"{"mode":"quality","crf":23,"target_bytes":null,"resolution":"p1080","audio_bitrate_kbps":128,"speed":"medium","trim_start_ms":null,"trim_end_ms":null,"delivery_as_document":false}"#;
        let legacy: Settings =
            serde_json::from_str(legacy).expect("legacy settings remain readable");
        assert_eq!(legacy.frame_rate, None);
    }

    #[test]
    fn resolution_plan_preserves_aspect_no_upscale_and_even_dimensions() {
        assert_eq!(
            plan_dimensions(1920, 1080, Resolution::P720.bound()),
            Ok((1280, 720))
        );
        assert_eq!(
            plan_dimensions(720, 1280, Resolution::P720.bound()),
            Ok((404, 720))
        );
        assert_eq!(
            plan_dimensions(640, 360, Resolution::P1080.bound()),
            Ok((640, 360))
        );
        assert_eq!(plan_dimensions(641, 359, None), Ok((640, 358)));
    }

    #[test]
    fn target_budget_is_checked_and_effective_limit_uses_lowest_cap() {
        assert_eq!(effective_target_bytes(50, 40, 30), 30);
        assert_eq!(
            target_video_bitrate(10_000_000, 10.0, 128_000, 250_000),
            Ok(7_672_000)
        );
        assert!(target_video_bitrate(100_000, 60.0, 192_000, 250_000).is_err());
        assert!(target_video_bitrate(1_000_000, f64::NAN, 0, 10).is_err());
    }
}
