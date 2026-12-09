use thiserror::Error;

#[derive(Debug, Error)]
pub enum AppError {
    #[error("unsupported_input")]
    UnsupportedInput,
    #[error("input_too_large")]
    InputTooLarge,
    #[error("work_disk_full")]
    WorkDiskFull,
    #[error("invalid_media")]
    InvalidMedia,
    #[error("resource_limit")]
    ResourceLimit,
    #[error("encoder_unavailable")]
    EncoderUnavailable,
    #[error("encode_failed")]
    EncodeFailed,
    #[error("output_invalid")]
    OutputInvalid,
    #[error("cancelled")]
    Cancelled,
    #[error("database_error")]
    Database,
    #[error("telegram_error")]
    Telegram,
    #[error("timed_out")]
    Timeout,
}

impl AppError {
    pub fn user_message(&self) -> &'static str {
        match self {
            Self::UnsupportedInput => {
                "I couldn't read that video format. Please send an MP4, MOV, MKV, WebM, or AVI video."
            }
            Self::InputTooLarge => {
                "That video is over this bot's current input limit. Send a smaller file or ask the operator about the configured limit."
            }
            Self::WorkDiskFull => {
                "The bot's working storage is temporarily full. Try again later or contact the bot operator."
            }
            Self::InvalidMedia => {
                "This file doesn't contain a valid supported video stream. Try another video."
            }
            Self::ResourceLimit => {
                "This video exceeds the bot's configured duration, dimensions, or resource limits. Try a shorter or smaller source."
            }
            Self::EncoderUnavailable => {
                "The server is missing a required FFmpeg H.264/AAC capability. Please contact the bot operator."
            }
            Self::EncodeFailed => {
                "Compression failed without sending a partial file. Try a smaller resolution or a shorter clip."
            }
            Self::OutputInvalid => {
                "The compressed file did not pass validation, so it wasn't sent. Please try different settings."
            }
            Self::Cancelled => "Compression was cancelled. The working copy will be removed.",
            Self::Database => "I couldn't safely save this request. Please try again later.",
            Self::Telegram => {
                "Telegram couldn't complete the transfer. Please resend the video or try again later."
            }
            Self::Timeout => {
                "Processing took longer than the configured limit and was stopped. Try a shorter clip."
            }
        }
    }
}
