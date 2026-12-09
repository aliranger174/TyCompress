use std::{path::Path, time::Duration};

use anyhow::{Context, Result, bail};
use teloxide::{
    dispatching::{UpdateFilterExt, UpdateHandler},
    prelude::*,
    types::{BotCommand, ForceReply, InlineKeyboardButton, InlineKeyboardMarkup},
};
use tracing::warn;

use crate::{
    config::TelegramApiMode,
    domain::{
        EncoderPreset, FrameRate, RateMode, Resolution, Settings, parse_byte_limit, parse_crf,
        parse_fixed_frame_rate, parse_trim_range, validate_trim,
    },
    error::AppError,
    jobs::{self, AppState},
    media::{self, Probe},
    storage::{Draft, DraftAdmission},
};

const ACTION_TTL: Duration = Duration::from_secs(24 * 60 * 60);

pub fn schema() -> UpdateHandler<anyhow::Error> {
    dptree::entry()
        .branch(Update::filter_message().endpoint(handle_message))
        .branch(Update::filter_callback_query().endpoint(handle_callback))
}

pub async fn register_commands(bot: &Bot) -> Result<()> {
    bot.set_my_commands([
        BotCommand::new("start", "Start TyCompress"),
        BotCommand::new("help", "How to submit and compress videos"),
        BotCommand::new("settings", "View or change defaults"),
        BotCommand::new("presets", "Manage your personal presets"),
        BotCommand::new("status", "View your drafts and jobs"),
        BotCommand::new("cancel", "Cancel one of your jobs"),
        BotCommand::new("privacy", "Privacy and data deletion"),
    ])
    .await
    .context("Telegram could not register bot commands")?;
    Ok(())
}

async fn handle_message(bot: Bot, message: Message, state: AppState) -> Result<()> {
    let Some(sender) = message.from.as_ref() else {
        return Ok(());
    };
    let Ok(owner_id) = i64::try_from(sender.id.0) else {
        warn!("Telegram user identifier is outside SQLite's signed integer range");
        return Ok(());
    };
    let chat_id = message.chat.id.0;
    if !message.chat.is_private() {
        let link = format!(
            "https://t.me/{}?start=compress",
            state.bot_username.as_str()
        );
        let _ = bot
            .send_message(
                message.chat.id,
                format!("Please send videos in a private chat: {link}"),
            )
            .await;
        return Ok(());
    }

    if let Some(text) = message.text() {
        if text.starts_with('/') {
            return command(&bot, &message, &state, owner_id, text).await;
        }
        if let Some(reply) = message.reply_to_message() {
            if let Ok(Some(draft)) = state
                .store
                .pending_size_draft(owner_id, chat_id, reply.id.0)
                .await
            {
                return receive_prompt_reply(&bot, &state, &message, draft, reply, text).await;
            }
        }
    }

    if let Some((file_id, unique_id, byte_size, file_name, supported_hint)) = submission(&message) {
        if !supported_hint {
            bot.send_message(message.chat.id, "That document doesn't look like a video. Send a video or a document with an MP4, MOV, MKV, WebM, or AVI file. Video notes and animations aren't supported yet.").await?;
            return Ok(());
        }
        let known_size = u64::from(byte_size);
        if known_size > state.config.max_input_bytes
            || known_size > state.config.telegram_download_limit_bytes
        {
            bot.send_message(message.chat.id, AppError::InputTooLarge.user_message())
                .await?;
            return Ok(());
        }
        let file_name = sanitize_display_name(&file_name);
        let expires = crate::storage::now().saturating_add(
            i64::try_from(state.config.draft_retention.as_secs()).unwrap_or(i64::MAX),
        );
        let admission = state
            .store
            .admit_draft(
                owner_id,
                chat_id,
                message.id.0,
                &file_id,
                Some(&unique_id),
                &file_name,
                expires,
                state.config.max_drafts_per_user,
                state.config.max_queue,
            )
            .await?;
        let draft = match admission {
            DraftAdmission::Created(draft) => draft,
            DraftAdmission::Duplicate(_) => {
                bot.send_message(
                    message.chat.id,
                    "I already have this submission. Use /status to find its draft.",
                )
                .await?;
                return Ok(());
            }
            DraftAdmission::AtCapacity => {
                bot.send_message(message.chat.id, "You or the service already have the maximum number of active drafts and jobs. Finish or cancel one, then try again.").await?;
                return Ok(());
            }
        };
        if let Err(error) = state
            .disk_budget
            .try_reserve_job(&draft.id, state.config.max_input_bytes)
        {
            warn!(draft_id = %draft.id, %error, "work-disk admission rejected incoming video");
            state
                .store
                .set_failed(&draft.id, draft.owner_id, "work_disk_full")
                .await?;
            bot.send_message(message.chat.id, AppError::WorkDiskFull.user_message())
                .await?;
            return Ok(());
        }
        if let Err(error) = bot
            .send_message(
                message.chat.id,
                format!(
                    "Received {file_name} ({}). Checking it now; compression won't start until you confirm.",
                    jobs::human_bytes(known_size)
                ),
            )
            .await
        {
            let _ = state
                .store
                .set_failed(&draft.id, draft.owner_id, "acknowledgement_failed")
                .await;
            if let Err(cleanup_error) = jobs::cleanup_job_files(&state, &draft.id).await {
                warn!(draft_id = %draft.id, %cleanup_error, "could not release disk reservation after acknowledgement failure");
            }
            return Err(error.into());
        }
        let bot_clone = bot.clone();
        let state_clone = state.clone();
        let _ = state.cancellation_receiver(&draft.id);
        tokio::spawn(async move {
            jobs::ingest(bot_clone, state_clone, draft).await;
        });
        return Ok(());
    }

    if message.video_note().is_some() || message.animation().is_some() {
        bot.send_message(message.chat.id, "Video notes and animations aren't supported. Send a Telegram video or a document containing an MP4, MOV, MKV, WebM, or AVI video.").await?;
        return Ok(());
    }
    if message.text().is_some() {
        bot.send_message(message.chat.id, "Send a supported video, or use /help. To enter a size, reply directly to the bot's size prompt.").await?;
    } else if message.document().is_some() || message.photo().is_some() || message.audio().is_some()
    {
        bot.send_message(message.chat.id, "I can compress video files sent as a video or document. Video notes, animations, photos, and audio-only files aren't supported.").await?;
    }
    Ok(())
}

fn submission(message: &Message) -> Option<(String, String, u32, String, bool)> {
    if let Some(video) = message.video() {
        return Some((
            video.file.id.to_string(),
            video.file.unique_id.to_string(),
            video.file.size,
            video.file_name.clone().unwrap_or_else(|| "video".into()),
            true,
        ));
    }
    let document = message.document()?;
    let name = document.file_name.clone().unwrap_or_else(|| "video".into());
    let lower = name.to_ascii_lowercase();
    let extension_allowed = [".mp4", ".mov", ".mkv", ".webm", ".avi"]
        .iter()
        .any(|extension| lower.ends_with(extension));
    let mime_video = document
        .mime_type
        .as_ref()
        .is_some_and(|mime| mime.type_().as_str() == "video");
    Some((
        document.file.id.to_string(),
        document.file.unique_id.to_string(),
        document.file.size,
        name,
        mime_video || extension_allowed,
    ))
}

async fn command(
    bot: &Bot,
    message: &Message,
    state: &AppState,
    owner_id: i64,
    text: &str,
) -> Result<()> {
    let mut words = text.split_whitespace();
    let command = words
        .next()
        .unwrap_or_default()
        .split('@')
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    let args: Vec<&str> = words.collect();
    match command.as_str() {
        "/start" => {
            bot.send_message(message.chat.id, "Welcome to TyCompress. Send a video or video document and I'll inspect it first. Choose your settings, review the plan, then press Compress; nothing is encoded before you confirm. Try /help for supported inputs and limits.").await?;
        }
        "/help" => {
            let transport = match state.config.telegram_api_mode {
                TelegramApiMode::Cloud => {
                    "Cloud Bot API limits are 20 MB per download and 50 MB per upload."
                }
                TelegramApiMode::Local => {
                    "The local Bot API supports downloads without a size limit and uploads up to 2,000 MB."
                }
            };
            bot.send_message(message.chat.id, format!("Send an MP4, MOV, MKV, WebM, or AVI video up to {}. Quality mode uses H.264 CRF 23 by default; each draft can choose CRF 0–51, source timing or fixed 24/30/60 fps, and a start/end trim. Size mode treats the selected limit as a maximum and may retry a bounded number of two-pass encodes. CRF size and ETA are estimates, not guarantees. The bot uses H.264/AAC and MP4, omits subtitles and extra metadata, and rejects HDR and interlaced video. Video notes and animations aren't supported. {transport} This bot's output cap is {}.", jobs::human_bytes(state.config.max_input_bytes), jobs::human_bytes(state.config.max_output_bytes))).await?;
        }
        "/settings" => settings_command(bot, message, state, owner_id, &args).await?,
        "/presets" => presets_command(bot, message, state, owner_id, &args).await?,
        "/status" => status_command(bot, message, state, owner_id).await?,
        "/cancel" => cancel_command(bot, message, state, owner_id).await?,
        "/privacy" => privacy_command(bot, message, state, owner_id).await?,
        _ => {
            bot.send_message(
                message.chat.id,
                "I don't recognize that command. Try /help.",
            )
            .await?;
        }
    }
    Ok(())
}

async fn settings_command(
    bot: &Bot,
    message: &Message,
    state: &AppState,
    owner_id: i64,
    args: &[&str],
) -> Result<()> {
    let current = state.store.default_settings(owner_id).await?;
    if let Some(choice) = args.first() {
        let mut settings = match choice.to_ascii_lowercase().as_str() {
            "fast" => Settings::fast(),
            "balanced" => Settings::default(),
            "smaller" => Settings::smaller(),
            _ => {
                bot.send_message(message.chat.id, "Use /settings fast, /settings balanced, or /settings smaller. For per-video settings, send a video and use its buttons.").await?;
                return Ok(());
            }
        };
        // Defaults are for future submissions; don't carry per-video trim, selected stream, or size choices.
        settings.trim_start_ms = None;
        settings.trim_end_ms = None;
        state
            .store
            .save_default_settings(owner_id, &settings)
            .await?;
        bot.send_message(
            message.chat.id,
            format!(
                "Future videos will use {}: CRF {}, {}, {}.",
                settings.display_name(),
                settings.crf,
                settings.speed.as_str(),
                resolution_label(settings.resolution)
            ),
        )
        .await?;
    } else {
        bot.send_message(message.chat.id, format!("Your default for future videos is {} (CRF {}, {}, {}). Change it with /settings fast, /settings balanced, or /settings smaller. Per-video controls are shown after inspection.", current.display_name(), current.crf, current.speed.as_str(), resolution_label(current.resolution))).await?;
    }
    Ok(())
}

async fn presets_command(
    bot: &Bot,
    message: &Message,
    state: &AppState,
    owner_id: i64,
    args: &[&str],
) -> Result<()> {
    if let Some(action) = args.first().copied() {
        match action {
            "save" if args.len() >= 2 => {
                let name = args[1..].join(" ");
                let settings = state.store.default_settings(owner_id).await?;
                state.store.save_preset(owner_id, &name, &settings).await?;
                bot.send_message(
                    message.chat.id,
                    format!("Saved preset “{}”.", sanitize_display_name(&name)),
                )
                .await?;
            }
            "rename" if args.len() >= 3 => {
                if state
                    .store
                    .rename_preset(owner_id, args[1], &args[2..].join(" "))
                    .await?
                {
                    bot.send_message(message.chat.id, "Preset renamed.").await?;
                } else {
                    bot.send_message(message.chat.id, "I couldn't find that preset.")
                        .await?;
                }
            }
            "delete" if args.len() == 2 => {
                let removed = state.store.delete_preset(owner_id, args[1]).await?;
                bot.send_message(
                    message.chat.id,
                    if removed {
                        "Preset deleted."
                    } else {
                        "I couldn't find that preset."
                    },
                )
                .await?;
            }
            "apply" if args.len() == 2 => {
                match state.store.apply_preset(owner_id, args[1]).await? {
                    Some(settings) => {
                        settings
                            .validate(state.config.max_output_bytes)
                            .map_err(anyhow::Error::msg)?;
                        state
                            .store
                            .save_default_settings(owner_id, &settings)
                            .await?;
                        bot.send_message(
                            message.chat.id,
                            "Preset applied as the default for future videos.",
                        )
                        .await?;
                    }
                    None => {
                        bot.send_message(message.chat.id, "I couldn't find that preset.")
                            .await?;
                    }
                }
            }
            _ => {
                bot.send_message(message.chat.id, "Commands: /presets save NAME, /presets apply ID, /presets rename ID NEW_NAME, or /presets delete ID.").await?;
            }
        }
        return Ok(());
    }
    let presets = state.store.list_presets(owner_id).await?;
    if presets.is_empty() {
        bot.send_message(message.chat.id, "You haven't saved any presets. Set a default with /settings, then use /presets save NAME. You can keep up to five.").await?;
        return Ok(());
    }
    let lines: Vec<String> = presets
        .iter()
        .map(|preset| {
            format!(
                "{} — {} (ID {})",
                sanitize_display_name(&preset.name),
                preset.settings.display_name(),
                preset.id
            )
        })
        .collect();
    bot.send_message(message.chat.id, format!("Your presets:\n{}\nUse /presets apply ID, rename ID NEW_NAME, or delete ID. Saved presets also appear on a draft's settings menu.", lines.join("\n"))).await?;
    Ok(())
}

async fn status_command(
    bot: &Bot,
    message: &Message,
    state: &AppState,
    owner_id: i64,
) -> Result<()> {
    let drafts = state.store.active_drafts(owner_id, 10).await?;
    if drafts.is_empty() {
        bot.send_message(message.chat.id, "You have no active drafts or jobs.")
            .await?;
        return Ok(());
    }
    let text = drafts
        .iter()
        .map(|draft| {
            format!(
                "{} — {} ({})",
                sanitize_display_name(&draft.display_name),
                draft.status,
                &draft.id[..8.min(draft.id.len())]
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    let mut rows = Vec::new();
    for draft in &drafts {
        let token = state
            .store
            .create_callback(draft, "cancel", ACTION_TTL)
            .await?;
        rows.push(vec![InlineKeyboardButton::callback(
            format!("Cancel {}", sanitize_display_name(&draft.display_name)),
            token,
        )]);
    }
    bot.send_message(message.chat.id, format!("Your active work:\n{text}"))
        .reply_markup(InlineKeyboardMarkup::new(rows))
        .await?;
    Ok(())
}

async fn cancel_command(
    bot: &Bot,
    message: &Message,
    state: &AppState,
    owner_id: i64,
) -> Result<()> {
    let drafts = state.store.active_drafts(owner_id, 10).await?;
    if drafts.is_empty() {
        bot.send_message(
            message.chat.id,
            "You have no active drafts or jobs to cancel.",
        )
        .await?;
        return Ok(());
    }
    let mut rows = Vec::new();
    for draft in &drafts {
        let token = state
            .store
            .create_callback(draft, "cancel", ACTION_TTL)
            .await?;
        rows.push(vec![InlineKeyboardButton::callback(
            format!(
                "Cancel {} ({})",
                sanitize_display_name(&draft.display_name),
                draft.status
            ),
            token,
        )]);
    }
    bot.send_message(message.chat.id, "Choose one of your own drafts or jobs to cancel. If delivery already completed, Telegram can't retract it.").reply_markup(InlineKeyboardMarkup::new(rows)).await?;
    Ok(())
}

async fn privacy_command(
    bot: &Bot,
    message: &Message,
    state: &AppState,
    owner_id: i64,
) -> Result<()> {
    let text = format!(
        "Videos are processed on the operator's server with FFmpeg. Working media is removed after delivery, cancellation, or failure. Draft and job records expire after {} hours. Your defaults and up to five named presets are saved in SQLite until you delete them. Telegram may retain copies you sent or received; deleting the bot's working copy doesn't delete Telegram's copies. Ordinary bot chats are not end-to-end encrypted.",
        state.config.draft_retention.as_secs() / 3600
    );
    let token = state
        .store
        .create_user_action(
            owner_id,
            message.chat.id.0,
            "delete_saved_data",
            Duration::from_secs(300),
        )
        .await?;
    let markup = InlineKeyboardMarkup::new([vec![InlineKeyboardButton::callback(
        "Delete my saved data",
        token,
    )]]);
    bot.send_message(message.chat.id, text)
        .reply_markup(markup)
        .await?;
    Ok(())
}

async fn receive_prompt_reply(
    bot: &Bot,
    state: &AppState,
    message: &Message,
    draft: Draft,
    prompt: &Message,
    text: &str,
) -> Result<()> {
    let prompt_text = prompt.text().unwrap_or_default();
    if prompt_text.starts_with("CRF prompt:") {
        let crf = match parse_crf(text) {
            Ok(crf) => crf,
            Err(error) => {
                bot.send_message(
                    message.chat.id,
                    format!(
                        "{error} Reply to the CRF prompt with one whole number, or use /cancel and choose this draft."
                    ),
                )
                .await?;
                return Ok(());
            }
        };
        let mut settings = draft.settings.clone();
        settings.crf = crf;
        persist_draft_settings(bot, state, &draft, settings).await?;
        return Ok(());
    }
    if prompt_text.starts_with("FPS prompt:") {
        let frame_rate = match parse_fixed_frame_rate(text) {
            Ok(frame_rate) => frame_rate,
            Err(error) => {
                bot.send_message(
                    message.chat.id,
                    format!(
                        "{error} Reply with 24, 30, or 60, or use /cancel and choose this draft."
                    ),
                )
                .await?;
                return Ok(());
            }
        };
        let mut settings = draft.settings.clone();
        settings.frame_rate = Some(frame_rate);
        persist_draft_settings(bot, state, &draft, settings).await?;
        return Ok(());
    }
    if prompt_text.starts_with("Trim prompt:") {
        let (start_ms, end_ms) = match parse_trim_range(text) {
            Ok(range) => range,
            Err(error) => {
                bot.send_message(message.chat.id, format!("{error} Reply to the trim prompt with exactly a start and end timestamp, or use /cancel and choose this draft.")).await?;
                return Ok(());
            }
        };
        let probe = load_probe(&draft)?;
        if let Err(error) = validate_trim(start_ms, end_ms, probe.duration_seconds()?) {
            bot.send_message(message.chat.id, format!("{error} Check the source duration shown in the settings and reply again, or use /cancel and choose this draft.")).await?;
            return Ok(());
        }
        let mut settings = draft.settings.clone();
        settings.trim_start_ms = Some(start_ms);
        settings.trim_end_ms = Some(end_ms);
        persist_draft_settings(bot, state, &draft, settings).await?;
        return Ok(());
    }
    receive_target_size(bot, state, message, draft, text).await
}

async fn persist_draft_settings(
    bot: &Bot,
    state: &AppState,
    draft: &Draft,
    settings: Settings,
) -> Result<()> {
    settings
        .validate(
            state
                .config
                .max_output_bytes
                .min(state.config.telegram_upload_limit_bytes),
        )
        .map_err(anyhow::Error::msg)?;
    let updated = state
        .store
        .set_settings(&draft.id, draft.owner_id, &settings)
        .await?;
    send_draft_controls(bot, state, &updated).await
}

async fn send_draft_prompt(bot: &Bot, state: &AppState, draft: &Draft, text: &str) -> Result<()> {
    let prompt = bot
        .send_message(ChatId(draft.chat_id), text)
        .reply_markup(ForceReply::new())
        .await?;
    state
        .store
        .set_prompt(
            &draft.id,
            draft.owner_id,
            "awaiting_size",
            Some(prompt.id.0),
        )
        .await?;
    Ok(())
}

async fn receive_target_size(
    bot: &Bot,
    state: &AppState,
    message: &Message,
    draft: Draft,
    text: &str,
) -> Result<()> {
    let bytes = match parse_byte_limit(
        text,
        state
            .config
            .max_output_bytes
            .min(state.config.telegram_upload_limit_bytes),
    ) {
        Ok(bytes) => bytes,
        Err(error) => {
            bot.send_message(message.chat.id, format!("{} Please reply to the size prompt with a value like 20 MB or 20 MiB, or use /cancel and choose this draft.", error)).await?;
            return Ok(());
        }
    };
    let mut settings = draft.settings.clone();
    settings.mode = RateMode::TargetSize;
    settings.target_bytes = Some(bytes);
    bot.send_message(message.chat.id, format!("Maximum file size parsed as {} bytes ({}). This is an upper bound, not a promise the video can meet it at these settings.", bytes, jobs::human_bytes(bytes))).await?;
    persist_draft_settings(bot, state, &draft, settings).await?;
    Ok(())
}

pub async fn send_draft_controls(bot: &Bot, state: &AppState, draft: &Draft) -> Result<()> {
    let probe = load_probe(draft)?;
    let mut rows: Vec<Vec<InlineKeyboardButton>> = Vec::new();
    let mut presets = vec![
        ("Fast".to_owned(), "preset_fast".to_owned()),
        ("Balanced".to_owned(), "preset_balanced".to_owned()),
        ("Smaller file".to_owned(), "preset_smaller".to_owned()),
    ];
    for preset in state.store.list_presets(draft.owner_id).await? {
        presets.push((preset.name, format!("preset_saved:{}", preset.id)));
    }
    let mut preset_row = Vec::new();
    for (label, action) in presets.iter().take(4) {
        preset_row.push(button(state, draft, label, action).await?);
    }
    rows.push(preset_row);
    rows.push(vec![
        button(state, draft, "Maximum size…", "target_prompt").await?,
        button(state, draft, "Quality mode", "quality_mode").await?,
        button(
            state,
            draft,
            "Delivery: file",
            if draft.settings.delivery_as_document {
                "delivery_video"
            } else {
                "delivery_document"
            },
        )
        .await?,
    ]);
    rows.push(vec![
        button(
            state,
            draft,
            if draft.settings.crf == 18 {
                "CRF 18 ✓"
            } else {
                "CRF 18"
            },
            "crf_18",
        )
        .await?,
        button(
            state,
            draft,
            if draft.settings.crf == 23 {
                "CRF 23 ✓"
            } else {
                "CRF 23"
            },
            "crf_23",
        )
        .await?,
        button(
            state,
            draft,
            if draft.settings.crf == 28 {
                "CRF 28 ✓"
            } else {
                "CRF 28"
            },
            "crf_28",
        )
        .await?,
        button(state, draft, "Custom CRF…", "crf_prompt").await?,
    ]);
    rows.push(vec![
        button(state, draft, "Source FPS", "fps_source").await?,
        button(state, draft, "24 fps", "fps_24").await?,
        button(state, draft, "30 fps", "fps_30").await?,
        button(state, draft, "60 fps", "fps_60").await?,
        button(state, draft, "Custom FPS…", "fps_prompt").await?,
    ]);
    rows.push(vec![
        button(state, draft, "Set trim…", "trim_prompt").await?,
        button(state, draft, "Clear trim", "trim_clear").await?,
    ]);
    rows.push(vec![
        button(state, draft, "Source", "resolution_source").await?,
        button(state, draft, "1080p", "resolution_1080").await?,
        button(state, draft, "720p", "resolution_720").await?,
        button(state, draft, "480p", "resolution_480").await?,
        button(state, draft, "360p", "resolution_360").await?,
    ]);
    rows.push(vec![
        button(state, draft, "Mute", "audio_mute").await?,
        button(state, draft, "64k", "audio_64").await?,
        button(state, draft, "96k", "audio_96").await?,
        button(state, draft, "128k", "audio_128").await?,
    ]);
    rows.push(vec![
        button(state, draft, "Very fast", "speed_veryfast").await?,
        button(state, draft, "Medium", "speed_medium").await?,
        button(state, draft, "Slow", "speed_slow").await?,
    ]);
    rows.push(vec![
        button(state, draft, "Compress", "confirm").await?,
        button(state, draft, "Cancel draft", "cancel").await?,
    ]);
    let (planned_w, planned_h) = media::planned_dimensions(&probe, &draft.settings)?;
    let effective_duration = media::selected_duration(&probe, &draft.settings)?;
    let trim_range = match (draft.settings.trim_start_ms, draft.settings.trim_end_ms) {
        (Some(start), Some(end)) => {
            format!("{:.3}–{:.3} s", start as f64 / 1000.0, end as f64 / 1000.0)
        }
        _ => "full source".to_owned(),
    };
    let frame_rate = draft.settings.frame_rate.map_or_else(
        || "source frame timing".to_owned(),
        |rate| format!("fixed {} fps", rate.as_u32()),
    );
    let audio = if probe.audio().is_none() {
        "none (silent source)".to_owned()
    } else {
        draft.settings.audio_bitrate_kbps.map_or_else(
            || "muted".to_owned(),
            |rate| format!("AAC {rate} kb/s, stereo max"),
        )
    };
    let limit = draft
        .settings
        .target_bytes
        .map(|bytes| {
            jobs::human_bytes(
                bytes
                    .min(state.config.max_output_bytes)
                    .min(state.config.telegram_upload_limit_bytes),
            )
        })
        .unwrap_or_else(|| "variable (CRF mode; no size guarantee)".into());
    let text = format!(
        "{}\nSource: {} ({}).\nPlanned output: MP4 H.264, {planned_w}×{planned_h}, {frame_rate}, {}.\nRate control: {}.\nAudio: {audio}.\nTrim: {trim_range} ({effective_duration:.2} s).\nDelivery: {}.\nEffective output cap: {}.\nReview these settings; press Compress to start.",
        sanitize_display_name(&draft.display_name),
        probe.summary()?,
        jobs::human_bytes(draft.input_bytes.unwrap_or_default()),
        draft.settings.speed.as_str(),
        if draft.settings.mode == RateMode::TargetSize {
            format!("two-pass target-size, at most {limit} (estimate with container reserve)")
        } else {
            format!("quality CRF {} (size varies)", draft.settings.crf)
        },
        if draft.settings.delivery_as_document {
            "document"
        } else {
            "playable video"
        },
        jobs::human_bytes(
            state
                .config
                .max_output_bytes
                .min(state.config.telegram_upload_limit_bytes)
        )
    );
    let _ = bot
        .send_message(ChatId(draft.chat_id), text)
        .reply_markup(InlineKeyboardMarkup::new(rows))
        .await?;
    Ok(())
}

async fn button(
    state: &AppState,
    draft: &Draft,
    label: &str,
    action: &str,
) -> Result<InlineKeyboardButton> {
    let token = state
        .store
        .create_callback(draft, action, ACTION_TTL)
        .await?;
    Ok(InlineKeyboardButton::callback(label, token))
}

async fn handle_callback(bot: Bot, query: CallbackQuery, state: AppState) -> Result<()> {
    bot.answer_callback_query(query.id.clone()).await?;
    let Some(token) = query.data.as_deref() else {
        return Ok(());
    };
    let Some(message) = query.regular_message() else {
        let _ = bot
            .answer_callback_query(query.id)
            .text("This button is no longer available.")
            .show_alert(true)
            .await;
        return Ok(());
    };
    if !message.chat.is_private() {
        return Ok(());
    }
    let owner = match i64::try_from(query.from.id.0) {
        Ok(value) => value,
        Err(_) => return Ok(()),
    };
    let chat_id = message.chat.id.0;
    if let Some(action) = state
        .store
        .consume_user_action(token, owner, chat_id)
        .await?
    {
        if action == "delete_saved_data" {
            let active = state.store.active_drafts(owner, 100).await?;
            for draft in &active {
                state.cancel(&draft.id);
            }
            // Workers retain ownership of active files and remove them only after their child/upload task exits.
            state.store.delete_user_data(owner).await?;
            bot.send_message(message.chat.id, "Saved preferences, presets, and eligible job records have been deleted. Any active worker has been sent a cancellation signal; it removes its own working files when it stops. A Telegram delivery already accepted cannot be recalled.").await?;
        }
        return Ok(());
    }
    let Some(action) = state.store.consume_callback(token, owner, chat_id).await? else {
        let _ = bot.send_message(message.chat.id, "That button expired or belongs to a different session. Use /status or send the video again to continue.").await;
        return Ok(());
    };
    let draft = action.draft;
    match action.action.as_str() {
        "cancel" => {
            let can_cancel = matches!(
                draft.status.as_str(),
                "ingesting"
                    | "configuring"
                    | "awaiting_size"
                    | "queued"
                    | "encoding"
                    | "verifying"
                    | "uploading"
            );
            if can_cancel {
                if draft.status == "queued"
                    && state.store.cancel_queued_job(&draft.id, owner).await?
                {
                    state.notify_queue();
                    if let Err(error) = jobs::cleanup_job_files(&state, &draft.id).await {
                        warn!(draft_id = %draft.id, %error, "could not remove queued job files");
                    }
                    state.finish(&draft.id);
                    bot.send_message(message.chat.id, "Cancelled before processing started.")
                        .await?;
                } else {
                    state.cancel(&draft.id);
                    if matches!(draft.status.as_str(), "configuring" | "awaiting_size") {
                        state
                            .store
                            .update_state(&draft.id, owner, "cancelled", Some("user_cancelled"))
                            .await?;
                        if let Err(error) = jobs::cleanup_job_files(&state, &draft.id).await {
                            warn!(draft_id = %draft.id, %error, "could not remove cancelled draft files");
                        }
                        state.finish(&draft.id);
                    }
                    bot.send_message(message.chat.id, "Cancellation requested. If a Telegram upload had already completed, the delivered video can't be recalled.").await?;
                }
            } else {
                bot.send_message(
                    message.chat.id,
                    "This draft has already finished or expired.",
                )
                .await?;
            }
        }
        "target_prompt" => {
            send_draft_prompt(&bot, &state, &draft, "Reply to this message with a maximum size such as 20 MB, 20 MiB, or 500 KB. MB is decimal (1,000,000 bytes); MiB is binary (1,048,576 bytes). Use /cancel and choose this draft to stop it.").await?;
        }
        "crf_prompt" => {
            send_draft_prompt(&bot, &state, &draft, "CRF prompt: Reply with one whole number from 0 to 51 (lower values generally preserve more detail). Custom CRF affects quality mode; maximum-size mode uses bitrate instead. Use /cancel and choose this draft to stop it.").await?;
        }
        "fps_prompt" => {
            send_draft_prompt(&bot, &state, &draft, "FPS prompt: Reply with exactly 24, 30, or 60. Use Source FPS to keep the input cadence, or use /cancel and choose this draft to stop it.").await?;
        }
        "trim_prompt" => {
            let duration = load_probe(&draft)?.duration_seconds()?;
            send_draft_prompt(&bot, &state, &draft, &format!("Trim prompt: Reply with exactly two timestamps—start then end—separated by a space. Example: 00:00:03 00:00:12.5. Source duration is {duration:.2} seconds. Use /cancel and choose this draft to stop it; use Clear trim for the full video.")).await?;
        }
        "confirm" => {
            let latest = state
                .store
                .get_draft(&draft.id, owner)
                .await?
                .context("draft expired")?;
            if latest.revision != draft.revision || latest.status != "configuring" {
                bot.send_message(message.chat.id, "This settings view is stale. Use the latest settings buttons before compressing.").await?;
                return Ok(());
            }
            latest
                .settings
                .validate(
                    state
                        .config
                        .max_output_bytes
                        .min(state.config.telegram_upload_limit_bytes),
                )
                .map_err(anyhow::Error::msg)?;
            let queued = state
                .store
                .queue_job(&latest, state.config.max_queue)
                .await?;
            if !queued {
                bot.send_message(message.chat.id, "The queue is full or this settings view has changed. Use /status for the current state, or try again when a slot opens.").await?;
                return Ok(());
            }
            state.notify_queue();
            bot.send_message(
                message.chat.id,
                "Confirmed and queued. Use /status to check progress or /cancel to stop it.",
            )
            .await?;
        }
        "quality_mode" => {
            let mut settings = draft.settings.clone();
            settings.mode = RateMode::Quality;
            settings.target_bytes = None;
            persist_draft_settings(&bot, &state, &draft, settings).await?;
        }
        value if value.starts_with("crf_") => {
            let crf = parse_crf(&value[4..]).map_err(anyhow::Error::msg)?;
            let mut settings = draft.settings.clone();
            settings.crf = crf;
            persist_draft_settings(&bot, &state, &draft, settings).await?;
        }
        value if value.starts_with("fps_") => {
            let mut settings = draft.settings.clone();
            settings.frame_rate = match &value[4..] {
                "source" => None,
                "24" => Some(FrameRate::Fps24),
                "30" => Some(FrameRate::Fps30),
                "60" => Some(FrameRate::Fps60),
                _ => bail!("unsupported frame-rate action"),
            };
            persist_draft_settings(&bot, &state, &draft, settings).await?;
        }
        "trim_clear" => {
            let mut settings = draft.settings.clone();
            settings.trim_start_ms = None;
            settings.trim_end_ms = None;
            persist_draft_settings(&bot, &state, &draft, settings).await?;
        }
        value
            if matches!(value, "preset_fast" | "preset_balanced" | "preset_smaller")
                || value.starts_with("preset_saved:") =>
        {
            let settings = match action.action.as_str() {
                "preset_fast" => Some(Settings::fast()),
                "preset_balanced" => Some(Settings::default()),
                "preset_smaller" => Some(Settings::smaller()),
                value if value.starts_with("preset_saved:") => {
                    state.store.apply_preset(owner, &value[13..]).await?
                }
                _ => None,
            };
            if let Some(mut settings) = settings {
                settings.trim_start_ms = draft.settings.trim_start_ms;
                settings.trim_end_ms = draft.settings.trim_end_ms;
                settings.frame_rate = draft.settings.frame_rate;
                persist_draft_settings(&bot, &state, &draft, settings).await?;
            } else {
                bot.send_message(
                    message.chat.id,
                    "That preset no longer exists. Use /presets to manage your saved presets.",
                )
                .await?;
            }
        }
        "delivery_video" | "delivery_document" => {
            let mut settings = draft.settings.clone();
            settings.delivery_as_document = action.action == "delivery_document";
            persist_draft_settings(&bot, &state, &draft, settings).await?;
        }
        value if value.starts_with("resolution_") => {
            let mut settings = draft.settings.clone();
            settings.resolution = match &value[11..] {
                "source" => Resolution::Source,
                "1080" => Resolution::P1080,
                "720" => Resolution::P720,
                "480" => Resolution::P480,
                "360" => Resolution::P360,
                _ => bail!("unsupported resolution action"),
            };
            persist_draft_settings(&bot, &state, &draft, settings).await?;
        }
        value if value.starts_with("audio_") => {
            let mut settings = draft.settings.clone();
            settings.audio_bitrate_kbps = match &value[6..] {
                "mute" => None,
                "64" => Some(64),
                "96" => Some(96),
                "128" => Some(128),
                _ => bail!("unsupported audio action"),
            };
            persist_draft_settings(&bot, &state, &draft, settings).await?;
        }
        value if value.starts_with("speed_") => {
            let mut settings = draft.settings.clone();
            settings.speed = match &value[6..] {
                "veryfast" => EncoderPreset::VeryFast,
                "fast" => EncoderPreset::Fast,
                "medium" => EncoderPreset::Medium,
                "slow" => EncoderPreset::Slow,
                _ => bail!("unsupported encoder preset"),
            };
            persist_draft_settings(&bot, &state, &draft, settings).await?;
        }
        _ => {
            bot.send_message(message.chat.id, "That action isn't available. Use /help.")
                .await?;
        }
    }
    Ok(())
}

fn load_probe(draft: &Draft) -> Result<Probe> {
    let raw = draft
        .probe_json
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!(AppError::InvalidMedia))?;
    serde_json::from_str(raw).context("invalid stored probe data")
}

fn resolution_label(resolution: Resolution) -> &'static str {
    match resolution {
        Resolution::Source => "source resolution",
        Resolution::P1080 => "up to 1080p",
        Resolution::P720 => "up to 720p",
        Resolution::P480 => "up to 480p",
        Resolution::P360 => "up to 360p",
    }
}

fn sanitize_display_name(name: &str) -> String {
    let normalized = name.replace('\\', "/");
    let basename = Path::new(&normalized)
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("video");
    let filtered: String = basename
        .chars()
        .filter(|character| !character.is_control() && *character != '/' && *character != '\\')
        .take(120)
        .collect();
    if filtered.trim().is_empty() {
        "video".to_owned()
    } else {
        filtered
    }
}
