use std::{convert::Infallible, path::PathBuf, process::Stdio, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{Path as AxumPath, State},
    http::{Request, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures_util::stream;
use serde_json::{Value, json};
use teloxide::{
    Bot,
    dispatching::Dispatcher,
    error_handlers::IgnoringErrorHandler,
    prelude::*,
    stop::mk_stop_token,
    update_listeners::{StatefulListener, UpdateListener},
};
use tempfile::TempDir;
use tokio::{
    net::TcpListener,
    process::Command,
    sync::Mutex,
    task::JoinHandle,
    time::{sleep, timeout},
};
use tycompress::{
    bot,
    config::{Config, TelegramApiMode},
    disk_quota::WorkDiskBudget,
    jobs::{self, AppState},
    storage::{Draft, Store},
};
use url::Url;

const BOT_TOKEN: &str = "123456:test-token";
const USER_ID: i64 = 42;
const CHAT_ID: i64 = 42;

#[derive(Clone)]
struct MockTelegram {
    source_video: Arc<Vec<u8>>,
    inner: Arc<Mutex<MockTelegramInner>>,
}

struct MockTelegramInner {
    calls: Vec<ApiCall>,
    downloaded_paths: Vec<String>,
    next_message_id: i32,
    fail_get_file: bool,
}

#[derive(Clone, Debug)]
struct ApiCall {
    method: String,
    body: Vec<u8>,
    json: Option<Value>,
    response_message_id: Option<i32>,
}

struct MockServer {
    api_url: Url,
    bot_api_task: JoinHandle<()>,
}

impl MockTelegram {
    fn new(source_video: Vec<u8>) -> Self {
        Self {
            source_video: Arc::new(source_video),
            inner: Arc::new(Mutex::new(MockTelegramInner {
                calls: Vec::new(),
                downloaded_paths: Vec::new(),
                next_message_id: 1_000,
                fail_get_file: false,
            })),
        }
    }

    async fn fail_get_file(&self) {
        self.inner.lock().await.fail_get_file = true;
    }

    async fn calls(&self) -> Vec<ApiCall> {
        self.inner.lock().await.calls.clone()
    }

    async fn downloaded_paths(&self) -> Vec<String> {
        self.inner.lock().await.downloaded_paths.clone()
    }
}

impl MockServer {
    async fn start(mock: MockTelegram) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock Telegram API");
        let address = listener.local_addr().expect("read mock API address");
        let app = Router::new()
            .route("/{token}/{method}", post(handle_bot_api))
            .route("/file/{*file_path}", get(handle_file_download))
            .with_state(mock);
        let bot_api_task = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("mock Telegram API server stopped unexpectedly");
        });
        Self {
            api_url: Url::parse(&format!("http://{address}")).expect("mock API URL is valid"),
            bot_api_task,
        }
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.bot_api_task.abort();
    }
}

async fn handle_bot_api(
    State(mock): State<MockTelegram>,
    AxumPath((_token, method)): AxumPath<(String, String)>,
    request: Request<Body>,
) -> Response {
    let body = match to_bytes(request.into_body(), 25 * 1024 * 1024).await {
        Ok(body) => body.to_vec(),
        Err(error) => {
            return (StatusCode::BAD_REQUEST, error.to_string()).into_response();
        }
    };
    let parsed = serde_json::from_slice::<Value>(&body).ok();
    let mut inner = mock.inner.lock().await;
    let response = match method.as_str() {
        "GetMe" => json!({
            "ok": true,
            "result": {
                "id": 9999,
                "is_bot": true,
                "first_name": "TyCompress Test",
                "username": "tycompress_test",
                "can_join_groups": false,
                "can_read_all_group_messages": false,
                "supports_inline_queries": false,
                "has_main_web_app": false
            }
        }),
        "GetFile" if inner.fail_get_file => json!({
            "ok": false,
            "error_code": 400,
            "description": "Bad Request: file reference expired"
        }),
        "GetFile" => json!({
            "ok": true,
            "result": {
                "file_id": "source-file-id",
                "file_unique_id": "source-file-unique-id",
                "file_size": mock.source_video.len(),
                "file_path": "files/source.mp4"
            }
        }),
        "SendMessage" => {
            let message_id = inner.next_message_id;
            inner.next_message_id += 1;
            let chat_id = parsed
                .as_ref()
                .and_then(|value| value.get("chat_id"))
                .and_then(Value::as_i64)
                .unwrap_or(CHAT_ID);
            let text = parsed
                .as_ref()
                .and_then(|value| value.get("text"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            inner.calls.push(ApiCall {
                method,
                body,
                json: parsed,
                response_message_id: Some(message_id),
            });
            return Json(json!({
                "ok": true,
                "result": message(message_id, chat_id, &text)
            }))
            .into_response();
        }
        "AnswerCallbackQuery" => json!({ "ok": true, "result": true }),
        "SendVideo" => json!({
            "ok": true,
            "result": {
                "message_id": inner.next_message_id,
                "date": 1_765_000_000,
                "chat": { "id": CHAT_ID, "type": "private", "first_name": "Test User" },
                "from": { "id": 9999, "is_bot": true, "first_name": "TyCompress Test", "username": "tycompress_test" },
                "video": {
                    "file_id": "compressed-file-id",
                    "file_unique_id": "compressed-file-unique-id",
                    "width": 320,
                    "height": 180,
                    "duration": 2,
                    "file_size": 10_000
                }
            }
        }),
        "SendDocument" => json!({
            "ok": true,
            "result": message(inner.next_message_id, CHAT_ID, "document uploaded")
        }),
        _ => {
            inner.calls.push(ApiCall {
                method,
                body,
                json: parsed,
                response_message_id: None,
            });
            return (StatusCode::NOT_FOUND, "unknown mock Bot API method").into_response();
        }
    };
    inner.calls.push(ApiCall {
        method,
        body,
        json: parsed,
        response_message_id: None,
    });
    Json(response).into_response()
}

async fn handle_file_download(
    State(mock): State<MockTelegram>,
    AxumPath(file_path): AxumPath<String>,
) -> Response {
    mock.inner.lock().await.downloaded_paths.push(file_path);
    Body::from(mock.source_video.as_ref().clone()).into_response()
}

fn message(message_id: i32, chat_id: i64, text: &str) -> Value {
    json!({
        "message_id": message_id,
        "date": 1_765_000_000,
        "chat": { "id": chat_id, "type": "private", "first_name": "Test User" },
        "from": { "id": 9999, "is_bot": true, "first_name": "TyCompress Test", "username": "tycompress_test" },
        "text": text
    })
}

fn test_update(value: Value) -> Update {
    serde_json::from_str(&value.to_string()).expect("valid Telegram update fixture")
}

fn update_listener(updates: Vec<Update>) -> impl UpdateListener<Err = Infallible> + Send {
    StatefulListener::new(
        updates.into_iter(),
        |updates: &mut std::vec::IntoIter<Update>| {
            stream::iter(
                updates
                    .by_ref()
                    .map(Ok::<Update, Infallible>)
                    .collect::<Vec<_>>(),
            )
        },
        |_updates: &mut std::vec::IntoIter<Update>| mk_stop_token().0,
    )
}

async fn dispatch_updates(bot: Bot, state: AppState, updates: Vec<Update>) {
    let mut dispatcher = Dispatcher::builder(bot, bot::schema())
        .dependencies(dptree::deps![state])
        .build();
    dispatcher
        .dispatch_with_listener(update_listener(updates), IgnoringErrorHandler::new())
        .await;
}

fn video_update(update_id: i32, message_id: i32, byte_count: usize) -> Update {
    test_update(json!({
        "update_id": update_id,
        "message": {
            "message_id": message_id,
            "date": 1_765_000_000,
            "from": { "id": USER_ID, "is_bot": false, "first_name": "Test User" },
            "chat": { "id": CHAT_ID, "type": "private", "first_name": "Test User" },
            "video": {
                "duration": 2,
                "width": 320,
                "height": 180,
                "file_name": "source.mp4",
                "mime_type": "video/mp4",
                "file_id": "source-file-id",
                "file_unique_id": "source-file-unique-id",
                "file_size": byte_count
            }
        }
    }))
}

fn callback_update(
    update_id: i32,
    callback_id: &str,
    owner_id: i64,
    chat_id: i64,
    message_id: i32,
    data: &str,
) -> Update {
    test_update(json!({
        "update_id": update_id,
        "callback_query": {
            "id": callback_id,
            "from": { "id": owner_id, "is_bot": false, "first_name": "Test User" },
            "chat_instance": "mock-chat-instance",
            "message": {
                "message_id": message_id,
                "date": 1_765_000_000,
                "chat": { "id": chat_id, "type": "private", "first_name": "Test User" },
                "from": { "id": 9999, "is_bot": true, "first_name": "TyCompress Test", "username": "tycompress_test" },
                "text": "Video settings"
            },
            "data": data
        }
    }))
}

fn video_controls_callback(calls: &[ApiCall], label: &str) -> Option<(String, i32)> {
    calls.iter().rev().find_map(|call| {
        if call.method != "SendMessage" {
            return None;
        }
        let message_id = call.response_message_id?;
        let rows = call
            .json
            .as_ref()?
            .get("reply_markup")?
            .get("inline_keyboard")?
            .as_array()?;
        rows.iter()
            .flat_map(Value::as_array)
            .flatten()
            .find_map(|button| {
                (button.get("text").and_then(Value::as_str) == Some(label))
                    .then(|| {
                        Some((
                            button.get("callback_data")?.as_str()?.to_owned(),
                            message_id,
                        ))
                    })
                    .flatten()
            })
    })
}

fn config(directory: &TempDir, api_url: Url) -> Config {
    let root = directory.path();
    Config {
        bot_token: BOT_TOKEN.to_owned(),
        database_url: format!("sqlite://{}?mode=rwc", root.join("test.sqlite").display()),
        work_dir: root.join("work"),
        work_disk_safety_margin_bytes: 0,
        work_disk_encode_scratch_bytes: 0,
        lock_file: root.join("tycompress.lock"),
        ffmpeg_bin: PathBuf::from("ffmpeg"),
        ffprobe_bin: PathBuf::from("ffprobe"),
        telegram_api_mode: TelegramApiMode::Cloud,
        telegram_api_url: api_url,
        telegram_local_file_root: None,
        telegram_download_limit_bytes: 20_000_000,
        telegram_upload_limit_bytes: 50_000_000,
        max_input_bytes: 20_000_000,
        max_output_bytes: 50_000_000,
        max_drafts_per_user: 3,
        max_queue: 8,
        ingest_concurrency: 1,
        encode_concurrency: 1,
        upload_concurrency: 1,
        ffmpeg_threads: 2,
        max_duration: Duration::from_secs(30),
        max_pixels: 2_000_000,
        max_process_time: Duration::from_secs(120),
        draft_retention: Duration::from_secs(3600),
        health_addr: "127.0.0.1:0".to_owned(),
    }
}

async fn make_video(path: &std::path::Path) -> Vec<u8> {
    let result = Command::new("ffmpeg")
        .args([
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=320x180:rate=24:duration=2",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:sample_rate=48000:duration=2",
            "-shortest",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-b:a",
            "96k",
            "-movflags",
            "+faststart",
            "-y",
        ])
        .arg(path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .await
        .expect("FFmpeg must be installed to run the Telegram integration suite");
    assert!(
        result.status.success(),
        "fixture generation failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    tokio::fs::read(path)
        .await
        .expect("read generated video fixture")
}

async fn setup(
    directory: &TempDir,
    source_video: Vec<u8>,
) -> (MockTelegram, MockServer, Bot, AppState) {
    let mock = MockTelegram::new(source_video);
    let server = MockServer::start(mock.clone()).await;
    let config = config(directory, server.api_url.clone());
    tokio::fs::create_dir_all(&config.work_dir)
        .await
        .expect("create test work directory");
    let store = Store::open(&config.database_url)
        .await
        .expect("open test database and apply migrations");
    let disk_budget = WorkDiskBudget::scan_with_safety_margin(&config.work_dir, 0)
        .expect("initialize empty test work-disk budget");
    let state = AppState::new(config, store, "tycompress_test".to_owned(), disk_budget);
    let bot = Bot::new(BOT_TOKEN).set_api_url(server.api_url.clone());
    (mock, server, bot, state)
}

async fn wait_for_draft(store: &Store, expected_status: &str) -> Draft {
    timeout(Duration::from_secs(20), async {
        loop {
            if let Some(draft) = store
                .active_drafts(USER_ID, 10)
                .await
                .expect("list active test drafts")
                .into_iter()
                .find(|draft| draft.status == expected_status)
            {
                return draft;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("draft did not reach its expected state")
}

async fn wait_for_compress_button(mock: &MockTelegram) -> (Vec<ApiCall>, String, i32) {
    timeout(Duration::from_secs(10), async {
        loop {
            let calls = mock.calls().await;
            if let Some((token, message_id)) = video_controls_callback(&calls, "Compress") {
                return (calls, token, message_id);
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("settings keyboard did not arrive from the mock Bot API")
}

async fn wait_for_job_state(store: &Store, draft_id: &str, expected_state: &str) {
    timeout(Duration::from_secs(30), async {
        loop {
            if store
                .job_state(draft_id, USER_ID)
                .await
                .expect("read test job state")
                .as_deref()
                == Some(expected_state)
            {
                return;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("job did not reach its expected state");
}

#[tokio::test]
async fn confirmed_video_is_downloaded_encoded_and_uploaded_through_mock_bot_api() {
    let directory = tempfile::tempdir().expect("create test directory");
    let source = make_video(&directory.path().join("source.mp4")).await;
    let byte_count = source.len();
    let (mock, _server, bot, state) = setup(&directory, source).await;
    let queue = tokio::spawn(jobs::run_queue_dispatcher(bot.clone(), state.clone()));

    dispatch_updates(
        bot.clone(),
        state.clone(),
        vec![video_update(1, 1, byte_count)],
    )
    .await;

    let draft = wait_for_draft(&state.store, "configuring").await;
    assert_eq!(
        state.disk_budget.used_bytes(),
        byte_count as u64,
        "the completed ingestion should be reconciled to actual input bytes"
    );
    assert_eq!(
        state.store.queue_depth().await.expect("read queue depth"),
        0
    );
    let (calls_before_confirmation, confirm_token, controls_message_id) =
        wait_for_compress_button(&mock).await;
    assert!(
        !calls_before_confirmation
            .iter()
            .any(|call| call.method == "SendVideo"),
        "the bot must not upload an encode before confirmation"
    );

    dispatch_updates(
        bot.clone(),
        state.clone(),
        vec![callback_update(
            2,
            "confirm-upload",
            USER_ID,
            CHAT_ID,
            controls_message_id,
            &confirm_token,
        )],
    )
    .await;
    wait_for_job_state(&state.store, &draft.id, "completed").await;
    assert_eq!(
        state.disk_budget.used_bytes(),
        0,
        "delivery cleanup should release the persistent input/output reservation"
    );
    state.stop_queue();
    timeout(Duration::from_secs(5), queue)
        .await
        .expect("queue dispatcher shuts down")
        .expect("queue dispatcher task joins")
        .expect("queue dispatcher exits cleanly");

    let calls = mock.calls().await;
    assert!(calls.iter().any(|call| call.method == "GetFile"));
    let downloaded_paths = mock.downloaded_paths().await;
    assert_eq!(
        downloaded_paths,
        [format!("bot{BOT_TOKEN}/files/source.mp4")]
    );
    let uploads = calls
        .iter()
        .filter(|call| call.method == "SendVideo")
        .collect::<Vec<_>>();
    assert_eq!(
        uploads.len(),
        1,
        "one completed job sends exactly one video"
    );
    let upload = uploads[0];
    let multipart = String::from_utf8_lossy(&upload.body);
    assert!(multipart.contains("name=\"video\""));
    assert!(multipart.contains("filename=\"tycompress.mp4\""));
    assert!(multipart.contains("name=\"caption\""));
    assert!(upload.body.windows(4).any(|window| window == b"ftyp"));
    assert!(calls.iter().any(|call| {
        call.method == "SendMessage"
            && call
                .json
                .as_ref()
                .and_then(|body| body.get("text"))
                .and_then(Value::as_str)
                .is_some_and(|text| text.contains("Confirmed and queued"))
    }));
}

#[tokio::test]
async fn repeated_video_update_is_idempotent_and_foreign_callback_cannot_queue_job() {
    let directory = tempfile::tempdir().expect("create test directory");
    let source = make_video(&directory.path().join("source.mp4")).await;
    let byte_count = source.len();
    let (mock, _server, bot, state) = setup(&directory, source).await;

    dispatch_updates(
        bot.clone(),
        state.clone(),
        vec![
            video_update(10, 11, byte_count),
            video_update(12, 11, byte_count),
        ],
    )
    .await;
    let draft = wait_for_draft(&state.store, "configuring").await;
    let (calls, confirm_token, controls_message_id) = wait_for_compress_button(&mock).await;
    assert_eq!(
        calls.iter().filter(|call| call.method == "GetFile").count(),
        1,
        "duplicate Telegram delivery must not start a second download"
    );
    assert!(calls.iter().any(|call| {
        call.method == "SendMessage"
            && call
                .json
                .as_ref()
                .and_then(|body| body.get("text"))
                .and_then(Value::as_str)
                .is_some_and(|text| text.contains("already have this submission"))
    }));
    dispatch_updates(
        bot.clone(),
        state.clone(),
        vec![callback_update(
            13,
            "foreign-confirm",
            USER_ID + 1,
            CHAT_ID,
            controls_message_id,
            &confirm_token,
        )],
    )
    .await;

    assert_eq!(
        state.store.queue_depth().await.expect("read queue depth"),
        0
    );
    assert_eq!(
        state
            .store
            .job_state(&draft.id, USER_ID)
            .await
            .expect("read job state"),
        None
    );
    let calls = mock.calls().await;
    assert!(calls.iter().any(|call| {
        call.method == "SendMessage"
            && call
                .json
                .as_ref()
                .and_then(|body| body.get("text"))
                .and_then(Value::as_str)
                .is_some_and(|text| text.contains("expired or belongs to a different session"))
    }));
    assert!(
        !calls
            .iter()
            .any(|call| call.method == "SendVideo" || call.method == "SendDocument")
    );
}

#[tokio::test]
async fn expired_file_reference_is_reported_without_downloading_or_uploading() {
    let directory = tempfile::tempdir().expect("create test directory");
    let source = make_video(&directory.path().join("source.mp4")).await;
    let byte_count = source.len();
    let (mock, _server, bot, state) = setup(&directory, source).await;
    mock.fail_get_file().await;

    dispatch_updates(bot, state.clone(), vec![video_update(20, 21, byte_count)]).await;

    let database = sqlx::SqlitePool::connect(&state.config.database_url)
        .await
        .expect("open test query connection");
    let final_status = timeout(Duration::from_secs(10), async {
        loop {
            let status: Option<String> =
                sqlx::query_scalar("SELECT status FROM drafts WHERE telegram_file_id = ?")
                    .bind("source-file-id")
                    .fetch_optional(&database)
                    .await
                    .expect("read persisted ingestion state");
            if status.as_deref() == Some("failed") {
                return status;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("failed Bot API download is persisted");
    assert_eq!(final_status.as_deref(), Some("failed"));

    let calls = timeout(Duration::from_secs(10), async {
        loop {
            let calls = mock.calls().await;
            if calls.iter().any(|call| {
                call.method == "SendMessage"
                    && call
                        .json
                        .as_ref()
                        .and_then(|body| body.get("text"))
                        .and_then(Value::as_str)
                        .is_some_and(|text| {
                            text.contains("doesn't contain a valid supported video stream")
                        })
            }) {
                return calls;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("user receives the file-processing error");
    assert!(mock.downloaded_paths().await.is_empty());
    assert!(
        !calls
            .iter()
            .any(|call| { call.method == "SendVideo" || call.method == "SendDocument" })
    );
}

#[tokio::test]
async fn work_disk_admission_rejects_before_downloading_or_creating_job_files() {
    let directory = tempfile::tempdir().expect("create test directory");
    let source = make_video(&directory.path().join("source.mp4")).await;
    let byte_count = source.len();
    let (mock, _server, bot, mut state) = setup(&directory, source).await;
    state.disk_budget = WorkDiskBudget::new(1).expect("create intentionally tiny work budget");

    dispatch_updates(
        bot.clone(),
        state.clone(),
        vec![video_update(50, 51, byte_count)],
    )
    .await;

    let calls = mock.calls().await;
    assert!(!calls.iter().any(|call| call.method == "GetFile"));
    assert!(calls.iter().any(|call| {
        call.method == "SendMessage"
            && call
                .json
                .as_ref()
                .and_then(|body| body.get("text"))
                .and_then(Value::as_str)
                .is_some_and(|text| text.contains("working storage is temporarily full"))
    }));
    assert_eq!(state.disk_budget.used_bytes(), 0);
    assert_eq!(
        std::fs::read_dir(&state.config.work_dir)
            .expect("inspect work directory")
            .count(),
        0,
        "a rejected admission must not create a per-job work directory"
    );
}
