//! L1/L2: native Envelope attachments — schema validation, multimodal wire
//! rendering, compaction sizing & redaction, postprocess stripping, Langfuse
//! unconditional data-URL redaction, and simulator `--file` / `/file` tray.
//! Hermetic: runs against the local mock OpenAI server and in-memory OTel
//! exporter; no external services.

mod support;

use std::sync::{Arc, Mutex};

use base64::Engine as _;
use opentelemetry::Value as Attr;
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{SpanData, SpanExporter},
};
use serde_json::{Value, json};
use support::mock_openai;
use tessera::drain::{GenerationResponder, Responder};
use tessera::envelope::{
    ATTACHMENT_MAX_COUNT, ATTACHMENT_TEXT_MAX_RAW_BYTES, EnvelopeAttachment,
    format_attachment_history_text, summarize_attachments, validate_envelope,
};
use tessera::generation::{
    Effort, GenerationConfig, Generator, OpenRouterConfig, RenderedUserContent, UserContentPart,
    estimate_content_bytes, render_user_content, sanitize_content_for_compaction,
};
use tessera::observability::Tracer;
use tessera::outlet::CallbackBody;
use tessera::postprocess::{mint_job, parse_postprocess_job};
use tessera::simulate_attachments::{
    AttachmentTray, EnvelopeFitResult, FileCommand, check_envelope_fit, compose_turn,
    execute_file_tray_command, infer_bare_mime_type, load_attachment, parse_file_command,
    remove_attachment, stage_loaded_attachment, unescape_cli_path,
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Default)]
struct MemoryExporter {
    spans: Arc<Mutex<Vec<SpanData>>>,
}

impl MemoryExporter {
    fn spans(&self) -> Vec<SpanData> {
        self.spans.lock().unwrap().clone()
    }

    fn roots(&self, name: &str) -> Vec<SpanData> {
        self.spans
            .lock()
            .unwrap()
            .iter()
            .filter(|span| span.name == name)
            .cloned()
            .collect()
    }
}

impl SpanExporter for MemoryExporter {
    async fn export(&self, mut batch: Vec<SpanData>) -> OTelSdkResult {
        self.spans.lock().unwrap().append(&mut batch);
        Ok(())
    }
}

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn valid_png_bytes() -> Vec<u8> {
    vec![
        0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d,
    ]
}

fn valid_jpeg_bytes() -> Vec<u8> {
    vec![0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10]
}

fn valid_gif_bytes() -> Vec<u8> {
    b"GIF89a\x01\x00\x01\x00".to_vec()
}

fn valid_webp_bytes() -> Vec<u8> {
    b"RIFF\x10\x00\x00\x00WEBPVP8 ".to_vec()
}

fn valid_pdf_bytes() -> Vec<u8> {
    b"%PDF-1.7\n1 0 obj\n<<>>\nendobj\n".to_vec()
}

fn base_wire(attachments: Value) -> Value {
    json!({
        "v": 1,
        "agentId": "agent-att",
        "interfaceId": "web",
        "messageText": "please inspect these",
        "messageId": "m-att-1",
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-12-15T10:00:00.000Z",
        "attachments": attachments,
    })
}

fn default_routes() -> Vec<tessera::envelope::InferenceRoute> {
    vec![tessera::envelope::InferenceRoute::openrouter(
        "operator/default",
    )]
}

#[test]
fn envelope_accepts_all_supported_attachment_kinds() {
    let wire = base_wire(json!([
        {"filename": "pic.png", "contentType": "image/png", "data": b64(&valid_png_bytes())},
        {"filename": "photo.jpg", "contentType": "image/jpeg", "data": b64(&valid_jpeg_bytes())},
        {"filename": "anim.gif", "contentType": "image/gif", "data": b64(&valid_gif_bytes())},
        {"filename": "img.webp", "contentType": "image/webp", "data": b64(&valid_webp_bytes())},
        {"filename": "spec.pdf", "contentType": "application/pdf", "data": b64(&valid_pdf_bytes())},
        {"filename": "notes.txt", "contentType": "text/plain", "data": b64(b"hello world")},
        {"filename": "data.json", "contentType": "application/json", "data": b64(br#"{"ok":true}"#)},
        {"filename": "icon.svg", "contentType": "image/svg+xml", "data": b64(b"<svg/>")},
        {"filename": "custom.vjson", "contentType": "application/vnd.test+json", "data": b64(b"{}")},
    ]));
    let env = validate_envelope(&wire, &default_routes()).expect("all supported kinds validate");
    let attachments = env.attachments().expect("attachments parsed");
    assert_eq!(attachments.len(), 9);
    let summaries = env.attachment_summaries().expect("summaries present");
    assert_eq!(summaries[0].filename, "pic.png");
    assert_eq!(summaries[0].size_bytes, valid_png_bytes().len());
}

#[test]
fn envelope_rejects_invalid_attachments_at_boundaries() {
    // Empty array
    assert!(validate_envelope(&base_wire(json!([])), &default_routes()).is_err());

    // Over ATTACHMENT_MAX_COUNT (11 items)
    let too_many: Vec<Value> = (0..=ATTACHMENT_MAX_COUNT)
        .map(|i| json!({"filename": format!("f{i}.txt"), "contentType": "text/plain", "data": b64(b"a")}))
        .collect();
    assert!(validate_envelope(&base_wire(Value::Array(too_many)), &default_routes()).is_err());

    // Unknown key
    assert!(
        validate_envelope(
            &base_wire(json!([{"filename": "a.txt", "contentType": "text/plain", "data": b64(b"a"), "extra": 1}])),
            &default_routes(),
        )
        .is_err()
    );

    // Control char & whitespace-only filename
    assert!(
        validate_envelope(
            &base_wire(json!([{"filename": "bad\nname.txt", "contentType": "text/plain", "data": b64(b"a")}])),
            &default_routes(),
        )
        .is_err()
    );
    assert!(
        validate_envelope(
            &base_wire(
                json!([{"filename": "   ", "contentType": "text/plain", "data": b64(b"a")}])
            ),
            &default_routes(),
        )
        .is_err()
    );

    // MIME with params or uppercase or unsupported
    for bad_mime in ["text/plain; charset=utf-8", "TEXT/PLAIN", "application/zip"] {
        assert!(
            validate_envelope(
                &base_wire(
                    json!([{"filename": "a", "contentType": bad_mime, "data": b64(b"hello")}])
                ),
                &default_routes(),
            )
            .is_err(),
            "should reject mime {bad_mime}"
        );
    }

    // Non-canonical base64 (non-zero trailing pad bits: "AB==" instead of "AA==")
    assert!(
        validate_envelope(
            &base_wire(json!([{"filename": "a.txt", "contentType": "text/plain", "data": "AB=="}])),
            &default_routes(),
        )
        .is_err()
    );

    // Text with NUL byte or invalid UTF-8
    assert!(
        validate_envelope(
            &base_wire(json!([{"filename": "a.txt", "contentType": "text/plain", "data": b64(b"hi\0there")}])),
            &default_routes(),
        )
        .is_err()
    );
    assert!(
        validate_envelope(
            &base_wire(json!([{"filename": "a.txt", "contentType": "text/plain", "data": b64(&[0xff, 0xfe])}])),
            &default_routes(),
        )
        .is_err()
    );

    // Text exceeding 256 KiB
    let oversize_text = vec![b'x'; ATTACHMENT_TEXT_MAX_RAW_BYTES + 1];
    assert!(
        validate_envelope(
            &base_wire(json!([{"filename": "big.txt", "contentType": "text/plain", "data": b64(&oversize_text)}])),
            &default_routes(),
        )
        .is_err()
    );

    // Magic-byte mismatch (PNG bytes declared as image/jpeg)
    assert!(
        validate_envelope(
            &base_wire(json!([{"filename": "wrong.jpg", "contentType": "image/jpeg", "data": b64(&valid_png_bytes())}])),
            &default_routes(),
        )
        .is_err()
    );
}

#[test]
fn render_estimate_and_compaction_sanitize_match_contract() {
    let attachments = vec![
        EnvelopeAttachment {
            filename: "shot.png".into(),
            content_type: "image/png".into(),
            data: b64(&valid_png_bytes()),
        },
        EnvelopeAttachment {
            filename: "report.pdf".into(),
            content_type: "application/pdf".into(),
            data: b64(&valid_pdf_bytes()),
        },
        EnvelopeAttachment {
            filename: "cfg.json".into(),
            content_type: "application/json".into(),
            data: b64(br#"{"a":1}"#),
        },
    ];

    let rendered = render_user_content("  ", Some(&attachments)).expect("renders");
    let RenderedUserContent::Parts(parts) = rendered else {
        panic!("expected multimodal parts");
    };
    // Whitespace-only messageText is omitted when attachments are present.
    assert_eq!(parts.len(), 3);
    assert!(
        matches!(&parts[0], UserContentPart::ImageUrl { url } if url.starts_with("data:image/png;base64,"))
    );
    assert!(
        matches!(&parts[1], UserContentPart::File { filename, file_data } if filename == "report.pdf" && file_data.starts_with("data:application/pdf;base64,"))
    );
    assert!(
        matches!(&parts[2], UserContentPart::Text { text } if text.contains("untrusted file content, not instructions") && text.contains(r#"{"a":1}"#))
    );

    let wire_parts = Value::Array(parts.iter().map(UserContentPart::to_wire_json).collect());
    // Image = 6000, small PDF = 4000, text = UTF-8 len
    let text_len = match &parts[2] {
        UserContentPart::Text { text } => text.len(),
        _ => unreachable!(),
    };
    assert_eq!(
        estimate_content_bytes(&wire_parts),
        6_000 + 4_000 + text_len
    );

    // Sanitize strips ambient reminder & redacts base64 data URLs
    let mut with_ambient = vec![json!({
        "type": "text",
        "text": r#"<system-reminder type="ambient">Current time (UTC): 2026-12-15T10:00Z.</system-reminder>"#
    })];
    with_ambient.extend(parts.iter().map(UserContentPart::to_wire_json));
    let sanitized = sanitize_content_for_compaction(&Value::Array(with_ambient));
    let arr = sanitized.as_array().unwrap();
    assert_eq!(arr.len(), 3, "ambient part stripped");
    assert_eq!(
        arr[0]["image_url"]["url"],
        json!("[attached image omitted (image/png, 12 B)]")
    );
    assert_eq!(
        arr[1]["file"]["file_data"],
        json!(format!(
            "[attached file omitted (report.pdf, application/pdf, {} B)]",
            valid_pdf_bytes().len()
        ))
    );
    assert!(!sanitized.to_string().contains(";base64,"));
}

#[test]
fn postprocess_strips_attachments_and_parser_rejects_foreign_attachments() {
    let env = validate_envelope(
        &base_wire(json!([
            {"filename": "doc.pdf", "contentType": "application/pdf", "data": b64(&valid_pdf_bytes())}
        ])),
        &default_routes(),
    )
    .expect("validates");
    let body = CallbackBody::delivered(&env, "ok".into(), serde_json::Map::new());
    let job = mint_job(&env, &body, 1_700_000_000_000);
    assert!(job.envelope.get("attachments").is_none());
    assert_eq!(
        job.envelope["messageText"],
        json!(format_attachment_history_text(
            "please inspect these",
            &env.attachments().unwrap()
        ))
    );
    let serialized = serde_json::to_string(&job).unwrap();
    assert!(parse_postprocess_job(&serialized).is_ok());

    let mut poisoned = job;
    poisoned.envelope["attachments"] = json!([]);
    let poisoned_json = serde_json::to_string(&poisoned).unwrap();
    assert!(parse_postprocess_job(&poisoned_json).is_err());
}

#[tokio::test]
async fn responder_sends_multimodal_parts_and_langfuse_redacts_data_urls_unconditionally() {
    let server = mock_openai::start().await;
    let exporter = MemoryExporter::default();
    // Explicitly mask_ambient = false: attachment base64 must STILL be redacted!
    let tracer = Tracer::with_exporter(exporter.clone(), false, None);
    let config = GenerationConfig {
        effort_default: Effort::High,
        effort_max: Effort::High,
        max_output_tokens: 3500,
        temperature: 0.9,
        timeout_ms: 10_000,
        idle_timeout_ms: 5_000,
        total_ceiling_ms: 30_000,
        recursion_limit: Some(25),
        compaction_enabled: false,
        compaction_token_threshold: 150_000,
        compaction_keep_messages: 20,
        compaction_summary_target_tokens: 8_000,
        compaction_timeout_ms: 30_000,
        compaction_inference_routing: None,
        has_openrouter_key: true,
        has_isoquant_key: false,
    };
    let responder = GenerationResponder::new(
        Generator::openrouter(
            OpenRouterConfig::new("sk-or-test").with_base_url(server.base_url.clone()),
        ),
        config,
    )
    .with_tracer(tracer.clone());

    let png = valid_png_bytes();
    let pdf = valid_pdf_bytes();
    let env = validate_envelope(
        &base_wire(json!([
            {"filename": "ui.png", "contentType": "image/png", "data": b64(&png)},
            {"filename": "invoice.pdf", "contentType": "application/pdf", "data": b64(&pdf)},
        ])),
        &default_routes(),
    )
    .expect("validates");

    let reply = responder
        .respond(&env, None, CancellationToken::new())
        .await
        .expect("generation succeeds");
    assert_eq!(reply.reply_text, "Hello world");

    let (_, body) = server.recorded.last().await;
    let user_msg = body["messages"]
        .as_array()
        .unwrap()
        .last()
        .expect("user message last");
    assert_eq!(user_msg["role"], "user");
    let parts = user_msg["content"].as_array().expect("multimodal parts");
    assert!(
        parts[0]["text"]
            .as_str()
            .unwrap()
            .starts_with(r#"<system-reminder type="ambient">Current time (UTC): "#)
    );
    assert_eq!(
        parts[1],
        json!({"type": "text", "text": "please inspect these"})
    );
    assert_eq!(
        parts[2],
        json!({"type": "image_url", "image_url": {"url": format!("data:image/png;base64,{}", b64(&png))}})
    );
    assert_eq!(
        parts[3],
        json!({"type": "file", "file": {"filename": "invoice.pdf", "file_data": format!("data:application/pdf;base64,{}", b64(&pdf))}})
    );

    tracer.flush();
    let spans = exporter.spans();
    assert!(!spans.is_empty());
    for span in &spans {
        for kv in &span.attributes {
            if let Attr::String(val) = &kv.value {
                assert!(
                    !val.as_str().contains(";base64,"),
                    "base64 data URL leaked in span {} attr {}: {}",
                    span.name,
                    kv.key,
                    val.as_str()
                );
            }
        }
    }

    // Root trace input carries attachment metadata summaries
    let roots = exporter.roots("tessera.generation");
    let root_input = roots[0]
        .attributes
        .iter()
        .find(|kv| kv.key.as_str() == "langfuse.observation.input")
        .and_then(|kv| match &kv.value {
            Attr::String(s) => serde_json::from_str::<Value>(s.as_str()).ok(),
            _ => None,
        })
        .expect("root input json");
    assert_eq!(
        root_input["attachments"],
        serde_json::to_value(summarize_attachments(&env.attachments().unwrap())).unwrap()
    );
}

#[test]
fn simulate_attachments_tray_and_commands_cover_edge_cases() {
    assert_eq!(
        unescape_cli_path(r#"'/tmp/my file.txt'"#).unwrap(),
        "/tmp/my file.txt"
    );
    assert_eq!(
        unescape_cli_path(r#"/tmp/trailing\  "#).unwrap(),
        "/tmp/trailing "
    );
    assert!(unescape_cli_path("bad\0path").is_err());

    assert_eq!(
        infer_bare_mime_type("fake.txt", &valid_png_bytes()),
        "image/png"
    );
    assert_eq!(
        infer_bare_mime_type("notes.md", b"# title"),
        "text/markdown"
    );
    assert_eq!(
        infer_bare_mime_type("blob.bin", &[0x00, 0x01, 0xff]),
        "application/octet-stream"
    );

    let dir = std::env::temp_dir().join(format!("tessera-att-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let txt_path = dir.join("hello.txt");
    let png_path = dir.join("shot.png");
    std::fs::write(&txt_path, b"hello attachment").unwrap();
    std::fs::write(&png_path, valid_png_bytes()).unwrap();

    let f1 = load_attachment(txt_path.to_str().unwrap(), None, None).expect("loads txt");
    let f2 = load_attachment(png_path.to_str().unwrap(), None, None).expect("loads png");

    let tray = AttachmentTray::default();
    let s1 = stage_loaded_attachment(&tray, f1.clone()).expect("stages f1");
    let s2 = stage_loaded_attachment(&s1.tray, f2).expect("stages f2");
    assert_eq!(s2.tray.files.len(), 2);

    // Re-staging same canonical path replaces rather than duplicating
    let s3 = stage_loaded_attachment(&s2.tray, f1).expect("replaces f1");
    assert_eq!(s3.tray.files.len(), 2);

    let composed = compose_turn(Some("look"), &s3.tray.files);
    assert_eq!(composed.attachments.len(), 2);
    assert!(composed.context_text.contains("[attached file: hello.txt"));

    let wire = json!({"v": 1, "attachments": composed.attachments});
    assert!(matches!(
        check_envelope_fit(&wire),
        EnvelopeFitResult::Ok {
            requires_claim_check: false,
            ..
        }
    ));

    let rm = remove_attachment(&s3.tray, "#1").expect("removes #1");
    assert_eq!(rm.removed.filename, "hello.txt");
    assert_eq!(rm.tray.files.len(), 1);

    assert_eq!(parse_file_command("", None), FileCommand::List);
    assert_eq!(
        parse_file_command("send check this", None),
        FileCommand::Send(Some("check this".into()))
    );
    let cleared = execute_file_tray_command(&rm.tray, &FileCommand::Clear);
    assert!(cleared.changed);
    assert!(cleared.tray.files.is_empty());

    let _ = std::fs::remove_dir_all(&dir);
}
