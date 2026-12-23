//! Unit 5: `fetch_content` (Content-Type parsing, WHATWG charset decoding,
//! HTML extraction) and hardened `web_fetch` (early header refusal, bodyless
//! responses, NUL refusal, post-extraction & SVG shrinking, request
//! validation, operational headers, and `web_fetch`/`extract_document` tool
//! framing).
//!
//! Hermetic: runs against a local `tokio::net::TcpListener` with allowlist +
//! `skip_ssrf_check_for_allowed_hosts` enabled; no external network calls.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::{Map, Value, json};
use tessera::generation::CallOutcome;
use tessera::generation::fetch::{
    BoundFetch, FetchConfig, GuardedFetch, SVG_SHRINK_MAX_BYTES, execute_fetch_call,
    fetch_tool_definition,
};
use tessera::generation::fetch_content::{
    FetchMediaClass, FetchRefusalReason, classify_fetch_content_type, decode_response_bytes,
    extract_html_markdown, extract_html_text, parse_content_type_header,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

fn local_engine(max_response_bytes: u64) -> GuardedFetch {
    let config = FetchConfig {
        bundle_enabled: true,
        methods: vec![
            "GET".into(),
            "HEAD".into(),
            "POST".into(),
            "PUT".into(),
            "DELETE".into(),
        ],
        max_hops: 3,
        timeout_ms: 5_000,
        max_response_bytes,
        shrink_threshold_bytes: 262_144,
        domain_blocklist: vec![],
        domain_allowlist: vec!["127.0.0.1".into()],
        domain_allowlist_mode: true,
        skip_ssrf_check_for_allowed_hosts: true,
        signer: "none".into(),
        signer_key_ref: None,
    };
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("reqwest client builds");
    GuardedFetch::new(&config, &client)
}

fn bound(shrink_threshold_bytes: u64, max_response_bytes: u64) -> BoundFetch {
    BoundFetch {
        methods: vec![
            "GET".into(),
            "HEAD".into(),
            "POST".into(),
            "PUT".into(),
            "DELETE".into(),
        ],
        max_hops: 3,
        timeout_ms: 5_000,
        max_response_bytes,
        shrink_threshold_bytes,
    }
}

fn call_args(value: Value) -> Map<String, Value> {
    value.as_object().expect("json object").clone()
}

fn unwrap_answered_json(outcome: CallOutcome) -> Value {
    match outcome {
        CallOutcome::Answered(text) => serde_json::from_str(&text).expect("valid JSON observation"),
        CallOutcome::DeadlineExceeded => panic!("unexpected deadline exceeded"),
    }
}

async fn serve_raw_once(response: Vec<u8>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let mut buf = [0u8; 4096];
        let _ = socket.read(&mut buf).await;
        let _ = socket.write_all(&response).await;
        let _ = socket.shutdown().await;
    });
    format!("http://{addr}/")
}

#[test]
fn content_type_parser_handles_quoted_params_and_comma_joined_headers() {
    let parsed = parse_content_type_header(Some(
        r#"TEXT/HTML; param="a, b; charset=bad"; charset="UTF-8""#,
    ));
    assert_eq!(parsed.bare.as_deref(), Some("text/html"));
    assert_eq!(parsed.charset.as_deref(), Some("utf-8"));

    let joined =
        parse_content_type_header(Some("application/json, application/json; charset=utf-8"));
    assert_eq!(joined.bare.as_deref(), Some("application/json"));
    assert_eq!(joined.charset.as_deref(), Some("utf-8"));

    let overridden =
        parse_content_type_header(Some("text/plain; charset=latin1, application/ld+json"));
    assert_eq!(overridden.bare.as_deref(), Some("application/ld+json"));
    assert_eq!(overridden.charset, None);
}

#[test]
fn classify_fetch_content_type_covers_expanded_text_and_refusals() {
    assert!(matches!(
        classify_fetch_content_type(Some("application/xhtml+xml; charset=utf-8")),
        FetchMediaClass::Html { ref content_type, .. } if content_type == "application/xhtml+xml"
    ));
    assert!(matches!(
        classify_fetch_content_type(Some("text/x-markdown")),
        FetchMediaClass::Markdown { ref content_type, .. } if content_type == "text/x-markdown"
    ));
    for allowed in [
        "application/ld+json",
        "application/atom+xml",
        "application/vnd.oai.openapi+yaml",
        "image/svg+xml",
        "application/x-www-form-urlencoded",
        "application/ndjson",
        "application/jsonl",
        "application/ecmascript",
        "application/graphql",
        "application/toml",
        "text/csv",
    ] {
        assert!(
            matches!(
                classify_fetch_content_type(Some(allowed)),
                FetchMediaClass::Text { .. }
            ),
            "{allowed} must classify as text"
        );
    }
    assert!(matches!(
        classify_fetch_content_type(None),
        FetchMediaClass::Refuse {
            reason: FetchRefusalReason::Missing,
            content_type: None,
        }
    ));
    assert!(matches!(
        classify_fetch_content_type(Some("text/event-stream")),
        FetchMediaClass::Refuse {
            reason: FetchRefusalReason::EventStream,
            ..
        }
    ));
    assert!(matches!(
        classify_fetch_content_type(Some("application/pdf")),
        FetchMediaClass::Refuse {
            reason: FetchRefusalReason::Unsupported,
            ..
        }
    ));
}

#[test]
fn decode_response_bytes_supports_boms_header_charset_and_html_meta() {
    // UTF-8 BOM stripped.
    let utf8_bom = [0xef, 0xbb, 0xbf, b'h', b'i'];
    let text_media = classify_fetch_content_type(Some("text/plain"));
    assert_eq!(decode_response_bytes(&utf8_bom, &text_media), "hi");

    // UTF-16LE BOM decoded.
    let utf16le = [0xff, 0xfe, b'A', 0x00, b'B', 0x00];
    assert_eq!(decode_response_bytes(&utf16le, &text_media), "AB");

    // Header charset windows-1252 (0x80 = €).
    let cp1252_media = classify_fetch_content_type(Some("text/plain; charset=windows-1252"));
    assert_eq!(decode_response_bytes(&[0x80, b'5'], &cp1252_media), "€5");

    // HTML meta prescan ignores comments and picks windows-1252.
    let html_media = classify_fetch_content_type(Some("text/html"));
    let mut html_bytes =
        b"<!-- <meta charset=\"utf-8\"> --><meta charset=\"windows-1252\"><p>Price: ".to_vec();
    html_bytes.push(0x80);
    html_bytes.extend_from_slice(b"9</p>");
    let decoded = decode_response_bytes(&html_bytes, &html_media);
    assert!(decoded.contains("€9"), "decoded HTML: {decoded}");

    // HTML meta utf-16 maps to UTF-8 per WHATWG prescan.
    let utf8_html = "<meta charset=\"utf-16\"><p>café</p>".as_bytes();
    assert_eq!(
        extract_html_text(&decode_response_bytes(utf8_html, &html_media)),
        "café"
    );
    assert_eq!(
        extract_html_markdown("<h1>Café</h1><p>One</p>"),
        "# Café\n\nOne"
    );
}

#[tokio::test]
async fn early_refusal_at_headers_cancels_binary_and_sse_with_metadata() {
    let body_sent_after_delay = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&body_sent_after_delay);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let mut buf = [0u8; 4096];
        let _ = socket.read(&mut buf).await;
        let headers = concat!(
            "HTTP/1.1 200 OK\r\n",
            "Content-Type: text/event-stream\r\n",
            "ETag: \"sse-1\"\r\n",
            "Retry-After: 30\r\n",
            "Allow: GET, HEAD\r\n",
            "Content-Disposition: inline\r\n",
            "Link: <https://example.com/next>; rel=\"next\"\r\n",
            "Transfer-Encoding: chunked\r\n",
            "\r\n",
        );
        let _ = socket.write_all(headers.as_bytes()).await;
        // Wait briefly; if client drops the stream on headers, writes fail.
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        if socket.write_all(b"5\r\ndata:\r\n").await.is_ok() {
            flag.store(true, Ordering::SeqCst);
        }
    });

    let engine = local_engine(65_536);
    let out = unwrap_answered_json(
        execute_fetch_call(
            &call_args(json!({
                "method": "GET",
                "url": format!("http://{addr}/events"),
                "workingLines": "Check event stream"
            })),
            &bound(65_536, 65_536),
            &engine,
            &CancellationToken::new(),
        )
        .await,
    );
    assert!(
        out["error"]
            .as_str()
            .unwrap()
            .contains("text/event-stream is an unbounded event stream")
    );
    assert!(
        out["error"]
            .as_str()
            .unwrap()
            .contains("Retrying the same URL cannot succeed")
    );
    assert_eq!(out["status"], json!(200));
    assert_eq!(out["contentType"], json!("text/event-stream"));
    assert_eq!(out["ETag"], json!("\"sse-1\""));
    assert_eq!(out["Retry-After"], json!("30"));
    assert_eq!(out["Allow"], json!("GET, HEAD"));
    assert_eq!(out["Content-Disposition"], json!("inline"));
    assert_eq!(
        out["Link"],
        json!("<https://example.com/next>; rel=\"next\"")
    );
    assert!(out.get("body").is_none());

    // PDF with Content-Length > 0 refused at headers with metadata.
    let pdf_url = serve_raw_once(
        b"HTTP/1.1 200 OK\r\nContent-Type: application/pdf\r\nContent-Length: 4\r\n\r\n%PDF"
            .to_vec(),
    )
    .await;
    let pdf_out = unwrap_answered_json(
        execute_fetch_call(
            &call_args(json!({
                "method": "GET",
                "url": pdf_url,
                "workingLines": "Read PDF link"
            })),
            &bound(65_536, 65_536),
            &engine,
            &CancellationToken::new(),
        )
        .await,
    );
    assert!(
        pdf_out["error"]
            .as_str()
            .unwrap()
            .contains("application/pdf is not a supported text media type")
    );
    assert_eq!(pdf_out["status"], json!(200));
    assert_eq!(pdf_out["contentType"], json!("application/pdf"));
    assert_eq!(pdf_out["Content-Length"], json!("4"));
}

#[tokio::test]
async fn bodyless_and_zero_byte_responses_bypass_content_type_refusal() {
    let engine = local_engine(65_536);

    // 204 No Content with no Content-Type.
    let url_204 = serve_raw_once(b"HTTP/1.1 204 No Content\r\n\r\n".to_vec()).await;
    let out_204 = unwrap_answered_json(
        execute_fetch_call(
            &call_args(json!({
                "method": "GET",
                "url": url_204,
                "workingLines": "Check 204"
            })),
            &bound(65_536, 65_536),
            &engine,
            &CancellationToken::new(),
        )
        .await,
    );
    assert_eq!(out_204["status"], json!(204));
    assert_eq!(out_204["body"], json!(""));
    assert!(out_204.get("error").is_none());

    // HEAD on application/pdf with Content-Length > 0.
    let url_head = serve_raw_once(
        b"HTTP/1.1 200 OK\r\nContent-Type: application/pdf\r\nContent-Length: 1024\r\n\r\n"
            .to_vec(),
    )
    .await;
    let out_head = unwrap_answered_json(
        execute_fetch_call(
            &call_args(json!({
                "method": "HEAD",
                "url": url_head,
                "workingLines": "Inspect PDF headers"
            })),
            &bound(65_536, 65_536),
            &engine,
            &CancellationToken::new(),
        )
        .await,
    );
    assert_eq!(out_head["status"], json!(200));
    assert_eq!(out_head["contentType"], json!("application/pdf"));
    assert_eq!(out_head["Content-Length"], json!("1024"));
    assert_eq!(out_head["body"], json!(""));

    // Chunked missing Content-Type with 0-byte body succeeds; non-empty chunk refuses.
    let url_empty_chunked =
        serve_raw_once(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n".to_vec())
            .await;
    let out_empty = unwrap_answered_json(
        execute_fetch_call(
            &call_args(json!({
                "method": "GET",
                "url": url_empty_chunked,
                "workingLines": "Check empty chunked"
            })),
            &bound(65_536, 65_536),
            &engine,
            &CancellationToken::new(),
        )
        .await,
    );
    assert_eq!(out_empty["status"], json!(200));
    assert_eq!(out_empty["body"], json!(""));

    let url_nonempty_chunked = serve_raw_once(
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\ndata\r\n0\r\n\r\n".to_vec(),
    )
    .await;
    let out_missing = unwrap_answered_json(
        execute_fetch_call(
            &call_args(json!({
                "method": "GET",
                "url": url_nonempty_chunked,
                "workingLines": "Check missing type"
            })),
            &bound(65_536, 65_536),
            &engine,
            &CancellationToken::new(),
        )
        .await,
    );
    assert!(
        out_missing["error"]
            .as_str()
            .unwrap()
            .contains("the response carries none")
    );
}

#[tokio::test]
async fn nul_bytes_and_oversize_unencoded_headers_are_refused() {
    let engine = local_engine(1_024);

    // NUL byte inside text/plain.
    let nul_url = serve_raw_once(
        b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 5\r\n\r\nhi\x00no"
            .to_vec(),
    )
    .await;
    let nul_out = unwrap_answered_json(
        execute_fetch_call(
            &call_args(json!({
                "method": "GET",
                "url": nul_url,
                "workingLines": "Read text file"
            })),
            &bound(65_536, 1_024),
            &engine,
            &CancellationToken::new(),
        )
        .await,
    );
    assert!(
        nul_out["error"]
            .as_str()
            .unwrap()
            .contains("contains binary NUL bytes")
    );

    // Oversize unencoded Content-Length refused immediately at headers.
    let huge_url = serve_raw_once(
        b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 999999\r\n\r\n".to_vec(),
    )
    .await;
    let huge_out = unwrap_answered_json(
        execute_fetch_call(
            &call_args(json!({
                "method": "GET",
                "url": huge_url,
                "workingLines": "Read huge text"
            })),
            &bound(65_536, 1_024),
            &engine,
            &CancellationToken::new(),
        )
        .await,
    );
    assert!(
        huge_out["error"]
            .as_str()
            .unwrap()
            .contains("exceeded 1024 bytes")
    );
}

#[tokio::test]
async fn shrink_runs_post_extraction_for_html_and_caps_svg_at_64_kib() {
    let engine = local_engine(262_144);

    // HTML with huge <script> (> threshold) but short visible text: MUST NOT shrink!
    let chrome = "x".repeat(500);
    let html_body = format!(
        "<html><head><script>{chrome}</script></head><body><p>Short text.</p></body></html>"
    );
    let html_url = serve_raw_once(
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\n\r\n{html_body}",
            html_body.len()
        )
        .into_bytes(),
    )
    .await;
    let html_out = unwrap_answered_json(
        execute_fetch_call(
            &call_args(json!({
                "method": "GET",
                "url": html_url,
                "workingLines": "Read HTML page"
            })),
            &bound(100, 262_144),
            &engine,
            &CancellationToken::new(),
        )
        .await,
    );
    assert_eq!(html_out["body"], json!("Short text."));

    // Oversized text/markdown shrinks at Markdown boundary with [truncated].
    let md_body = format!(
        "# Section\n\n{}\n\n## Second\n\n{}",
        "word ".repeat(30),
        "more ".repeat(30)
    );
    let md_url = serve_raw_once(
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/markdown\r\nContent-Length: {}\r\n\r\n{md_body}",
            md_body.len()
        )
        .into_bytes(),
    )
    .await;
    let md_out = unwrap_answered_json(
        execute_fetch_call(
            &call_args(json!({
                "method": "GET",
                "url": md_url,
                "workingLines": "Read Markdown doc"
            })),
            &bound(80, 262_144),
            &engine,
            &CancellationToken::new(),
        )
        .await,
    );
    let shrunk_md = md_out["body"].as_str().unwrap();
    assert!(shrunk_md.len() <= 80);
    assert!(shrunk_md.ends_with("[truncated]"));

    // Oversized image/svg+xml capped at SVG_SHRINK_MAX_BYTES (64 KiB) even when threshold is 256 KiB.
    let svg_body = format!("<svg>{}</svg>", "a".repeat(SVG_SHRINK_MAX_BYTES + 2_000));
    let svg_url = serve_raw_once(
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: image/svg+xml\r\nContent-Length: {}\r\n\r\n{svg_body}",
            svg_body.len()
        )
        .into_bytes(),
    )
    .await;
    let svg_out = unwrap_answered_json(
        execute_fetch_call(
            &call_args(json!({
                "method": "GET",
                "url": svg_url,
                "workingLines": "Read SVG graphic"
            })),
            &bound(262_144, 262_144),
            &engine,
            &CancellationToken::new(),
        )
        .await,
    );
    let shrunk_svg = svg_out["body"].as_str().unwrap();
    assert!(shrunk_svg.len() <= SVG_SHRINK_MAX_BYTES);
    assert!(shrunk_svg.ends_with("[truncated]"));
}

#[tokio::test]
async fn request_validation_tightens_method_protocol_headers_and_body() {
    let engine = local_engine(65_536);
    let b = bound(65_536, 65_536);

    // Body on GET refused.
    let get_body = unwrap_answered_json(
        execute_fetch_call(
            &call_args(json!({
                "method": " get ",
                "url": "https://example.com/",
                "workingLines": "Fetch page",
                "body": "nope"
            })),
            &b,
            &engine,
            &CancellationToken::new(),
        )
        .await,
    );
    assert!(
        get_body["error"]
            .as_str()
            .unwrap()
            .contains("GET requests cannot carry a body")
    );

    // Body on HEAD refused.
    let head_body = unwrap_answered_json(
        execute_fetch_call(
            &call_args(json!({
                "method": "HEAD",
                "url": "https://example.com/",
                "workingLines": "Check head",
                "body": "nope"
            })),
            &b,
            &engine,
            &CancellationToken::new(),
        )
        .await,
    );
    assert!(
        head_body["error"]
            .as_str()
            .unwrap()
            .contains("HEAD requests cannot carry a body")
    );

    // Non-http(s) protocol refused.
    let file_proto = unwrap_answered_json(
        execute_fetch_call(
            &call_args(json!({
                "method": "GET",
                "url": "file:///etc/passwd",
                "workingLines": "Try file URL"
            })),
            &b,
            &engine,
            &CancellationToken::new(),
        )
        .await,
    );
    assert!(
        file_proto["error"]
            .as_str()
            .unwrap()
            .contains("url protocol must be http: or https:")
    );

    // Header value with CRLF or non-ByteString char refused.
    let bad_hdr = unwrap_answered_json(
        execute_fetch_call(
            &call_args(json!({
                "method": "GET",
                "url": "https://example.com/",
                "workingLines": "Try bad header",
                "headers": { "Accept": "text/plain\r\nX-Injected: 1" }
            })),
            &b,
            &engine,
            &CancellationToken::new(),
        )
        .await,
    );
    assert!(
        bad_hdr["error"]
            .as_str()
            .unwrap()
            .contains("disallowed control or non-ByteString characters")
    );

    let non_bytestring = unwrap_answered_json(
        execute_fetch_call(
            &call_args(json!({
                "method": "GET",
                "url": "https://example.com/",
                "workingLines": "Try unicode header",
                "headers": { "Accept-Language": "en-US, €" }
            })),
            &b,
            &engine,
            &CancellationToken::new(),
        )
        .await,
    );
    assert!(
        non_bytestring["error"]
            .as_str()
            .unwrap()
            .contains("disallowed control or non-ByteString characters")
    );
}

#[test]
fn web_fetch_description_distinguishes_direct_fetches_from_llm_extraction() {
    let def = fetch_tool_definition();
    let desc = def["function"]["description"].as_str().unwrap();
    assert!(desc.contains("HTTP/API calls or directly fetching raw/text content"));
    assert!(desc.contains("rather than LLM-backed extraction"));
    assert!(!desc.contains("extract_document"));
}
