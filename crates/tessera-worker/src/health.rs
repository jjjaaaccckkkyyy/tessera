//! Minimal zero-Axum HTTP/1.1 health probe (`/healthz`, `/readyz`) for
//! `tessera-worker` containers so the worker never compiles an HTTP framework.

use redis::aio::ConnectionManager;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

pub async fn serve_health_probe(
    listener: TcpListener,
    redis: ConnectionManager,
    shutdown: CancellationToken,
) {
    loop {
        let accepted = tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            res = listener.accept() => res,
        };
        let Ok((mut stream, _)) = accepted else {
            continue;
        };
        let mut con = redis.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 512];
            let n = match tokio::time::timeout(
                std::time::Duration::from_secs(2),
                stream.read(&mut buf),
            )
            .await
            {
                Ok(Ok(n)) if n > 0 => n,
                _ => return,
            };
            let first_line = std::str::from_utf8(&buf[..n])
                .unwrap_or("")
                .lines()
                .next()
                .unwrap_or("");
            let path = first_line.split_whitespace().nth(1).unwrap_or("");
            let (status, body) = match path {
                "/healthz" => ("200 OK", r#"{"status":"ok"}"#),
                "/readyz" => match redis::cmd("PING").query_async::<String>(&mut con).await {
                    Ok(_) => ("200 OK", r#"{"status":"ready"}"#),
                    Err(_) => ("503 Service Unavailable", r#"{"status":"unavailable"}"#),
                },
                _ => ("404 Not Found", r#"{"error":"not found"}"#),
            };
            log::trace!(path, status; "worker health probe answered");
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        });
    }
}
