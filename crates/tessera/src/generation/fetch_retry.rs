//! Automatic `web_fetch` retry (source parity: `generation/fetch-retry.ts`):
//! one repeat of an eligible GET/HEAD call after a positively identified
//! transport failure, inside the same call. Classification walks the
//! structural cause chain only; message text is never consulted, and
//! anything not positively identified fails closed.

/// The retry spends at most this long past the first failure, whatever the
/// request budget allows.
pub const FETCH_RETRY_ALLOWANCE_CAP_MS: u64 = 2_000;
/// A retry starts only when the request budget still covers the allowance
/// plus this reserve for the second attempt's own read.
pub const FETCH_RETRY_RESERVE_MS: u64 = 5_000;
/// The jittered wait before the retry runs 25–75 ms inclusive.
pub const FETCH_RETRY_DELAY_MIN_MS: u64 = 25;
pub const FETCH_RETRY_DELAY_MAX_MS: u64 = 75;

/// How the first attempt died, when the shape is positively identified.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FetchFailureClass {
    /// The connection died before response headers: a reset or aborted
    /// socket under a connect-phase failure.
    ConnectionInterrupted,
    /// An established response died before the body completed: a reset or
    /// aborted socket under a body-phase failure.
    TransferInterrupted,
    /// A measured timeout fired: the request timer or the body-read
    /// deadline. reqwest reports both through `is_timeout`.
    TransportTimeout,
}

/// Classify a request failure for the automatic retry. `None` means the
/// failure is not positively identified as retryable — fail closed.
/// reqwest mapping: `is_timeout` covers the original's chain-timer and
/// body-deadline timeouts. A body-phase error (`is_body`) or a hyper
/// incomplete message structurally identifies an established exchange
/// dying mid-flight — the original's transfer-interrupted case, whose
/// socket-code check was only needed because Node lumps every failure into
/// one `TypeError`. Decode, connect, and send phases fail deterministically
/// (bad encoding, refused host) unless a reset/aborted socket in the cause
/// chain proves the transport died, matching the original's
/// `ECONNRESET`/`UND_ERR_SOCKET` cause requirement. A send-phase reset is
/// the connection dying before response headers: connection-interrupted.
pub fn classify_fetch_failure(error: &reqwest::Error) -> Option<FetchFailureClass> {
    if error.is_timeout() {
        return Some(FetchFailureClass::TransportTimeout);
    }
    if error.is_body() || hyper_incomplete_message(error) {
        return Some(FetchFailureClass::TransferInterrupted);
    }
    if error.is_decode() || error.is_connect() || error.is_request() {
        let class = if error.is_decode() {
            FetchFailureClass::TransferInterrupted
        } else {
            FetchFailureClass::ConnectionInterrupted
        };
        return socket_interrupted(error).then_some(class);
    }
    None
}

/// Walk the cause chain for a hyper incomplete message: the request went
/// out and the response never completed. Depth-capped like the socket
/// walk below.
fn hyper_incomplete_message(error: &reqwest::Error) -> bool {
    let mut current: Option<&dyn std::error::Error> = Some(error);
    for _ in 0..16 {
        let Some(err) = current else {
            return false;
        };
        if let Some(hyper_err) = err.downcast_ref::<hyper::Error>()
            && hyper_err.is_incomplete_message()
        {
            return true;
        }
        current = err.source();
    }
    false
}

/// Walk the cause chain (depth-capped; chains do not cycle but a hostile
/// one must not hang the classifier) for a reset or aborted socket.
fn socket_interrupted(error: &reqwest::Error) -> bool {
    let mut current: Option<&dyn std::error::Error> = Some(error);
    for _ in 0..16 {
        let Some(err) = current else {
            return false;
        };
        if let Some(io) = err.downcast_ref::<std::io::Error>()
            && matches!(
                io.kind(),
                std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
            )
        {
            return true;
        }
        current = err.source();
    }
    false
}

/// The retry's own time box: at most the cap, whatever the request allows.
pub fn fetch_retry_allowance_ms(effective_timeout_ms: u64) -> u64 {
    FETCH_RETRY_ALLOWANCE_CAP_MS.min(effective_timeout_ms)
}

/// 25–75 ms inclusive for `random` in [0, 1). The caller supplies the
/// randomness so tests stay deterministic.
pub fn fetch_retry_delay_ms(random_unit: f64) -> u64 {
    let clamped = random_unit.clamp(0.0, 1.0);
    FETCH_RETRY_DELAY_MIN_MS
        + ((clamped * (FETCH_RETRY_DELAY_MAX_MS - FETCH_RETRY_DELAY_MIN_MS + 1) as f64)
            .floor()
            .min((FETCH_RETRY_DELAY_MAX_MS - FETCH_RETRY_DELAY_MIN_MS) as f64) as u64)
}

/// Jitter for production calls without a randomness dependency: the clock's
/// sub-second nanos folded into the 25–75 ms window.
pub fn production_retry_delay_ms() -> u64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.subsec_nanos() as u64)
        .unwrap_or(0);
    FETCH_RETRY_DELAY_MIN_MS + nanos % (FETCH_RETRY_DELAY_MAX_MS - FETCH_RETRY_DELAY_MIN_MS + 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One loopback HTTP peer with a scripted first reply. Hermetic:
    /// loopback only, no external traffic. Resets are real RSTs: the peer
    /// only closes once request bytes sit unread in its receive buffer
    /// (peeked, never consumed), so the close carries a reset and reqwest
    /// can positively identify the interrupted transport.
    async fn serve_once(reply: &[u8], tarpit: bool, settle_ms: u64) -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("loopback binds");
        let addr = listener.local_addr().expect("loopback has an addr");
        let bytes = reply.to_owned();
        tokio::spawn(async move {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            if tarpit {
                futures::future::pending::<()>().await;
            }
            let mut peeked = [0_u8; 1];
            // The request lands in milliseconds; spinning past it keeps the
            // table fast while guaranteeing unread bytes before the close.
            for _ in 0..10_000 {
                match socket.peek(&mut peeked).await {
                    Ok(n) if n > 0 => break,
                    _ => tokio::task::yield_now().await,
                }
            }
            let _ = tokio::io::AsyncWriteExt::write_all(&mut socket, &bytes).await;
            // Letting the peer consume the reply first pins the failure to
            // the body phase; closing immediately races header parsing.
            if settle_ms > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(settle_ms)).await;
            }
        });
        addr
    }

    async fn get_tarpit(addr: std::net::SocketAddr, timeout_ms: u64) -> reqwest::Error {
        reqwest::Client::builder()
            .build()
            .expect("a client builds")
            .get(format!("http://{addr}/"))
            .timeout(std::time::Duration::from_millis(timeout_ms))
            .send()
            .await
            .expect_err("the tarpit times out")
    }

    /// The request's failure from whichever phase breaks: the send or
    /// the body drain, mirroring how the engine reads (headers first, then
    /// the capped body).
    async fn get(addr: std::net::SocketAddr, timeout_ms: u64) -> reqwest::Error {
        let client = reqwest::Client::builder().build().expect("a client builds");
        let response = match client
            .get(format!("http://{addr}/"))
            .timeout(std::time::Duration::from_millis(timeout_ms))
            .send()
            .await
        {
            Ok(response) => response,
            Err(error) => return error,
        };
        match response.bytes().await {
            Ok(_) => panic!("the scripted peer breaks the exchange"),
            Err(error) => error,
        }
    }

    #[tokio::test]
    async fn classify_table_pins_each_transport_shape() {
        // A tarpit trips the request timer: transport timeout.
        let addr = serve_once(b"", true, 0).await;
        let error = get_tarpit(addr, 100).await;
        assert!(error.is_timeout(), "{error:?}");
        assert_eq!(
            classify_fetch_failure(&error),
            Some(FetchFailureClass::TransportTimeout)
        );

        // Ten of one hundred promised bytes, then RST: the established
        // exchange dies mid-flight. The settle lets the peer consume the
        // headers first, so the failure lands in the body phase.
        let addr = serve_once(
            b"HTTP/1.1 200 OK\r\ncontent-length: 100\r\nconnection: close\r\n\r\n0123456789",
            false,
            300,
        )
        .await;
        let error = get(addr, 5_000).await;
        assert_eq!(
            classify_fetch_failure(&error),
            Some(FetchFailureClass::TransferInterrupted),
            "{error:?}"
        );

        // Nothing after accept, then close: the connection dies before
        // response headers.
        let addr = serve_once(b"", false, 0).await;
        let error = get(addr, 5_000).await;
        assert_eq!(
            classify_fetch_failure(&error),
            Some(FetchFailureClass::ConnectionInterrupted),
            "{error:?}"
        );

        // A closed port refuses: connect fails with no reset in the chain,
        // so classification fails closed.
        let probe = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("loopback binds");
        let addr = probe.local_addr().expect("loopback has an addr");
        drop(probe);
        let error = reqwest::Client::builder()
            .build()
            .expect("a client builds")
            .get(format!("http://{addr}/"))
            .timeout(std::time::Duration::from_millis(5_000))
            .send()
            .await
            .expect_err("refused connects fail");
        assert!(error.is_connect(), "{error:?}");
        assert_eq!(classify_fetch_failure(&error), None);
    }

    #[test]
    fn allowance_caps_at_two_seconds() {
        assert_eq!(fetch_retry_allowance_ms(30_000), 2_000);
        assert_eq!(fetch_retry_allowance_ms(2_000), 2_000);
        assert_eq!(fetch_retry_allowance_ms(500), 500);
        assert_eq!(fetch_retry_allowance_ms(0), 0);
    }

    #[test]
    fn delay_spans_the_window_edges() {
        assert_eq!(fetch_retry_delay_ms(0.0), 25);
        assert_eq!(fetch_retry_delay_ms(1.0), 75);
        assert_eq!(fetch_retry_delay_ms(0.5), 50);
    }

    #[test]
    fn delay_clamps_out_of_range_randomness() {
        assert_eq!(fetch_retry_delay_ms(-1.0), 25);
        assert_eq!(fetch_retry_delay_ms(2.0), 75);
    }

    #[test]
    fn production_delay_stays_in_window() {
        for _ in 0..100 {
            let delay = production_retry_delay_ms();
            assert!(
                (FETCH_RETRY_DELAY_MIN_MS..=FETCH_RETRY_DELAY_MAX_MS).contains(&delay),
                "{delay} escapes the window"
            );
        }
    }
}
