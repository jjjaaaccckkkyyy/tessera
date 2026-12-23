//! Hermetic behavioral contract tests for [`tessera_transport::Streams::memory`].

use std::collections::HashSet;
use std::time::Duration;

use serde_json::json;
use tessera_transport::{DEFAULT_READ_LIMIT, Event, Streams, TransportError};

#[tokio::test]
async fn register_generates_distinct_opaque_ids_and_enforces_ownership() {
    let streams = Streams::memory();
    let clone = streams.clone();

    let id1 = streams
        .register("agent-alpha", "sub-alice", "cli-web")
        .await
        .unwrap();
    let id2 = clone
        .register("agent-alpha", "sub-alice", "cli-web")
        .await
        .unwrap();

    assert_ne!(id1, id2);
    assert!(!id1.is_empty());
    assert!(!id1.contains("agent-alpha"));
    assert!(!id1.contains("sub-alice"));
    assert!(!id1.contains("cli-web"));

    assert!(
        clone
            .authorized(&id1, "agent-alpha", "sub-alice", "cli-web")
            .await
            .unwrap()
    );
    assert!(
        !clone
            .authorized(&id1, "agent-beta", "sub-alice", "cli-web")
            .await
            .unwrap()
    );
    assert!(
        !clone
            .authorized(&id1, "agent-alpha", "sub-bob", "cli-web")
            .await
            .unwrap()
    );
    assert!(
        !clone
            .authorized(&id1, "agent-alpha", "sub-alice", "cli-other")
            .await
            .unwrap()
    );
    assert!(
        !clone
            .authorized("nonexistent", "agent-alpha", "sub-alice", "cli-web")
            .await
            .unwrap()
    );
    assert!(
        !clone
            .authorized("", "agent-alpha", "sub-alice", "cli-web")
            .await
            .unwrap()
    );

    assert_eq!(
        clone.agent(&id1, "sub-alice", "cli-web").await.unwrap(),
        Some("agent-alpha".to_owned())
    );
    assert_eq!(clone.agent(&id1, "sub-bob", "cli-web").await.unwrap(), None);
    assert_eq!(
        clone.agent(&id1, "sub-alice", "cli-other").await.unwrap(),
        None
    );
    assert_eq!(
        clone
            .agent("nonexistent", "sub-alice", "cli-web")
            .await
            .unwrap(),
        None
    );
    assert_eq!(clone.agent("", "sub-alice", "cli-web").await.unwrap(), None);
}

#[tokio::test]
async fn register_validates_inputs_and_allows_client_credentials_empty_sub() {
    let streams = Streams::memory();

    let err = streams.register("", "sub-1", "client-1").await.unwrap_err();
    assert!(matches!(
        err.downcast_ref::<TransportError>(),
        Some(TransportError::InvalidInput { .. })
    ));

    let err = streams.register("agent-1", "", "").await.unwrap_err();
    assert!(matches!(
        err.downcast_ref::<TransportError>(),
        Some(TransportError::InvalidInput { .. })
    ));

    let id = streams
        .register("agent-1", "", "confidential-client")
        .await
        .unwrap();
    assert!(
        streams
            .authorized(&id, "agent-1", "", "confidential-client")
            .await
            .unwrap()
    );
    assert_eq!(
        streams.agent(&id, "", "confidential-client").await.unwrap(),
        Some("agent-1".to_owned())
    );
}

#[tokio::test]
async fn cross_agent_delivery_is_rejected_without_side_effects() {
    let streams = Streams::memory();
    let id = streams
        .register("agent-a", "sub-1", "client-1")
        .await
        .unwrap();

    for kind in ["plan", "reply"] {
        let err = streams
            .publish(&id, "agent-b", "msg-1", kind, &json!({"hijack": true}))
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<TransportError>(),
            Some(&TransportError::AgentMismatch)
        );
    }

    assert!(streams.read(&id, "0-0").await.unwrap().is_empty());

    // Legitimate owner can still publish the terminal reply for msg-1.
    let reply_id = streams
        .publish(&id, "agent-a", "msg-1", "reply", &json!({"ok": true}))
        .await
        .unwrap();
    let events = streams.read(&id, "0-0").await.unwrap();
    assert_eq!(
        events,
        vec![Event {
            id: reply_id,
            kind: "reply".into(),
            payload: json!({"ok": true}),
        }]
    );
}

#[tokio::test]
async fn plan_allows_multiple_and_reply_is_terminal_and_idempotent_by_generation_id() {
    let streams = Streams::memory();
    let id = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();

    let p1 = streams
        .publish(
            &id,
            "agent-1",
            "msg-1",
            "plan",
            &json!({"line": "searching"}),
        )
        .await
        .unwrap();
    let p2 = streams
        .publish(
            &id,
            "agent-1",
            "msg-1",
            "plan",
            &json!({"line": "drafting"}),
        )
        .await
        .unwrap();
    assert_ne!(p1, p2);

    // Concurrent + sequential duplicate reply publications converge on one event.
    let mut joins = Vec::new();
    for i in 0..16 {
        let s = streams.clone();
        let oid = id.clone();
        joins.push(tokio::spawn(async move {
            s.publish(
                &oid,
                "agent-1",
                "msg-1",
                "reply",
                &json!({"text": format!("attempt-{i}")}),
            )
            .await
            .unwrap()
        }));
    }
    let mut returned_ids = HashSet::new();
    for j in joins {
        returned_ids.insert(j.await.unwrap());
    }
    assert_eq!(returned_ids.len(), 1);
    let reply_id = returned_ids.into_iter().next().unwrap();

    // Retrying reply again returns the exact same event ID.
    let retry_id = streams
        .publish(&id, "agent-1", "msg-1", "reply", &json!({"text": "retry"}))
        .await
        .unwrap();
    assert_eq!(retry_id, reply_id);

    // A late plan for the already-replied generation_id is rejected.
    let late_plan_err = streams
        .publish(&id, "agent-1", "msg-1", "plan", &json!({"line": "stale"}))
        .await
        .unwrap_err();
    assert_eq!(
        late_plan_err.downcast_ref::<TransportError>(),
        Some(&TransportError::ReplyAlreadyPublished)
    );

    // A second generation_id on the same stream operates independently.
    let p3 = streams
        .publish(&id, "agent-1", "msg-2", "plan", &json!({"line": "next"}))
        .await
        .unwrap();
    let r2 = streams
        .publish(&id, "agent-1", "msg-2", "reply", &json!({"text": "done-2"}))
        .await
        .unwrap();

    let events = streams.read(&id, "0-0").await.unwrap();
    assert_eq!(events.len(), 5);
    assert_eq!(events[0].id, p1);
    assert_eq!(events[0].kind, "plan");
    assert_eq!(events[1].id, p2);
    assert_eq!(events[1].kind, "plan");
    assert_eq!(events[2].id, reply_id);
    assert_eq!(events[2].kind, "reply");
    assert_eq!(events[3].id, p3);
    assert_eq!(events[3].kind, "plan");
    assert_eq!(events[4].id, r2);
    assert_eq!(events[4].kind, "reply");
}

#[tokio::test]
async fn publish_validates_kind_and_stream_existence() {
    let streams = Streams::memory();
    let id = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();

    let err = streams
        .publish(&id, "agent-1", "msg-1", "unknown", &json!({}))
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<TransportError>(),
        Some(&TransportError::InvalidKind {
            kind: "unknown".into()
        })
    );

    let err = streams
        .publish("missing-id", "agent-1", "msg-1", "plan", &json!({}))
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<TransportError>(),
        Some(&TransportError::StreamNotFound)
    );
}

#[tokio::test]
async fn read_is_nonblocking_paged_exclusive_and_bounded() {
    let streams = Streams::memory();
    assert!(streams.read("unknown", "0-0").await.unwrap().is_empty());

    let id = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();
    assert!(streams.read(&id, "0-0").await.unwrap().is_empty());

    let total = DEFAULT_READ_LIMIT * 2 + 37;
    let mut published_ids = Vec::with_capacity(total);
    for i in 0..total {
        let eid = streams
            .publish(
                &id,
                "agent-1",
                &format!("msg-{i}"),
                "plan",
                &json!({"seq": i}),
            )
            .await
            .unwrap();
        published_ids.push(eid);
    }

    let page1 = streams.read(&id, "0-0").await.unwrap();
    assert_eq!(page1.len(), DEFAULT_READ_LIMIT);
    assert_eq!(page1[0].id, published_ids[0]);
    assert_eq!(
        page1.last().unwrap().id,
        published_ids[DEFAULT_READ_LIMIT - 1]
    );

    // Exclusive of page1's last ID.
    let page2 = streams.read(&id, &page1.last().unwrap().id).await.unwrap();
    assert_eq!(page2.len(), DEFAULT_READ_LIMIT);
    assert_eq!(page2[0].id, published_ids[DEFAULT_READ_LIMIT]);

    let page3 = streams.read(&id, &page2.last().unwrap().id).await.unwrap();
    assert_eq!(page3.len(), 37);
    assert_eq!(page3.last().unwrap().id, published_ids[total - 1]);

    let page4 = streams.read(&id, &page3.last().unwrap().id).await.unwrap();
    assert!(page4.is_empty());

    // u64::MAX boundary returns empty without error.
    assert!(
        streams
            .read(&id, "18446744073709551615-18446744073709551615")
            .await
            .unwrap()
            .is_empty()
    );

    // Malformed `after` rejects at boundary.
    let err = streams.read(&id, "not-an-id").await.unwrap_err();
    assert!(matches!(
        err.downcast_ref::<TransportError>(),
        Some(TransportError::InvalidStreamId { .. })
    ));

    // Custom read limit is enforced.
    let custom = streams.with_read_limit(3).unwrap();
    let small = custom.read(&id, "0-0").await.unwrap();
    assert_eq!(small.len(), 3);

    let zero_err = custom.with_read_limit(0).unwrap_err();
    assert!(matches!(
        zero_err.downcast_ref::<TransportError>(),
        Some(TransportError::InvalidInput { .. })
    ));
}

#[tokio::test]
async fn with_ttls_rejects_zero_and_enforces_rolling_retention() {
    let err = Streams::memory()
        .with_ttls(Duration::ZERO, Duration::from_secs(10))
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<TransportError>(),
        Some(TransportError::InvalidInput { .. })
    ));

    let err = Streams::memory()
        .with_ttls(Duration::from_secs(10), Duration::ZERO)
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<TransportError>(),
        Some(TransportError::InvalidInput { .. })
    ));

    let streams = Streams::memory()
        .with_ttls(Duration::from_secs(10), Duration::from_millis(150))
        .unwrap();
    let id = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();

    let e1 = streams
        .publish(&id, "agent-1", "m1", "plan", &json!({"n": 1}))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(90)).await;
    let e2 = streams
        .publish(&id, "agent-1", "m2", "plan", &json!({"n": 2}))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(90)).await;
    // e1 is now ~180ms old (> 150ms retention), e2 is ~90ms old (< 150ms).
    let e3 = streams
        .publish(&id, "agent-1", "m2", "reply", &json!({"n": 3}))
        .await
        .unwrap();

    let events = streams.read(&id, "0-0").await.unwrap();
    let ids: Vec<&str> = events.iter().map(|e| e.id.as_str()).collect();
    assert!(!ids.contains(&e1.as_str()), "expired event must be trimmed");
    assert_eq!(ids, vec![e2.as_str(), e3.as_str()]);
}

#[tokio::test]
async fn ensure_for_agent_is_idempotent_isolated_and_validates_inputs() {
    let streams = Streams::memory();

    let err = streams
        .ensure_for_agent("", "sub-1", "client-a")
        .await
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<TransportError>(),
        Some(TransportError::InvalidInput { .. })
    ));

    let err = streams
        .ensure_for_agent("agent-1", "", "")
        .await
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<TransportError>(),
        Some(TransportError::InvalidInput { .. })
    ));

    // Concurrent calls for the same tuple converge on one outletId.
    let mut joins = Vec::new();
    for _ in 0..16 {
        let s = streams.clone();
        joins.push(tokio::spawn(async move {
            s.ensure_for_agent("agent-1", "sub-1", "client-a")
                .await
                .unwrap()
        }));
    }
    let mut ids = HashSet::new();
    for j in joins {
        ids.insert(j.await.unwrap());
    }
    assert_eq!(ids.len(), 1);
    let primary = ids.into_iter().next().unwrap();

    assert_eq!(
        streams
            .ensure_for_agent("agent-1", "sub-1", "client-a")
            .await
            .unwrap(),
        primary
    );
    assert!(
        streams
            .authorized(&primary, "agent-1", "sub-1", "client-a")
            .await
            .unwrap()
    );
    assert!(
        !streams
            .authorized(&primary, "agent-2", "sub-1", "client-a")
            .await
            .unwrap()
    );
    assert!(
        !streams
            .authorized(&primary, "agent-1", "sub-2", "client-a")
            .await
            .unwrap()
    );
    assert!(
        !streams
            .authorized(&primary, "agent-1", "sub-1", "client-b")
            .await
            .unwrap()
    );

    let other_agent = streams
        .ensure_for_agent("agent-2", "sub-1", "client-a")
        .await
        .unwrap();
    let other_sub = streams
        .ensure_for_agent("agent-1", "sub-2", "client-a")
        .await
        .unwrap();
    let other_client = streams
        .ensure_for_agent("agent-1", "sub-1", "client-b")
        .await
        .unwrap();
    let client_creds = streams
        .ensure_for_agent("agent-1", "", "confidential-client")
        .await
        .unwrap();
    let gen_outlet = streams
        .ensure_for_generation("agent-1", "sub-1", "client-a", "gen-1")
        .await
        .unwrap();

    // Length-prefixed hashing prevents concatenation collisions.
    let split_a = streams.ensure_for_agent("a", "bc", "d").await.unwrap();
    let split_b = streams.ensure_for_agent("ab", "c", "d").await.unwrap();
    assert_ne!(split_a, split_b);

    let all: HashSet<_> = [
        primary,
        other_agent,
        other_sub,
        other_client,
        client_creds,
        gen_outlet,
    ]
    .into_iter()
    .collect();
    assert_eq!(all.len(), 6);
}

#[tokio::test]
async fn ensure_for_generation_is_idempotent_and_scoped_to_owner() {
    let streams = Streams::memory();
    let first = streams
        .ensure_for_generation("agent-1", "sub-1", "client-a", "gen-1")
        .await
        .unwrap();
    let retry = streams
        .ensure_for_generation("agent-1", "sub-1", "client-a", "gen-1")
        .await
        .unwrap();
    assert_eq!(
        first, retry,
        "duplicate retry must return the same outletId"
    );
    assert!(
        streams
            .authorized(&first, "agent-1", "sub-1", "client-a")
            .await
            .unwrap()
    );
    assert!(
        !streams
            .authorized(&first, "agent-1", "sub-2", "client-a")
            .await
            .unwrap()
    );
    let other_gen = streams
        .ensure_for_generation("agent-1", "sub-1", "client-a", "gen-2")
        .await
        .unwrap();
    assert_ne!(first, other_gen);
}

#[tokio::test]
async fn subscribe_receives_live_deltas_and_durable_wakes() {
    use tessera_transport::LiveSignal;
    let streams = Streams::memory();
    let outlet = streams
        .register("agent-1", "sub-1", "client-a")
        .await
        .unwrap();
    let mut sub = streams.subscribe(&outlet).await.unwrap();
    assert!(sub.is_live());

    streams
        .publish_delta(&outlet, "agent-1", "gen-1", "delta", "hello ")
        .await
        .unwrap();
    let sig = tokio::time::timeout(std::time::Duration::from_secs(1), sub.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        sig,
        LiveSignal::Delta {
            generation_id: "gen-1".into(),
            kind: "delta".into(),
            text: "hello ".into(),
        }
    );

    // Ephemeral deltas never enter the 24h durable stream.
    assert!(streams.read(&outlet, "0-0").await.unwrap().is_empty());

    // Cross-agent delta publish fails closed.
    assert!(
        streams
            .publish_delta(&outlet, "agent-other", "msg-1", "delta", "nope")
            .await
            .is_err()
    );

    // Durable reply wakes the live subscriber immediately.
    let reply_id = streams
        .publish(
            &outlet,
            "agent-1",
            "msg-1",
            "reply",
            &serde_json::json!({"replyText": "done"}),
        )
        .await
        .unwrap();
    let wake = tokio::time::timeout(std::time::Duration::from_secs(1), sub.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        wake,
        LiveSignal::DurableWake {
            id: reply_id,
            kind: "reply".into(),
        }
    );
}

#[tokio::test]
async fn none_subscription_is_not_live_and_returns_none() {
    let mut sub = tessera_transport::LiveSubscription::none();
    assert!(!sub.is_live());
    assert_eq!(sub.recv().await, None);
    assert!(!sub.is_live());
}

#[tokio::test]
async fn open_delta_publisher_validates_owner_streams_deltas_without_durable_writes_and_preserves_direct_apis()
 {
    use tessera_transport::LiveSignal;

    let streams = Streams::memory()
        .with_ttls(Duration::from_millis(80), Duration::from_secs(60))
        .unwrap();
    let outlet = streams
        .register("agent-1", "sub-1", "client-a")
        .await
        .unwrap();

    // Rejects missing outletId.
    let err = streams
        .open_delta_publisher("missing-outlet", "agent-1")
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<TransportError>(),
        Some(&TransportError::StreamNotFound)
    );

    // Rejects empty outletId and empty agent_id.
    let err = streams
        .open_delta_publisher("", "agent-1")
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<TransportError>(),
        Some(&TransportError::StreamNotFound)
    );
    let err = streams.open_delta_publisher(&outlet, "").await.unwrap_err();
    assert!(matches!(
        err.downcast_ref::<TransportError>(),
        Some(TransportError::InvalidInput { .. })
    ));

    // Rejects cross-agent outletId.
    let err = streams
        .open_delta_publisher(&outlet, "agent-other")
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<TransportError>(),
        Some(&TransportError::AgentMismatch)
    );

    // Succeeds for owning agent and delivers deltas to live subscribers.
    let publisher = streams
        .open_delta_publisher(&outlet, "agent-1")
        .await
        .unwrap();
    let publisher_clone = publisher.clone();
    let mut sub = streams.subscribe(&outlet).await.unwrap();

    // Validates generation_id and kind on publish_delta.
    let err = publisher
        .publish_delta("", "delta", "ignored")
        .await
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<TransportError>(),
        Some(TransportError::InvalidInput { .. })
    ));
    let err = publisher
        .publish_delta("gen-1", "plan", "not-a-delta-kind")
        .await
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<TransportError>(),
        Some(TransportError::InvalidInput { .. })
    ));

    // Empty valid text is a no-op.
    publisher.publish_delta("gen-1", "delta", "").await.unwrap();

    for (kind, text) in [
        ("delta", "hello "),
        ("reasoning", "thinking"),
        ("tool", r#"{"name":"search"}"#),
    ] {
        publisher_clone
            .publish_delta("gen-1", kind, text)
            .await
            .unwrap();
        let sig = tokio::time::timeout(Duration::from_secs(1), sub.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            sig,
            LiveSignal::Delta {
                generation_id: "gen-1".into(),
                kind: kind.into(),
                text: text.into(),
            }
        );
    }

    // Never appends to the 24h durable stream.
    assert!(streams.read(&outlet, "0-0").await.unwrap().is_empty());

    // Direct Streams::publish_delta still checks ownership and refreshes TTL;
    // wait past initial 80ms TTL without direct calls so lean publisher proves
    // it does not refresh registration TTL.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let err = streams
        .open_delta_publisher(&outlet, "agent-1")
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<TransportError>(),
        Some(&TransportError::StreamNotFound)
    );

    // Fresh outlet verifies direct Streams::publish_delta and Streams::publish stay unchanged.
    let fresh = streams
        .register("agent-1", "sub-1", "client-a")
        .await
        .unwrap();
    let mut fresh_sub = streams.subscribe(&fresh).await.unwrap();
    let err = streams
        .publish_delta(&fresh, "agent-other", "gen-2", "delta", "blocked")
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<TransportError>(),
        Some(&TransportError::AgentMismatch)
    );
    streams
        .publish_delta(&fresh, "agent-1", "gen-2", "delta", "direct")
        .await
        .unwrap();
    let sig = tokio::time::timeout(Duration::from_secs(1), fresh_sub.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        sig,
        LiveSignal::Delta {
            generation_id: "gen-2".into(),
            kind: "delta".into(),
            text: "direct".into(),
        }
    );
    let reply_id = streams
        .publish(&fresh, "agent-1", "gen-2", "reply", &json!({"ok": true}))
        .await
        .unwrap();
    assert_eq!(streams.read(&fresh, "0-0").await.unwrap().len(), 1);
    let wake = tokio::time::timeout(Duration::from_secs(1), fresh_sub.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        wake,
        LiveSignal::DurableWake {
            id: reply_id,
            kind: "reply".into(),
        }
    );
}
