//! The wire fields for exclusive steps (design 2026-12-04, section 2.4) and their compatibility.
//!
//! Three promises, each tested here:
//!
//! 1. A message in the old format (from a relay or client without steps) still decodes, and the
//!    new fields read as absent.
//! 2. A message in the new format decodes in an old decoder: the new fields are skipped. The old
//!    decoder is 7d26fcd's own: `corpus_7d26fcd.json` holds what it read from each new-format
//!    message, captured by running 7d26fcd on them (with every relay-to-client message as
//!    7d26fcd encodes it, and the client events its relay handles).
//! 3. A message that has none of the new fields set encodes exactly as before, so an old peer
//!    receives the same bytes it always did.
//!
//! Plus: a new field of the wrong shape never costs the message it rides on, and a step
//! refusal never reads as a refusal of the connection.

use serde_json::json;

use super::{DOC, joined, session};
use crate::live::{LockEvent, Work};
use crate::proto::{ClientMsg, LockState, ReleaseReason, ServerMsg, StepCaps};
use crate::{Effect, emit, receive};

/// The corpus captured from 7d26fcd (see its `captured_from`).
fn corpus() -> serde_json::Value {
    serde_json::from_str(include_str!("corpus_7d26fcd.json")).expect("the corpus")
}

/// `msg` with every field steps added unset: what an old decoder can know of it.
fn without_new_fields(msg: ServerMsg) -> ServerMsg {
    match msg {
        ServerMsg::Joined { doc, peer, seq, space, roster, locks, replay_until, fallback, text_cap, heartbeat, history_lost, .. } => {
            ServerMsg::Joined {
                doc,
                peer,
                seq,
                space,
                roster,
                locks: locks.into_iter().map(|l| LockState::new(l.scope, l.holder)).collect(),
                replay_until,
                fallback,
                text_cap,
                heartbeat,
                history_lost,
                step: None,
            }
        }
        ServerMsg::Op { step: _, doc, seq, origin, local, command, params, scope } => {
            ServerMsg::Op { doc, seq, origin, local, command, params, scope, step: None }
        }
        ServerMsg::LockReleased { doc, scope, .. } => ServerMsg::LockReleased { doc, scope, reason: None, seq: None, token: None },
        ServerMsg::LockDenied { doc, scope, holder, .. } => ServerMsg::LockDenied { doc, scope, holder, retry_ms: None },
        ServerMsg::PresenceLock { doc, scope, holder, .. } => ServerMsg::PresenceLock { doc, scope, holder, kind: None, token: None, lease_ms: None },
        ServerMsg::Error { doc, detail, local, code, .. } => ServerMsg::Error { doc, detail, local, code, scope: None, reason: None, retry_ms: None },
        other => other,
    }
}

fn split(msg: &ServerMsg) -> serde_json::Value {
    let mut v = serde_json::to_value(msg).unwrap();
    let event = v.as_object_mut().unwrap().remove("t").unwrap();
    json!({ "event": event, "body": v })
}

/// Every new-format message an older client can be sent, with every new field set.
fn new_format() -> Vec<(&'static str, serde_json::Value)> {
    vec![
        (
            "joined",
            json!({ "doc": DOC, "peer": "me", "seq": 3, "space": 7, "roster": [], "replay_until": 3,
                    "locks": [{ "scope": "doc/step", "holder": "bob~1", "kind": "layout", "token": 9, "lease_ms": 10000 }],
                    "step": { "available": true, "lease_ms": 10000, "max_bytes": 4194304 } }),
        ),
        ("op", json!({ "doc": DOC, "seq": 4, "origin": "bob~1", "local": 2, "command": "crdt.text", "params": { "ops": [] }, "step": 9 })),
        ("lock_released", json!({ "doc": DOC, "scope": "doc/step", "reason": "done", "seq": 4 })),
        ("presence_lock", json!({ "doc": DOC, "scope": "doc/step", "holder": "bob~1", "kind": "layout", "token": 9, "lease_ms": 10000 })),
        ("error", json!({ "doc": DOC, "detail": "steps are not available", "code": "step_unavailable", "scope": "doc/step" })),
    ]
}

/// Promise 1: the shapes an older relay sends decode, the new fields absent.
#[test]
fn old_format_messages_decode_with_the_new_fields_absent() {
    let joined =
        receive("joined", json!({ "doc": DOC, "peer": "me", "seq": 3, "space": 7, "roster": [], "locks": [{ "scope": "B2", "holder": "bob" }] }))
            .expect("joined");
    let ServerMsg::Joined { step: None, locks, .. } = joined else { panic!("{joined:?}") };
    assert_eq!(locks, vec![LockState::new("B2", "bob")]);

    let op = receive("op", json!({ "doc": DOC, "seq": 4, "origin": "bob", "command": "crdt.text", "params": {} })).expect("op");
    assert!(matches!(op, ServerMsg::Op { step: None, .. }), "{op:?}");

    let released = receive("lock_released", json!({ "doc": DOC, "scope": "B2" })).expect("released");
    assert!(matches!(released, ServerMsg::LockReleased { reason: None, seq: None, .. }), "{released:?}");

    let busy = receive("presence_lock", json!({ "doc": DOC, "scope": "B2", "holder": "bob" })).expect("presence");
    assert!(matches!(busy, ServerMsg::PresenceLock { kind: None, token: None, lease_ms: None, .. }), "{busy:?}");

    let error = receive("error", json!({ "doc": DOC, "detail": "read only", "local": null })).expect("error");
    assert!(matches!(error, ServerMsg::Error { scope: None, code: None, .. }), "{error:?}");
}

/// Promise 1, against 7d26fcd's own encoding of every relay-to-client message (every field
/// set): each decodes here, and encodes back byte for byte.
#[test]
fn every_message_as_7d26fcd_encodes_it_reads_and_encodes_as_before() {
    let corpus = corpus();
    let old = corpus["old_wire"].as_array().expect("old_wire");
    assert!(old.len() >= 15, "the corpus lost messages");
    for entry in old {
        let event = entry["event"].as_str().unwrap();
        let msg = receive(event, entry["body"].clone()).unwrap_or_else(|| panic!("{event} as 7d26fcd sends it is unreadable"));
        assert_eq!(split(&msg), *entry, "{event} encodes differently now");
    }
}

/// Promise 2: 7d26fcd read every new-format message (a `room_caps` excepted: an old client never
/// listens for that event), and what it read is exactly the message without the new fields.
#[test]
fn the_7d26fcd_decoder_reads_every_new_format_message() {
    let corpus = corpus();
    for entry in corpus["read_by_old"].as_array().expect("read_by_old") {
        let sent = &entry["sent"];
        let event = sent["event"].as_str().unwrap();
        let ours = receive(event, sent["body"].clone()).unwrap_or_else(|| panic!("{event}: this build cannot read its own format"));
        // The sample is this build's own encoding: it reads back to the same JSON.
        assert_eq!(split(&ours), *sent, "{event}: the sample is not this build's encoding");
        if event == "room_caps" {
            assert!(entry["read"].is_null(), "7d26fcd knew room_caps");
            assert!(!corpus["old_wire"].as_array().unwrap().iter().any(|e| e["event"] == "room_caps"));
            continue;
        }
        assert!(!entry["read"].is_null(), "7d26fcd could not read {event}: {}", entry["error"]);
        assert_eq!(entry["read"], split(&without_new_fields(ours)), "{event}: 7d26fcd read something else");
    }
    // And the relay of 7d26fcd reads a lock request that names a kind (`src/tests.rs`,
    // `step_fields_compat`); it has no handler for the staging events, so a client sends them
    // only where the room offers them.
    let events: Vec<&str> = corpus["relay_events"].as_array().unwrap().iter().filter_map(|e| e.as_str()).collect();
    assert!(events.contains(&"lock") && events.contains(&"submit"), "{events:?}");
    let part = ClientMsg::StagePart { doc: DOC.to_owned(), grant: 9, n: 1, of: 2, bytes: "AAE=".to_owned() };
    let commit = ClientMsg::Commit { doc: DOC.to_owned(), grant: 9, local: Some(3) };
    for msg in [part, commit] {
        assert!(!events.contains(&emit(&msg).0), "the 7d26fcd relay handles {}", emit(&msg).0);
    }
}

/// Promise 1 again, for this crate's own decoder: the new format reads back with every field.
#[test]
fn new_format_messages_decode_with_every_field() {
    let msgs: Vec<ServerMsg> = new_format().into_iter().map(|(e, v)| receive(e, v).unwrap_or_else(|| panic!("{e} unreadable"))).collect();
    let caps = StepCaps { available: true, lease_ms: 10_000, max_bytes: 4 * 1024 * 1024, ..StepCaps::default() };
    assert!(
        matches!(&msgs[0], ServerMsg::Joined { step: Some(c), locks, .. } if *c == caps && locks[0].kind.as_deref() == Some("layout") && locks[0].token == Some(9) && locks[0].lease_ms == Some(10_000))
    );
    assert!(matches!(msgs[1], ServerMsg::Op { step: Some(9), .. }));
    assert!(matches!(msgs[2], ServerMsg::LockReleased { reason: Some(ReleaseReason::Done), seq: Some(4), .. }));
    assert!(matches!(&msgs[3], ServerMsg::PresenceLock { kind: Some(k), token: Some(9), lease_ms: Some(10_000), .. } if k == "layout"));
    assert!(
        matches!(&msgs[4], ServerMsg::Error { scope: Some(s), code: Some(c), local: None, .. } if s == "doc/step" && c == crate::STEP_UNAVAILABLE)
    );
    let caps_msg = receive("room_caps", json!({ "doc": DOC, "step": { "available": false } })).expect("room_caps");
    assert_eq!(
        caps_msg,
        ServerMsg::RoomCaps { doc: DOC.to_owned(), step: Some(StepCaps { available: false, lease_ms: 0, max_bytes: 0, ..StepCaps::default() }) }
    );
    for msg in msgs {
        let text = serde_json::to_string(&msg).unwrap();
        assert_eq!(crate::decode(&text).unwrap(), msg, "{text}");
    }
}

/// Promise 3: with the new fields unset, every message encodes as it did before.
#[test]
fn unset_new_fields_leave_the_wire_as_it_was() {
    let d = || DOC.to_owned();
    let cases = [
        (
            serde_json::to_value(ServerMsg::Op {
                doc: d(),
                seq: 4,
                origin: "bob".to_owned(),
                local: None,
                command: "c".to_owned(),
                params: json!({}),
                scope: None,
                step: None,
            })
            .unwrap(),
            json!({ "t": "op", "doc": DOC, "seq": 4, "origin": "bob", "command": "c", "params": {} }),
        ),
        (
            serde_json::to_value(ServerMsg::LockReleased { doc: d(), scope: "B2".to_owned(), reason: None, seq: None, token: None }).unwrap(),
            json!({ "t": "lock_released", "doc": DOC, "scope": "B2" }),
        ),
        (
            serde_json::to_value(ServerMsg::PresenceLock {
                doc: d(),
                scope: "B2".to_owned(),
                holder: "bob".to_owned(),
                kind: None,
                token: None,
                lease_ms: None,
            })
            .unwrap(),
            json!({ "t": "presence_lock", "doc": DOC, "scope": "B2", "holder": "bob" }),
        ),
        (
            serde_json::to_value(ServerMsg::Error {
                doc: d(),
                detail: "x".to_owned(),
                local: None,
                code: None,
                scope: None,
                reason: None,
                retry_ms: None,
            })
            .unwrap(),
            json!({ "t": "error", "doc": DOC, "detail": "x" }),
        ),
        (serde_json::to_value(LockState::new("B2", "bob")).unwrap(), json!({ "scope": "B2", "holder": "bob" })),
        (
            serde_json::to_value(ClientMsg::Lock { doc: d(), scope: "B2".to_owned(), kind: None, slow: false }).unwrap(),
            json!({ "t": "lock", "doc": DOC, "scope": "B2" }),
        ),
    ];
    for (now, before) in cases {
        assert_eq!(now, before);
    }
    assert!(serde_json::to_value(joined(1)).unwrap().get("step").is_none());
    // The event body an older relay reads.
    assert_eq!(emit(&ClientMsg::Lock { doc: DOC.to_owned(), scope: "B2".to_owned(), kind: None, slow: false }), ("lock", json!({ "scope": "B2" })));
    assert_eq!(
        emit(&ClientMsg::Lock { doc: DOC.to_owned(), scope: "doc/step".to_owned(), kind: Some("table".to_owned()), slow: false }),
        ("lock", json!({ "scope": "doc/step", "kind": "table" }))
    );
}

/// A new field a relay gets wrong reads as absent; the op, the join, the release still land.
#[test]
fn a_new_field_of_the_wrong_shape_never_costs_the_message() {
    let op = receive("op", json!({ "doc": DOC, "seq": 4, "origin": "bob", "command": "crdt.text", "params": {}, "step": "nine" })).expect("op");
    assert!(matches!(op, ServerMsg::Op { seq: 4, step: None, .. }));
    let joined = receive(
        "joined",
        json!({ "doc": DOC, "peer": "me", "seq": 3, "roster": [], "locks": [{ "scope": "s", "holder": "h", "token": -1 }], "step": 5 }),
    )
    .expect("joined");
    assert!(matches!(&joined, ServerMsg::Joined { step: None, locks, .. } if locks[0].token.is_none()));
    let released = receive("lock_released", json!({ "doc": DOC, "scope": "B2", "reason": 3, "seq": "x" })).expect("released");
    assert!(matches!(released, ServerMsg::LockReleased { reason: None, seq: None, .. }));
    // A reason this build does not know is still a reason.
    let later = receive("lock_released", json!({ "doc": DOC, "scope": "B2", "reason": "evicted" })).expect("released");
    assert!(matches!(later, ServerMsg::LockReleased { reason: Some(ReleaseReason::Other), .. }));
    let busy = receive("presence_lock", json!({ "doc": DOC, "scope": "B2", "holder": "bob", "kind": ["x"], "lease_ms": 1.5 })).expect("presence");
    assert!(matches!(busy, ServerMsg::PresenceLock { kind: None, lease_ms: None, .. }));
}

/// A step refusal is about one request. Read as a refusal of the connection it would stop the
/// hub reconnecting for good.
#[test]
fn a_step_refusal_never_reads_as_a_refused_connection() {
    let all = [
        crate::STEP_UNAVAILABLE,
        crate::STEP_RATE,
        crate::STEP_TOO_LARGE,
        crate::STEP_NO_RIGHT,
        crate::STEP_READ_ONLY,
        crate::STAGE_INCOMPLETE,
        crate::STAGE_ORDER,
        crate::STAGE_TOO_LARGE,
        crate::STAGE_GRANT_ENDED,
    ];
    for code in all {
        assert!(crate::is_step_refusal(code), "{code}");
        for scope in [None, Some("doc/step".to_owned())] {
            let e = ServerMsg::Error {
                doc: DOC.to_owned(),
                detail: "no".to_owned(),
                local: None,
                code: Some(code.to_owned()),
                scope,
                reason: None,
                retry_ms: None,
            };
            assert_eq!(e.refuses_connection(), None, "{e:?}");
            assert_eq!(e.step_refusal(), Some(code));
        }
    }
    // Any scoped error is about that request.
    let scoped = ServerMsg::Error {
        doc: DOC.to_owned(),
        detail: "x".to_owned(),
        local: None,
        code: Some("later".to_owned()),
        scope: Some("s".to_owned()),
        reason: None,
        retry_ms: None,
    };
    assert_eq!(scoped.refuses_connection(), None);
    // The connection refusals are unchanged.
    for code in [crate::REFUSED_AUTH, crate::REFUSED_PROTO, crate::REFUSED_FULL, crate::REFUSED_SCHEMA, "a later one"] {
        let e = ServerMsg::Error {
            doc: DOC.to_owned(),
            detail: "no".to_owned(),
            local: None,
            code: Some(code.to_owned()),
            scope: None,
            reason: None,
            retry_ms: None,
        };
        assert_eq!(e.refuses_connection(), Some(code));
        assert_eq!(e.step_refusal(), None);
    }
}

#[test]
fn a_step_kind_is_a_short_code_or_nothing() {
    for ok in ["layout", "table", "A", "abcdefghijklmnop"] {
        assert_eq!(crate::step_kind(ok), Some(ok));
    }
    for bad in ["", "abcdefghijklmnopq", "page setup", "lay-out", "x1", "ünï", "<b>"] {
        assert_eq!(crate::step_kind(bad), None, "{bad:?}");
    }
    let s = session();
    assert_eq!(
        s.request_lock_for(crate::STEP_SCOPE, "layout"),
        ClientMsg::Lock { doc: DOC.to_owned(), scope: "doc/step".to_owned(), kind: Some("layout".to_owned()), slow: false }
    );
    assert_eq!(
        s.request_lock_for(crate::STEP_SCOPE, "Bob says hi"),
        ClientMsg::Lock { doc: DOC.to_owned(), scope: "doc/step".to_owned(), kind: None, slow: false }
    );
}

#[test]
fn the_ephemeral_payloads_are_small_and_fixed() {
    assert_eq!(serde_json::to_value(crate::StepReady { token: 9, seq: 41 }).unwrap(), json!({ "token": 9, "seq": 41 }));
    assert_eq!(serde_json::to_value(crate::Standby { on: true, token: Some(9) }).unwrap(), json!({ "on": true, "token": 9 }));
    assert_eq!((crate::STEP_READY_KIND, crate::STANDBY_KIND, crate::CAP_STEP), ("step_ready", "standby", "step"));
    assert!(crate::STEP_SCOPE.len() <= 64 && crate::PART_SCOPE_PREFIX == "part/");
}

// ---- the session -----------------------------------------------------------

#[test]
fn a_step_presence_reaches_the_app_with_its_kind_token_and_lease() {
    let mut s = session();
    let msg =
        receive("presence_lock", json!({ "doc": DOC, "scope": "doc/step", "holder": "bob~1", "kind": "layout", "token": 9, "lease_ms": 10000 }))
            .unwrap();
    let out = s.handle(msg);
    let busy = Effect::LockBusy {
        scope: "doc/step".to_owned(),
        holder: "bob~1".to_owned(),
        kind: Some("layout".to_owned()),
        token: Some(9),
        lease_ms: Some(10_000),
    };
    assert_eq!(out.last(), Some(&busy));
    let held = s.remote_lock("doc/step").expect("recorded");
    assert_eq!((held.kind.as_deref(), held.token, held.lease_ms), (Some("layout"), Some(9), Some(10_000)));
    // A denial by the same holder keeps what the presence said.
    s.handle(ServerMsg::LockDenied { doc: DOC.to_owned(), scope: "doc/step".to_owned(), holder: "bob~1".to_owned(), retry_ms: None });
    assert_eq!(s.remote_lock("doc/step").and_then(|l| l.token), Some(9));
    let released = receive("lock_released", json!({ "doc": DOC, "scope": "doc/step", "reason": "done", "seq": 12 })).unwrap();
    assert_eq!(
        s.handle(released),
        vec![Effect::LockDropped { scope: "doc/step".to_owned(), reason: Some(ReleaseReason::Done), seq: Some(12), token: None }]
    );
    assert!(s.remote_lock("doc/step").is_none());
}

#[test]
fn a_join_records_a_step_in_progress() {
    let mut s = crate::Session::new(DOC);
    let msg = receive(
        "joined",
        json!({ "doc": DOC, "peer": "me", "seq": 3, "space": 7, "roster": [], "locks": [{ "scope": "doc/step", "holder": "bob~1", "kind": "table", "token": 4, "lease_ms": 10000 }] }),
    )
    .unwrap();
    s.handle(msg);
    assert_eq!(s.remote_lock("doc/step").map(|l| (l.holder.as_str(), l.token)), Some(("bob~1", Some(4))));
    assert_eq!(s.blocked_by("doc/step"), Some("bob~1"));
}

#[test]
fn a_step_op_is_marked_after_it_is_applied_or_confirmed() {
    let mut s = session();
    let theirs =
        receive("op", json!({ "doc": DOC, "seq": 1, "origin": "bob~1", "command": "crdt.text", "params": { "ops": [] }, "step": 9 })).unwrap();
    let out = s.handle(theirs);
    assert!(matches!(out[0], Effect::Apply { seq: 1, .. }), "{out:?}");
    assert_eq!(out[1], Effect::StepOrdered { token: 9, seq: 1 });
    let msg = s.submit_crdt(crate::CRDT_TEXT, json!({ "ops": [] }));
    let ClientMsg::Submit { local, .. } = msg else { panic!("not a submit: {msg:?}") };
    let mine =
        receive("op", json!({ "doc": DOC, "seq": 2, "origin": "me", "local": local, "command": "crdt.text", "params": {}, "step": 11 })).unwrap();
    assert_eq!(s.handle(mine), vec![Effect::Confirmed { local, seq: 2 }, Effect::StepOrdered { token: 11, seq: 2 }]);
    // An ordinary op is not marked.
    let plain = receive("op", json!({ "doc": DOC, "seq": 3, "origin": "bob~1", "command": "crdt.text", "params": {} })).unwrap();
    assert_eq!(s.handle(plain).len(), 1);
}

#[test]
fn a_refused_step_request_reaches_the_caller_without_a_notice() {
    let mut s = session();
    let msg = receive(
        "error",
        json!({ "doc": DOC, "detail": "steps are not available here", "code": "step_unavailable", "scope": "doc/step", "reason": "old_peer" }),
    )
    .unwrap();
    assert_eq!(
        s.handle(msg),
        vec![Effect::LockFailed {
            scope: "doc/step".to_owned(),
            code: Some("step_unavailable".to_owned()),
            detail: "steps are not available here".to_owned(),
            reason: Some(crate::REASON_OLD_PEER.to_owned()),
            retry_ms: None,
        }]
    );
    // The pause of the looping-client guard reaches the caller too, scoped or not.
    let rate = receive("error", json!({ "doc": DOC, "detail": "slow down", "code": "step_rate", "retry_ms": 30000 })).unwrap();
    assert_eq!(
        s.handle(rate),
        vec![Effect::LockFailed {
            scope: "doc/step".to_owned(),
            code: Some("step_rate".to_owned()),
            detail: "slow down".to_owned(),
            reason: None,
            retry_ms: Some(30_000),
        }]
    );
    // An unscoped error stays a notice, as before.
    let plain = receive("error", json!({ "doc": DOC, "detail": "read only" })).unwrap();
    assert_eq!(s.handle(plain), vec![Effect::Notice { detail: "read only".to_owned() }]);
}

#[test]
fn room_caps_are_kept_and_raised_only_when_they_change() {
    let caps = StepCaps { available: true, lease_ms: 10_000, max_bytes: 4 << 20, ..StepCaps::default() };
    let mut s = crate::Session::new(DOC);
    // A relay without steps: nothing to say, nothing raised.
    assert!(!s.handle(joined(0)).iter().any(|e| matches!(e, Effect::RoomCaps { .. })));
    assert_eq!(s.step_caps(), None);
    let with = receive("joined", json!({ "doc": DOC, "peer": "me", "seq": 0, "space": 7, "roster": [], "locks": [], "step": caps })).unwrap();
    assert!(s.handle(with.clone()).contains(&Effect::RoomCaps { step: Some(caps.clone()) }));
    assert_eq!(s.step_caps(), Some(&caps));
    assert!(!s.handle(with).iter().any(|e| matches!(e, Effect::RoomCaps { .. })), "the same caps raised again");
    let off = StepCaps { available: false, ..caps.clone() };
    assert_eq!(s.handle(ServerMsg::RoomCaps { doc: DOC.to_owned(), step: Some(off.clone()) }), vec![Effect::RoomCaps { step: Some(off.clone()) }]);
    assert!(s.handle(ServerMsg::RoomCaps { doc: DOC.to_owned(), step: Some(off) }).is_empty());
    // A rejoin to a relay without steps turns them off.
    assert!(s.handle(joined(0)).contains(&Effect::RoomCaps { step: None }));
    assert_eq!(s.step_caps(), None);
}

// ---- Live ------------------------------------------------------------------

#[derive(Clone, Default)]
struct Hub0(std::rc::Rc<std::cell::RefCell<(Vec<ClientMsg>, Vec<ServerMsg>)>>);

impl crate::Hub for Hub0 {
    fn send(&mut self, msg: ClientMsg) -> crate::Result<()> {
        self.0.borrow_mut().0.push(msg);
        Ok(())
    }
    fn poll(&mut self) -> Vec<ServerMsg> {
        std::mem::take(&mut self.0.borrow_mut().1)
    }
    fn connected(&self) -> bool {
        true
    }
    fn set_space(&mut self, _: u32) {}
}

/// The step's op lands in the replica (its changes reported), and then the step is marked, so a
/// paused editor resumes on a document that already has the change.
#[test]
fn live_marks_a_step_after_its_changes() {
    use crate::{LiveDoc, SeedBlock, TextPayload};
    let hub = Hub0::default();
    let mut live: crate::Live<Hub0> = crate::Live::new(hub.clone(), DOC);
    let seed = [SeedBlock { id: 1, text: "hello".to_owned(), ..SeedBlock::default() }];
    live.seed(&seed).unwrap();
    hub.0.borrow_mut().1.push(joined(0));
    live.pump();
    // Bob's step: one update holding an extras write.
    let mut bob = LiveDoc::seeded(&seed).unwrap();
    bob.set_client(2).unwrap();
    let update = bob.set_extras(&[("sect", Some("{}"))]).unwrap();
    let params = serde_json::to_value(TextPayload::new(&update)).unwrap();
    hub.0.borrow_mut().1.extend([
        receive("presence_lock", json!({ "doc": DOC, "scope": "doc/step", "holder": "bob~1", "kind": "layout", "token": 9, "lease_ms": 10000 }))
            .unwrap(),
        receive("op", json!({ "doc": DOC, "seq": 1, "origin": "bob~1", "command": "crdt.text", "params": params, "step": 9 })).unwrap(),
        receive("lock_released", json!({ "doc": DOC, "scope": "doc/step", "reason": "done", "seq": 1 })).unwrap(),
    ]);
    let work = live.pump();
    let names: Vec<String> = work
        .iter()
        .map(|w| match w {
            Work::Lock(LockEvent::HeldByOther { kind, token, lease_ms, .. }) => format!("busy {kind:?} {token:?} {lease_ms:?}"),
            Work::Doc { changes } => format!("doc {changes:?}"),
            Work::Lock(LockEvent::StepOrdered { token, seq }) => format!("step {token} {seq}"),
            Work::Lock(LockEvent::Released { reason, seq, .. }) => format!("released {reason:?} {seq:?}"),
            other => format!("{other:?}"),
        })
        .collect();
    assert_eq!(names, ["busy Some(\"layout\") Some(9) Some(10000)", "doc [Extra { key: \"sect\" }]", "step 9 1", "released Some(Done) Some(1)",]);
    assert_eq!(live.doc().and_then(|d| d.extra("sect")).as_deref(), Some("{}"));
    assert_eq!(live.remote_lock("doc/step"), None);
}

#[test]
fn live_reports_room_caps_and_a_refused_step() {
    let hub = Hub0::default();
    let mut live: crate::Live<Hub0> = crate::Live::new(hub.clone(), DOC);
    let caps = StepCaps { available: true, lease_ms: 10_000, max_bytes: 4 << 20, ..StepCaps::default() };
    hub.0
        .borrow_mut()
        .1
        .push(receive("joined", json!({ "doc": DOC, "peer": "me", "seq": 0, "space": 7, "roster": [], "locks": [], "step": caps })).unwrap());
    let work = live.pump();
    assert!(work.iter().any(|w| matches!(w, Work::RoomCaps { step: Some(c) } if *c == caps)), "{work:?}");
    assert_eq!(live.step_caps(), Some(&caps));
    live.lock_for(crate::STEP_SCOPE, "layout").unwrap();
    assert_eq!(
        hub.0.borrow().0.last(),
        Some(&ClientMsg::Lock { doc: DOC.to_owned(), scope: "doc/step".to_owned(), kind: Some("layout".to_owned()), slow: false })
    );
    hub.0
        .borrow_mut()
        .1
        .push(receive("error", json!({ "doc": DOC, "detail": "too many", "code": "step_rate", "scope": "doc/step", "retry_ms": 30000 })).unwrap());
    let work = live.pump();
    let failed: Vec<&LockEvent> = work
        .iter()
        .filter_map(|w| match w {
            Work::Lock(e @ LockEvent::Failed { .. }) => Some(e),
            _ => None,
        })
        .collect();
    assert_eq!(
        failed,
        [&LockEvent::Failed {
            scope: "doc/step".to_owned(),
            code: Some(crate::STEP_RATE.to_owned()),
            detail: "too many".to_owned(),
            reason: None,
            retry_ms: Some(30_000),
            token: None,
        }],
        "{work:?}"
    );
    assert!(!work.iter().any(|w| matches!(w, Work::ConnectionRefused { .. })));
    assert!(live.notices.is_empty(), "a refused step is the caller's to explain: {:?}", live.notices);
}

/// 7d26fcd reads a step code with no `local` as a refused connection, scope or not (it does not
/// know `scope`). So a relay sends step codes only to a connection that named [`crate::CAP_STEPS`]:
/// `step_error_for` and `room_caps_for` give an old client nothing at all.
#[test]
fn an_old_client_never_receives_a_step_code_or_room_caps() {
    let corpus = corpus();
    let refused: Vec<(&str, bool)> = corpus["read_by_old"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["sent"]["event"] == "error")
        .map(|e| (e["sent"]["body"]["code"].as_str().unwrap(), e["refuses_connection"].is_string()))
        .collect();
    assert!(refused.iter().any(|(_, r)| *r), "7d26fcd no longer reads a step code as a refused connection: {refused:?}");
    let refusal = || crate::StepError {
        doc: DOC.to_owned(),
        detail: "steps are not available".to_owned(),
        code: crate::STEP_UNAVAILABLE.to_owned(),
        scope: Some("doc/step".to_owned()),
        reason: Some(crate::REASON_OLD_PEER.to_owned()),
        ..crate::StepError::default()
    };
    let caps = StepCaps { available: true, ..StepCaps::default() };
    for old_client in [vec![], vec!["step".to_owned()], vec!["Steps".to_owned(), "other".to_owned()]] {
        assert!(!crate::names_steps(&old_client));
        assert_eq!(crate::step_error_for(&old_client, refusal()), None, "{old_client:?} was sent a step code");
        assert_eq!(crate::room_caps_for(&old_client, DOC, Some(caps.clone())), None, "{old_client:?} was sent room_caps");
    }
    let new_client = vec!["other".to_owned(), crate::CAP_STEPS.to_owned()];
    let sent = crate::step_error_for(&new_client, refusal()).expect("a step-aware client hears the code");
    assert!(matches!(&sent, ServerMsg::Error { code: Some(c), reason: Some(r), .. } if c == "step_unavailable" && r == "old_peer"));
    assert_eq!(sent.refuses_connection(), None);
    assert_eq!(crate::room_caps_for(&new_client, DOC, None), Some(ServerMsg::RoomCaps { doc: DOC.to_owned(), step: None }));
    assert_eq!(crate::CAP_STEPS, "steps");
}

/// Section 13: a step in parts. Both messages encode as their events, read back, and a field of
/// the wrong shape refuses the message (the relay reads them; a client never receives them).
#[test]
fn staged_parts_and_their_commit_go_out_as_their_own_events() {
    let part = ClientMsg::StagePart { doc: DOC.to_owned(), grant: 9, n: 2, of: 3, bytes: "AAE=".to_owned() };
    assert_eq!(emit(&part), ("stage_part", json!({ "grant": 9, "n": 2, "of": 3, "bytes": "AAE=" })));
    let commit = ClientMsg::Commit { doc: DOC.to_owned(), grant: 9, local: Some(4) };
    assert_eq!(emit(&commit), ("commit", json!({ "grant": 9, "local": 4 })));
    assert_eq!(emit(&ClientMsg::Commit { doc: DOC.to_owned(), grant: 9, local: None }), ("commit", json!({ "grant": 9 })));
    for msg in [part, commit] {
        let text = serde_json::to_string(&msg).unwrap();
        assert_eq!(serde_json::from_str::<ClientMsg>(&text).unwrap(), msg, "{text}");
    }
    assert!(serde_json::from_value::<ClientMsg>(json!({ "t": "stage_part", "doc": DOC, "grant": "9", "n": 1, "of": 1, "bytes": "" })).is_err());
}

/// The room's terms for steps: why they are unavailable, and whether it stages parts. Both
/// lenient, and absent when unset (the encoding of the first R1 commit).
#[test]
fn step_caps_carry_a_reason_and_staging_leniently() {
    let caps = receive("room_caps", json!({ "doc": DOC, "step": { "available": false, "reason": "no_saver", "multipart": true } })).unwrap();
    assert!(matches!(&caps, ServerMsg::RoomCaps { step: Some(c), .. } if c.reason.as_deref() == Some(crate::REASON_NO_SAVER) && c.multipart));
    let odd = receive("room_caps", json!({ "doc": DOC, "step": { "available": true, "reason": 7, "multipart": "yes" } })).unwrap();
    assert_eq!(odd, ServerMsg::RoomCaps { doc: DOC.to_owned(), step: Some(StepCaps { available: true, ..StepCaps::default() }) });
    assert_eq!(serde_json::to_value(StepCaps::default()).unwrap(), json!({ "available": false, "lease_ms": 0, "max_bytes": 0 }));
    for (reason, code) in
        [(crate::REASON_OLD_PEER, "old_peer"), (crate::REASON_NO_SAVER, "no_saver"), (crate::REASON_OFF, "off"), (crate::REASON_NO_RIGHT, "no_right")]
    {
        assert_eq!(reason, code);
    }
    let rate = receive("error", json!({ "doc": DOC, "detail": "slow down", "code": "step_rate", "scope": "doc/step", "retry_ms": 3000 })).unwrap();
    assert!(matches!(rate, ServerMsg::Error { retry_ms: Some(3000), reason: None, .. }));
    let bad = receive("error", json!({ "doc": DOC, "detail": "x", "code": "step_unavailable", "reason": ["x"], "retry_ms": -4 })).unwrap();
    assert!(matches!(bad, ServerMsg::Error { retry_ms: None, reason: None, .. }));
}

#[test]
fn a_blob_reference_is_its_hash_length_and_type() {
    let blob = crate::BlobRef { sha256: "ab".repeat(32), len: 1234, mime: "image/png".to_owned() };
    let v = serde_json::to_value(&blob).unwrap();
    assert_eq!(v, json!({ "sha256": "ab".repeat(32), "len": 1234, "mime": "image/png" }));
    assert_eq!(serde_json::from_value::<crate::BlobRef>(v).unwrap(), blob);
}

/// A paused editor's `step_ready` and `standby` name the step they answer, so one for an earlier
/// step (a late joiner can be sent a stale one) is not taken for the current step's.
#[test]
fn step_ready_and_standby_count_only_for_their_own_step() {
    let ready = json!({ "token": 9, "seq": 41 });
    assert_eq!(crate::StepReady::for_step(&ready, 9), Some(crate::StepReady { token: 9, seq: 41 }));
    assert_eq!(crate::StepReady::for_step(&ready, 10), None, "a stale step_ready counted");
    assert_eq!(crate::StepReady::for_step(&json!({ "seq": 41 }), 9), None);
    assert_eq!(crate::Standby::for_step(&json!({ "on": true, "token": 9 }), 9), Some(true));
    assert_eq!(crate::Standby::for_step(&json!({ "on": true, "token": 8 }), 9), None, "a stale standby counted");
    // A standby sent outside any step holds for every step until it changes.
    assert_eq!(crate::Standby::for_step(&json!({ "on": true }), 9), Some(true));
    assert_eq!(crate::Standby::for_step(&json!({ "on": "yes" }), 9), None);
    assert_eq!(serde_json::to_value(crate::Standby { on: true, token: None }).unwrap(), json!({ "on": true }));
}

/// The relay's step wire as R2 sends it: a denial's `retry_ms`, a release's `token` and a running
/// step's `lease_left_ms` at a join are read (leniently) and passed on; unset, they leave the
/// wire as it was; and a release naming an older grant (a late `timeout` for a step already
/// done) does not drop the step held now.
#[test]
fn a_denial_s_retry_a_release_s_token_and_the_lease_left_are_read_and_passed_on() {
    let denied = receive("lock_denied", json!({ "doc": DOC, "scope": "doc/step", "holder": "bob~1", "retry_ms": 1500 })).unwrap();
    assert_eq!(denied, ServerMsg::LockDenied { doc: DOC.to_owned(), scope: "doc/step".to_owned(), holder: "bob~1".to_owned(), retry_ms: Some(1500) });
    let odd = receive("lock_denied", json!({ "doc": DOC, "scope": "doc/step", "holder": "bob~1", "retry_ms": "soon" })).expect("read leniently");
    assert!(matches!(odd, ServerMsg::LockDenied { retry_ms: None, .. }));
    let plain = ServerMsg::LockDenied { doc: DOC.to_owned(), scope: "doc/step".to_owned(), holder: "bob~1".to_owned(), retry_ms: None };
    assert_eq!(split(&plain), json!({ "event": "lock_denied", "body": { "doc": DOC, "scope": "doc/step", "holder": "bob~1" } }));
    let released = ServerMsg::LockReleased { doc: DOC.to_owned(), scope: "doc/step".to_owned(), reason: None, seq: None, token: None };
    assert_eq!(split(&released), json!({ "event": "lock_released", "body": { "doc": DOC, "scope": "doc/step" } }));

    let mut s = crate::Session::new(DOC);
    let msg = receive(
        "joined",
        json!({ "doc": DOC, "peer": "me", "seq": 3, "space": 7, "roster": [],
                "locks": [{ "scope": "doc/step", "holder": "bob~1", "kind": "table", "token": 4, "lease_ms": 10000, "lease_left_ms": 3500 }] }),
    )
    .unwrap();
    assert!(matches!(&msg, ServerMsg::Joined { locks, .. } if locks[0].lease_left_ms == Some(3500)));
    s.handle(msg);
    assert_eq!(s.remote_lock("doc/step").and_then(|l| l.lease_left_ms), Some(3500));
    // Bob's step ends; carol's starts under token 5.
    s.handle(receive("lock_released", json!({ "doc": DOC, "scope": "doc/step", "reason": "done", "seq": 4, "token": 4 })).unwrap());
    s.handle(receive("presence_lock", json!({ "doc": DOC, "scope": "doc/step", "holder": "carol~2", "token": 5, "lease_ms": 10000 })).unwrap());
    // A late `timeout` for bob's step: passed on with its token, carol's step stays recorded.
    let late = receive("lock_released", json!({ "doc": DOC, "scope": "doc/step", "reason": "timeout", "token": 4 })).unwrap();
    assert_eq!(
        s.handle(late),
        vec![Effect::LockDropped { scope: "doc/step".to_owned(), reason: Some(ReleaseReason::Timeout), seq: None, token: Some(4) }]
    );
    assert_eq!(s.remote_lock("doc/step").and_then(|l| l.token), Some(5), "a late release dropped the step held now");
    // A denial passes its retry on.
    let denied = receive("lock_denied", json!({ "doc": DOC, "scope": "doc/step", "holder": "carol~2", "retry_ms": 700 })).unwrap();
    assert_eq!(s.handle(denied), vec![Effect::LockRefused { scope: "doc/step".to_owned(), holder: "carol~2".to_owned(), retry_ms: Some(700) }]);
    // Carol's own release ends it.
    s.handle(receive("lock_released", json!({ "doc": DOC, "scope": "doc/step", "reason": "done", "seq": 5, "token": 5 })).unwrap());
    assert!(s.remote_lock("doc/step").is_none());
}
