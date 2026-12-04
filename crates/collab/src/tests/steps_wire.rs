//! The wire fields for exclusive steps (design 2026-12-04, section 2.4) and their compatibility.
//!
//! Three promises, each tested here:
//!
//! 1. A message in the old format (from a relay or client without steps) still decodes, and the
//!    new fields read as absent.
//! 2. A message in the new format decodes in an old decoder: the new fields are skipped. The old
//!    decoder is `old::ServerMsg` below, the shapes of `main` at 7d26fcd copied field for field
//!    (serde ignores unknown fields unless told otherwise, and none of these says otherwise).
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

/// The relay-to-client shapes of `main` at 7d26fcd, for the messages steps extend.
mod old {
    #![allow(dead_code)]
    use serde::Deserialize;
    use serde_json::Value;

    #[derive(Debug, Deserialize)]
    pub struct LockState {
        pub scope: String,
        pub holder: String,
    }

    #[derive(Debug, Deserialize)]
    #[serde(tag = "t", rename_all = "snake_case")]
    pub enum ServerMsg {
        Joined {
            doc: String,
            peer: String,
            seq: u64,
            #[serde(default)]
            space: u32,
            roster: Vec<Value>,
            locks: Vec<LockState>,
            #[serde(default)]
            replay_until: Option<u64>,
            #[serde(default)]
            fallback: bool,
            #[serde(default)]
            text_cap: Option<u64>,
            #[serde(default)]
            heartbeat: bool,
            #[serde(default)]
            history_lost: bool,
        },
        Op {
            doc: String,
            seq: u64,
            origin: String,
            #[serde(default)]
            local: Option<u64>,
            command: String,
            params: Value,
            #[serde(default)]
            scope: Option<String>,
        },
        LockReleased {
            doc: String,
            scope: String,
        },
        PresenceLock {
            doc: String,
            scope: String,
            holder: String,
        },
        Error {
            doc: String,
            detail: String,
            #[serde(default)]
            local: Option<u64>,
            #[serde(default)]
            code: Option<String>,
        },
    }

    /// The old client's message, for the relay's side of a lock (`ScopeMsg`).
    #[derive(Debug, Deserialize)]
    #[serde(tag = "t", rename_all = "snake_case")]
    pub enum ClientMsg {
        Lock { doc: String, scope: String },
    }

    /// What the old client did with an error: `ServerMsg::refuses_connection` of 7d26fcd.
    pub fn refuses_connection(code: Option<&str>, local: Option<u64>) -> bool {
        matches!((code, local), (Some(code), None) if code != "retry")
    }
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

/// Promise 2: an older client reads every new-format message, skipping the new fields.
#[test]
fn an_old_decoder_skips_the_new_fields() {
    for (event, mut value) in new_format() {
        value.as_object_mut().expect("an object").insert("t".to_owned(), json!(event));
        let read: Result<old::ServerMsg, _> = serde_json::from_value(value.clone());
        assert!(read.is_ok(), "an old client cannot read {event}: {:?} ({value})", read.err());
    }
    // And the relay of 7d26fcd reads a lock request that names a kind.
    let lock = serde_json::to_value(ClientMsg::Lock { doc: DOC.to_owned(), scope: "doc/step".to_owned(), kind: Some("layout".to_owned()) }).unwrap();
    assert!(serde_json::from_value::<old::ClientMsg>(lock).is_ok());
}

/// Promise 1 again, for this crate's own decoder: the new format reads back with every field.
#[test]
fn new_format_messages_decode_with_every_field() {
    let msgs: Vec<ServerMsg> = new_format().into_iter().map(|(e, v)| receive(e, v).unwrap_or_else(|| panic!("{e} unreadable"))).collect();
    let caps = StepCaps { available: true, lease_ms: 10_000, max_bytes: 4 * 1024 * 1024 };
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
    assert_eq!(caps_msg, ServerMsg::RoomCaps { doc: DOC.to_owned(), step: Some(StepCaps { available: false, lease_ms: 0, max_bytes: 0 }) });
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
            serde_json::to_value(ServerMsg::LockReleased { doc: d(), scope: "B2".to_owned(), reason: None, seq: None }).unwrap(),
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
            serde_json::to_value(ServerMsg::Error { doc: d(), detail: "x".to_owned(), local: None, code: None, scope: None }).unwrap(),
            json!({ "t": "error", "doc": DOC, "detail": "x" }),
        ),
        (serde_json::to_value(LockState::new("B2", "bob")).unwrap(), json!({ "scope": "B2", "holder": "bob" })),
        (
            serde_json::to_value(ClientMsg::Lock { doc: d(), scope: "B2".to_owned(), kind: None }).unwrap(),
            json!({ "t": "lock", "doc": DOC, "scope": "B2" }),
        ),
    ];
    for (now, before) in cases {
        assert_eq!(now, before);
    }
    assert!(serde_json::to_value(joined(1)).unwrap().get("step").is_none());
    // The event body an older relay reads.
    assert_eq!(emit(&ClientMsg::Lock { doc: DOC.to_owned(), scope: "B2".to_owned(), kind: None }), ("lock", json!({ "scope": "B2" })));
    assert_eq!(
        emit(&ClientMsg::Lock { doc: DOC.to_owned(), scope: "doc/step".to_owned(), kind: Some("table".to_owned()) }),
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
/// hub reconnecting for good. The old client's reading is why a relay must send step codes only
/// to a client that asked for a step (only a client with this build ever does).
#[test]
fn a_step_refusal_never_reads_as_a_refused_connection() {
    for code in [crate::STEP_UNAVAILABLE, crate::STEP_RATE, crate::STEP_TOO_LARGE] {
        for scope in [None, Some("doc/step".to_owned())] {
            let e = ServerMsg::Error { doc: DOC.to_owned(), detail: "no".to_owned(), local: None, code: Some(code.to_owned()), scope };
            assert_eq!(e.refuses_connection(), None, "{e:?}");
            assert_eq!(e.step_refusal(), Some(code));
        }
        assert!(old::refuses_connection(Some(code), None), "the old reading changed; the relay rule in the report is stale");
    }
    // Any scoped error is about that request.
    let scoped =
        ServerMsg::Error { doc: DOC.to_owned(), detail: "x".to_owned(), local: None, code: Some("later".to_owned()), scope: Some("s".to_owned()) };
    assert_eq!(scoped.refuses_connection(), None);
    // The connection refusals are unchanged.
    for code in [crate::REFUSED_AUTH, crate::REFUSED_PROTO, crate::REFUSED_FULL, crate::REFUSED_SCHEMA, "a later one"] {
        let e = ServerMsg::Error { doc: DOC.to_owned(), detail: "no".to_owned(), local: None, code: Some(code.to_owned()), scope: None };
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
        ClientMsg::Lock { doc: DOC.to_owned(), scope: "doc/step".to_owned(), kind: Some("layout".to_owned()) }
    );
    assert_eq!(
        s.request_lock_for(crate::STEP_SCOPE, "Bob says hi"),
        ClientMsg::Lock { doc: DOC.to_owned(), scope: "doc/step".to_owned(), kind: None }
    );
}

#[test]
fn the_ephemeral_payloads_are_small_and_fixed() {
    assert_eq!(serde_json::to_value(crate::StepReady { token: 9, seq: 41 }).unwrap(), json!({ "token": 9, "seq": 41 }));
    assert_eq!(serde_json::to_value(crate::Standby { on: true }).unwrap(), json!({ "on": true }));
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
    s.handle(ServerMsg::LockDenied { doc: DOC.to_owned(), scope: "doc/step".to_owned(), holder: "bob~1".to_owned() });
    assert_eq!(s.remote_lock("doc/step").and_then(|l| l.token), Some(9));
    let released = receive("lock_released", json!({ "doc": DOC, "scope": "doc/step", "reason": "done", "seq": 12 })).unwrap();
    assert_eq!(s.handle(released), vec![Effect::LockDropped { scope: "doc/step".to_owned(), reason: Some(ReleaseReason::Done), seq: Some(12) }]);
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
    let msg =
        receive("error", json!({ "doc": DOC, "detail": "steps are not available here", "code": "step_unavailable", "scope": "doc/step" })).unwrap();
    assert_eq!(
        s.handle(msg),
        vec![Effect::LockFailed {
            scope: "doc/step".to_owned(),
            code: Some("step_unavailable".to_owned()),
            detail: "steps are not available here".to_owned()
        }]
    );
    // An unscoped error stays a notice, as before.
    let plain = receive("error", json!({ "doc": DOC, "detail": "read only" })).unwrap();
    assert_eq!(s.handle(plain), vec![Effect::Notice { detail: "read only".to_owned() }]);
}

#[test]
fn room_caps_are_kept_and_raised_only_when_they_change() {
    let caps = StepCaps { available: true, lease_ms: 10_000, max_bytes: 4 << 20 };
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
    let caps = StepCaps { available: true, lease_ms: 10_000, max_bytes: 4 << 20 };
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
        Some(&ClientMsg::Lock { doc: DOC.to_owned(), scope: "doc/step".to_owned(), kind: Some("layout".to_owned()) })
    );
    hub.0.borrow_mut().1.push(receive("error", json!({ "doc": DOC, "detail": "too many", "code": "step_rate", "scope": "doc/step" })).unwrap());
    let work = live.pump();
    assert!(
        work.iter().any(|w| matches!(w, Work::Lock(LockEvent::Failed { scope, code: Some(c), .. }) if scope == "doc/step" && c == crate::STEP_RATE)),
        "{work:?}"
    );
    assert!(!work.iter().any(|w| matches!(w, Work::ConnectionRefused { .. })));
    assert!(live.notices.is_empty(), "a refused step is the caller's to explain: {:?}", live.notices);
}
