//! Tests. The session is pure, so every one of these runs without a transport.

use serde_json::json;

use crate::proto::{ClientMsg, LockState, Presence, ServerMsg};
use crate::{EVENTS, Effect, Session, decode, emit, encode, receive};

const DOC: &str = "doc-42";

fn joined(seq: u64) -> ServerMsg {
    ServerMsg::Joined {
        doc: DOC.to_owned(),
        peer: "me".to_owned(),
        seq,
        space: 7,
        roster: vec![Presence { peer: "me".to_owned(), display: "Alice".to_owned(), ..Presence::default() }],
        locks: Vec::new(),
        replay_until: None,
        fallback: false,
        text_cap: None,
        heartbeat: false,
        history_lost: false,
        step: None,
    }
}

fn op(seq: u64, origin: &str, local: Option<u64>, cell: &str) -> ServerMsg {
    ServerMsg::Op {
        doc: DOC.to_owned(),
        seq,
        origin: origin.to_owned(),
        local,
        command: "cell.set".to_owned(),
        params: json!({"cell": cell, "input": "7"}),
        scope: Some(cell.to_owned()),
        step: None,
    }
}

fn session() -> Session {
    let mut s = Session::new(DOC);
    s.handle(joined(0));
    s
}

// ---- joining ---------------------------------------------------------------

#[test]
fn joining_records_identity_sequence_and_roster() {
    let mut s = Session::new(DOC);
    let out = s.handle(joined(17));
    assert_eq!(s.peer(), Some("me"));
    assert_eq!(s.applied(), 17, "a join starts the client at the relay's sequence");
    assert_eq!(s.roster().len(), 1);
    assert!(matches!(out.first(), Some(Effect::Roster { .. })));
}

#[test]
fn a_remote_lock_announced_to_the_room_is_recorded() {
    // An existing peer learns of another peer's grant, so an edit into that
    // region is held back here rather than optimistically sent and refused.
    let mut s = session();
    let out = s.handle(ServerMsg::PresenceLock {
        doc: DOC.to_owned(),
        scope: "B2".to_owned(),
        holder: "bob".to_owned(),
        kind: None,
        token: None,
        lease_ms: None,
    });
    assert_eq!(s.blocked_by("B2"), Some("bob"), "an existing peer must learn of the new lock");
    assert!(!s.may_edit("B2"));
    assert!(out.iter().any(|e| matches!(e, Effect::RemoteLocks { .. })));
}

#[test]
fn saved_reports_the_sequence_it_is_given() {
    let mut s = Session::new(DOC);
    s.handle(joined(17));
    match s.saved_through(16) {
        ClientMsg::Saved { doc, seq } => {
            assert_eq!(doc, DOC);
            assert_eq!(seq, 16, "a checkpoint at 17 reports the save through 16");
        }
        other => panic!("expected Saved, got {other:?}"),
    }
}

#[test]
fn a_join_sorts_existing_locks_into_mine_and_theirs() {
    let mut s = Session::new(DOC);
    s.handle(ServerMsg::Joined {
        doc: DOC.to_owned(),
        peer: "me".to_owned(),
        seq: 0,
        space: 7,
        roster: Vec::new(),
        locks: vec![LockState::new("A1", "me"), LockState::new("B2", "bob")],
        replay_until: None,
        fallback: false,
        text_cap: None,
        heartbeat: false,
        history_lost: false,
        step: None,
    });
    assert!(s.holds("A1"), "a lock already held by us must be recognised as ours");
    assert!(!s.holds("B2"));
    assert_eq!(s.blocked_by("B2"), Some("bob"));
    assert!(!s.may_edit("B2"));
    assert!(s.may_edit("A1"));
    assert!(s.may_edit("Z9"), "an unclaimed scope is editable");
}

#[test]
fn messages_for_another_document_are_ignored() {
    let mut s = session();
    let other = ServerMsg::Op {
        doc: "someone-else".to_owned(),
        seq: 1,
        origin: "bob".to_owned(),
        local: None,
        command: "cell.set".to_owned(),
        params: json!({}),
        scope: None,
        step: None,
    };
    assert!(s.handle(other).is_empty());
    assert_eq!(s.applied(), 0, "another document must not advance our sequence");
}

// ---- ordering --------------------------------------------------------------

#[test]
fn an_in_order_remote_op_is_applied() {
    let mut s = session();
    let out = s.handle(op(1, "bob", None, "B2"));
    assert_eq!(out.len(), 1);
    match &out[0] {
        Effect::Apply { command, params, .. } => {
            assert_eq!(command, "cell.set");
            assert_eq!(params["cell"], "B2");
        }
        other => panic!("expected Apply, got {other:?}"),
    }
    assert_eq!(s.applied(), 1);
}

/// The relay grants the id space, and the session hands it on as an effect so nothing has to
/// remember to read a field. A relay too old to grant one sends 0, and that must not be taken
/// as a space: minting characters in it would reuse the file's own identities.
#[test]
fn the_granted_id_space_arrives_as_an_effect() {
    let mut s = Session::new(DOC);
    let effects = s.handle(joined(0));
    assert_eq!(s.space(), Some(7));
    assert!(effects.contains(&Effect::Space { space: 7 }), "the space is announced, not left to be polled");

    let mut old_relay = Session::new(DOC);
    let effects = old_relay.handle(ServerMsg::Joined {
        doc: DOC.to_owned(),
        peer: "me".to_owned(),
        seq: 0,
        space: 0,
        roster: Vec::new(),
        locks: Vec::new(),
        replay_until: None,
        fallback: false,
        text_cap: None,
        heartbeat: false,
        history_lost: false,
        step: None,
    });
    assert_eq!(old_relay.space(), None);
    assert!(!effects.iter().any(|e| matches!(e, Effect::Space { .. })));
}

#[test]
fn a_frame_carries_no_sequence_and_no_counter() {
    let s = Session::new(DOC);
    let before = s.inflight();
    let msg = s.frame("c2lnbmVk");
    assert_eq!(msg, ClientMsg::Frame { doc: DOC.to_owned(), payload: "c2lnbmVk".to_owned() });
    assert_eq!(s.inflight(), before, "a frame is never awaiting confirmation");
}

#[test]
fn an_ephemeral_message_carries_its_kind() {
    let s = Session::new(DOC);
    let msg = s.ephemeral("camera", json!({"eye": [0, 0, 10]}));
    assert_eq!(msg, ClientMsg::Ephemeral { doc: DOC.to_owned(), kind: "camera".to_owned(), payload: json!({"eye": [0, 0, 10]}) });
}

#[test]
fn replayed_text_operations_reach_the_app_outside_the_sequence() {
    let mut s = Session::new(DOC);
    s.handle(joined(99));
    let effects =
        s.handle(ServerMsg::TextOps { doc: DOC.to_owned(), scope: "/body/0".to_owned(), ops: json!([]), complete: true, snap: false, more: false });
    assert_eq!(effects, vec![Effect::TextOps { scope: "/body/0".to_owned(), ops: json!([]), complete: true, snap: false, more: false }]);
    assert_eq!(s.applied(), 99, "a replay never moves the sequence");
}

#[test]
fn submit_crdt_omits_the_scope() {
    let mut s = session();
    let msg = s.submit_crdt(crate::CRDT_TEXT, json!({"op": "ins", "ch": "a"}));
    match msg {
        ClientMsg::Submit { command, scope, .. } => {
            assert_eq!(command, crate::CRDT_TEXT);
            assert!(scope.is_none(), "a CRDT submit must not name a region");
        }
        other => panic!("expected Submit, got {other:?}"),
    }
    assert_eq!(s.inflight(), 1);
    assert!(crate::is_crdt_command(crate::CRDT_TEXT));
    assert!(crate::is_crdt_command(crate::CRDT_POS));
    assert!(!crate::is_crdt_command("cell.set"));
}

#[test]
fn our_own_op_is_confirmed_and_never_applied_twice() {
    let mut s = session();
    let msg = s.submit("cell.set", json!({"cell": "B2", "input": "7"}), Some("B2".into()));
    let local = match msg {
        ClientMsg::Submit { local, .. } => local,
        other => panic!("expected Submit, got {other:?}"),
    };
    assert_eq!(s.inflight(), 1);

    let out = s.handle(op(1, "me", Some(local), "B2"));
    assert_eq!(out, vec![Effect::Confirmed { local, seq: 1 }], "our own edit is already applied locally");
    assert_eq!(s.inflight(), 0, "confirmation clears the in-flight marker");
}

#[test]
fn an_early_op_is_held_until_the_gap_fills() {
    let mut s = session();

    // 3 and 2 arrive before 1. Nothing may be applied yet.
    assert!(s.handle(op(3, "bob", None, "C3")).is_empty());
    assert!(s.handle(op(2, "bob", None, "B2")).is_empty());
    assert_eq!(s.applied(), 0, "an out-of-order op must not advance the sequence");

    // 1 lands and unblocks the whole run, in order.
    let out = s.handle(op(1, "bob", None, "A1"));
    let cells: Vec<&str> = out
        .iter()
        .filter_map(|e| match e {
            Effect::Apply { params, .. } => params["cell"].as_str(),
            _ => None,
        })
        .collect();
    assert_eq!(cells, vec!["A1", "B2", "C3"], "the held run must drain in sequence order");
    assert_eq!(s.applied(), 3);
}

#[test]
fn a_replayed_op_is_dropped() {
    let mut s = session();
    assert_eq!(s.handle(op(1, "bob", None, "A1")).len(), 1);
    assert!(s.handle(op(1, "bob", None, "A1")).is_empty(), "a re-sent op must not apply twice");
    assert_eq!(s.applied(), 1);
}

#[test]
fn a_mixed_run_confirms_ours_and_applies_theirs_in_order() {
    let mut s = session();
    let mine = match s.submit("cell.set", json!({"cell": "B2"}), None) {
        ClientMsg::Submit { local, .. } => local,
        other => panic!("{other:?}"),
    };
    // Their op is ordered first, ours second, and both arrive at once out of order.
    assert!(s.handle(op(2, "me", Some(mine), "B2")).is_empty());
    let out = s.handle(op(1, "bob", None, "A1"));
    assert_eq!(out.len(), 2);
    assert!(matches!(out[0], Effect::Apply { .. }));
    assert_eq!(out[1], Effect::Confirmed { local: mine, seq: 2 });
    assert_eq!(s.applied(), 2);
}

#[test]
fn too_large_a_gap_asks_for_a_resync() {
    let mut s = session();
    // Hold far more than the cap, all beyond the gap at 1.
    let mut asked = None;
    for seq in 2..=600 {
        for e in s.handle(op(seq, "bob", None, "X1")) {
            if let Effect::Send { msg } = e {
                asked = Some(msg);
            }
        }
        if asked.is_some() {
            break;
        }
    }
    match asked {
        Some(ClientMsg::Resync { have, doc }) => {
            assert_eq!(have, 0, "a resync asks from what we actually have");
            assert_eq!(doc, DOC);
        }
        other => panic!("expected a Resync once the hold buffer filled, got {other:?}"),
    }
}

#[test]
fn a_snapshot_replaces_everything_and_resets() {
    let mut s = session();
    let _ = s.submit("cell.set", json!({}), None);
    assert!(s.handle(op(9, "bob", None, "Z9")).is_empty(), "held, because 9 is out of order");

    let out = s.handle(ServerMsg::Snapshot { doc: DOC.to_owned(), seq: 50, document: json!({"cells": {}}) });
    assert_eq!(out, vec![Effect::Replace { document: json!({"cells": {}}), seq: 50 }]);
    assert_eq!(s.applied(), 50);
    assert_eq!(s.inflight(), 0, "local edits cannot survive a document they did not derive");

    // The previously held op is now behind the snapshot and must be dropped.
    assert!(s.handle(op(9, "bob", None, "Z9")).is_empty());
    // And the sequence continues from the snapshot.
    assert_eq!(s.handle(op(51, "bob", None, "A1")).len(), 1);
}

// ---- locks -----------------------------------------------------------------

#[test]
fn a_granted_lock_is_held() {
    let mut s = session();
    let out = s.handle(ServerMsg::LockGranted { doc: DOC.to_owned(), scope: "B2".to_owned(), seq: None, token: None, lease_ms: None });
    assert_eq!(out, vec![Effect::LockHeld { scope: "B2".to_owned(), seq: None, token: None, lease_ms: None }]);
    assert!(s.holds("B2"));
    assert!(s.may_edit("B2"));
}

#[test]
fn a_grant_carries_the_room_seq_into_the_effect() {
    let mut s = session();
    let out = s.handle(ServerMsg::LockGranted { doc: DOC.to_owned(), scope: "B2".to_owned(), seq: Some(7), token: None, lease_ms: None });
    assert_eq!(out, vec![Effect::LockHeld { scope: "B2".to_owned(), seq: Some(7), token: None, lease_ms: None }]);
}

#[test]
fn lock_granted_without_seq_still_parses() {
    let m = decode(&format!(r#"{{"t":"lock_granted","doc":"{DOC}","scope":"B2"}}"#)).expect("decodes");
    assert_eq!(m, ServerMsg::LockGranted { doc: DOC.to_owned(), scope: "B2".to_owned(), seq: None, token: None, lease_ms: None });
    let text = encode_server(&m);
    assert!(!text.contains("seq"), "an absent seq is omitted: {text}");
}

#[test]
fn a_denied_lock_records_the_holder() {
    let mut s = session();
    let out = s.handle(ServerMsg::LockDenied { doc: DOC.to_owned(), scope: "B2".to_owned(), holder: "bob".to_owned(), retry_ms: None });
    assert_eq!(out, vec![Effect::LockRefused { scope: "B2".to_owned(), holder: "bob".to_owned(), retry_ms: None }]);
    assert!(!s.holds("B2"));
    assert_eq!(s.blocked_by("B2"), Some("bob"));
    assert!(!s.may_edit("B2"), "a scope another peer holds is not editable");
}

#[test]
fn releasing_a_lock_drops_it_locally_at_once() {
    let mut s = session();
    s.handle(ServerMsg::LockGranted { doc: DOC.to_owned(), scope: "B2".to_owned(), seq: None, token: None, lease_ms: None });
    let msg = s.release_lock("B2");
    assert!(!s.holds("B2"), "a release cannot be refused, so it applies immediately");
    assert_eq!(msg, ClientMsg::Unlock { doc: DOC.to_owned(), scope: "B2".to_owned(), token: None });
}

#[test]
fn a_remote_release_clears_the_block() {
    let mut s = session();
    s.handle(ServerMsg::LockDenied { doc: DOC.to_owned(), scope: "B2".to_owned(), holder: "bob".to_owned(), retry_ms: None });
    assert!(!s.may_edit("B2"));
    let out = s.handle(ServerMsg::LockReleased { doc: DOC.to_owned(), scope: "B2".to_owned(), reason: None, seq: None, token: None });
    assert_eq!(out, vec![Effect::LockDropped { scope: "B2".to_owned(), reason: None, seq: None, token: None }]);
    assert!(s.may_edit("B2"));
}

#[test]
fn request_and_join_messages_carry_the_document() {
    let s = session();
    assert_eq!(s.join("Alice"), ClientMsg::Join { doc: DOC.to_owned(), display: "Alice".to_owned() });
    assert_eq!(s.request_lock("B2"), ClientMsg::Lock { doc: DOC.to_owned(), scope: "B2".to_owned(), kind: None, slow: false });
}

// ---- presence and notices --------------------------------------------------

/// C13: a roster entry says what the member may do. One without `access` (an older relay) and
/// one with a value this client does not know both read as edit; `"view"` reads as view, and
/// the field goes out as `"edit"` or `"view"`.
#[test]
fn a_roster_entry_says_edit_or_view_and_an_old_one_reads_as_edit() {
    use crate::proto::PeerAccess;
    let old: Presence = serde_json::from_value(serde_json::json!({ "peer": "a~1", "display": "A" })).unwrap();
    assert_eq!(old.access, PeerAccess::Edit);
    let later: Presence = serde_json::from_value(serde_json::json!({ "peer": "a~1", "display": "A", "access": "comment" })).unwrap();
    assert_eq!(later.access, PeerAccess::Edit);
    let viewer: Presence = serde_json::from_value(serde_json::json!({ "peer": "v~1", "display": "V", "access": "view" })).unwrap();
    assert_eq!(viewer.access, PeerAccess::View);
    assert_eq!(serde_json::to_value(&viewer).unwrap()["access"], "view");
    assert_eq!(serde_json::to_value(&old).unwrap()["access"], "edit");
    let msg: ServerMsg = serde_json::from_value(serde_json::json!({
        "t": "presence", "doc": DOC, "roster": [{ "peer": "a~1", "display": "A" }, { "peer": "v~1", "display": "V", "access": "view" }]
    }))
    .unwrap();
    let ServerMsg::Presence { roster, .. } = msg else { panic!("{msg:?}") };
    assert_eq!(roster.iter().map(|p| p.access).collect::<Vec<_>>(), vec![PeerAccess::Edit, PeerAccess::View]);
}

#[test]
fn presence_updates_the_roster() {
    let mut s = session();
    let roster = vec![
        Presence { peer: "me".to_owned(), display: "Alice".to_owned(), ..Presence::default() },
        Presence { peer: "bob".to_owned(), display: "Bob".to_owned(), ..Presence::default() },
    ];
    let out = s.handle(ServerMsg::Presence { doc: DOC.to_owned(), roster: roster.clone() });
    assert_eq!(out, vec![Effect::Roster { roster: roster.clone() }]);
    assert_eq!(s.roster(), roster.as_slice());
}

#[test]
fn an_error_is_advisory_and_does_not_disturb_ordering() {
    let mut s = session();
    let out = s.handle(ServerMsg::Error {
        doc: DOC.to_owned(),
        detail: "scope busy".to_owned(),
        local: None,
        code: None,
        scope: None,
        reason: None,
        retry_ms: None,
    });
    assert_eq!(out, vec![Effect::Notice { detail: "scope busy".to_owned() }]);
    assert_eq!(s.applied(), 0);
    assert_eq!(s.handle(op(1, "bob", None, "A1")).len(), 1, "ordering continues after a notice");
}

// ---- wire format -----------------------------------------------------------

#[test]
fn client_messages_round_trip() {
    let msgs = vec![
        ClientMsg::Join { doc: DOC.to_owned(), display: "Alice".to_owned() },
        ClientMsg::Leave { doc: DOC.to_owned() },
        ClientMsg::Submit {
            doc: DOC.to_owned(),
            local: 7,
            command: "cell.set".to_owned(),
            params: json!({"cell": "B2"}),
            scope: Some("B2".to_owned()),
            fence: None,
        },
        ClientMsg::Lock { doc: DOC.to_owned(), scope: "B2".to_owned(), kind: None, slow: false },
        ClientMsg::Unlock { doc: DOC.to_owned(), scope: "B2".to_owned(), token: None },
        ClientMsg::Resync { doc: DOC.to_owned(), have: 12 },
    ];
    for m in msgs {
        let text = encode(&m).expect("encodes");
        let back: ClientMsg = serde_json::from_str(&text).expect("decodes");
        assert_eq!(back, m);
    }
}

#[test]
fn server_messages_round_trip() {
    let msgs = vec![
        joined(3),
        op(4, "bob", Some(1), "B2"),
        ServerMsg::LockGranted { doc: DOC.to_owned(), scope: "B2".to_owned(), seq: None, token: None, lease_ms: None },
        ServerMsg::LockDenied { doc: DOC.to_owned(), scope: "B2".to_owned(), holder: "bob".to_owned(), retry_ms: None },
        ServerMsg::LockReleased { doc: DOC.to_owned(), scope: "B2".to_owned(), reason: None, seq: None, token: None },
        ServerMsg::PresenceLock { doc: DOC.to_owned(), scope: "B2".to_owned(), holder: "other".to_owned(), kind: None, token: None, lease_ms: None },
        ServerMsg::Presence { doc: DOC.to_owned(), roster: Vec::new() },
        ServerMsg::Snapshot { doc: DOC.to_owned(), seq: 9, document: json!({}) },
        ServerMsg::Error { doc: DOC.to_owned(), detail: "x".to_owned(), local: None, code: None, scope: None, reason: None, retry_ms: None },
    ];
    for m in msgs {
        let text = serde_json::to_string(&m).expect("encodes");
        assert_eq!(decode(&text).expect("decodes"), m);
    }
}

#[test]
fn the_tag_field_is_what_discriminates() {
    let text = serde_json::to_string(&ClientMsg::Leave { doc: DOC.to_owned() }).expect("encodes");
    assert!(text.contains("\"t\":\"leave\""), "{text}");
}

#[test]
fn an_absent_scope_is_omitted_from_the_wire() {
    let m = ClientMsg::Submit { doc: DOC.to_owned(), local: 1, command: "c".to_owned(), params: json!({}), scope: None, fence: None };
    let text = encode(&m).expect("encodes");
    assert!(!text.contains("scope"), "None must not serialise a null: {text}");
}

#[test]
fn garbage_decodes_to_an_error_not_a_panic() {
    for bad in ["", "{}", "not json", r#"{"t":"nope"}"#] {
        assert!(decode(bad).is_err(), "{bad:?} must be refused");
    }
}

// ---- the encoding both hubs share ------------------------------------------
//
// Neither hub is tested here; both are a socket away. What is tested is the
// whole of what they agree on, which is the part that can drift.

#[test]
fn a_client_message_is_an_event_name_and_only_what_that_event_needs() {
    let (event, body) = emit(&ClientMsg::Join { doc: DOC.to_owned(), display: "Alice".to_owned() });
    assert_eq!(event, "join");
    assert_eq!(body, json!({"display": "Alice"}));
    assert!(body.get("doc").is_none(), "the relay reads the document off the peer's token, and a body naming one would be a claim");
}

#[test]
fn every_client_message_has_an_event_name() {
    let msgs = [
        ClientMsg::Join { doc: DOC.to_owned(), display: "Alice".to_owned() },
        ClientMsg::Leave { doc: DOC.to_owned() },
        ClientMsg::Submit {
            doc: DOC.to_owned(),
            local: 3,
            command: "cell.set".to_owned(),
            params: json!({"cell": "B2"}),
            scope: Some("B2".to_owned()),
            fence: None,
        },
        ClientMsg::Lock { doc: DOC.to_owned(), scope: "B2".to_owned(), kind: None, slow: false },
        ClientMsg::Unlock { doc: DOC.to_owned(), scope: "B2".to_owned(), token: None },
        ClientMsg::Resync { doc: DOC.to_owned(), have: 9 },
        ClientMsg::Frame { doc: DOC.to_owned(), payload: "c2lnbmVk".to_owned() },
        ClientMsg::Ephemeral { doc: DOC.to_owned(), kind: "camera".to_owned(), payload: json!({"eye": [0, 0, 1]}) },
    ];
    let names: Vec<&str> = msgs.iter().map(|m| emit(m).0).collect();
    assert_eq!(names, ["join", "leave", "submit", "lock", "unlock", "resync", "frame", "ephemeral"]);
}

#[test]
fn a_submit_carries_the_command_the_parameters_the_scope_and_the_local_counter() {
    let msg = ClientMsg::Submit {
        doc: DOC.to_owned(),
        local: 3,
        command: "cell.set".to_owned(),
        params: json!({"cell": "B2"}),
        scope: Some("B2".to_owned()),
        fence: None,
    };
    let (event, body) = emit(&msg);
    assert_eq!(event, "submit");
    assert_eq!(body, json!({"local": 3, "command": "cell.set", "params": {"cell": "B2"}, "scope": "B2"}));
}

#[test]
fn leaving_carries_no_body() {
    let (event, body) = emit(&ClientMsg::Leave { doc: DOC.to_owned() });
    assert_eq!(event, "leave");
    assert_eq!(body, serde_json::Value::Null);
}

#[test]
fn every_event_name_carries_exactly_one_server_message() {
    // Also the check that EVENTS is complete. A variant whose name is missing
    // from that list is a message nobody registers a callback for, and the
    // symptom is a session that connects and then receives nothing.
    let msgs = vec![
        joined(0),
        op(1, "other", None, "B2"),
        ServerMsg::LockGranted { doc: DOC.to_owned(), scope: "B2".to_owned(), seq: None, token: None, lease_ms: None },
        ServerMsg::LockDenied { doc: DOC.to_owned(), scope: "B2".to_owned(), holder: "other".to_owned(), retry_ms: None },
        ServerMsg::LockReleased { doc: DOC.to_owned(), scope: "B2".to_owned(), reason: None, seq: None, token: None },
        ServerMsg::LockLost { doc: DOC.to_owned(), scope: "B2".to_owned(), token: 3 },
        ServerMsg::PresenceLock { doc: DOC.to_owned(), scope: "B2".to_owned(), holder: "other".to_owned(), kind: None, token: None, lease_ms: None },
        ServerMsg::Presence { doc: DOC.to_owned(), roster: Vec::new() },
        ServerMsg::Snapshot { doc: DOC.to_owned(), seq: 9, document: json!({}) },
        ServerMsg::TextOps { doc: DOC.to_owned(), scope: "/body/0".to_owned(), ops: json!([]), complete: true, snap: false, more: false },
        ServerMsg::Frame { doc: DOC.to_owned(), origin: "bob".to_owned(), payload: "c2lnbmVk".to_owned() },
        ServerMsg::Ephemeral { doc: DOC.to_owned(), origin: "bob".to_owned(), kind: "camera".to_owned(), payload: json!({"eye": [0, 0, 1]}) },
        ServerMsg::Error { doc: DOC.to_owned(), detail: "refused".to_owned(), local: Some(3), code: None, scope: None, reason: None, retry_ms: None },
        ServerMsg::SavedAck { doc: DOC.to_owned(), seq: 4 },
        ServerMsg::SavedRefused { doc: DOC.to_owned(), seq: 4, reason: "no checkpoint follows".to_owned() },
        ServerMsg::RoomCaps {
            doc: DOC.to_owned(),
            step: Some(crate::StepCaps { available: true, lease_ms: 10_000, max_bytes: 4 << 20, ..crate::StepCaps::default() }),
        },
    ];
    let mut seen = Vec::new();
    for msg in msgs {
        let mut value = serde_json::to_value(&msg).expect("encodes");
        let tag = value.as_object_mut().expect("an object").remove("t").expect("a tag");
        let event = tag.as_str().expect("a name").to_owned();
        assert_eq!(receive(&event, value), Some(msg), "{event} did not survive the round trip");
        seen.push(event);
    }
    seen.sort();
    let mut listed: Vec<String> = EVENTS.iter().map(|e| (*e).to_owned()).collect();
    listed.sort();
    assert_eq!(seen, listed);
}

#[test]
fn a_payload_that_is_not_an_object_is_dropped_rather_than_fatal() {
    assert_eq!(receive("op", json!(7)), None);
    assert_eq!(receive("op", json!("text")), None);
    assert_eq!(receive("op", serde_json::Value::Null), None);
}

#[test]
fn a_payload_of_the_wrong_shape_for_its_event_is_dropped() {
    assert_eq!(receive("joined", json!({"doc": DOC})), None);
}

#[test]
fn an_event_name_the_protocol_does_not_have_is_dropped() {
    assert_eq!(receive("nope", json!({"doc": DOC})), None);
}

/// Round 2b: a relay URL with a base path becomes the Socket.IO path a hub connects to.
#[test]
fn a_relay_url_names_its_socket_io_path() {
    use crate::Endpoint;
    for (url, origin, path) in [
        ("https://office.example/craft", "https://office.example", "/craft/socket.io/"),
        ("https://office.example/craft/", "https://office.example", "/craft/socket.io/"),
        ("wss://office.example:9444/a/b", "wss://office.example:9444", "/a/b/socket.io/"),
        ("http://127.0.0.1:9444", "http://127.0.0.1:9444", "/socket.io/"),
        ("http://127.0.0.1:9444/", "http://127.0.0.1:9444", "/socket.io/"),
        ("http://host/craft/socket.io/", "http://host", "/craft/socket.io/"),
        ("http://host/craft#frag", "http://host", "/craft/socket.io/"),
    ] {
        let e = Endpoint::of(url);
        assert_eq!((e.origin.as_str(), e.path.as_str(), e.query.as_deref()), (origin, path, None), "{url}");
    }
    // The native hub connects to the one URL with the path inside it.
    assert_eq!(Endpoint::of("https://office.example/craft").url(), "https://office.example/craft/socket.io/");
    assert_eq!(Endpoint::of("http://host/craft?x=1").url(), "http://host/craft/socket.io/?x=1");
    assert_eq!(Endpoint::of("http://host").url(), "http://host/socket.io/");
}

fn encode_server(m: &ServerMsg) -> String {
    serde_json::to_string(m).expect("encodes")
}

// ---- fencing ---------------------------------------------------------------

#[test]
fn a_fenced_grant_carries_its_token_and_lease() {
    let m = receive("lock_granted", json!({ "doc": DOC, "scope": "grid/struct", "seq": 4, "token": 9, "lease_ms": 60000 })).expect("reads");
    let mut s = session();
    assert_eq!(s.handle(m), vec![Effect::LockHeld { scope: "grid/struct".to_owned(), seq: Some(4), token: Some(9), lease_ms: Some(60_000) }]);
}

#[test]
fn a_fenced_submit_names_its_fence_on_the_wire_and_a_free_one_does_not() {
    let mut s = session();
    let fence = crate::Fence { scope: "grid/struct".to_owned(), token: 9 };
    let (event, body) = emit(&s.submit_fenced(crate::CRDT_TEXT, json!({ "ops": [] }), Some(fence.clone())));
    assert_eq!(event, "submit");
    assert_eq!(body["fence"], json!({ "scope": "grid/struct", "token": 9 }));
    assert!(body["scope"].is_null(), "a fence is not a scope");
    let (_, free) = emit(&s.submit_crdt(crate::CRDT_TEXT, json!({ "ops": [] })));
    assert!(free.get("fence").is_none(), "a free edit named a fence: {free}");
    let msg = s.submit_fenced(crate::CRDT_TEXT, json!({}), Some(fence));
    assert_eq!(decode_client(&encode(&msg).expect("encodes")), msg);
}

fn decode_client(text: &str) -> ClientMsg {
    serde_json::from_str(text).expect("decodes")
}

#[test]
fn unlock_carries_the_grant_token_and_refresh_names_it() {
    let mut s = session();
    assert_eq!(emit(&s.release_grant("grid/struct", Some(9))), ("unlock", json!({ "scope": "grid/struct", "token": 9 })));
    assert_eq!(emit(&s.release_lock("grid/struct")), ("unlock", json!({ "scope": "grid/struct" })));
    assert_eq!(emit(&s.refresh_lock("grid/struct", 9)), ("refresh", json!({ "scope": "grid/struct", "token": 9 })));
}

#[test]
fn a_lost_lock_and_a_fenced_refusal_reach_the_caller_alone() {
    assert!(EVENTS.contains(&"lock_lost"));
    let mut s = session();
    s.handle(ServerMsg::LockGranted { doc: DOC.to_owned(), scope: "grid/struct".to_owned(), seq: None, token: Some(3), lease_ms: None });
    let lost = receive("lock_lost", json!({ "doc": DOC, "scope": "grid/struct", "token": 3 })).expect("reads");
    assert_eq!(s.handle(lost), vec![Effect::LockLost { scope: "grid/struct".to_owned(), token: 3 }]);
    assert!(!s.holds("grid/struct"));
    // A fenced refusal is the caller's to explain: no notice of its own.
    let refused = ServerMsg::Error {
        doc: DOC.to_owned(),
        detail: "you no longer hold grid/struct".to_owned(),
        local: Some(4),
        code: Some(crate::FENCED.to_owned()),
        scope: None,
        reason: None,
        retry_ms: None,
    };
    assert!(refused.refuses_connection().is_none(), "a fenced refusal read as a refused connection");
    assert_eq!(
        s.handle(refused),
        vec![Effect::SubmitRefused {
            local: 4,
            detail: "you no longer hold grid/struct".to_owned(),
            code: Some(crate::FENCED.to_owned()),
            reason: None,
            retry_ms: None
        }]
    );
}

mod steps_wire;
