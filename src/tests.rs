//! Tests for the parts that must be right: token verification, arbitration
//! and the keyed links a recipient with no account follows. None of them
//! needs a socket or a Valkey.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::digest::KeyInit;
use hmac::{Hmac, Mac};
use serde_json::json;
use sha2::Sha256;

use crate::room::{Peer, Refusal, Room, Submission, is_crdt_command};
use crate::token::{self, PERMISSION_READ, PERMISSION_UPDATE, TokenError};

const SECRET: &[u8] = b"a-shared-secret-at-least-32-chars-long";
const NOW: i64 = 1_760_000_000;

/// Mint a token the way the PHP side does, so the test exercises the real
/// format rather than a convenient one.
fn mint(payload: serde_json::Value, secret: &[u8]) -> String {
    let encoded = URL_SAFE_NO_PAD.encode(payload.to_string());
    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(secret).expect("key");
    mac.update(encoded.as_bytes());
    let sig = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
    format!("{encoded}.{sig}")
}

fn claims_json(perm: u32, exp: i64) -> serde_json::Value {
    json!({ "rm": "1234", "uid": "alice", "dsp": "Alice", "perm": perm, "exp": exp, "pid": "peer-a" })
}

// ---- token ----------------------------------------------------------------

#[test]
fn a_well_formed_token_verifies() {
    let t = mint(claims_json(PERMISSION_READ | PERMISSION_UPDATE, NOW + 300), SECRET);
    let c = token::verify(&t, SECRET, NOW).expect("verifies");
    assert_eq!(c.rm, "1234");
    assert_eq!(c.uid, "alice");
    assert_eq!(c.dsp, "Alice");
    assert_eq!(c.pid, "peer-a");
    assert!(c.may_edit());
    assert_eq!(c.room(), "doc:1234");
}

#[test]
fn a_read_only_token_verifies_but_cannot_edit() {
    let t = mint(claims_json(PERMISSION_READ, NOW + 300), SECRET);
    let c = token::verify(&t, SECRET, NOW).expect("a reader may still join");
    assert!(!c.may_edit());
}

#[test]
fn a_token_with_no_read_is_refused() {
    let t = mint(claims_json(0, NOW + 300), SECRET);
    assert_eq!(token::verify(&t, SECRET, NOW), Err(TokenError::NoRead));
}

#[test]
fn a_tampered_payload_fails_the_signature() {
    let t = mint(claims_json(PERMISSION_READ, NOW + 300), SECRET);
    let (payload, sig) = t.split_once('.').expect("shape");
    // Re-encode the payload with elevated permissions, keeping the old signature.
    let forged = URL_SAFE_NO_PAD.encode(claims_json(PERMISSION_READ | PERMISSION_UPDATE, NOW + 300).to_string());
    assert_ne!(forged, payload);
    assert_eq!(token::verify(&format!("{forged}.{sig}"), SECRET, NOW), Err(TokenError::Signature));
}

#[test]
fn another_secret_fails() {
    let t = mint(claims_json(PERMISSION_READ, NOW + 300), b"a-different-secret-also-long-enough-x");
    assert_eq!(token::verify(&t, SECRET, NOW), Err(TokenError::Signature));
}

#[test]
fn an_expired_token_is_refused() {
    let t = mint(claims_json(PERMISSION_READ, NOW - 1), SECRET);
    match token::verify(&t, SECRET, NOW) {
        Err(TokenError::Expired { exp, now }) => {
            assert_eq!(exp, NOW - 1);
            assert_eq!(now, NOW);
        }
        other => panic!("expected Expired, got {other:?}"),
    }
}

#[test]
fn expiry_is_checked_after_the_signature() {
    // An expired token signed with the wrong key reports Signature, not
    // Expired. A caller must not learn anything about a token it did not sign.
    let t = mint(claims_json(PERMISSION_READ, NOW - 1), b"wrong-secret-but-long-enough-to-use-x");
    assert_eq!(token::verify(&t, SECRET, NOW), Err(TokenError::Signature));
}

#[test]
fn malformed_tokens_are_refused_without_panicking() {
    for bad in ["", ".", "a.", ".b", "no-dot", "!!!.!!!", "a.b.c"] {
        assert!(token::verify(bad, SECRET, NOW).is_err(), "{bad:?} must be refused");
    }
}

// ---- arbitration ----------------------------------------------------------

fn peer(id: &str, may_edit: bool) -> Peer {
    Peer { peer: id.to_owned(), display: id.to_uppercase(), may_edit, uid: id.to_owned() }
}

/// A submission from `peer`, editing `scope` with `command`.
fn sub(peer: &str, may_edit: bool, command: &str, params: serde_json::Value, scope: Option<&str>) -> Submission {
    Submission { peer_id: peer.to_owned(), may_edit, command: command.to_owned(), params, scope: scope.map(str::to_owned), local: None }
}

fn room_with(ids: &[(&str, bool)]) -> Room {
    let mut r = Room::default();
    for (id, may_edit) in ids {
        let _ = r.join(peer(id, *may_edit));
    }
    r
}

#[test]
fn a_reader_cannot_submit() {
    let mut r = room_with(&[("bob", false)]);
    assert_eq!(r.submit(1, sub("bob", false, "cell.set", json!({}), None)), Err(Refusal::ReadOnly));
}

#[test]
fn an_unlocked_scope_accepts_an_edit() {
    let mut r = room_with(&[("alice", true)]);
    let op = r.submit(1, Submission { local: Some(7), ..sub("alice", true, "cell.set", json!({"cell": "B2"}), Some("B2")) }).expect("ok");
    assert_eq!(op.seq, 1);
    assert_eq!(op.origin, "alice");
    assert_eq!(op.local, Some(7));
}

#[test]
fn a_scope_another_peer_holds_refuses() {
    let mut r = room_with(&[("alice", true), ("bob", true)]);
    r.record_lock("bob", "B2".into());
    let out = r.submit(1, sub("alice", true, "cell.set", json!({}), Some("B2")));
    assert_eq!(out, Err(Refusal::Locked { holder: "bob".into() }));
}

#[test]
fn a_scope_this_peer_holds_proceeds() {
    let mut r = room_with(&[("alice", true)]);
    r.record_lock("alice", "B2".into());
    assert!(r.submit(1, sub("alice", true, "cell.set", json!({}), Some("B2"))).is_ok());
}

#[test]
fn an_edit_with_no_scope_is_never_blocked() {
    let mut r = room_with(&[("alice", true), ("bob", true)]);
    r.record_lock("bob", "B2".into());
    assert!(r.submit(1, sub("alice", true, "doc.title", json!({}), None)).is_ok());
}

#[test]
fn a_crdt_text_edit_ignores_a_held_lock() {
    assert!(is_crdt_command("crdt.text"));
    assert!(!is_crdt_command("cell.set"));
    let mut r = room_with(&[("alice", true), ("bob", true)]);
    r.record_lock("bob", "B2".into());
    let op = r.submit(1, sub("alice", true, "crdt.text", json!({"op": "ins"}), Some("B2"))).expect("crdt.text skips the lock");
    assert!(op.scope.is_none(), "a crdt.* command must not keep the client's scope");
}

/// A document may not grow without bound. The count cap alone left size unbounded, and one
/// authenticated editor could hold a large multiple of the intended memory per room.
#[test]
fn an_oversized_edit_is_refused() {
    let mut r = room_with(&[("alice", true)]);
    let big = json!({ "blob": "x".repeat(crate::room::HISTORY_BYTES + 1) });
    match r.submit(1, sub("alice", true, "cell.set", big, None)) {
        Err(Refusal::TooLarge { bytes }) => assert!(bytes > crate::room::HISTORY_BYTES),
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn a_document_stops_admitting_peers_at_the_cap() {
    let mut r = Room::default();
    for i in 0..crate::room::MAX_PEERS {
        assert!(r.join(peer(&format!("peer-{i}"), true)).is_ok());
    }
    assert_eq!(r.join(peer("one-too-many", true)), Err(Refusal::Full));
    // A reconnecting peer replaces its own entry and is never refused for being at the cap.
    assert!(r.join(peer("peer-0", true)).is_ok());
}

/// A joining peer is replayed the CRDT operations it missed, because the file it is about to
/// open is behind every edit made since that file was written.
#[test]
fn crdt_operations_are_kept_for_a_peer_that_has_not_joined_yet() {
    let mut r = room_with(&[("alice", true)]);
    let payload = json!({"scope": "/body/0", "ops": [{"Ins": {"after": null, "id": 1, "ch": "a"}}]});
    r.submit(1, sub("alice", true, "crdt.text", payload, None)).expect("ok");
    let log = r.texts().get("/body/0").expect("the scope was retained");
    assert_eq!(log.ops().len(), 1);
    assert!(log.complete(), "nothing was dropped, so the text can be rebuilt");
}

/// Past the per-scope budget the relay says so. Dropping the oldest operations would leave a
/// replay that cannot be applied, because later ones anchor on characters those created.
#[test]
fn a_scope_past_its_budget_is_reported_incomplete() {
    let mut r = room_with(&[("alice", true)]);
    let ops = json!([{ "blob": "x".repeat(crate::room::TEXT_BYTES + 1) }]);
    r.submit(1, sub("alice", true, "crdt.text", json!({"scope": "/body/0", "ops": ops}), None)).expect("ok");
    let log = r.texts().get("/body/0").expect("the scope is known");
    assert!(!log.complete());
    assert!(log.ops().is_empty(), "a partial replay is worse than none, and is not offered");
}

/// The replay a joining peer receives has to decode as the operation list a client expects.
/// Keeping each submit's batch nested handed it an array of arrays, and the client answered by
/// declaring the scope unrecoverable. This drives the whole round trip: two submits in, the
/// join payload out, and a real `craft_collab::LiveDoc` applying it.
#[test]
fn a_replay_rebuilds_the_text_on_a_joining_replica() {
    use crate::test_text::{Replica, SCOPE};

    // Alice seeds "base" from the file and types " and more" in two bursts.
    let mut alice = Replica::seeded(7, "base");
    let first = alice.insert(4, " and");
    let second = alice.insert(8, " more");
    assert_eq!(alice.render(), "base and more");

    // Each burst reaches the relay as its own submit.
    let mut r = room_with(&[("alice", true)]);
    for (seq, params) in [(1u64, first), (2, second)] {
        r.submit(seq, sub("alice", true, "crdt.text", params, None)).expect("ok");
    }

    // Bob joins. He gets the retained operations and the same file.
    let log = r.texts().get(SCOPE).expect("retained");
    assert!(log.complete());
    assert_eq!(log.ops().len(), 2, "one flat entry per update, not one array per submit");

    let mut bob = Replica::seeded(9, "base");
    bob.apply(log.ops());
    assert_eq!(bob.render(), "base and more");
    assert_eq!(bob.render(), alice.render());
}

/// Issue 27. Alice types "!" into "hello" and saves "hello!" while connected. A plain save
/// report is refused now (the joiner would seed a file the room had edited), so the save goes
/// through a snapshot: the joiner restores it, is replayed nothing else, and sees "hello!" once.
#[test]
fn a_save_checkpoint_stops_a_joiner_double_applying_the_saved_text() {
    use crate::room::Refusal;
    use crate::test_text::{Replica, SCOPE};
    let mut alice = Replica::seeded(1, "hello");
    let params = alice.insert(5, "!");
    assert_eq!(alice.render(), "hello!");

    let mut r = room_with(&[("alice", true)]);
    r.submit(1, sub("alice", true, "crdt.text", params, None)).expect("ok");

    // A plain save through 1 has no snapshot after it: refused, and nothing is dropped.
    assert_eq!(r.checkpoint(1), Err(Refusal::NotACheckpoint { seq: 1 }));
    assert_eq!(r.texts().get(SCOPE).expect("retained").ops().len(), 1);

    // Alice checkpoints: the snapshot is ordered at 2, and the save through 1 is accepted.
    r.submit(2, sub("alice", true, "crdt.text", alice.snapshot(), None)).expect("ok");
    r.checkpoint(1).expect("a save right before a snapshot");

    // Bob joins from the snapshot and is replayed nothing else.
    let log = r.texts().get(SCOPE).expect("retained");
    assert!(log.starts_with_snapshot());
    assert_eq!(log.ops().len(), 1, "the saved edit is not replayed again");
    let bob = Replica::from_snapshot(2, &log.ops()[0]);
    assert_eq!(bob.render(), "hello!", "the text is not doubled");
}

/// The snapshot checkpoint, through the real `Room`. The worker submits a snapshot op, ordered
/// at S, and reports `Saved{S-1}`. The room keeps the snapshot first, says so, and a joiner
/// restored from it plus the tail keeps converging with edits anchored in the original text,
/// which a joiner seeded from the saved file could not.
#[test]
fn a_snapshot_checkpoint_is_retained_first_and_a_joiner_converges_from_it() {
    use crate::test_text::{Replica, SCOPE};
    let mut alice = Replica::seeded(1, "hello world");
    let mut worker = Replica::seeded(9, "hello world");
    let mut r = room_with(&[("alice", true)]);

    let e1 = alice.insert(5, ",");
    r.submit(1, sub("alice", true, "crdt.text", e1.clone(), None)).expect("ok");
    worker.apply(e1["ops"].as_array().expect("ops"));
    let snap = worker.snapshot();
    assert_eq!(snap["snap"], json!(true));
    r.submit(2, sub("alice", true, "crdt.text", snap, None)).expect("ok");
    r.checkpoint(1).expect("a save right before a snapshot");
    let e3 = alice.insert(12, "!");
    r.submit(3, sub("alice", true, "crdt.text", e3, None)).expect("ok");

    let log = r.texts().get(SCOPE).expect("retained");
    assert!(log.complete());
    assert!(log.starts_with_snapshot(), "the snapshot survives the save that covers what it holds");
    assert_eq!(log.ops().len(), 2);

    let mut carol = Replica::from_snapshot(3, &log.ops()[0]);
    carol.apply(&log.ops()[1..]);
    assert_eq!(carol.render(), alice.render());

    // Both edit inside the text the room was seeded with.
    let ec = carol.insert(2, "C");
    let ea = alice.insert(0, "A");
    alice.apply(ec["ops"].as_array().expect("ops"));
    carol.apply(ea["ops"].as_array().expect("ops"));
    assert_eq!(carol.render(), "AheCllo, world!");
    assert_eq!(alice.render(), carol.render());

    // A later plain save (no snapshot after it) is refused, and the snapshot still leads.
    assert!(r.checkpoint(2).is_err());
    assert!(r.texts().get(SCOPE).expect("retained").starts_with_snapshot());
}

/// Latest wins, and the newest value per kind is what a joining peer is handed.
#[test]
fn ephemeral_state_keeps_only_the_newest_value_per_kind() {
    let mut r = room_with(&[("alice", true)]);
    r.remember_ephemeral("alice", "camera", json!({"distance": 100})).expect("ok");
    r.remember_ephemeral("alice", "camera", json!({"distance": 200})).expect("ok");
    r.remember_ephemeral("alice", "at", json!({"point": [1, 2, 3]})).expect("ok");
    let state = r.ephemeral();
    assert_eq!(state.len(), 2, "two kinds, one value each");
    let camera = state.iter().find(|(_, kind, _)| kind == "camera").expect("camera");
    assert_eq!(camera.2, json!({"distance": 200}));
}

#[test]
fn a_peer_cannot_grow_a_room_by_inventing_kind_names() {
    let mut r = room_with(&[("alice", true)]);
    for i in 0..crate::room::MAX_EPHEMERAL_KINDS {
        r.remember_ephemeral("alice", &format!("kind-{i}"), json!(1)).expect("within the cap");
    }
    assert!(r.remember_ephemeral("alice", "one-too-many", json!(1)).is_err());
    // An existing kind still updates, because that is the latest-wins path and costs nothing.
    assert!(r.remember_ephemeral("alice", "kind-0", json!(2)).is_ok());
}

/// Their camera goes with them. A marker left behind would show somebody looking at a part
/// they are no longer in.
#[test]
fn leaving_clears_that_peers_ephemeral_state() {
    let mut r = room_with(&[("alice", true), ("bob", true)]);
    r.remember_ephemeral("alice", "camera", json!({"distance": 100})).expect("ok");
    r.remember_ephemeral("bob", "camera", json!({"distance": 200})).expect("ok");
    r.leave("alice");
    let state = r.ephemeral();
    assert_eq!(state.len(), 1);
    assert_eq!(state[0].0, "bob");
}

#[test]
fn a_crdt_command_still_requires_edit_access() {
    let mut r = room_with(&[("bob", false)]);
    assert_eq!(r.submit(1, sub("bob", false, "crdt.text", json!({}), None)), Err(Refusal::ReadOnly));
}

#[test]
fn leaving_drops_every_scope_the_peer_held() {
    let mut r = room_with(&[("alice", true), ("bob", true)]);
    r.record_lock("bob", "B2".into());
    r.record_lock("bob", "C3".into());
    r.record_lock("alice", "A1".into());

    let dropped = r.leave("bob");
    let mut dropped = dropped;
    dropped.sort();
    assert_eq!(dropped, vec!["B2".to_owned(), "C3".to_owned()]);
    assert_eq!(r.holder_of("A1"), Some("alice"), "alice keeps hers");
    assert_eq!(r.holder_of("B2"), None, "bob's went with him");
    assert_eq!(r.peers().len(), 1);
}

#[test]
fn unlock_only_releases_your_own() {
    let mut r = room_with(&[("alice", true), ("bob", true)]);
    r.record_lock("bob", "B2".into());
    assert!(!r.unlock("alice", "B2"), "alice must not release bob's lock");
    assert!(r.unlock("bob", "B2"));
    assert!(!r.unlock("bob", "B2"), "a second release changes nothing");
}

#[test]
fn rejoining_replaces_the_earlier_connection() {
    let mut r = room_with(&[("alice", true)]);
    let _ = r.join(peer("alice", true));
    assert_eq!(r.peers().len(), 1, "a reconnect must not duplicate the peer");
}

#[test]
fn the_room_tracks_the_highest_sequence_it_has_seen() {
    let mut r = room_with(&[("alice", true)]);
    r.submit(5, sub("alice", true, "a", json!({}), None)).expect("ok");
    assert_eq!(r.seq(), 5, "the sequence comes from the bus, so it may not start at 1");
    r.submit(6, sub("alice", true, "b", json!({}), None)).expect("ok");
    assert_eq!(r.seq(), 6);
}

#[test]
fn a_resync_within_history_replays() {
    let mut r = room_with(&[("alice", true)]);
    for seq in 1..=5 {
        r.submit(seq, sub("alice", true, &format!("c{seq}"), json!({}), None)).expect("ok");
    }
    let ops = r.since(2).expect("history reaches back");
    assert_eq!(ops.len(), 3);
    assert_eq!(ops.iter().map(|o| o.seq).collect::<Vec<_>>(), vec![3, 4, 5]);
}

#[test]
fn a_resync_already_current_replays_nothing() {
    let mut r = room_with(&[("alice", true)]);
    r.submit(1, sub("alice", true, "a", json!({}), None)).expect("ok");
    assert_eq!(r.since(1).expect("current"), Vec::new());
    assert_eq!(r.since(99).expect("ahead of us"), Vec::new());
}

#[test]
fn a_resync_past_the_history_asks_for_a_snapshot() {
    let mut r = room_with(&[("alice", true)]);
    // Fill past the cap so the oldest ops are evicted.
    for seq in 1..=(crate::room::HISTORY as u64 + 10) {
        r.submit(seq, sub("alice", true, "c", json!({}), None)).expect("ok");
    }
    assert!(r.since(0).is_none(), "a gap the log cannot fill must answer None");
    assert!(r.since(crate::room::HISTORY as u64 + 5).is_some(), "a recent gap still replays");
}

#[test]
fn an_empty_room_is_reported_empty() {
    let mut r = room_with(&[("alice", true)]);
    assert!(!r.is_empty());
    r.leave("alice");
    assert!(r.is_empty());
}

#[test]
fn the_mirror_reports_who_holds_a_scope() {
    let mut r = room_with(&[("alice", true), ("bob", true)]);
    assert_eq!(r.holder_of("B2"), None, "an unclaimed scope has no holder");
    r.record_lock("bob", "B2".into());
    assert_eq!(r.holder_of("B2"), Some("bob"));
    r.record_holder("C3".into(), "carol".into());
    assert_eq!(r.holder_of("C3"), Some("carol"), "a holder learned from a refusal is recorded too");
}

/// Keyed links, for a recipient who holds no account anywhere.
///
/// Its own module because `Refusal` means one thing in arbitration and
/// another here, and importing both into one namespace would need an alias at
/// every call site.
///
/// Every decision under test is a pure function over a record and a clock.
/// Expiry, spending, withdrawal and the off switch are the cases that matter,
/// and none of them needs a datastore or a wall clock to exercise.
mod keyed_links {

    use serde_json::json;

    use craft_cloud::{Permission, Share, ShareTarget};

    use crate::keyed::{self, Key, Link, Policy, Refusal};
    use crate::session::{Guest, Session};
    use crate::state::{App, Permissions, ServiceCapability};

    use super::{NOW, SECRET};

    /// A policy with keyed links on, as a deployment that allows them has.
    fn policy_on() -> Policy {
        Policy::decide(None, "https://craft.example.com", None, None)
    }

    /// A service, as far as anything below needs one.
    ///
    /// Nothing here opens a socket. The store holds a client rather than a
    /// connection, and every assertion is about what this deployment reports or
    /// permits rather than about what it stores.
    fn service(keyed: Policy) -> App {
        App {
            secret: SECRET.to_vec(),
            relay_url: "https://craft.example.com".to_owned(),
            settings: crate::settings::Settings::decide(Some("https://cloud.example.com"), None, None),
            permissions: Permissions::from_env(),
            store: crate::store::Store::new("redis://127.0.0.1:6379/15", "collabcraft:test").expect("a client, not a connection"),
            oidc: None,
            http: reqwest::Client::new(),
            web: Some(tower_http::services::ServeDir::new(".")),
            hosted: vec!["gridcraft".to_owned(), "wordcraft".to_owned()],
            keyed,
            esign: None,
            public_apps: false,
        }
    }

    fn link_for(key: &Key, exp: i64, max_uses: u32, permission: Permission) -> Link {
        Link {
            verifier: key.verifier(SECRET).expect("a verifier"),
            room: "room-7".to_owned(),
            doc: "/Documents/Budget.xlsx".to_owned(),
            app: "gridcraft".to_owned(),
            permission,
            recipient: "outsider@example.org".to_owned(),
            owner: "alice".to_owned(),
            share: "share-99".to_owned(),
            exp,
            max_uses,
        }
    }

    /// The share the provider still reports for that document.
    fn standing_share(permission: Permission) -> Share {
        Share {
            id: "share-99".to_owned(),
            target: ShareTarget::Email("outsider@example.org".to_owned()),
            display: None,
            permission,
            url: None,
            note: None,
            created: None,
        }
    }

    #[test]
    fn a_minted_key_round_trips_through_a_url() {
        let key = Key::mint();
        let wire = key.wire();
        assert!(!wire.contains('/'), "a key has to survive a path segment");
        let read_back = Key::parse(&wire).expect("parses");
        assert_eq!(read_back, key);
        assert_eq!(policy_on().url(&key), format!("https://craft.example.com/invite/{wire}"));
    }

    #[test]
    fn two_minted_keys_differ() {
        let a = Key::mint();
        let b = Key::mint();
        assert_ne!(a.handle, b.handle);
        assert_ne!(a.wire(), b.wire());
    }

    #[test]
    fn a_key_works_once_and_then_does_not() {
        let key = Key::mint();
        let link = link_for(&key, NOW + 3600, 1, Permission::Edit);

        // Nothing spent yet, so the key opens the document.
        assert_eq!(keyed::redeem(SECRET, &link, &key, 0, NOW), Ok(Permission::Edit));

        // One use taken is the whole allowance.
        assert_eq!(
            keyed::redeem(SECRET, &link, &key, 1, NOW),
            Err(Refusal::Spent { spent: 1, allowed: 1 }),
            "a single-use key must not open the document twice"
        );
    }

    #[test]
    fn a_key_allowed_more_uses_spends_each_one() {
        let key = Key::mint();
        let link = link_for(&key, NOW + 3600, 3, Permission::View);
        for spent in 0..3 {
            assert_eq!(keyed::redeem(SECRET, &link, &key, spent, NOW), Ok(Permission::View));
        }
        assert_eq!(keyed::redeem(SECRET, &link, &key, 3, NOW), Err(Refusal::Spent { spent: 3, allowed: 3 }));
    }

    #[test]
    fn a_key_past_its_expiry_is_refused() {
        let key = Key::mint();
        let link = link_for(&key, NOW - 1, 1, Permission::Edit);
        assert_eq!(keyed::redeem(SECRET, &link, &key, 0, NOW), Err(Refusal::Expired { exp: NOW - 1, now: NOW }));
    }

    #[test]
    fn expiry_lands_exactly_on_the_second_it_names() {
        let key = Key::mint();
        let link = link_for(&key, NOW, 1, Permission::Edit);
        assert!(keyed::redeem(SECRET, &link, &key, 0, NOW).is_err(), "the expiry second is already past");
        assert!(keyed::redeem(SECRET, &link, &key, 0, NOW - 1).is_ok(), "the second before it is not");
    }

    #[test]
    fn another_key_does_not_open_the_link() {
        let key = Key::mint();
        let link = link_for(&key, NOW + 3600, 1, Permission::Edit);
        let other = Key::mint();
        assert_eq!(keyed::redeem(SECRET, &link, &other, 0, NOW), Err(Refusal::Mismatch));
    }

    #[test]
    fn the_verifier_is_checked_before_anything_else() {
        // An expired, exhausted record presented with the wrong key reports a
        // mismatch. Somebody holding no key must not learn that such a record
        // exists, when it expired or how often it has been opened.
        let key = Key::mint();
        let link = link_for(&key, NOW - 10_000, 1, Permission::Edit);
        let other = Key::mint();
        assert_eq!(keyed::redeem(SECRET, &link, &other, 99, NOW), Err(Refusal::Mismatch));
    }

    #[test]
    fn a_verifier_made_under_another_secret_does_not_open_the_link() {
        let key = Key::mint();
        let mut link = link_for(&key, NOW + 3600, 1, Permission::Edit);
        link.verifier = key.verifier(b"a-different-secret-also-long-enough-x").expect("a verifier");
        assert_eq!(keyed::redeem(SECRET, &link, &key, 0, NOW), Err(Refusal::Mismatch));
    }

    #[test]
    fn malformed_keys_are_refused_without_a_lookup() {
        for bad in ["", ".", "no-dot", "a.b", "!!!.!!!", "a.b.c", "AAAAAAAAAAAAAAAAAAAAAA"] {
            assert_eq!(Key::parse(bad), Err(Refusal::Shape), "{bad:?} must be refused");
        }
        // The right shape with the wrong lengths is still not a key.
        let key = Key::mint();
        assert_eq!(Key::parse(&format!("{}.{}", key.handle, "c2hvcnQ")), Err(Refusal::Shape));
    }

    #[test]
    fn the_stored_record_carries_no_key_material() {
        let key = Key::mint();
        let link = link_for(&key, NOW + 3600, 1, Permission::Edit);
        let stored = serde_json::to_string(&link).expect("serialises");
        assert!(!stored.contains(&key.wire()), "the record must not hold the key");
        // What it holds instead is an HMAC under the service secret. A copy of the
        // keyspace therefore opens no document without this process.
        let verifier = key.verifier(SECRET).expect("a verifier");
        assert!(stored.contains(&verifier));
        assert_ne!(verifier, key.wire());
    }

    #[test]
    fn a_withdrawn_share_withdraws_the_key() {
        let key = Key::mint();
        let link = link_for(&key, NOW + 3600, 1, Permission::Edit);
        // The provider reports no share for that document any more.
        assert_eq!(keyed::regrant(&link, "room-7", &[]), Err(Refusal::Withdrawn));
    }

    #[test]
    fn another_share_on_the_same_document_does_not_stand_in() {
        let key = Key::mint();
        let link = link_for(&key, NOW + 3600, 1, Permission::Edit);
        let someone_else = Share { id: "share-100".to_owned(), ..standing_share(Permission::Edit) };
        assert_eq!(
            keyed::regrant(&link, "room-7", &[someone_else]),
            Err(Refusal::Withdrawn),
            "the key names one share and only that one may keep it alive"
        );
    }

    #[test]
    fn a_key_for_a_room_the_share_no_longer_grants_is_refused() {
        let key = Key::mint();
        let link = link_for(&key, NOW + 3600, 1, Permission::Edit);
        // The share stands, but the document the provider reports is a different
        // room now. A key must not follow a document it was never minted for.
        assert_eq!(keyed::regrant(&link, "room-8", &[standing_share(Permission::Edit)]), Err(Refusal::Moved));
    }

    #[test]
    fn the_grant_follows_the_share_down() {
        let key = Key::mint();
        let link = link_for(&key, NOW + 3600, 1, Permission::Edit);
        assert_eq!(
            keyed::regrant(&link, "room-7", &[standing_share(Permission::View)]),
            Ok(Permission::View),
            "a share downgraded to reading downgrades the recipient"
        );
    }

    #[test]
    fn the_grant_never_rises_above_what_was_minted() {
        let key = Key::mint();
        let link = link_for(&key, NOW + 3600, 1, Permission::View);
        assert_eq!(
            keyed::regrant(&link, "room-7", &[standing_share(Permission::Edit)]),
            Ok(Permission::View),
            "a key minted for reading stays a key for reading"
        );
    }

    #[test]
    fn a_standing_share_keeps_the_key_working() {
        let key = Key::mint();
        let link = link_for(&key, NOW + 3600, 1, Permission::Edit);
        assert_eq!(keyed::regrant(&link, "room-7", &[standing_share(Permission::Edit)]), Ok(Permission::Edit));
    }

    #[test]
    fn every_refusal_tells_a_recipient_the_same_thing() {
        // Which check failed says something about the record, and anybody can
        // follow a link. Only the deployment-wide refusal reads differently,
        // because that one is not about any particular link.
        let refusals = [
            Refusal::Shape,
            Refusal::Unknown,
            Refusal::Mismatch,
            Refusal::Expired { exp: NOW, now: NOW },
            Refusal::Spent { spent: 1, allowed: 1 },
            Refusal::Withdrawn,
            Refusal::Moved,
        ];
        let first = refusals[0].public();
        for refusal in &refusals {
            assert_eq!(refusal.public(), first, "{refusal} must not be distinguishable");
        }
        assert_ne!(Refusal::Disabled.public(), first);
    }

    // ---- the off switch -------------------------------------------------------

    #[test]
    fn a_deployment_can_switch_keyed_links_off() {
        for off in ["off", "OFF", "0", "false", "no", " off "] {
            let policy = Policy::decide(Some(off), "https://craft.example.com", None, None);
            assert!(!policy.enabled(), "{off:?} must turn keyed links off");
            assert_eq!(service(policy).service_capabilities(), Vec::new(), "with them off the capability is reported absent, so no button appears");
        }
    }

    #[test]
    fn keyed_links_are_on_unless_a_deployment_says_otherwise() {
        for on in [None, Some("on"), Some("true"), Some("1"), Some("")] {
            let policy = Policy::decide(on, "https://craft.example.com", None, None);
            assert!(policy.enabled(), "{on:?} leaves keyed links on");
            assert_eq!(service(policy).service_capabilities(), vec![ServiceCapability::KeyedLinks]);
        }
    }

    #[test]
    fn a_deployment_that_does_not_know_its_own_address_mints_nothing() {
        // A link has to point somewhere. Reporting the capability absent is the
        // honest answer, and the alternative is a button that produces a link to
        // nowhere.
        assert!(!Policy::decide(None, "", None, None).enabled());
        assert!(!Policy::decide(None, "   ", None, None).enabled());
        assert_eq!(service(Policy::decide(None, "", None, None)).service_capabilities(), Vec::new());
    }

    #[test]
    fn a_trailing_slash_on_the_public_address_does_not_double_up() {
        let policy = Policy::decide(None, "https://craft.example.com/", None, None);
        let key = Key::mint();
        assert_eq!(policy.url(&key), format!("https://craft.example.com/invite/{}", key.wire()));
    }

    #[test]
    fn the_lifetime_and_the_use_count_are_clamped() {
        let huge = Policy::decide(None, "https://craft.example.com", Some("99999"), Some("9999"));
        assert_eq!(huge.ttl_secs, keyed::MAX_TTL_HOURS * 3600);
        assert_eq!(huge.max_uses, keyed::MAX_USES);

        let zero = Policy::decide(None, "https://craft.example.com", Some("0"), Some("0"));
        assert_eq!(zero.ttl_secs, 3600, "an hour is the shortest a key may last");
        assert_eq!(zero.max_uses, 1, "a key nobody may spend is not a key");

        let nonsense = Policy::decide(None, "https://craft.example.com", Some("soon"), Some("lots"));
        assert_eq!(nonsense.ttl_secs, keyed::DEFAULT_TTL_HOURS * 3600);
        assert_eq!(nonsense.max_uses, keyed::DEFAULT_USES);
    }

    // ---- what a recipient is entitled to --------------------------------------

    fn guest_session() -> Session {
        Session {
            user: Guest::user_id("handle-1"),
            display: "outsider@example.org".to_owned(),
            email: Some("outsider@example.org".to_owned()),
            groups: Vec::new(),
            guest: Some(Guest {
                link: "handle-1".to_owned(),
                room: "room-7".to_owned(),
                doc: "/Documents/Budget.xlsx".to_owned(),
                app: "gridcraft".to_owned(),
                permission: Permission::Edit,
            }),
        }
    }

    #[test]
    fn a_recipient_may_open_one_app_and_no_other() {
        let permissions = Permissions::from_env();
        let session = guest_session();
        assert_eq!(permissions.apps_for_session(&session), vec!["gridcraft".to_owned()]);
        assert!(permissions.may_open(&session, "gridcraft"));
        for other in ["wordcraft", "deckcraft", "pdfcraft", "cadcraft"] {
            assert!(!permissions.may_open(&session, other), "a recipient must not reach {other}");
        }
    }

    #[test]
    fn a_recipient_carries_no_group() {
        // Entitlement here is granted by group membership. A recipient holding a
        // group would inherit whatever that group may open.
        let session = guest_session();
        assert!(session.groups.is_empty());
        assert!(session.is_guest());
    }

    #[tokio::test]
    async fn a_recipient_is_never_given_a_provider() {
        // The sharer's credential reads the document. A recipient acting as an
        // account holder is the one thing none of this may allow, so the lookup
        // refuses before it reaches the store.
        let app = service(policy_on());
        assert!(app.provider_for(&guest_session()).await.is_none());
    }

    #[test]
    fn a_session_written_before_keyed_links_existed_still_loads() {
        let old = json!({ "user": "alice", "display": "Alice", "email": null, "groups": ["editors"] });
        let session: Session = serde_json::from_value(old).expect("an older record still reads");
        assert!(!session.is_guest());
        assert!(session.guest.is_none());
    }

    // ---- the invitation -------------------------------------------------------

    #[test]
    fn the_invitation_names_no_provider_and_carries_no_credential() {
        let message = keyed::invitation("outsider@example.org", "Alice", "Budget.xlsx", "https://craft.example.com/invite/handle.secret");
        assert_eq!(message.to, vec!["outsider@example.org".to_owned()]);
        assert!(!message.html, "plain text, so nothing in it can be dressed up as something else");
        assert!(message.subject.contains("Alice"));
        assert!(message.subject.contains("Budget.xlsx"));
        assert!(message.body.contains("https://craft.example.com/invite/handle.secret"));
        let haystack = format!("{} {}", message.subject.to_lowercase(), message.body.to_lowercase());
        for leak in ["nextcloud", "webdav", "ocs", "password", "valkey", "redis", "cloud.example.com"] {
            assert!(!haystack.contains(leak), "an invitation must not mention {leak}");
        }
    }

    // ---- what the app build is handed ----------------------------------------

    #[test]
    fn the_handoff_sends_a_browser_to_the_app_build_and_says_a_link_sent_it() {
        let page = crate::recipient::handoff("gridcraft", "session-abc", "https://craft.example.com");
        // The browser fallback and the link beside it go to the same place, so
        // somebody who presses the link rather than waiting gets the same
        // page. The marker says a keyed link is why, which is what lets the
        // build tell an unreachable service from an ordinary visit.
        assert!(page.contains("/gridcraft/?invite"), "the fallback carries the marker: {page}");
        assert_eq!(page.matches("/gridcraft/?invite").count(), 2, "the script target and the link agree");
        assert!(page.contains("craft+gridcraft://join"), "the installed app is tried first");
    }

    #[test]
    fn the_handoff_marker_carries_nothing_but_itself() {
        // It is one word on a query string. Anybody can type it, and the
        // service reads the cookie it set rather than anything in the URL. The
        // test exists so nobody later reads the marker as an authority, and so
        // the session id cannot be appended to it by a later edit.
        let page = crate::recipient::handoff("wordcraft", "session-abc", "https://craft.example.com");
        assert!(page.contains("/wordcraft/?invite\""), "the marker stands alone on the query");
        assert_eq!(page.matches("session-abc").count(), 1, "the session id appears once, in the scheme URL");
        let after_marker: Vec<&str> = page.split("/wordcraft/?invite").skip(1).collect();
        for tail in after_marker {
            assert!(!tail.starts_with('='), "nothing is appended to the marker");
            assert!(!tail.starts_with('&'), "and nothing follows it on the query");
        }
    }

    #[test]
    fn the_token_answer_carries_what_an_app_needs_before_it_draws() {
        // The shape `craft_cloud_client::InviteJoin` reads. A recipient has no
        // file list, so the name, the version and the address they were
        // written to can come from nowhere else.
        let answer = crate::recipient::Join {
            token: "relay-token".to_owned(),
            relay: "https://relay.example.com".to_owned(),
            room: "room-7".to_owned(),
            permission: Permission::View,
            name: "Budget.xlsx".to_owned(),
            etag: Some("v3".to_owned()),
            recipient: "outsider@example.org".to_owned(),
        };
        let wire = serde_json::to_value(&answer).expect("it serialises");
        assert_eq!(wire["name"], json!("Budget.xlsx"));
        assert_eq!(wire["etag"], json!("v3"));
        assert_eq!(wire["recipient"], json!("outsider@example.org"));
        assert_eq!(wire["permission"], json!("view"));
        assert!(wire.get("doc").is_none(), "the provider's handle is never sent to a recipient");
        assert!(wire.get("owner").is_none(), "nor is the sharer's account");
    }

    // ---- against a live bus -----------------------------------------------

    /// The store half, which no pure function can cover.
    ///
    /// Ignored by default because it needs a Valkey, and the gate that runs on
    /// every push has none. Run it with a bus in reach:
    ///
    /// ```text
    /// COLLABCRAFT_TEST_VALKEY=redis://127.0.0.1:6379/15 cargo test -- --ignored
    /// ```
    ///
    /// What it proves is the part the pure tests cannot. A record survives a
    /// round trip through the bus, the use counter is spent once and then
    /// refuses, and withdrawing the share deletes every key minted from it.
    #[tokio::test]
    #[ignore = "needs a Valkey; set COLLABCRAFT_TEST_VALKEY"]
    async fn the_bus_spends_a_key_once_and_withdrawal_removes_it() {
        let Ok(url) = std::env::var("COLLABCRAFT_TEST_VALKEY") else {
            panic!("set COLLABCRAFT_TEST_VALKEY to a Valkey this test may write to");
        };
        let store = crate::store::Store::new(&url, "collabcraft:selftest").expect("a client");

        let key = Key::mint();
        let link = link_for(&key, NOW + 3600, 1, Permission::Edit);
        assert!(store.put_keyed_link(&key.handle, &link, 300).await, "the record goes in");

        let read_back = store.keyed_link(&key.handle).await.expect("the record comes back");
        assert_eq!(read_back, link, "a round trip through the bus changes nothing");
        assert_eq!(store.keyed_uses(&key.handle).await, 0, "a fresh key is unspent");

        // Spending once is allowed. Spending again is not, which is the whole
        // of a single-use link.
        assert!(store.spend_keyed_link(&key.handle, link.max_uses, 300).await, "the first use is granted");
        assert_eq!(store.keyed_uses(&key.handle).await, 1);
        assert!(!store.spend_keyed_link(&key.handle, link.max_uses, 300).await, "the second use is refused");

        // A key that allows three uses grants three and then stops.
        let three = Key::mint();
        let generous = link_for(&three, NOW + 3600, 3, Permission::View);
        assert!(store.put_keyed_link(&three.handle, &generous, 300).await);
        for use_number in 1..=3 {
            assert!(store.spend_keyed_link(&three.handle, 3, 300).await, "use {use_number} is granted");
        }
        assert!(!store.spend_keyed_link(&three.handle, 3, 300).await, "the fourth is refused");

        // Withdrawing the share withdraws both of them, because both were
        // minted from the same one.
        let dropped = store.drop_keyed_links_for_share(&link.share).await;
        assert_eq!(dropped, 2, "both keys were minted from share {}", link.share);
        assert!(store.keyed_link(&key.handle).await.is_none(), "the record is gone");
        assert!(store.keyed_link(&three.handle).await.is_none(), "so is the other");
        assert_eq!(store.keyed_uses(&key.handle).await, 0, "and so is the counter");

        // Withdrawing a share nothing was minted from is not an error.
        assert_eq!(store.drop_keyed_links_for_share("share-nobody-used").await, 0);
    }

    /// Plant a key a live service can be asked to follow.
    ///
    /// Ignored for the same reason, and separate because it leaves the record
    /// in place on purpose. It writes the key to the path in
    /// `COLLABCRAFT_TEST_KEY_OUT` so a shell can follow the link against a
    /// running service and see the whole chain run.
    #[tokio::test]
    #[ignore = "needs a Valkey; set COLLABCRAFT_TEST_VALKEY and COLLABCRAFT_TEST_KEY_OUT"]
    async fn plant_a_key_for_a_live_service() {
        let Ok(url) = std::env::var("COLLABCRAFT_TEST_VALKEY") else {
            panic!("set COLLABCRAFT_TEST_VALKEY to a Valkey this test may write to");
        };
        let Ok(out) = std::env::var("COLLABCRAFT_TEST_KEY_OUT") else {
            panic!("set COLLABCRAFT_TEST_KEY_OUT to a path the key may be written to");
        };
        // The same prefix the service uses, so the service finds what this
        // writes. The secret has to match the running service's too.
        let secret = std::env::var("COLLABCRAFT_SECRET").expect("the service secret");
        let store = crate::store::Store::new(&url, "collabcraft:svc").expect("a client");

        let key = Key::mint();
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0);
        let link = Link {
            verifier: key.verifier(secret.as_bytes()).expect("a verifier"),
            room: "room-planted".to_owned(),
            doc: "/Documents/Budget.xlsx".to_owned(),
            app: "gridcraft".to_owned(),
            permission: Permission::Edit,
            recipient: "outsider@example.org".to_owned(),
            owner: "alice".to_owned(),
            share: "share-planted".to_owned(),
            exp: now + 3600,
            max_uses: 1,
        };
        assert!(store.put_keyed_link(&key.handle, &link, 3600).await);
        std::fs::write(&out, key.wire()).expect("the key is written where the shell can read it");
    }
}

/// The web face: who may open what, who may configure the provider, and which
/// provider wins.
///
/// Its own module for the same reason as the one above. Every decision under
/// test is a pure function over configuration and a session, or a handler that
/// refuses before it reaches the bus. None of them needs a datastore.
mod web {

    use std::sync::Arc;

    use axum::extract::{Form, Query, State};
    use axum::http::StatusCode;
    use craft_cloud::{Capability, Permission};

    use crate::keyed::Policy;
    use crate::pages::{self, Flash, ProviderForm};
    use crate::session::{Guest, Session};
    use crate::settings::{ProviderConfig, Settings, Source};
    use crate::state::{App, Permissions};

    use super::SECRET;

    /// A service, as far as anything below needs one.
    ///
    /// Nothing here opens a socket. The store holds a client and not a
    /// connection, and every assertion is about what this deployment permits
    /// or draws.
    fn service(permissions: Permissions, settings: Settings, hosted: &[&str]) -> App {
        App {
            secret: SECRET.to_vec(),
            relay_url: "https://craft.example.com".to_owned(),
            settings,
            permissions,
            store: crate::store::Store::new("redis://127.0.0.1:6379/15", "collabcraft:test").expect("a client, not a connection"),
            oidc: None,
            http: reqwest::Client::new(),
            web: Some(tower_http::services::ServeDir::new(".")),
            hosted: hosted.iter().map(|a| (*a).to_owned()).collect(),
            keyed: Policy::decide(None, "https://craft.example.com", None, None),
            esign: None,
            public_apps: false,
        }
    }

    fn signed_in(groups: &[&str]) -> Session {
        Session {
            user: "sub-1".to_owned(),
            display: "Alice Example".to_owned(),
            email: Some("alice@example.com".to_owned()),
            groups: groups.iter().map(|g| (*g).to_owned()).collect(),
            guest: None,
        }
    }

    fn recipient(app: &str) -> Session {
        Session {
            user: Guest::user_id("handle-1"),
            display: "outsider@example.org".to_owned(),
            email: Some("outsider@example.org".to_owned()),
            groups: Vec::new(),
            guest: Some(Guest {
                link: "handle-1".to_owned(),
                room: "room-7".to_owned(),
                doc: "/Documents/Budget.xlsx".to_owned(),
                app: app.to_owned(),
                permission: Permission::Edit,
            }),
        }
    }

    fn env_provider(url: &str) -> Settings {
        Settings::decide(Some(url), None, None)
    }

    fn admin_settings() -> Settings {
        Settings::decide(Some("https://cloud.example.com"), None, Some("craft-admins"))
    }

    /// An identity provider, as far as a page needs one.
    ///
    /// Nothing here dials it. A page only asks whether this deployment has
    /// one, because that decides whether a sign-in can work at all.
    fn identity_provider() -> crate::session::Oidc {
        crate::session::Oidc {
            client_id: "collabcraft".to_owned(),
            client_secret: "not a real client secret".to_owned(),
            redirect_uri: "https://craft.example.com/auth/callback".to_owned(),
            discovery: crate::session::Discovery {
                authorization_endpoint: "https://id.example.com/authorize".to_owned(),
                token_endpoint: "https://id.example.com/token".to_owned(),
                userinfo_endpoint: "https://id.example.com/userinfo".to_owned(),
            },
        }
    }

    fn form(csrf: &str, kind: &str, base: &str, action: &str) -> ProviderForm {
        ProviderForm {
            csrf: csrf.to_owned(),
            kind: kind.to_owned(),
            base: base.to_owned(),
            contacts: String::new(),
            action: action.to_owned(),
            client_id: String::new(),
            client_secret: String::new(),
        }
    }

    // ---- entitlement a deployment can change without a redeploy -------------

    #[test]
    fn a_typed_entitlement_round_trips_through_the_form_and_back() {
        // What somebody types has to come back as what they typed. A page that
        // reformats an administrator's text on every save teaches them not to
        // trust it.
        let typed = Permissions::parse("gridcraft, wordcraft", "editors: deckcraft, pdfcraft\nreaders: pdfcraft\n");
        assert_eq!(typed.default_apps(), ["gridcraft".to_owned(), "wordcraft".to_owned()]);
        assert_eq!(typed.groups_text(), "editors: deckcraft, pdfcraft\nreaders: pdfcraft\n");

        let again = Permissions::parse(&typed.default_apps().join(", "), &typed.groups_text());
        assert_eq!(again, typed, "a save of what the page showed changes nothing");
    }

    #[test]
    fn a_checkbox_save_keeps_a_grant_for_an_application_that_is_not_hosted() {
        let mut saved = Permissions::from_checks(&["gridcraft".to_owned()], &["editors".to_owned()], &["0:wordcraft".to_owned()]);
        let previous = Permissions::parse("gridcraft, missingcraft", "editors: wordcraft, alsomissing");
        saved.keep_absent(&previous, &["gridcraft".to_owned(), "wordcraft".to_owned()]);
        assert!(saved.default_apps().contains(&"missingcraft".to_owned()));
        let editors = saved.group_apps().get("editors").expect("the group");
        assert!(editors.contains(&"wordcraft".to_owned()));
        assert!(editors.contains(&"alsomissing".to_owned()));
    }

    #[test]
    fn the_apps_page_offers_a_box_per_hosted_application() {
        let app = service(Permissions::decide("gridcraft", &[]), crate::settings::Settings::decide(None, None, None), &["gridcraft", "wordcraft"]);
        let entitled = Permissions::decide("gridcraft", &[("editors", "wordcraft")]);
        let body = pages::apps_body(&app, &signed_in(&["craft-admins"]), &entitled, Source::Stored, None, None);
        assert!(body.contains("type=\"checkbox\" name=\"default\" value=\"gridcraft\" checked"));
        assert!(body.contains("type=\"checkbox\" name=\"grant\" value=\"0:wordcraft\" checked"));
        assert!(body.contains("name=\"group_name\""));
        assert!(!body.contains("name=\"groups\""), "the comma textarea is gone");
        assert!(!body.contains("<textarea"));
    }

    #[test]
    fn a_group_line_without_a_colon_grants_that_group_nothing() {
        // Half a line is a line somebody is still typing. Granting the whole
        // catalogue to a group because its line was unfinished would be the
        // worst reading of it.
        let typed = Permissions::parse("", "editors\n  \n: wordcraft\n");
        assert_eq!(typed.group_apps().len(), 1, "the nameless line is dropped");
        assert_eq!(typed.group_apps().get("editors"), Some(&Vec::new()));
    }

    #[test]
    fn a_group_name_is_stored_in_one_case_whatever_was_typed() {
        let typed = Permissions::parse("", "Craft-Editors: wordcraft");
        assert_eq!(typed.group_apps().keys().collect::<Vec<_>>(), vec!["craft-editors"]);
        assert_eq!(typed.apps_for_session(&signed_in(&["CRAFT-EDITORS"])), vec!["wordcraft".to_owned()]);
    }

    #[test]
    fn the_page_names_what_is_granted_and_not_deployed() {
        // The one mistake whose only symptom is a card that never appears.
        // Both halves have to be right, and only this page sees both.
        let entitled = Permissions::parse("gridcraft, figcraft", "editors: wordcraft, soundcraft");
        let app = service(Permissions::decide("", &[]), env_provider("https://cloud.example.com"), &["gridcraft", "wordcraft"]);
        assert_eq!(pages::granted_but_absent(&app, &entitled), vec!["figcraft".to_owned(), "soundcraft".to_owned()]);

        let all_there = Permissions::parse("gridcraft", "editors: wordcraft");
        assert!(pages::granted_but_absent(&app, &all_there).is_empty(), "nothing to warn about");
    }

    #[test]
    fn an_entitlement_nobody_stored_is_the_one_the_environment_named() {
        // The store is unreachable in a test, which is the same answer as a
        // deployment that never visited the page. Both leave the environment
        // in charge, and neither is an error.
        let app = service(Permissions::decide("gridcraft", &[]), env_provider("https://cloud.example.com"), &["gridcraft"]);
        let (entitled, source) = futures_lite_block_on(app.entitlements());
        assert_eq!(entitled.default_apps(), ["gridcraft".to_owned()]);
        assert_eq!(source, crate::settings::Source::Environment);
    }

    /// Runs one future to completion on this thread.
    ///
    /// The entitlement read is async because it may reach the bus. Everything
    /// it is asserted about here is the fallback, which touches nothing.
    fn futures_lite_block_on<F: std::future::Future>(f: F) -> F::Output {
        // Timers on, because the bus client arms one before it gives up on a
        // connection nobody is listening for.
        tokio::runtime::Builder::new_current_thread().enable_all().build().expect("a runtime").block_on(f)
    }

    // ---- what the launcher may draw -----------------------------------------

    #[test]
    fn the_launcher_draws_only_what_this_deployment_hosts() {
        // An entitlement to an application nobody deployed opens nothing. A
        // card for it would be a tile over a 404.
        let app = service(Permissions::decide("gridcraft,wordcraft", &[]), env_provider("https://cloud.example.com"), &["gridcraft"]);
        assert_eq!(app.launchable(&app.permissions, &signed_in(&[])), vec!["gridcraft".to_owned()]);
    }

    #[test]
    fn an_application_nobody_is_entitled_to_draws_no_card() {
        let app = service(Permissions::decide("gridcraft", &[]), env_provider("https://cloud.example.com"), &["gridcraft", "pdfcraft"]);
        let launchable = app.launchable(&app.permissions, &signed_in(&[]));
        assert_eq!(launchable, vec!["gridcraft".to_owned()]);
        assert!(!launchable.contains(&"pdfcraft".to_owned()), "hosting an application is not granting it");
    }

    #[test]
    fn a_group_adds_to_what_the_default_grants() {
        let permissions = Permissions::decide("gridcraft", &[("editors", "wordcraft,deckcraft")]);
        let app = service(permissions, env_provider("https://cloud.example.com"), &["gridcraft", "wordcraft", "deckcraft"]);
        assert_eq!(app.launchable(&app.permissions, &signed_in(&[])), vec!["gridcraft".to_owned()]);
        assert_eq!(
            app.launchable(&app.permissions, &signed_in(&["editors"])),
            vec!["deckcraft".to_owned(), "gridcraft".to_owned(), "wordcraft".to_owned()],
            "membership of one group is the whole of granting the rest"
        );
    }

    #[test]
    fn a_group_name_matches_whatever_case_the_identity_provider_reports() {
        let permissions = Permissions::decide("", &[("Craft-Editors", "wordcraft")]);
        let app = service(permissions, env_provider("https://cloud.example.com"), &["wordcraft"]);
        for reported in ["craft-editors", "Craft-Editors", "CRAFT-EDITORS"] {
            assert_eq!(app.launchable(&app.permissions, &signed_in(&[reported])), vec!["wordcraft".to_owned()], "{reported} is the same group");
        }
    }

    #[test]
    fn a_recipient_may_launch_only_the_application_their_link_names() {
        let hosted = ["gridcraft", "wordcraft"];
        let app = service(Permissions::decide("gridcraft,wordcraft", &[]), env_provider("https://cloud.example.com"), &hosted);
        assert_eq!(app.launchable(&app.permissions, &recipient("gridcraft")), vec!["gridcraft".to_owned()]);
        assert_eq!(app.launchable(&app.permissions, &recipient("wordcraft")), vec!["wordcraft".to_owned()]);
    }

    #[test]
    fn a_recipient_sent_into_an_application_nobody_hosts_may_launch_nothing() {
        let app = service(Permissions::decide("gridcraft", &[]), env_provider("https://cloud.example.com"), &["gridcraft"]);
        assert!(app.launchable(&app.permissions, &recipient("cadcraft")).is_empty());
    }

    // ---- who may configure the provider -------------------------------------

    #[test]
    fn only_a_member_of_a_named_group_may_change_the_provider() {
        let settings = admin_settings();
        assert!(settings.may_configure(&signed_in(&["craft-admins"])));
        assert!(!settings.may_configure(&signed_in(&["editors"])));
        assert!(!settings.may_configure(&signed_in(&[])));
    }

    #[test]
    fn the_configuring_group_matches_whatever_case_is_reported() {
        let settings = Settings::decide(None, None, Some(" Craft-Admins , platform "));
        for reported in ["craft-admins", "CRAFT-ADMINS", "Craft-Admins", "platform", "PLATFORM"] {
            assert!(settings.may_configure(&signed_in(&[reported])), "{reported} names a configuring group");
        }
        assert!(!settings.may_configure(&signed_in(&["craft-admins-readonly"])), "a longer name is a different group");
    }

    #[test]
    fn a_deployment_naming_no_group_lets_nobody_change_the_provider() {
        // The safe way round. A deployment that never said who may configure
        // it has nobody who may, so the page refuses everybody and the control
        // appears for nobody.
        for groups in [None, Some(""), Some("  "), Some(" , ")] {
            let settings = Settings::decide(Some("https://cloud.example.com"), None, groups);
            assert!(settings.admin_groups().is_empty(), "{groups:?} names no group");
            assert!(!settings.may_configure(&signed_in(&["craft-admins"])));
            let app = service(Permissions::decide("", &[]), settings, &[]);
            assert_eq!(pages::who_may(&app), "Nobody. This deployment names no group for it.");
        }
    }

    #[test]
    fn a_recipient_may_never_change_the_provider() {
        // A recipient carries no group, so the group check would refuse them
        // anyway. Refusing on the session as well means a deployment that
        // somehow granted a group to one still refuses.
        let settings = admin_settings();
        let mut holding_a_group = recipient("gridcraft");
        holding_a_group.groups = vec!["craft-admins".to_owned()];
        assert!(!settings.may_configure(&recipient("gridcraft")));
        assert!(!settings.may_configure(&holding_a_group));
    }

    #[test]
    fn the_page_names_the_group_that_may_change_the_provider() {
        let one = service(Permissions::decide("", &[]), Settings::decide(None, None, Some("craft-admins")), &[]);
        assert_eq!(pages::who_may(&one), "Members of the group craft-admins.");
        let two = service(Permissions::decide("", &[]), Settings::decide(None, None, Some("craft-admins,platform")), &[]);
        assert_eq!(pages::who_may(&two), "Members of these groups: craft-admins, platform.");
    }

    #[test]
    fn a_refusal_says_what_the_sign_in_actually_carried() {
        // The two reasons a person is refused are fixed in different places.
        // Being in none of the named groups is a membership to change. A
        // sign-in carrying no groups at all is usually a scope that was never
        // bound to this application, and no amount of group editing fixes it.
        assert_eq!(pages::carried(&signed_in(&[])), pages::NO_GROUPS);
        assert_eq!(pages::carried(&signed_in(&["dunn-home-users", "app-collabcraft"])), "Your sign-in carried: dunn-home-users, app-collabcraft.");
    }

    // ---- where the provider comes from --------------------------------------

    #[test]
    fn a_stored_provider_overrides_the_environment() {
        let settings = env_provider("https://env.example.com");
        let stored = ProviderConfig { kind: "nextcloud".to_owned(), base: "https://stored.example.com".to_owned(), contacts: None };
        let (config, source) = settings.resolve(Some(stored)).expect("a provider");
        assert_eq!(config.base, "https://stored.example.com");
        assert_eq!(source, Source::Stored);
    }

    #[test]
    fn a_deployment_that_stores_nothing_keeps_its_environment_provider() {
        // The whole of the compatibility promise. A deployment upgraded into
        // this stores nothing, so it stays on exactly the provider it had.
        let settings = env_provider("https://env.example.com/");
        let (config, source) = settings.resolve(None).expect("a provider");
        assert_eq!(config.base, "https://env.example.com", "a trailing slash is normalised away");
        assert_eq!(config.kind, "nextcloud");
        assert_eq!(source, Source::Environment);
    }

    #[test]
    fn a_stored_record_naming_no_address_is_ignored() {
        // A half-written record must not take a working deployment off its
        // provider.
        let settings = env_provider("https://env.example.com");
        for empty in ["", "   "] {
            let stored = ProviderConfig { kind: "nextcloud".to_owned(), base: empty.to_owned(), contacts: None };
            let (config, source) = settings.resolve(Some(stored)).expect("the environment still answers");
            assert_eq!(config.base, "https://env.example.com");
            assert_eq!(source, Source::Environment);
        }
    }

    #[test]
    fn a_deployment_with_neither_has_no_provider() {
        let settings = Settings::decide(None, None, None);
        assert!(settings.resolve(None).is_none());
        assert!(settings.env_default().is_none());
    }

    #[test]
    fn the_environment_default_is_still_reported_once_something_is_stored() {
        // The setup page says which of the two is in use. That needs both.
        let settings = env_provider("https://env.example.com");
        let stored = ProviderConfig { kind: "nextcloud".to_owned(), base: "https://stored.example.com".to_owned(), contacts: None };
        assert_eq!(settings.resolve(Some(stored)).map(|(c, _)| c.base), Some("https://stored.example.com".to_owned()));
        assert_eq!(settings.env_default().map(|c| c.base.clone()), Some("https://env.example.com".to_owned()));
    }

    #[test]
    fn an_address_that_is_not_a_server_address_is_refused() {
        for bad in ["", "   ", "cloud.example.com", "ftp://cloud.example.com", "https://", "https:///files", "javascript:alert(1)"] {
            assert!(ProviderConfig::parse("nextcloud", bad).is_err(), "{bad:?} must be refused");
        }
    }

    #[test]
    fn an_address_carrying_a_credential_or_a_query_is_refused() {
        // Accepting one would put a credential into configuration every
        // administrator can read.
        for bad in [
            "https://user:secret@cloud.example.com",
            "https://cloud.example.com?token=abc",
            "https://cloud.example.com#/apps/files",
            "https://cloud example.com",
        ] {
            assert!(ProviderConfig::parse("nextcloud", bad).is_err(), "{bad:?} must be refused");
        }
    }

    #[test]
    fn an_address_that_is_a_server_address_is_accepted_and_tidied() {
        let config = ProviderConfig::parse(" NextCloud ", "  https://cloud.example.com/  ").expect("accepted");
        assert_eq!(config.kind, "nextcloud");
        assert_eq!(config.base, "https://cloud.example.com");
        assert_eq!(ProviderConfig::parse("nextcloud", "http://cloud.internal:8080").expect("accepted").base, "http://cloud.internal:8080");
    }

    #[test]
    fn a_kind_this_binary_does_not_implement_is_refused() {
        // Offered nowhere in the form either. Storing one would leave a
        // deployment pointed at something nothing here can speak to.
        for bad in ["", "dropbox", "seafile", "nextcloud-ng"] {
            assert!(ProviderConfig::parse(bad, "https://cloud.example.com").is_err(), "{bad:?} must be refused");
        }
        assert!(ProviderConfig::parse("nextcloud", "https://cloud.example.com").is_ok());
        assert_eq!(
            ProviderConfig::parse("git", "https://github.com/fpoussin/solidcraft-designs/").expect("accepted").base,
            "https://github.com/fpoussin/solidcraft-designs"
        );
    }

    #[test]
    fn an_unusable_environment_address_leaves_the_deployment_with_no_provider() {
        // Reported as no provider at all. Half-believing a malformed address
        // would leave every route failing on use with nothing said at startup.
        let settings = Settings::decide(Some("cloud.example.com"), None, None);
        assert!(settings.env_default().is_none());
        assert!(settings.resolve(None).is_none());
    }

    // ---- the pages themselves -----------------------------------------------

    #[test]
    fn an_anonymous_visitor_is_offered_a_sign_in_and_never_a_refusal() {
        let mut app = service(Permissions::decide("gridcraft", &[]), env_provider("https://cloud.example.com"), &["gridcraft"]);
        app.oidc = Some(identity_provider());
        let page = pages::layout("Welcome", None, &pages::welcome(&app));
        assert!(page.contains("/auth/login"), "an anonymous visitor gets somewhere to go");
        for refusal in ["403", "Forbidden", "not permitted", "unauthenticated"] {
            assert!(!page.contains(refusal), "nobody has been refused anything yet, so {refusal} has no place here");
        }
    }

    #[test]
    fn a_deployment_with_no_identity_provider_offers_no_sign_in() {
        // The control cannot work, so it is not drawn.
        let app = service(Permissions::decide("", &[]), env_provider("https://cloud.example.com"), &[]);
        assert!(app.oidc.is_none());
        let page = pages::layout("Welcome", None, &pages::welcome(&app));
        assert!(!page.contains("/auth/login"), "a sign-in with nowhere to go is not offered");
        assert!(page.contains("no identity provider configured"), "the page says why instead");
    }

    #[test]
    fn the_launcher_names_no_provider_and_carries_no_credential() {
        // What a browser receives is bounded. The address of the provider is
        // for the group entitled to change it.
        let app = service(Permissions::decide("gridcraft", &[]), env_provider("https://cloud.example.com"), &["gridcraft"]);
        let page = pages::layout("Applications", Some(&signed_in(&[])), &pages::card("gridcraft"));
        let haystack = format!("{page}{}", pages::welcome(&app)).to_lowercase();
        for leak in ["cloud.example.com", "nextcloud", "webdav", "ocs", "password", "valkey", "redis", "secret"] {
            assert!(!haystack.contains(leak), "a page must not mention {leak}");
        }
    }

    #[test]
    fn the_setup_page_names_the_address_because_that_group_may_change_it() {
        let app = service(Permissions::decide("gridcraft", &[]), admin_settings(), &["gridcraft"]);
        let stored = ProviderConfig { kind: "nextcloud".to_owned(), base: "https://stored.example.com".to_owned(), contacts: None };
        let in_use = (stored, Source::Stored);
        let body = pages::provider_body(&app, &signed_in(&["craft-admins"]), Some(&in_use), None, None);
        assert!(body.contains("https://stored.example.com"), "the address in use is the point of the page");
        assert!(body.contains("https://cloud.example.com"), "so is the environment default it overrides");
        assert!(body.contains("set on this page"), "and which of the two is in use");
        assert!(body.contains("craft-admins"), "the page says who may change it");
    }

    #[test]
    fn the_setup_page_hands_back_what_somebody_typed() {
        // A refused form comes back with their own text in it, escaped.
        let app = service(Permissions::decide("gridcraft", &[]), admin_settings(), &["gridcraft"]);
        let typed = form("", "nextcloud", "https://typo.example.com\" onload=\"x", "save");
        let body = pages::provider_body(&app, &signed_in(&["craft-admins"]), None, None, Some(&typed));
        assert!(body.contains("https://typo.example.com&quot; onload=&quot;x"), "their text comes back as text");
        assert!(!body.contains("onload=\"x\""), "and never as markup");
    }

    #[test]
    fn a_page_escapes_what_a_person_called_themselves() {
        let mut session = signed_in(&[]);
        session.display = "<script>alert('x')</script>".to_owned();
        let page = pages::layout("Applications", Some(&session), "");
        assert!(!page.contains("<script>alert"), "a display name is text and never markup");
        assert!(page.contains("&lt;script&gt;"));
    }

    #[test]
    fn a_card_carries_the_application_name_and_a_stable_tile() {
        let one = pages::card("gridcraft");
        assert!(one.contains("href=\"/gridcraft/\""));
        assert!(one.contains("GridCraft"), "a slug reads as the application's name");
        assert!(one.contains("--app:#1f9d55"), "a known app uses the launcher's brand colour");
        assert_eq!(one, pages::card("gridcraft"), "the same application draws the same card every time");
        assert_ne!(pages::card("wordcraft"), one);
        // An application this binary has never heard of still gets a card.
        let unknown = pages::card("sheetworks");
        assert!(unknown.contains("Sheetworks"));
        assert!(unknown.contains("--app:hsl("), "an unknown app still gets a stable colour");
    }

    #[test]
    fn a_capability_with_nothing_to_say_draws_nothing() {
        // The account page lists what storage allows. A capability with no
        // sentence for a person is left out, because an internal name tells
        // them nothing they can act on.
        assert_eq!(pages::capability_label(Capability::Sharing), Some("Share a document"));
        assert_eq!(pages::capability_label(Capability::Etags), None);
    }

    // ---- forms prove where they came from -----------------------------------

    #[test]
    fn a_form_token_is_tied_to_one_person() {
        let mine = pages::csrf(SECRET, "sub-1");
        assert!(pages::csrf_ok(SECRET, "sub-1", &mine));
        assert!(!pages::csrf_ok(SECRET, "sub-2", &mine), "another account's form must not act on mine");
        assert_ne!(pages::csrf(SECRET, "sub-2"), mine);
    }

    #[test]
    fn a_form_token_from_another_secret_does_not_pass() {
        let elsewhere = pages::csrf(b"a-different-secret-also-long-enough-x", "sub-1");
        assert!(!pages::csrf_ok(SECRET, "sub-1", &elsewhere));
    }

    #[test]
    fn a_form_with_no_usable_token_is_refused() {
        for bad in ["", "   ", "not base64 at all", "AAAA", "!!!!"] {
            assert!(!pages::csrf_ok(SECRET, "sub-1", bad), "{bad:?} must not pass");
        }
    }

    // ---- the gate, through the handler --------------------------------------

    /// With `COLLABCRAFT_PUBLIC_APPS` on, a static build is served to a visitor with no
    /// session, under the bare path and under `/apps/`. Off, the same request still goes to
    /// sign-in. The gate is untouched for every other deployment.
    #[tokio::test]
    async fn public_apps_serve_without_session() {
        let get = |path: &str| axum::http::Request::builder().uri(path).body(axum::body::Body::empty()).expect("a request");

        let mut open = service(Permissions::decide("gridcraft", &[]), env_provider("https://cloud.example.com"), &["gridcraft"]);
        open.public_apps = true;
        let open = Arc::new(open);
        for path in ["/gridcraft/index.html", "/apps/gridcraft/index.html"] {
            let r = crate::api::web(State(open.clone()), None, get(path)).await;
            assert_ne!(r.status(), StatusCode::TEMPORARY_REDIRECT, "{path} must not ask a public visitor to sign in");
            assert_ne!(r.status(), StatusCode::FORBIDDEN, "{path}");
        }

        let closed = Arc::new(service(Permissions::decide("gridcraft", &[]), env_provider("https://cloud.example.com"), &["gridcraft"]));
        for path in ["/gridcraft/index.html", "/apps/gridcraft/index.html"] {
            let r = crate::api::web(State(closed.clone()), None, get(path)).await;
            assert_eq!(r.status(), StatusCode::TEMPORARY_REDIRECT, "{path} stays behind the session when apps are not public");
        }
    }

    #[tokio::test]
    async fn the_setup_page_refuses_somebody_outside_the_group() {
        let app = Arc::new(service(Permissions::decide("gridcraft", &[]), admin_settings(), &["gridcraft"]));

        let outside = pages::provider(State(app.clone()), Some(signed_in(&["editors"])), Query(Flash::default())).await;
        assert_eq!(outside.status(), StatusCode::FORBIDDEN);

        let recipient_asking = pages::provider(State(app.clone()), Some(recipient("gridcraft")), Query(Flash::default())).await;
        assert_eq!(recipient_asking.status(), StatusCode::FORBIDDEN);

        // An anonymous visitor is sent to sign in. They have been refused
        // nothing yet.
        let anonymous = pages::provider(State(app), None, Query(Flash::default())).await;
        assert_eq!(anonymous.status(), StatusCode::SEE_OTHER);
    }

    #[tokio::test]
    async fn saving_the_provider_refuses_somebody_outside_the_group_before_anything_else() {
        let app = Arc::new(service(Permissions::decide("gridcraft", &[]), admin_settings(), &["gridcraft"]));
        // A token this service really did mint, from a session outside the
        // group. The gate is membership and nothing else.
        let submitted = form(&pages::csrf(SECRET, "sub-1"), "nextcloud", "https://elsewhere.example.com", "save");
        let refused = pages::provider_save(State(app), signed_in(&["editors"]), Form(submitted)).await;
        assert_eq!(refused.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn saving_the_provider_refuses_a_form_this_service_did_not_serve() {
        let app = Arc::new(service(Permissions::decide("gridcraft", &[]), admin_settings(), &["gridcraft"]));
        let submitted = form("borrowed-from-nowhere", "nextcloud", "https://elsewhere.example.com", "save");
        let refused = pages::provider_save(State(app), signed_in(&["craft-admins"]), Form(submitted)).await;
        assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn an_address_the_form_refuses_never_reaches_the_network() {
        let app = Arc::new(service(Permissions::decide("gridcraft", &[]), admin_settings(), &["gridcraft"]));
        let submitted = form(&pages::csrf(SECRET, "sub-1"), "nextcloud", "cloud.example.com", "save");
        let refused = pages::provider_save(State(app), signed_in(&["craft-admins"]), Form(submitted)).await;
        assert_eq!(refused.status(), StatusCode::BAD_REQUEST, "a malformed address is refused before anything is dialled");
    }
}

mod provider_kinds {
    use crate::settings::{KINDS, ProviderConfig, kind_label};

    #[test]
    fn every_kind_the_binary_offers_is_accepted_and_builds_a_provider() {
        for kind in KINDS {
            let config = ProviderConfig::parse(kind, "https://cloud.example.com").expect("accepted");
            let provider = crate::state::provider_from(&config, "alice", "pw").expect("built");
            assert_eq!(provider.id(), kind, "the provider reports the kind it was configured as");
        }
        let unknown = ProviderConfig { kind: "dropbox".to_owned(), base: "https://x".to_owned(), contacts: None };
        assert!(crate::state::provider_from(&unknown, "alice", "pw").is_none());
    }

    #[test]
    fn only_nextcloud_links_through_a_browser_sign_in() {
        let link = |kind| ProviderConfig::parse(kind, "https://cloud.example.com").expect("accepted").uses_login_flow();
        assert!(link("nextcloud"));
        assert!(!link("owncloud"));
        assert!(!link("webdav"));
        assert!(!link("google"));
        assert!(!link("git"));
    }

    #[test]
    fn a_webdav_address_may_carry_a_path_and_a_user_placeholder() {
        let config = ProviderConfig::parse("webdav", "https://dav.example.com/files/{user}/").expect("accepted");
        assert_eq!(config.base, "https://dav.example.com/files/{user}");
        assert_eq!(config.layout().files_for("alice"), "https://dav.example.com/files/alice");
    }

    #[test]
    fn an_address_book_is_kept_for_webdav_and_dropped_elsewhere() {
        let dav = ProviderConfig::parse("webdav", "https://dav.example.com/files").expect("accepted");
        let with = dav.clone().with_contacts(" https://dav.example.com/card/{user}/ ").expect("accepted");
        assert_eq!(with.contacts.as_deref(), Some("https://dav.example.com/card/{user}"));
        assert!(dav.clone().with_contacts("not an address").is_err());
        assert_eq!(dav.with_contacts("").expect("empty is none").contacts, None);
        let nc = ProviderConfig::parse("nextcloud", "https://cloud.example.com").expect("accepted");
        assert_eq!(nc.with_contacts("https://elsewhere.example.com").expect("ignored").contacts, None);
    }

    #[test]
    fn a_record_stored_before_address_books_existed_still_reads() {
        let old: ProviderConfig = serde_json::from_str(r#"{"kind":"nextcloud","base":"https://cloud.example.com"}"#).expect("read");
        assert_eq!(old.contacts, None);
        let written = serde_json::to_string(&old).expect("written");
        assert!(!written.contains("contacts"), "an absent address book is not written out");
    }

    #[test]
    fn kinds_are_named_the_way_their_makers_spell_them() {
        assert_eq!(kind_label("owncloud"), "ownCloud");
        assert_eq!(kind_label("webdav"), "WebDAV");
        assert_eq!(kind_label("nextcloud"), "Nextcloud");
        assert_eq!(kind_label("google"), "Google Drive");
        assert_eq!(kind_label("git"), "Git");
    }

    #[test]
    fn a_connection_handle_round_trips_and_a_legacy_handle_does_not_split() {
        let id = "ab".repeat(32);
        let stamped = crate::route::stamp(&id, "file:with:colons");
        assert_eq!(crate::route::split(&stamped), Some((id.as_str(), "file:with:colons")));
        assert!(crate::route::split("/Documents/Budget.xlsx").is_none());
        assert!(crate::route::split("cx:short:file").is_none());
    }
}

/// A token minted by the Nextcloud app's PHP signer (fixture generated once
/// with `examples/sign.rs`, and reproduced byte for byte by the app's own
/// test) verifies here, so the two implementations cannot drift apart.
#[test]
fn token_from_php_verifies() {
    const PHP_SECRET: &[u8] = b"0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0";
    let fixture = include_str!("../tests/fixtures/ticket.txt").trim();
    // sign_at signs at now + LIFETIME_SECS; the fixture was minted at 1_700_000_000.
    let claims = token::verify(fixture, PHP_SECRET, 1_700_000_100).expect("fixture verifies");
    assert_eq!(claims.rm, "abc123:42");
    assert_eq!(claims.uid, "bob");
    assert_eq!(claims.dsp, "Bob");
    assert_eq!(claims.perm, PERMISSION_READ | PERMISSION_UPDATE);
    assert_eq!(claims.exp, 1_700_000_000 + token::LIFETIME_SECS);
    assert_eq!(claims.pid, "bob~0a1b2c3d");
    assert!(claims.may_edit());
    assert!(matches!(token::verify(fixture, PHP_SECRET, claims.exp), Err(TokenError::Expired { .. })));
}

// ---- protocol version, text cap, saved marker -----------------------------

mod relay_proto {
    use serde_json::json;

    use crate::room::{Room, Submission};
    use crate::token::{PERMISSION_READ, PERMISSION_UPDATE};
    use crate::{Handshake, PROTO, check_proto, check_schema};

    fn handshake(v: serde_json::Value) -> Handshake {
        serde_json::from_value(v).expect("a handshake")
    }

    #[test]
    fn wrong_proto_is_refused() {
        assert_eq!(PROTO, "craft-live/1");
        assert!(check_proto(&handshake(json!({"token": "t", "proto": "craft-live/1"}))).is_ok());
        for bad in [
            json!({"token": "t"}),
            json!({"token": "t", "proto": null}),
            json!({"token": "t", "proto": "craft-live/2"}),
            json!({"token": "t", "proto": ""}),
        ] {
            assert_eq!(check_proto(&handshake(bad.clone())), Err("version mismatch"), "{bad}");
        }
    }

    /// A handshake may leave the replica schema out; one it names must be a short plain name.
    #[test]
    fn a_schema_is_optional_and_must_be_a_plain_name() {
        for good in [
            json!({"token": "t", "proto": PROTO}),
            json!({"token": "t", "proto": PROTO, "schema": null}),
            json!({"token": "t", "proto": PROTO, "schema": "gridcraft/1"}),
        ] {
            assert!(check_schema(&handshake(good.clone())).is_ok(), "{good}");
        }
        let long = "x".repeat(65);
        for bad in ["", "grid craft/1", "gridcraft/1\n", long.as_str(), "gr\u{e4}d/1"] {
            assert!(check_schema(&handshake(json!({"token": "t", "proto": PROTO, "schema": bad}))).is_err(), "{bad:?}");
        }
    }

    /// The first join that names a schema pins the room; another schema is refused, the pinned
    /// one and none are let in, and a join naming none pins nothing.
    #[test]
    fn a_room_is_pinned_to_the_first_schema_named() {
        let mut r = Room::default();
        assert!(r.check_schema(None).is_ok());
        r.pin_schema(None);
        assert_eq!(r.schema(), None, "a join naming no schema pinned one");
        assert!(r.check_schema(Some("gridcraft/1")).is_ok());
        r.pin_schema(Some("gridcraft/1"));
        assert!(matches!(r.check_schema(Some("wordcraft/1")), Err(crate::room::Refusal::Schema { .. })));
        assert!(r.check_schema(Some("gridcraft/2")).is_err(), "another version of the same app mixed in");
        assert!(r.check_schema(Some("gridcraft/1")).is_ok());
        assert!(r.check_schema(None).is_ok(), "a client from before the field was locked out");
        r.pin_schema(Some("wordcraft/1"));
        assert_eq!(r.schema(), Some("gridcraft/1"), "a later join moved the pin");
    }

    fn submit(r: &mut Room, seq: u64, command: &str, params: serde_json::Value) -> Result<(), crate::room::Refusal> {
        let sub = Submission { peer_id: "alice".to_owned(), may_edit: true, command: command.to_owned(), params, scope: None, local: Some(seq) };
        r.submit(seq, sub).map(|_| ())
    }

    fn snapshot_of(bytes: usize) -> serde_json::Value {
        json!({"scope": "doc", "snap": true, "ops": ["A".repeat(bytes)]})
    }

    /// Round 3: a snapshot of about 2 MiB, far past the old 1 MiB transport limit, is carried
    /// and retained at the default cap, so its save is accepted.
    #[test]
    fn a_two_mib_snapshot_checkpoints_at_the_default_cap() {
        let cap = crate::DEFAULT_TEXT_BYTES;
        assert!(crate::transport_cap(cap) > cap, "the transport carries a snapshot as large as the cap");
        let mut r = Room::with_text_cap(cap);
        r.join(super::peer("alice", true)).expect("joins");
        submit(&mut r, 1, "crdt.text", json!({"scope": "doc", "ops": ["edit"]})).expect("an edit");
        submit(&mut r, 2, "crdt.text", snapshot_of(2 << 20)).expect("a 2 MiB snapshot");
        assert_eq!(r.checkpoint(1), Ok(()));
        assert_eq!(r.saved_seq(), 1);
    }

    /// Round 3: a snapshot past the cap is ordered but not retained, and its save is refused
    /// with a refusal the client reads as permanent, so the saver does not retry forever.
    #[test]
    fn a_snapshot_over_the_cap_is_refused_as_permanent() {
        let mut r = Room::with_text_cap(1 << 20);
        r.join(super::peer("alice", true)).expect("joins");
        submit(&mut r, 1, "crdt.text", snapshot_of(3 << 19)).expect("ordered all the same");
        let refusal = r.checkpoint(0).expect_err("never retained");
        assert!(matches!(refusal, crate::room::Refusal::TooLargeToRetain { .. }), "{refusal:?}");
        assert!(craft_collab::refusal_is_permanent(&refusal.detail()), "{}", refusal.detail());
        assert!(r.texts().get("doc").is_none_or(|log| log.complete()), "nothing else was lost");
    }

    /// Round 3: a scope that has filled towards its cap still takes a snapshot that fits on
    /// its own, because the save after it is what shrinks the scope again.
    #[test]
    fn a_full_scope_still_takes_a_snapshot_and_shrinks_on_save() {
        let cap = 1 << 20;
        let mut r = Room::with_text_cap(cap);
        r.join(super::peer("alice", true)).expect("joins");
        let blob = "e".repeat(cap / 4);
        for seq in 1..=3 {
            submit(&mut r, seq, "crdt.text", json!({"scope": "doc", "ops": [blob]})).expect("an edit");
        }
        submit(&mut r, 4, "crdt.text", snapshot_of(cap / 2)).expect("a snapshot");
        assert!(r.texts()["doc"].complete(), "the snapshot did not overflow the scope");
        assert_eq!(r.checkpoint(3), Ok(()));
        assert_eq!(r.texts()["doc"].ops().len(), 1, "only the snapshot is kept");
    }

    /// Round 4, 1: typing while a checkpoint is on its way to being saved is normal. The
    /// snapshot does not count against the edits' cap, so the scope stays complete through
    /// the round trip, and a fallback joiner starting from it converges.
    #[test]
    fn typing_during_a_checkpoint_round_trip_keeps_the_scope_complete() {
        use crate::test_text::Replica;
        let cap = 64 * 1024;
        let mut r = Room::with_text_cap(cap);
        r.join(super::peer("alice", true)).expect("joins");
        let file = "f".repeat(cap * 6 / 10);
        let mut saver = Replica::seeded(1, &file);
        let mut peer = Replica::seeded(2, &file);
        let e1 = saver.insert(0, "s");
        peer.apply(e1["ops"].as_array().unwrap());
        submit(&mut r, 1, "crdt.text", e1).expect("an edit");
        let snap = saver.snapshot();
        assert!(value_len(&snap) > cap * 3 / 4, "the snapshot is most of the cap");
        submit(&mut r, 2, "crdt.text", snap).expect("the snapshot");
        // Typed during the round trip: with the snapshot, past the cap; without it, well under.
        for (seq, text) in [(3, "a".repeat(cap / 8)), (4, "b".repeat(cap / 8))] {
            let edit = peer.insert(1, &text);
            saver.apply(edit["ops"].as_array().unwrap());
            submit(&mut r, seq, "crdt.text", edit).expect("an edit");
        }
        assert!(r.texts()["doc"].complete(), "typing did not overflow the scope");
        assert_eq!(r.checkpoint(1), Ok(()));
        let log = &r.texts()["doc"];
        assert!(log.complete() && log.starts_with_snapshot());
        let mut joiner = Replica::from_snapshot(3, &log.ops()[0]);
        joiner.apply(&log.ops()[1..]);
        assert_eq!(joiner.render(), peer.render());
        assert_eq!(joiner.render(), saver.render());
    }

    /// Round 4, 1: a scope whose edits overflowed is incomplete, and a save that starts it at
    /// a snapshot again makes it complete.
    #[test]
    fn a_save_onto_a_snapshot_makes_an_overflowed_scope_complete() {
        let cap = 64 * 1024;
        let mut r = Room::with_text_cap(cap);
        r.join(super::peer("alice", true)).expect("joins");
        submit(&mut r, 1, "crdt.text", json!({"scope": "doc", "ops": ["e".repeat(cap + 1)]})).expect("ordered");
        assert!(!r.texts()["doc"].complete());
        submit(&mut r, 2, "crdt.text", snapshot_of(cap / 2)).expect("a snapshot");
        assert_eq!(r.checkpoint(1), Ok(()));
        assert!(r.texts()["doc"].complete());
    }

    /// Round 4, 1: an unsaved snapshot is replaced by the next one, so retried checkpoints do
    /// not pile up in the scope.
    #[test]
    fn a_newer_snapshot_replaces_an_unsaved_one() {
        let cap = 64 * 1024;
        let mut r = Room::with_text_cap(cap);
        r.join(super::peer("alice", true)).expect("joins");
        for seq in 1..=10 {
            submit(&mut r, seq, "crdt.text", snapshot_of(cap * 9 / 10)).expect("a snapshot");
        }
        let log = &r.texts()["doc"];
        assert!(log.complete());
        assert_eq!(log.ops().len(), 2, "the first and the newest");
        assert_eq!(r.checkpoint(9), Ok(()));
        assert_eq!(r.texts()["doc"].ops().len(), 1);
    }

    fn value_len(v: &serde_json::Value) -> usize {
        serde_json::to_vec(v).map_or(0, |b| b.len())
    }

    /// Round 4, 4: a `text_ops` catch-up larger than a client frame goes in pieces, in order,
    /// each within the budget unless one op alone is larger.
    #[test]
    fn text_ops_are_split_to_fit_a_client_frame() {
        let ops: Vec<serde_json::Value> = (0..10).map(|i| json!("x".repeat(100 + i))).collect();
        let pieces = crate::text_pieces(&ops, 350);
        assert!(pieces.len() > 1);
        assert_eq!(pieces.concat(), ops, "nothing lost or reordered");
        for piece in &pieces {
            let size: usize = piece.iter().map(|op| value_len(op) + 1).sum();
            assert!(size <= 350 || piece.len() == 1, "{size}");
        }
        assert_eq!(crate::text_pieces(&[], 350), vec![Vec::<serde_json::Value>::new()], "an empty scope is still sent");
        let huge = vec![json!("y".repeat(1000))];
        assert_eq!(crate::text_pieces(&huge, 350), vec![huge.clone()]);
        const { assert!(crate::TEXT_OPS_PIECE_BYTES + 64 * 1024 <= 16 * 1024 * 1024) };
        const { assert!(crate::MAX_TEXT_BYTES + 64 * 1024 <= 16 * 1024 * 1024, "one op at the cap fits a client frame") };
    }

    /// Round 5, 3: only the service peer may checkpoint. A snapshot is where every joiner
    /// starts, so an editor's would let any peer reset the room or crowd out the saver's.
    #[test]
    fn only_the_service_peer_may_send_a_snapshot() {
        use crate::{is_snapshot, saved_allowed};
        assert!(is_snapshot("crdt.text", &json!({"scope": "doc", "snap": true, "ops": []})));
        assert!(!is_snapshot("crdt.text", &json!({"scope": "doc", "ops": []})));
        assert!(!is_snapshot("crdt.text", &json!({"scope": "doc", "snap": "yes", "ops": []})), "the room reads the flag the same way");
        assert!(!is_snapshot("cell.set", &json!({"snap": true})));
        let editor = claims_for("alice", PERMISSION_READ | PERMISSION_UPDATE);
        let service = claims_for("craft_office", PERMISSION_READ | PERMISSION_UPDATE);
        assert!(!saved_allowed(&editor, "craft_office") && saved_allowed(&service, "craft_office"));
    }

    /// Round 5, 3a: a snapshot the room refuses does not cost the scope the unsaved one a
    /// save may still be reporting.
    #[test]
    fn a_refused_snapshot_keeps_the_unsaved_one() {
        let cap = 64 * 1024;
        let mut r = Room::with_text_cap(cap);
        r.join(super::peer("alice", true)).expect("joins");
        submit(&mut r, 1, "crdt.text", json!({"scope": "doc", "ops": ["e"]})).expect("an edit");
        submit(&mut r, 2, "crdt.text", snapshot_of(cap / 2)).expect("a snapshot");
        submit(&mut r, 3, "crdt.text", snapshot_of(cap + 1)).expect("ordered, not retained");
        assert_eq!(r.checkpoint(1), Ok(()), "the snapshot at 2 is still there");
    }

    /// The relay's connection refusal codes are the ones the client stops reconnecting on.
    #[test]
    fn the_refusal_codes_match_the_client() {
        let msg = |code| serde_json::to_value(crate::RefusedMsg { doc: String::new(), detail: "x".to_owned(), code }).expect("encodes");
        for (code, client) in
            [("auth", craft_collab::REFUSED_AUTH), ("proto", craft_collab::REFUSED_PROTO), (crate::CODE_SCHEMA, craft_collab::REFUSED_SCHEMA)]
        {
            assert_eq!(code, client);
            let read = craft_collab::receive("error", msg(code)).expect("the client reads it");
            assert_eq!(read.refuses_connection(), Some(client));
        }
    }

    /// The client hubs name the version this relay checks for.
    #[test]
    fn the_client_speaks_this_relays_protocol() {
        assert_eq!(PROTO, craft_collab::PROTO);
    }

    /// A client tells a refusal it may retry from one it must not by the relay's wording.
    #[test]
    fn the_client_reads_which_refusals_are_permanent() {
        use crate::room::Refusal;
        for permanent in [Refusal::ReadOnly, Refusal::TooLarge { bytes: 3 << 20 }] {
            assert!(craft_collab::refusal_is_permanent(&permanent.detail()), "{}", permanent.detail());
        }
        assert!(craft_collab::refusal_is_permanent(&Refusal::TooLargeToRetain { bytes: 17 << 20 }.detail()));
        assert!(craft_collab::refusal_is_permanent(&Refusal::NotTheSaver.detail()));
        for passing in [Refusal::Locked { holder: "bob".to_owned() }, Refusal::NotACheckpoint { seq: 4 }] {
            assert!(!craft_collab::refusal_is_permanent(&passing.detail()), "{}", passing.detail());
        }
        assert!(!craft_collab::refusal_is_permanent("relay could not order that edit"));
    }

    fn fill(cap: usize, total: usize) -> Room {
        let mut r = Room::with_text_cap(cap);
        r.join(super::peer("alice", true)).expect("joins");
        let chunk = "x".repeat(1024 * 1024);
        for i in 0..total {
            let sub = Submission {
                peer_id: "alice".to_owned(),
                may_edit: true,
                command: "crdt.text".to_owned(),
                params: json!({"scope": "doc", "ops": [{"blob": chunk}]}),
                scope: None,
                local: None,
            };
            r.submit(i as u64 + 1, sub).expect("accepted into the history");
        }
        r
    }

    #[test]
    fn text_log_cap_follows_config() {
        const MIB: usize = 1024 * 1024;
        let small = fill(16 * MIB, 17);
        assert!(!small.texts().get("doc").expect("scope").complete(), "17 MiB does not fit a 16 MiB cap");
        let big = fill(32 * MIB, 17);
        let log = big.texts().get("doc").expect("scope");
        assert!(log.complete(), "17 MiB fits a 32 MiB cap");
        assert_eq!(log.ops().len(), 17);
    }

    #[test]
    fn saved_ephemeral_is_replayed_to_joiner() {
        let mut r = Room::default();
        r.remember_ephemeral("alice", "saved", json!({"seq": 7, "etag": "abc"})).expect("ok");
        // The saver leaves; a later joiner still learns which file version is the baseline.
        r.leave("alice");
        let state = r.ephemeral();
        assert!(state.iter().any(|(_, kind, v)| kind == "saved" && v == &json!({"seq": 7, "etag": "abc"})), "{state:?}");
    }

    #[test]
    fn saved_marker_is_validated() {
        let mut r = Room::default();
        assert!(r.remember_saved("svc", json!({"seq": 5, "etag": "a"})));
        assert!(!r.remember_saved("svc", json!({"seq": 4, "etag": "b"})), "a lower seq is ignored");
        assert!(r.remember_saved("svc", json!({"seq": 5, "etag": "c"})));
        for bad in [
            json!({"seq": "6", "etag": "x"}),
            json!({"seq": 6}),
            json!({"seq": 6, "etag": 1}),
            json!({"seq": -1, "etag": "x"}),
            json!("x"),
            json!({"seq": 9, "etag": "e".repeat(2000)}),
        ] {
            assert!(!r.remember_saved("svc", bad.clone()), "{bad}");
        }
        let kept = r.ephemeral();
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].2, json!({"seq": 5, "etag": "c"}));
    }

    fn claims_for(uid: &str, perm: u32) -> crate::token::Claims {
        let payload = json!({ "rm": "r", "uid": uid, "dsp": uid, "perm": perm, "exp": super::NOW + 300, "pid": "p" });
        crate::token::verify(&super::mint(payload, super::SECRET), super::SECRET, super::NOW).expect("verifies")
    }

    #[test]
    fn only_the_service_peer_may_emit_saved() {
        use crate::saved_allowed;
        use crate::token::{PERMISSION_READ, PERMISSION_UPDATE};
        assert!(saved_allowed(&claims_for("craft_office", PERMISSION_READ | PERMISSION_UPDATE), "craft_office"));
        assert!(!saved_allowed(&claims_for("craft_office", PERMISSION_READ), "craft_office"), "a read-only peer is refused");
        assert!(!saved_allowed(&claims_for("alice", PERMISSION_READ | PERMISSION_UPDATE), "craft_office"), "a non-service editor is refused");
    }

    #[test]
    fn the_shadow_is_on_unless_turned_off() {
        use crate::parse_shadow;
        for on in ["", "1", "on", "yes"] {
            assert!(parse_shadow(on), "{on:?}");
        }
        for off in ["0", "false", " OFF "] {
            assert!(!parse_shadow(off), "{off:?}");
        }
    }

    const ARRAY: [u8; 13] = [1, 1, 50, 0, 0x07, 1, 4, b'b', b'o', b'd', b'y', 0, 0];
    const STRING_IN_ARRAY: [u8; 12] = [1, 1, 50, 1, 0x04, 0, 50, 0, 2, 0xc3, 0xa9, 0];

    /// A document-scope submit carries one update (every client sends one). Two are refused
    /// before the copy is touched, so a submit of a valid and an invalid update costs no
    /// rebuild however often a user sends it, over any number of reconnects.
    #[tokio::test]
    async fn a_document_submit_of_two_updates_is_refused_without_a_rebuild() {
        use crate::ShadowStop;
        use craft_collab::shadow::ShadowRefusal;
        let gates = crate::Gates::default();
        let mut gate = crate::Gate::default();
        assert!(crate::admit_on_shadow(&gates, &mut gate, ("r", "alice"), None, vec![ARRAY.to_vec()], false, false).await.is_ok());
        let state = gate.shadow.as_ref().expect("a copy").state();
        for _ in 0..10 {
            let refused =
                crate::admit_on_shadow(&gates, &mut gate, ("r", "eve"), None, vec![ARRAY.to_vec(), STRING_IN_ARRAY.to_vec()], false, false).await;
            assert_eq!(refused, Err(ShadowStop::Refused(ShadowRefusal::Invalid)));
        }
        let shadow = gate.shadow.as_ref().expect("a copy");
        assert_eq!((shadow.rebuilds(), shadow.state()), (0, state), "the copy was touched");
        // A single update that does not fit is refused before yrs sees it: no rebuild either.
        let refused = crate::admit_on_shadow(&gates, &mut gate, ("r", "eve"), None, vec![STRING_IN_ARRAY.to_vec()], false, false).await;
        assert!(matches!(refused, Err(ShadowStop::Refused(_))), "{refused:?}");
        assert_eq!(gate.shadow.as_ref().map(craft_collab::shadow::Shadow::rebuilds), Some(0));
    }

    /// Lane G1 fix I6: in a GridCraft room the relay orders an `extras` write only as a step's op;
    /// the same update unfenced is refused and the copy keeps nothing of it.
    #[tokio::test]
    async fn a_gridcraft_extras_write_outside_a_step_is_refused() {
        use crate::ShadowStop;
        use craft_collab::shadow::ShadowRefusal;
        use craft_collab::yrs::{Map, ReadTxn, StateVector, Transact};
        let raw = craft_collab::yrs::Doc::with_client_id(91);
        let extras = raw.get_or_insert_map("extras");
        extras.insert(&mut raw.transact_mut(), "wb/names", "{}");
        let update = raw.transact().encode_state_as_update_v1(&StateVector::default());
        let schema = || Some("gridcraft/1_r3_b".to_owned());
        let gates = crate::Gates::default();
        let mut gate = crate::Gate::default();
        let refused = crate::admit_on_shadow(&gates, &mut gate, ("r", "eve"), schema(), vec![update.clone()], false, false).await;
        assert_eq!(refused, Err(ShadowStop::Refused(ShadowRefusal::OutsideStep)));
        assert!(crate::admit_on_shadow(&gates, &mut gate, ("r", "alice"), schema(), vec![update], false, true).await.is_ok(), "a step's op");
    }

    /// DeckCraft 4 (`deckcraft/4_<build>`, the schema DeckCraft main sends since SCHEMA_REV 4)
    /// is type-checked as DeckCraft 3 is: text where the schema has a map (`meta`, `slides`,
    /// `shapes`, `extras`) is refused in a `deckcraft/4` room as in a `deckcraft/3` one, while an
    /// untyped family (DeckCraft 2, an unknown later revision) still takes it. A slide entry
    /// lands in both.
    #[tokio::test]
    async fn a_deckcraft_4_room_is_type_checked() {
        use crate::ShadowStop;
        use craft_collab::shadow::ShadowRefusal;
        use craft_collab::yrs::{Map, ReadTxn, StateVector, Text, Transact};
        let text_in = |root: &str| {
            let raw = craft_collab::yrs::Doc::with_client_id(92);
            let t = raw.get_or_insert_text(root);
            t.insert(&mut raw.transact_mut(), 0, "junk");
            raw.transact().encode_state_as_update_v1(&StateVector::default())
        };
        let slide = {
            let raw = craft_collab::yrs::Doc::with_client_id(93);
            let slides = raw.get_or_insert_map("slides");
            slides.insert(&mut raw.transact_mut(), "1", "x");
            raw.transact().encode_state_as_update_v1(&StateVector::default())
        };
        let admit = |schema: &str, update: Vec<u8>| {
            let schema = Some(schema.to_owned());
            async move {
                let (gates, mut gate) = (crate::Gates::default(), crate::Gate::default());
                crate::admit_on_shadow(&gates, &mut gate, ("r", "eve"), schema, vec![update], false, false).await
            }
        };
        for schema in ["deckcraft/4_d1fix4", "deckcraft/3_d1steps3"] {
            for root in ["meta", "slides", "shapes", "extras"] {
                assert_eq!(admit(schema, text_in(root)).await, Err(ShadowStop::Refused(ShadowRefusal::Invalid)), "{schema}: text in {root}");
            }
            let landed = admit(schema, slide.clone()).await;
            assert!(landed.is_ok(), "{schema}: a slide entry {landed:?}");
        }
        for untyped in ["deckcraft/2_b", "deckcraft/5_x"] {
            let taken = admit(untyped, text_in("slides")).await;
            assert!(taken.is_ok(), "{untyped}: untyped, as before {taken:?}");
        }
        assert!(
            craft_collab::shadow::gates_old_editors(Some("deckcraft/4_d1fix4")),
            "a stepped deckcraft/4 room refuses an editor from before steps"
        );
    }

    /// Only the document scope is copied: replicas ignore other scopes, so a peer that invents
    /// scope names cannot crowd the real copy out (each used to get a copy, up to a cap that
    /// then turned the shadow off for the room).
    #[test]
    fn only_the_document_scope_is_shadowed() {
        let op = craft_collab::update_to_wire(&ARRAY);
        let params = |scope: &str| json!({ "scope": scope, "ops": [op] });
        assert!(crate::crdt_updates("crdt.update", &params("doc")).is_some());
        for junk in ["junk-1", "doc2", ""] {
            assert!(crate::crdt_updates("crdt.update", &params(junk)).is_none(), "{junk:?}");
        }
    }

    /// Strikes are kept per room and user, not per socket: a user that struck MAX_STRIKES
    /// times is paused in that room whatever connection it sends from, and only there; the
    /// room's other users go on, and rollbacks the relay makes (the bus did not answer) count
    /// against nobody.
    #[tokio::test]
    async fn a_user_whose_ops_cost_rebuilds_is_paused_in_that_room_alone() {
        use crate::{MAX_STRIKES, ShadowStop};
        let gates = crate::Gates::default();
        let mut gate = crate::Gate::default();
        for _ in 0..2 * MAX_STRIKES {
            let mark = crate::admit_on_shadow(&gates, &mut gate, ("r", "alice"), None, vec![ARRAY.to_vec()], false, false).await.expect("lands");
            crate::unadmit(&gates, &mut gate, mark).await;
        }
        assert!(gates.strikes().is_empty(), "a relay rollback struck");
        let now = std::time::Instant::now();
        for _ in 0..MAX_STRIKES {
            crate::strike(&gates, ("r".to_owned(), "eve".to_owned()), now);
        }
        assert_eq!(crate::admit_on_shadow(&gates, &mut gate, ("r", "eve"), None, vec![ARRAY.to_vec()], false, false).await, Err(ShadowStop::Busy));
        assert!(
            crate::admit_on_shadow(&gates, &mut gate, ("r", "alice"), None, vec![ARRAY.to_vec()], false, false).await.is_ok(),
            "another user was paused"
        );
        let mut elsewhere = crate::Gate::default();
        assert!(
            crate::admit_on_shadow(&gates, &mut elsewhere, ("s", "eve"), None, vec![ARRAY.to_vec()], false, false).await.is_ok(),
            "another room was paused"
        );
        if let Some(s) = gates.strikes().get_mut(&("r".to_owned(), "eve".to_owned())) {
            s.paused_until = Some(std::time::Instant::now());
        }
        assert!(crate::admit_on_shadow(&gates, &mut gate, ("r", "eve"), None, vec![ARRAY.to_vec()], false, false).await.is_ok(), "the pause ends");
    }

    fn big_state() -> Vec<u8> {
        use craft_collab::yrs::{Array, ReadTxn, Transact};
        let big = craft_collab::YReplica::seed_doc();
        let body = big.get_or_insert_array("body");
        body.insert(&mut big.transact_mut(), 0, "x".repeat(100));
        big.transact().encode_state_as_update_v1(&craft_collab::yrs::StateVector::default())
    }

    /// A text of `bytes` letters, as one full state.
    fn text_state(bytes: usize) -> Vec<u8> {
        use craft_collab::yrs::{ReadTxn, Text, Transact};
        let doc = craft_collab::YReplica::seed_doc();
        let t = doc.get_or_insert_text("t");
        t.insert(&mut doc.transact_mut(), 0, &"x".repeat(bytes));
        doc.transact().encode_state_as_update_v1(&craft_collab::yrs::StateVector::default())
    }

    /// The caps never refuse an op as invalid: an op past the room cap alone is too large; a
    /// room past its cap waits (`retry`); and the relay-wide total follows each copy.
    #[tokio::test]
    async fn the_shadow_byte_caps_refuse_for_now() {
        use crate::ShadowStop;
        use std::sync::atomic::Ordering::Relaxed;
        let state = big_state();
        let gates = crate::Gates::new(true, state.len() - 1, 1 << 30);
        let mut gate = crate::Gate::default();
        assert_eq!(
            crate::admit_on_shadow(&gates, &mut gate, ("r", "c"), None, vec![state.clone()], false, false).await,
            Err(ShadowStop::TooLarge),
            "the op alone"
        );
        let gates = crate::Gates::new(true, state.len() + 10, 1 << 30);
        assert_eq!(
            crate::admit_on_shadow(&gates, &mut gate, ("r", "c"), None, vec![state.clone()], false, false).await,
            Err(ShadowStop::Busy),
            "the room cap"
        );

        let (gates, mut gate) = (crate::Gates::default().with_floor(16), crate::Gate::default());
        assert!(crate::admit_on_shadow(&gates, &mut gate, ("r", "c"), None, vec![state], false, false).await.is_ok());
        let held = gates.shadow_bytes.load(Relaxed);
        assert!(held > 0 && held == gate.bytes, "{held} vs {}", gate.bytes);
        assert_eq!(gates.over_floor.load(Relaxed), 1);
        crate::lose_copy(&gates, &mut gate, "test");
        assert_eq!((gates.shadow_bytes.load(Relaxed), gates.over_floor.load(Relaxed)), (0, 0));
        assert!(crate::SHADOW_LOST.load(Relaxed) >= 1, "a lost copy is counted");
    }

    /// C9S2 review A-2: a rollback (the bus could not number the op) rebuilds the copy off the
    /// async runtime. On a single-threaded runtime, a task spawned before the rollback gets to
    /// run while the rebuild is under way; a rebuild inline on the runtime would hold it off.
    #[tokio::test(flavor = "current_thread")]
    async fn a_rollback_rebuilds_the_copy_off_the_runtime() {
        use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
        let gates = crate::Gates::default();
        let mut gate = crate::Gate::default();
        assert!(crate::admit_on_shadow(&gates, &mut gate, ("r", "alice"), None, vec![text_state(1024 * 1024)], false, false).await.is_ok());
        let mark = crate::admit_on_shadow(&gates, &mut gate, ("r", "alice"), None, vec![ARRAY.to_vec()], false, false).await.expect("lands");
        assert!(mark.is_some(), "the op was not judged");
        let ran = std::sync::Arc::new(AtomicBool::new(false));
        let flag = std::sync::Arc::clone(&ran);
        let ticker = tokio::spawn(async move { flag.store(true, SeqCst) });
        crate::unadmit(&gates, &mut gate, mark).await;
        assert!(ran.load(SeqCst), "the rollback held the runtime for its whole rebuild");
        assert!(gate.shadow.is_some() && gate.bytes > 0, "the copy was lost in the rollback");
        ticker.await.unwrap();
    }

    /// No room of ordinary size waits because of other rooms. With a thousand small rooms and
    /// a few large ones past the relay-wide cap, a room with a 1 MiB document (a copy of about
    /// 2 MiB, under the floor) has its ops taken; the small rooms do not count toward the
    /// share; and past the cap only a copy over the floor and its share waits.
    #[tokio::test]
    async fn an_ordinary_room_goes_on_whatever_other_rooms_hold() {
        use crate::ShadowStop;
        use std::sync::atomic::Ordering::Relaxed;
        const MIB: usize = 1024 * 1024;
        // The ceiling is out of the way here: this is about the floor and the share.
        let gates = crate::Gates::new(true, 1 << 30, 64 * MIB).with_ceiling(1 << 40);
        let mut small: Vec<crate::Gate> = (0..1000).map(|_| crate::Gate::default()).collect();
        for (n, gate) in small.iter_mut().enumerate() {
            let room = format!("tiny-{n}");
            assert!(crate::admit_on_shadow(&gates, gate, (&room, "mallory"), None, vec![ARRAY.to_vec()], false, false).await.is_ok());
        }
        assert_eq!(gates.over_floor.load(Relaxed), 0, "small rooms count toward the share");
        // Three large rooms, together far past the cap.
        gates.shadow_bytes.fetch_add(3 * 256 * MIB, Relaxed);
        gates.over_floor.fetch_add(3, Relaxed);

        let mut ordinary = crate::Gate::default();
        let who = ("ordinary", "alice");
        assert!(
            matches!(crate::admit_on_shadow(&gates, &mut ordinary, who, None, vec![text_state(MIB)], false, false).await, Ok(Some(_))),
            "the document"
        );
        assert!(ordinary.bytes >= 2 * MIB && ordinary.bytes <= gates.floor, "{}", ordinary.bytes);
        assert!(matches!(crate::admit_on_shadow(&gates, &mut ordinary, who, None, vec![ARRAY.to_vec()], false, false).await, Ok(Some(_))), "an edit");

        // A copy over a lower floor, once the others pass the cap, is one of the largest and
        // past its share: it waits. (The floor is on the copy alone, so it took its document
        // while the relay had room.)
        let gates = crate::Gates::new(true, 1 << 30, 8 * MIB).with_floor(MIB).with_ceiling(1 << 40);
        let mut large = crate::Gate::default();
        assert!(crate::admit_on_shadow(&gates, &mut large, who, None, vec![text_state(2 * MIB)], false, false).await.is_ok());
        assert!(large.bytes > gates.floor);
        gates.shadow_bytes.fetch_add(3 * 256 * MIB, Relaxed);
        gates.over_floor.fetch_add(3, Relaxed);
        assert_eq!(crate::admit_on_shadow(&gates, &mut large, who, None, vec![ARRAY.to_vec()], false, false).await, Err(ShadowStop::Busy));
    }

    /// R3-M1: the floor is on the copy alone. A copy just under the floor, sent a checkpoint
    /// larger than what is left under it, goes on while the relay-wide cap is passed and its
    /// share is small; judged on the copy plus twice the op, it would wait for ever.
    #[tokio::test]
    async fn a_copy_under_the_floor_takes_an_op_past_the_floor() {
        use std::sync::atomic::Ordering::Relaxed;
        const MIB: usize = 1024 * 1024;
        let state = text_state(MIB);
        let first = crate::Gates::new(true, 1 << 30, 1 << 40);
        let mut room = crate::Gate::default();
        assert!(crate::admit_on_shadow(&first, &mut room, ("r", "service"), None, vec![state.clone()], false, false).await.is_ok());
        let copy = room.bytes;
        // Just under the floor, with three large rooms past a relay-wide cap whose share is
        // smaller than the copy plus the op.
        let gates = crate::Gates::new(true, 1 << 30, 8 * MIB).with_floor(copy + 1024).with_ceiling(1 << 40);
        gates.shadow_bytes.fetch_add(copy + 3 * 256 * MIB, Relaxed);
        gates.over_floor.fetch_add(3, Relaxed);
        assert!(copy + 2 * state.len() > gates.floor && copy + 2 * state.len() > gates.fair_share(), "the test needs an op past the headroom");
        let again = crate::admit_on_shadow(&gates, &mut room, ("r", "service"), None, vec![state], true, false).await;
        assert!(matches!(again, Ok(Some(_))), "a copy under the floor waited, or was not judged: {again:?}");
    }

    /// R3-M3: past the relay-wide ceiling the relay stops judging instead of refusing. An op
    /// that would take the copies past it goes through unjudged (no mark), its room's copy is
    /// dropped and counted, and a room with no copy does not start one.
    #[tokio::test]
    async fn past_the_ceiling_ops_go_through_unjudged_and_the_copy_is_dropped() {
        use std::sync::atomic::Ordering::Relaxed;
        const MIB: usize = 1024 * 1024;
        let gates = crate::Gates::new(true, 1 << 30, 1 << 40).with_ceiling(64 * MIB);
        let mut room = crate::Gate::default();
        assert!(matches!(crate::admit_on_shadow(&gates, &mut room, ("r", "alice"), None, vec![text_state(MIB)], false, false).await, Ok(Some(_))));
        assert!(room.shadow.is_some() && room.bytes > 0);
        let others = 63 * MIB;
        gates.shadow_bytes.fetch_add(others, Relaxed);
        let dropped = crate::SHADOW_CEILING_DROPS.load(Relaxed);
        assert_eq!(
            crate::admit_on_shadow(&gates, &mut room, ("r", "alice"), None, vec![ARRAY.to_vec()], false, false).await,
            Ok(None),
            "judged past the ceiling"
        );
        assert!(room.shadow.is_none(), "the copy was kept");
        assert_eq!((room.bytes, gates.shadow_bytes.load(Relaxed)), (0, others), "the copy's bytes were kept");
        assert!(crate::SHADOW_CEILING_DROPS.load(Relaxed) > dropped, "the drop was not counted");
        // Still past it: no new copy.
        gates.shadow_bytes.fetch_add(MIB, Relaxed);
        let mut fresh = crate::Gate::default();
        assert_eq!(crate::admit_on_shadow(&gates, &mut fresh, ("s", "bob"), None, vec![ARRAY.to_vec()], false, false).await, Ok(None));
        assert!(fresh.shadow.is_none() && fresh.bytes == 0);
        // Back under it, rooms are judged again.
        gates.shadow_bytes.store(0, Relaxed);
        assert!(matches!(crate::admit_on_shadow(&gates, &mut fresh, ("s", "bob"), None, vec![ARRAY.to_vec()], false, false).await, Ok(Some(_))));
    }

    /// A copy for an attacker's room: `bytes` held, over the floor, accounted, and registered in
    /// the relay's gates like a live room's.
    fn planted_copy(gates: &crate::Gates, room: &str, bytes: usize) -> std::sync::Arc<tokio::sync::Mutex<crate::Gate>> {
        use std::sync::atomic::Ordering::Relaxed;
        let gate = crate::Gate { shadow: Some(craft_collab::shadow::Shadow::new(None)), bytes, ..crate::Gate::default() };
        gates.shadow_bytes.fetch_add(bytes, Relaxed);
        if bytes > gates.floor {
            gates.over_floor.fetch_add(1, Relaxed);
        }
        let gate = std::sync::Arc::new(tokio::sync::Mutex::new(gate));
        gates.map.lock().unwrap().insert(room.to_owned(), std::sync::Arc::clone(&gate));
        gates.track(room);
        gate
    }

    /// C7c N-1: a room whose grace period ends while another room's op scans for copies to drop
    /// is forgotten all the same: its gate leaves the map and its copy's bytes leave the count.
    /// Before, the scan held a strong reference to every gate, so `forget` saw a second holder,
    /// did nothing, and the copy stayed counted with nothing left to forget it.
    #[tokio::test]
    async fn a_room_that_closes_during_a_scan_is_forgotten() {
        use std::sync::atomic::Ordering::Relaxed;
        const MIB: usize = 1024 * 1024;
        let mut gates = crate::Gates::new(true, 1 << 30, 64 * MIB).with_ceiling(96 * MIB);
        // The room closes (its grace period ends) right after the scan.
        gates.scan_hook = Some(Box::new(|gates: &crate::Gates| gates.forget("closing")));
        // Both idle, so both are listed. Once "closing" is forgotten its bytes are gone, the
        // total is back under the ceiling, and "big" is kept.
        let closing = planted_copy(&gates, "closing", 20 * MIB);
        let big = planted_copy(&gates, "big", 76 * MIB);
        drop(closing);
        let mut gate = crate::Gate::default();
        let judged = crate::admit_on_shadow(&gates, &mut gate, ("honest", "alice"), None, vec![text_state(MIB)], false, false).await;
        assert!(matches!(judged, Ok(Some(_))), "{judged:?}");
        assert!(!gates.map.lock().unwrap().contains_key("closing"), "the closed room's gate stayed");
        assert_eq!(gates.shadow_bytes.load(Relaxed), 76 * MIB + gate.bytes, "the closed room's copy stayed counted");
        assert!(big.lock().await.shadow.is_some(), "a copy went that the ceiling did not need to lose");
    }

    /// C7c N-2: past the ceiling with nothing to drop, an op looks only at the rooms that hold a
    /// copy, not at every room the relay has a gate for.
    #[tokio::test]
    async fn past_the_ceiling_a_scan_looks_only_at_rooms_with_a_copy() {
        use std::sync::atomic::Ordering::Relaxed;
        const MIB: usize = 1024 * 1024;
        let gates = crate::Gates::new(true, 1 << 30, 64 * MIB).with_ceiling(96 * MIB);
        for n in 0..1000 {
            gates.map.lock().unwrap().insert(format!("empty-{n}"), std::sync::Arc::default());
        }
        // Six active copies at the floor: none idle, none over it, so none may go.
        let now = std::time::Instant::now();
        let active: Vec<_> = (0..6).map(|n| planted_copy(&gates, &format!("active-{n}"), 16 * MIB)).collect();
        for g in &active {
            g.lock().await.last_op = Some(now);
        }
        let mut gate = crate::Gate::default();
        for _ in 0..3 {
            let before = gates.scanned.load(Relaxed);
            let judged = crate::admit_on_shadow(&gates, &mut gate, ("honest", "alice"), None, vec![ARRAY.to_vec()], false, false).await;
            assert_eq!(judged, Ok(None), "past the ceiling, no copy is started");
            let scanned = gates.scanned.load(Relaxed) - before;
            assert!(scanned <= active.len(), "an op looked at {scanned} gates for {} copies", active.len());
        }
        for g in &active {
            assert!(g.lock().await.shadow.is_some(), "an active copy at the floor was dropped");
        }
    }

    /// C7b fix-1 review: the floor at the default ceiling (half again the cap). With the total
    /// between the cap and the ceiling, a copy under the floor is still judged: its ops come back
    /// with a mark, not through the unjudged fail-open.
    #[tokio::test]
    async fn a_copy_under_the_floor_is_judged_between_the_cap_and_the_default_ceiling() {
        use std::sync::atomic::Ordering::Relaxed;
        const MIB: usize = 1024 * 1024;
        let gates = crate::Gates::new(true, 1 << 30, 64 * MIB);
        assert_eq!(gates.ceiling, 96 * MIB, "the default ceiling");
        // Three large rooms past the cap, under the ceiling.
        gates.shadow_bytes.fetch_add(80 * MIB, Relaxed);
        gates.over_floor.fetch_add(3, Relaxed);
        let mut ordinary = crate::Gate::default();
        let who = ("ordinary", "alice");
        let document = crate::admit_on_shadow(&gates, &mut ordinary, who, None, vec![text_state(MIB)], false, false).await;
        assert!(matches!(document, Ok(Some(_))), "the document was not judged: {document:?}");
        let total = gates.shadow_bytes.load(Relaxed);
        assert!(ordinary.bytes <= gates.floor && total > gates.global_cap && total < gates.ceiling, "copy {} total {total}", ordinary.bytes);
        let edit = crate::admit_on_shadow(&gates, &mut ordinary, who, None, vec![ARRAY.to_vec()], false, false).await;
        assert!(matches!(edit, Ok(Some(_))), "the edit was not judged: {edit:?}");
    }

    /// C7b review I-1: idle copies past the ceiling (rooms that sent nothing, kept open) go
    /// before an honest small room's. Its op is judged (a mark comes back) and its copy kept,
    /// and so are its later ops; only as many idle copies go as the ceiling needs.
    #[tokio::test]
    async fn idle_copies_go_before_an_honest_small_room_at_the_ceiling() {
        const MIB: usize = 1024 * 1024;
        let gates = crate::Gates::new(true, 1 << 30, 64 * MIB).with_ceiling(96 * MIB);
        let attackers: Vec<_> = (0..4).map(|n| planted_copy(&gates, &format!("idle-{n}"), 24 * MIB)).collect();
        let honest = std::sync::Arc::new(tokio::sync::Mutex::new(crate::Gate::default()));
        gates.map.lock().unwrap().insert("honest".to_owned(), std::sync::Arc::clone(&honest));
        let mut gate = honest.lock().await;
        let who = ("honest", "alice");
        let first = crate::admit_on_shadow(&gates, &mut gate, who, None, vec![text_state(MIB)], false, false).await;
        assert!(matches!(first, Ok(Some(_))), "the honest room's document was not judged: {first:?}");
        assert!(gate.shadow.is_some(), "the honest room lost its copy");
        let edit = crate::admit_on_shadow(&gates, &mut gate, who, None, vec![ARRAY.to_vec()], false, false).await;
        assert!(matches!(edit, Ok(Some(_))), "the honest room's edit was not judged: {edit:?}");
        let mut dropped = 0;
        for a in &attackers {
            dropped += usize::from(a.lock().await.shadow.is_none());
        }
        assert_eq!(dropped, 1, "one idle copy makes room");
    }

    /// C7b review I-1: with no idle copy, an active copy over the floor and larger than the
    /// room at hand goes first, largest first; a smaller active copy is never dropped for it.
    #[tokio::test]
    async fn a_larger_active_copy_goes_before_a_small_active_room() {
        const MIB: usize = 1024 * 1024;
        let gates = crate::Gates::new(true, 1 << 30, 64 * MIB).with_ceiling(96 * MIB);
        let now = std::time::Instant::now();
        let large = planted_copy(&gates, "large", 50 * MIB);
        let medium = planted_copy(&gates, "medium", 30 * MIB);
        let small = planted_copy(&gates, "small", 15 * MIB);
        for g in [&large, &medium, &small] {
            g.lock().await.last_op = Some(now);
        }
        let mut gate = crate::Gate::default();
        let judged = crate::admit_on_shadow(&gates, &mut gate, ("honest", "alice"), None, vec![text_state(MIB)], false, false).await;
        assert!(matches!(judged, Ok(Some(_))), "{judged:?}");
        assert!(large.lock().await.shadow.is_none(), "the largest active copy was kept");
        assert!(medium.lock().await.shadow.is_some(), "more copies went than the ceiling needs");
        assert!(small.lock().await.shadow.is_some(), "a smaller active copy was dropped");
    }

    /// C7b review I-1: the ceiling defaults to half again the relay-wide cap, and startup
    /// refuses one under the cap.
    #[test]
    fn startup_refuses_a_ceiling_under_the_cap() {
        const GIB: usize = 1 << 30;
        assert_eq!(crate::Gates::default().ceiling, 3 * GIB);
        assert_eq!(crate::parse_ceiling("", 2 * GIB), Ok(3 * GIB));
        assert_eq!(crate::parse_ceiling(" 4294967296 ", 2 * GIB), Ok(4 * GIB));
        assert_eq!(crate::parse_ceiling("2147483648", 2 * GIB), Ok(2 * GIB), "equal to the cap is allowed");
        assert!(crate::parse_ceiling("1073741824", 2 * GIB).is_err());
        assert!(crate::parse_ceiling("lots", 2 * GIB).is_err());
    }

    /// The room is asked before the copy: what it would refuse (read-only, too large) never
    /// reaches the copy.
    #[test]
    fn the_room_says_first_what_it_would_refuse() {
        let room = crate::room::Room::with_text_cap(1024);
        let cap = crate::room::HISTORY_BYTES;
        assert_eq!(room.precheck(false, craft_collab::CRDT_TEXT, 10), Err(crate::room::Refusal::ReadOnly));
        assert_eq!(room.precheck(true, craft_collab::CRDT_TEXT, cap + 1), Err(crate::room::Refusal::TooLarge { bytes: cap + 1 }));
        assert_eq!(room.precheck(true, craft_collab::CRDT_TEXT, cap), Ok(()));
    }

    #[test]
    fn text_bytes_config_is_bounded() {
        use crate::parse_text_bytes;
        assert_eq!(parse_text_bytes(""), Ok(16 * 1024 * 1024 - 64 * 1024), "the default fits one native client frame with its wrapper");
        assert!(parse_text_bytes("0").is_err());
        assert!(parse_text_bytes("abc").is_err());
        assert_eq!(parse_text_bytes("999999999999"), Ok(16 * 1024 * 1024 - 64 * 1024));
        assert_eq!(parse_text_bytes("1048576"), Ok(1048576));
    }

    #[test]
    fn base_path_rejects_odd_characters() {
        use crate::normalise_base;
        assert_eq!(normalise_base("/craft/"), Ok("/craft".to_owned()));
        assert_eq!(normalise_base(""), Ok(String::new()));
        for bad in ["craft", "/a?b", "/a#b", "/a%2fb", "//x"] {
            assert!(normalise_base(bad).is_err(), "{bad}");
        }
    }
}

// ---- final fix wave ------------------------------------------------------------------------

mod fixwave {
    use serde_json::json;

    use crate::room::{self, Peer, Refusal, Room, Submission};

    fn member(id: &str, uid: &str) -> Peer {
        Peer { peer: id.to_owned(), display: id.to_owned(), may_edit: true, uid: uid.to_owned() }
    }

    fn crdt(scope: &str, ops: serde_json::Value, snap: bool) -> Submission {
        let mut params = json!({ "scope": scope, "ops": ops });
        if snap {
            params["snap"] = json!(true);
        }
        Submission { peer_id: "w".to_owned(), may_edit: true, command: "crdt.text".to_owned(), params, scope: None, local: None }
    }

    /// I5: one ephemeral value is bounded at 16 KiB, and one peer's values across every kind
    /// at 64 KiB, read-only peers included. Replacing a kind's value counts only the new one.
    #[test]
    fn ephemeral_state_is_bounded_per_value_and_per_peer() {
        let mut r = Room::default();
        let big = json!("x".repeat(room::EPHEMERAL_VALUE_BYTES));
        assert!(matches!(r.remember_ephemeral("reader", "sel", big), Err(Refusal::TooLarge { .. })), "a value past 16 KiB");
        let near = json!("x".repeat(room::EPHEMERAL_VALUE_BYTES - 16));
        for kind in ["a", "b", "c"] {
            r.remember_ephemeral("reader", kind, near.clone()).expect("within the per-peer total");
        }
        assert!(
            matches!(r.remember_ephemeral("reader", "e", json!("x".repeat(room::EPHEMERAL_VALUE_BYTES))), Err(Refusal::TooLarge { .. })),
            "a value that would take the peer past 64 KiB"
        );
        r.remember_ephemeral("reader", "a", near.clone()).expect("replacing a kind counts only the new value");
        r.remember_ephemeral("other", "a", near).expect("the total is per peer");
        const { assert!(room::EPHEMERAL_PEER_BYTES * room::MAX_PEERS <= 16 * 1024 * 1024, "the room-wide bound the docs state") };
    }

    /// I4: the catch-up of every retained scope fits the socket's buffer, so a join is never
    /// cut for it; at 4096 scopes one editor could make every join cut and retried for ever.
    #[test]
    fn a_join_catch_up_always_fits_the_socket_buffer() {
        const { assert!(room::MAX_SCOPES <= 64, "the scope cap") };
        const { assert!(1 + room::MAX_SCOPES * room::MAX_PIECES_PER_SCOPE < crate::SOCKET_BUFFER, "every scope's pieces fit") };
        const { assert!(1 + room::HISTORY < crate::SOCKET_BUFFER, "the longest replay fits") };
        // Three caps of ops at most each, all near half a piece: the packing's worst case.
        let half = serde_json::Value::String("x".repeat(crate::TEXT_OPS_PIECE_BYTES / 2 + 1));
        let ops = vec![half; 6];
        assert!(crate::text_pieces(&ops, crate::TEXT_OPS_PIECE_BYTES).len() <= room::MAX_PIECES_PER_SCOPE);

        let mut r = Room::default();
        for i in 0..(room::MAX_SCOPES * 4) {
            r.submit((i + 1) as u64, crdt(&format!("s{i}"), json!(["AA=="]), false)).unwrap();
        }
        assert_eq!(r.texts().len(), room::MAX_SCOPES);
    }

    /// I4: a scope a save emptied is not sent to a joiner, so it costs no message.
    #[test]
    fn a_scope_a_save_emptied_is_not_part_of_the_catch_up() {
        let mut r = Room::default();
        r.observe_seq(0);
        r.submit(1, crdt("other", json!(["AA=="]), false)).unwrap();
        r.submit(2, crdt("doc", json!(["AA=="]), false)).unwrap();
        r.submit(3, crdt("doc", json!(["U05BUA=="]), true)).unwrap();
        r.checkpoint(2).expect("a save before a snapshot");
        // A burned sequence: no ordered replay from the save on, so the fallback is used.
        r.submit(5, crdt("doc", json!(["AQ=="]), false)).unwrap();
        let catch_up = crate::catch_up(&r, r.saved_seq());
        assert!(catch_up.replay.is_empty());
        let scopes: Vec<&str> = catch_up.texts.iter().map(|(scope, ..)| scope.as_str()).collect();
        assert_eq!(scopes, vec!["doc"], "the emptied scope is skipped");
        assert!(catch_up.texts[0].3, "and the scope left starts at its snapshot");
    }

    /// C1: a room made past history it does not hold (the relay restarted, or the room was
    /// dropped after its grace period) says so. A joiner before it gets the room's own edits as
    /// fallback text, never as a starting point to lay over the file. A replica resuming inside its history is replayed
    /// as before. The first snapshot ordered in the room is what a fresh joiner then starts
    /// from, and the save after it ends the loss.
    #[test]
    fn a_room_made_past_its_history_says_the_history_is_lost() {
        let mut r = Room::default();
        r.observe_seq(40);
        r.join(member("fresh", "bob")).unwrap();
        assert!(r.history_lost());
        let fresh = crate::catch_up(&r, r.saved_seq());
        assert_eq!(fresh, crate::CatchUp { seq: 40, replay: Vec::new(), texts: Vec::new(), history_lost: true });

        r.submit(41, crdt("doc", json!(["AA=="]), false)).unwrap();
        // N1: the room's own edits go out as the fallback text, so a replica that held the
        // document merges them. They are not a starting point: no snapshot, and the joiner is
        // told the history is lost, so a fresh replica waiting for the snapshot drops them.
        let fresh = crate::catch_up(&r, r.saved_seq());
        assert!(fresh.history_lost && fresh.replay.is_empty(), "{fresh:?}");
        assert_eq!(fresh.texts, vec![("doc".to_owned(), vec![json!("AA==")], true, false)], "the room's own edits, not a snapshot");
        assert_eq!(fresh.seq, 41);
        let resumed = crate::catch_up(&r, 40);
        assert!(resumed.history_lost, "a resuming replica is told too, so a saver checkpoints");
        assert_eq!(resumed.replay.iter().map(|op| op.seq).collect::<Vec<_>>(), vec![41]);

        r.submit(42, crdt("doc", json!(["U05BUA=="]), true)).unwrap();
        assert!(!r.history_lost(), "a snapshot ordered here is a starting point");
        let fresh = crate::catch_up(&r, r.saved_seq());
        assert!(!fresh.history_lost);
        assert_eq!(fresh.texts, vec![("doc".to_owned(), vec![json!("U05BUA==")], true, true)], "from the snapshot on");

        r.checkpoint(41).expect("the save after it");
        assert!(!r.history_lost());
        let fresh = crate::catch_up(&r, r.saved_seq());
        assert_eq!(fresh.replay.iter().map(|op| op.seq).collect::<Vec<_>>(), vec![42], "the ordinary replay again");
    }

    /// C1: a new document (nothing on the bus) has no history to lose, and a submit that reached
    /// a new room before the join read the bus is the room's own history, not inherited.
    #[test]
    fn only_a_room_made_past_earlier_history_is_lost() {
        let mut new = Room::default();
        new.observe_seq(0);
        assert!(!new.history_lost());
        assert!(!crate::catch_up(&new, 0).history_lost);

        let mut raced = Room::default();
        raced.submit(41, crdt("doc", json!(["AA=="]), false)).unwrap();
        raced.observe_seq(40);
        assert_eq!(raced.inherited(), 40);
        raced.observe_seq(41);
        assert_eq!(raced.inherited(), 40, "learned once");
    }

    /// The grace timer drops a room only if it is still empty and did not empty again since.
    #[test]
    fn an_idle_mark_is_spent_by_a_rejoin() {
        let mut r = Room::default();
        let mark = r.idle_mark();
        assert!(r.still_idle(mark));
        r.join_as(member("a", "a"), "s1").unwrap();
        assert!(!r.still_idle(mark), "rejoined");
        r.leave_as("a", "s1");
        let again = r.idle_mark();
        assert!(!r.still_idle(mark), "an older timer");
        assert!(r.still_idle(again));
    }

    /// Minor 8: one user cannot fill a document. A second window of a peer already in is not a
    /// new peer and is let in.
    #[test]
    fn one_user_holds_a_bounded_share_of_a_document() {
        let mut r = Room::default();
        for i in 0..room::MAX_PEERS_PER_UID {
            r.join(member(&format!("w{i}"), "mallory")).unwrap();
        }
        assert_eq!(r.join(member("one-more", "mallory")), Err(Refusal::FullForUser));
        r.join(member("w0", "mallory")).expect("a reconnect of a peer already in");
        r.join(member("alice", "alice")).expect("somebody else");
    }

    /// I3 / Minor 8: the wire carries the codes a client acts on, and nothing new when unset.
    #[test]
    fn error_codes_and_history_lost_are_on_the_wire() {
        let retry = crate::ErrorMsg { doc: "d".to_owned(), detail: "x".to_owned(), local: Some(3), code: Some(crate::CODE_RETRY) };
        assert_eq!(serde_json::to_value(&retry).unwrap()["code"], "retry");
        let plain = crate::ErrorMsg { doc: "d".to_owned(), detail: "x".to_owned(), local: None, code: None };
        assert!(serde_json::to_value(&plain).unwrap().get("code").is_none());
        let decoded: craft_collab::ServerMsg =
            craft_collab::decode(&serde_json::json!({"t": "error", "doc": "d", "detail": "x", "local": 3, "code": "retry"}).to_string()).unwrap();
        assert!(decoded.is_retry());
        assert_eq!(decoded.refuses_connection(), None);
        let full: craft_collab::ServerMsg =
            craft_collab::decode(&serde_json::json!({"t": "error", "doc": "d", "detail": "x", "code": crate::CODE_FULL}).to_string()).unwrap();
        assert_eq!(full.refuses_connection(), Some(craft_collab::REFUSED_FULL));
        let reconnect: craft_collab::ServerMsg =
            craft_collab::decode(&serde_json::json!({"t": "error", "doc": "d", "detail": "x", "code": "retry"}).to_string()).unwrap();
        assert_eq!(reconnect.refuses_connection(), None, "a transient refusal of the connection is reconnected past");
    }
}

/// Minor 11: no `RUST_LOG` value lets the transport crates trace at `debug`.
mod log_cap {
    use tracing::Level;
    use tracing_subscriber::layer::SubscriberExt;

    fn transport_debug(rust_log: &str) -> bool {
        let subscriber = tracing_subscriber::registry().with(crate::log_filter(rust_log).expect("parses"));
        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("handshake");
            let _in = span.enter();
            tracing::event_enabled!(target: "socketioxide::client", Level::DEBUG)
                || tracing::event_enabled!(target: "engineioxide::socket", Level::DEBUG)
                || tracing::event_enabled!(target: "socketioxide", Level::DEBUG)
        })
    }

    #[test]
    fn no_rust_log_value_lifts_the_transport_cap() {
        for rust_log in [
            "",
            "debug",
            "trace",
            "socketioxide=debug",
            "engineioxide=trace",
            "socketioxide::client=debug",
            "engineioxide::socket=trace,debug",
            "[handshake]=debug",
            "socket=debug",
        ] {
            assert!(!transport_debug(rust_log), "RUST_LOG={rust_log:?} lifted the cap");
        }
    }

    #[test]
    fn other_directives_still_apply() {
        let subscriber = tracing_subscriber::registry().with(crate::log_filter("tower_http=debug").expect("parses"));
        tracing::subscriber::with_default(subscriber, || {
            assert!(tracing::event_enabled!(target: "tower_http::trace", Level::DEBUG));
            assert!(tracing::event_enabled!(target: "socketioxide", Level::INFO));
        });
    }
}

// ---- exclusive steps: what this relay reads of a newer client --------------

/// Steps lane R1: a client with step support adds `caps` to its handshake and `kind` to a lock
/// request. This relay (no step rules yet) reads both messages as before and ignores the new
/// fields, so a newer client never fails against it.
mod step_fields_compat {
    use serde_json::json;

    use crate::{Handshake, LockMsg, PROTO, check_proto, check_schema};

    #[test]
    fn a_handshake_naming_caps_is_read_as_before() {
        let mut auth = json!({"token": "t", "proto": PROTO, "schema": "wordcraft/2_x1"});
        craft_collab::add_caps(&mut auth, &["step".to_owned()]);
        assert_eq!(auth["caps"], json!(["step"]));
        let h: Handshake = serde_json::from_value(auth).expect("a handshake");
        assert!(check_proto(&h).is_ok() && check_schema(&h).is_ok());
        assert_eq!(h.schema.as_deref(), Some("wordcraft/2_x1"));
        // No caps: the handshake is what it was before the field.
        let mut plain = json!({"token": "t", "proto": PROTO});
        craft_collab::add_caps(&mut plain, &[]);
        assert_eq!(plain, json!({"token": "t", "proto": PROTO}));
    }

    #[test]
    fn a_lock_request_naming_a_kind_is_read_as_before() {
        let (event, body) = craft_collab::emit(&craft_collab::ClientMsg::Lock {
            doc: "d".to_owned(),
            scope: craft_collab::STEP_SCOPE.to_owned(),
            kind: Some("layout".to_owned()),
            // A slow step says so; this relay reads the request as before.
            slow: true,
        });
        assert_eq!(event, "lock");
        assert_eq!(body["slow"], serde_json::json!(true));
        let msg: LockMsg = serde_json::from_value(body).expect("a lock request");
        assert_eq!(msg.scope, "doc/step");
        assert_eq!(msg.kind().as_deref(), Some("layout"));
        assert!(msg.slow());
        // A kind that is not a short code is dropped, never passed on; `slow` counts only as `true`.
        for (kind, slow) in [(json!("Hello world"), json!("yes")), (json!(7), json!(1)), (json!("x".repeat(17)), json!(null))] {
            let msg: LockMsg = serde_json::from_value(json!({"scope": "doc/step", "kind": kind, "slow": slow})).expect("read leniently");
            assert_eq!(msg.kind(), None, "{kind}");
            assert!(!msg.slow());
        }
        let msg: LockMsg = serde_json::from_value(json!({"scope": "doc/step", "slow": true})).unwrap();
        assert!(msg.slow());
    }

    /// A step-aware editor names `steps` beside the saver's `step`; the relay reads both.
    #[test]
    fn a_handshake_naming_the_steps_capability_is_read_as_before() {
        let mut auth = json!({"token": "t", "proto": PROTO, "schema": "wordcraft/2_x1"});
        craft_collab::add_caps(&mut auth, &[craft_collab::CAP_STEPS.to_owned()]);
        assert_eq!(auth["caps"], json!(["steps"]));
        let h: Handshake = serde_json::from_value(auth).expect("a handshake");
        assert!(check_proto(&h).is_ok() && check_schema(&h).is_ok());
        assert!(crate::steps::PeerCaps(crate::steps::caps_from(h.caps.as_ref())).steps());
        // A malformed `caps` never refuses the handshake; it reads as none.
        let h: Handshake = serde_json::from_value(json!({"token": "t", "proto": PROTO, "caps": "steps"})).expect("a handshake");
        assert!(!crate::steps::PeerCaps(crate::steps::caps_from(h.caps.as_ref())).steps());
    }

    /// WordCraft's two schema generations never share a room, whichever came first. A build
    /// variant of the same generation (`_x1`, `_x2`) is refused too (the whole string must
    /// match when both name a build); a join naming no schema, or the bare family, enters (see
    /// `a_pinned_room_admits_no_schema_and_the_bare_family...`).
    #[test]
    fn wordcraft_1_and_2_refuse_each_other() {
        use crate::room::{Refusal, Room};
        for (first, other) in [("wordcraft/2_x1", "wordcraft/1_x1"), ("wordcraft/1_x1", "wordcraft/2_x1"), ("wordcraft/2_x1", "wordcraft/1")] {
            let mut r = Room::default();
            r.pin_schema(Some(first));
            assert!(matches!(r.check_schema(Some(other)), Err(Refusal::Schema { .. })), "{other} entered a {first} room");
            assert!(r.check_schema(Some(first)).is_ok());
        }
        let mut r = Room::default();
        r.pin_schema(Some("wordcraft/2_x1"));
        assert!(matches!(r.check_schema(Some("wordcraft/2_x2")), Err(Refusal::Build { .. })), "a build variant of the family");
        assert!(r.check_schema(Some("wordcraft/2")).is_ok(), "the bare family");
    }

    /// The client's schema rule (`craft_collab::is_schema_name`, used by the worker before it
    /// connects) is the relay's.
    #[test]
    fn the_client_schema_rule_is_the_relays() {
        let long = "x".repeat(craft_collab::MAX_SCHEMA_BYTES + 1);
        let edge = "x".repeat(craft_collab::MAX_SCHEMA_BYTES);
        for name in ["wordcraft/2_x1", "gridcraft/1", "a.b-c", "", "grid craft/1", "gridcraft/1\n", long.as_str(), edge.as_str(), "gr\u{e4}d/1"] {
            let relay =
                check_schema(&serde_json::from_value::<Handshake>(json!({"token": "t", "proto": PROTO, "schema": name})).expect("a handshake"))
                    .is_ok();
            assert_eq!(craft_collab::is_schema_name(name), relay, "{name:?}");
        }
    }
}
