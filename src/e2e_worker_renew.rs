//! End-to-end tests of the document service's link across a service-ticket renewal (the
//! live-worker flap of 2026-12-08: the worker was dropped at every ticket expiry and rejoined
//! a moment later, every 480 s). Ignored by default; they need a throwaway Valkey in
//! `REVIEW_VALKEY_URL`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::Duration;

use craft_collab::native::NativeHub;
use craft_collab::{ClientMsg, Hub, Presence, ServerMsg};
use craft_live_worker::{Join, Secret, TICKET_SECS, connect_service, service_ticket};

use crate::e2e_reconnect::{SECRET, now, start, ticket, unique_room};

const SCHEMA: &str = "wordcraft/1";
/// How long the first service ticket has left when the worker joins.
const LAPSES_IN: i64 = 4;

fn secret() -> Secret {
    Secret::new("COLLABCRAFT_SECRET", Some(std::str::from_utf8(SECRET).unwrap())).unwrap()
}

/// A service ticket as the worker mints it, minted so that it lapses `secs` from now.
fn service_ticket_lapsing_in(room: &str, secs: i64) -> String {
    service_ticket(&secret(), room, now() - TICKET_SECS + secs).unwrap()
}

fn join(ticket: String) -> Join {
    Join { ticket, schema: SCHEMA.to_owned(), caps: Vec::new() }
}

/// Poll `hub` for `ms` milliseconds, or until `done` holds for what it heard.
async fn pump<H: Hub>(hub: &mut H, seen: &mut Vec<ServerMsg>, ms: u64, done: impl Fn(&H, &[ServerMsg]) -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_millis(ms);
    loop {
        seen.extend(hub.poll());
        if done(hub, seen) {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn joined(seen: &[ServerMsg]) -> bool {
    seen.iter().any(|m| matches!(m, ServerMsg::Joined { .. }))
}

fn has_service(roster: &[Presence]) -> bool {
    roster.iter().any(|p| p.peer.starts_with("craft_office~"))
}

/// Every roster `alice` was sent once the service was in it: whether one lacked the service.
fn service_ever_left(seen: &[ServerMsg]) -> bool {
    let rosters = seen.iter().filter_map(|m| match m {
        ServerMsg::Presence { roster, .. } => Some(roster.as_slice()),
        _ => None,
    });
    rosters.skip_while(|r| !has_service(r)).any(|r| !has_service(r))
}

fn ops(seen: &[ServerMsg]) -> usize {
    seen.iter().filter(|m| matches!(m, ServerMsg::Op { command, .. } if command == craft_collab::CRDT_TEXT)).count()
}

/// An empty yrs update: valid, and ordered and fanned out like any edit.
fn empty_edit(doc: &str) -> ClientMsg {
    use base64::Engine as _;
    ClientMsg::Submit {
        doc: doc.to_owned(),
        local: 1,
        command: craft_collab::CRDT_TEXT.to_owned(),
        params: serde_json::json!({ "scope": craft_collab::DOC_SCOPE, "ops": [base64::engine::general_purpose::STANDARD.encode([0u8, 0])] }),
        scope: None,
        fence: None,
    }
}

/// Alice joins; returns her hub, what she heard and the room's doc id.
async fn alice_in(url: &str, room: &str) -> (NativeHub, Vec<ServerMsg>, String) {
    let mut alice = NativeHub::connect_as(url, &ticket(room, "alice", now()), None, Some(SCHEMA)).await.expect("alice connects");
    let mut heard = Vec::new();
    assert!(pump(&mut alice, &mut heard, 10_000, |_, s| joined(s)).await, "alice never joined");
    let doc = heard.iter().find_map(|m| matches!(m, ServerMsg::Joined { .. }).then(|| m.doc().to_owned())).expect("joined");
    (alice, heard, doc)
}

/// Past the first ticket's expiry alice edits, which the relay fans out to every member and so
/// re-checks each member's ticket on the way.
async fn edit_after_expiry<H: Hub>(alice: &mut NativeHub, heard: &mut Vec<ServerMsg>, doc: &str, worker: &mut H, got: &mut Vec<ServerMsg>) {
    let until_lapsed = Duration::from_secs(LAPSES_IN as u64 + 2);
    let deadline = tokio::time::Instant::now() + until_lapsed;
    while tokio::time::Instant::now() < deadline {
        pump(alice, heard, 50, |_, _| false).await;
        pump(worker, got, 50, |_, _| false).await;
    }
    alice.send(empty_edit(doc)).unwrap();
    for _ in 0..40 {
        pump(alice, heard, 50, |_, _| false).await;
        pump(worker, got, 50, |_, _| false).await;
    }
}

/// The fix: the worker's hub opens a second link with the renewed ticket and switches to it, so
/// when the first ticket lapses the room never loses its document service, and the service
/// still gets every edit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn e2e_the_worker_keeps_its_place_across_a_ticket_renewal() {
    let Some(h) = start().await else { return };
    let room = unique_room("worker-renew");
    let (mut alice, mut heard, doc) = alice_in(&h.url, &room).await;

    let mut worker = connect_service(&h.url, &join(service_ticket_lapsing_in(&room, LAPSES_IN))).await.expect("the worker connects");
    let mut got = Vec::new();
    assert!(pump(&mut worker, &mut got, 10_000, |_, s| joined(s)).await, "the worker never joined");

    // What `HubTicket::keep` does at `TICKET_REFRESH_SECS`.
    worker.set_token(service_ticket(&secret(), &room, now()).unwrap());
    assert!(pump(&mut worker, &mut got, 10_000, |w, _| w.switches() == 1).await, "the worker never switched to the renewed link");
    assert!(worker.connected());

    got.clear();
    edit_after_expiry(&mut alice, &mut heard, &doc, &mut worker, &mut got).await;
    assert!(worker.connected(), "the worker's link dropped");
    assert_eq!(worker.switches(), 1, "the worker switched again");
    assert_eq!(ops(&got), 1, "the worker missed alice's edit after the first ticket lapsed: {got:?}");
    assert!(!service_ever_left(&heard), "the room lost its document service: {heard:?}");
    let roster = h.relay.rooms.lock().await.get(&room).map(|r| r.peers().to_vec()).unwrap_or_default();
    assert_eq!(roster.iter().filter(|p| p.peer.starts_with("craft_office~")).count(), 1, "{roster:?}");
}

/// The bug, kept as the control: a bare native hub takes the renewed ticket only for its next
/// reconnect, so the relay drops it when the first ticket lapses and the room is without its
/// document service until it rejoins.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn e2e_a_bare_service_hub_is_dropped_at_its_tickets_expiry() {
    let Some(h) = start().await else { return };
    let room = unique_room("worker-bare");
    let (mut alice, mut heard, doc) = alice_in(&h.url, &room).await;

    let mut worker = NativeHub::connect_with_caps(&h.url, &service_ticket_lapsing_in(&room, LAPSES_IN), None, Some(SCHEMA), &[])
        .await
        .expect("the worker connects");
    let mut got = Vec::new();
    assert!(pump(&mut worker, &mut got, 10_000, |_, s| joined(s)).await, "the worker never joined");
    worker.set_token(service_ticket(&secret(), &room, now()).unwrap());

    edit_after_expiry(&mut alice, &mut heard, &doc, &mut worker, &mut got).await;
    assert!(service_ever_left(&heard), "a bare hub was expected to be dropped at its ticket's expiry: {heard:?}");
}

/// The service's last words (LM1, prod 2026-12-13 10:27): leaving a room that has been empty for
/// its grace, the worker sends the editors `ended`, marks the room's newest save `closed`, and
/// drops its hub at once. What was handed to `send` before the drop must still reach the relay:
/// an editor whose link was down meanwhile and rejoins is then told the room was closed, instead
/// of editing on in a room no document service saves (steps unavailable, so DeckCraft refused
/// every picture, video and audio with "can't be added while editing live yet").
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn e2e_what_the_service_sends_right_before_dropping_its_hub_reaches_the_room() {
    let Some(h) = start().await else { return };
    for round in 0..5 {
        let room = unique_room(&format!("last-words-{round}"));
        let (_alice, _heard, doc) = alice_in(&h.url, &room).await;
        let mut worker = connect_service(&h.url, &join(service_ticket(&secret(), &room, now()).unwrap())).await.expect("the worker connects");
        let mut got = Vec::new();
        assert!(pump(&mut worker, &mut got, 10_000, |_, s| joined(s)).await, "the worker never joined");
        // What `Room::leave` sends, then the room's task ends and its hub goes with it.
        let ephemeral = |kind: &str, payload: serde_json::Value| ClientMsg::Ephemeral { doc: doc.clone(), kind: kind.to_owned(), payload };
        worker.send(ephemeral("ended", serde_json::json!({ "reason": "The live session ended. Reopen the file to keep editing." }))).unwrap();
        worker.send(ephemeral("saved", serde_json::json!({ "seq": 0, "etag": "e-last", "closed": true }))).unwrap();
        drop(worker);

        let mut bob = NativeHub::connect_as(&h.url, &ticket(&room, "bob", now()), None, Some(SCHEMA)).await.expect("bob connects");
        let mut heard = Vec::new();
        let closed = |_: &NativeHub, seen: &[ServerMsg]| {
            seen.iter().any(|m| matches!(m, ServerMsg::Ephemeral { kind, payload, .. } if kind == "saved" && payload["closed"] == true))
        };
        assert!(pump(&mut bob, &mut heard, 5_000, closed).await, "round {round}: a later joiner was not told the room was closed: {heard:?}");
    }
    // A hub closed for good (a handover's old link) sends nothing more, queued or not.
    let room = unique_room("closed-hub");
    let (_alice, _heard, doc) = alice_in(&h.url, &room).await;
    let mut worker = connect_service(&h.url, &join(service_ticket(&secret(), &room, now()).unwrap())).await.expect("the worker connects");
    let mut got = Vec::new();
    assert!(pump(&mut worker, &mut got, 10_000, |_, s| joined(s)).await, "the worker never joined");
    let mut old = NativeHub::connect_as(&h.url, &service_ticket(&secret(), &room, now()).unwrap(), None, Some(SCHEMA)).await.expect("connects");
    let mut seen = Vec::new();
    assert!(pump(&mut old, &mut seen, 10_000, |_, s| joined(s)).await, "the old link never joined");
    old.close();
    old.send(ClientMsg::Ephemeral {
        doc: doc.clone(),
        kind: "saved".to_owned(),
        payload: serde_json::json!({ "seq": 0, "etag": "e-old", "closed": true }),
    })
    .unwrap();
    drop(old);
    drop(worker);
    let mut bob = NativeHub::connect_as(&h.url, &ticket(&room, "bob", now()), None, Some(SCHEMA)).await.expect("bob connects");
    let mut heard = Vec::new();
    let any_saved = |_: &NativeHub, seen: &[ServerMsg]| seen.iter().any(|m| matches!(m, ServerMsg::Ephemeral { kind, .. } if kind == "saved"));
    assert!(!pump(&mut bob, &mut heard, 2_000, any_saved).await, "a closed hub still sent what it was handed: {heard:?}");
}
