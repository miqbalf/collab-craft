//! The worker's room open path against a fake Nextcloud (axum, in the test) and a fake
//! document service that records the bytes it was opened with.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod fake;
mod steps;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use craft_live::testing::MemRelay;
use craft_live_worker::{Clock, DocumentService, FileError, Flow, Room, Secret, pinned_source, serve_grant, worker_signature};
use fake::{FakeNextcloud, FakeService, Window, files_for, sha_hex};

const FILE_BYTES: &[u8] = b"file bytes A";
const BASE_BYTES: &[u8] = b"base bytes B";
const FILE_ETAG: &str = "etag-of-the-file";

struct TestClock(AtomicU64);

impl Clock for TestClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
    fn unix_ms(&self) -> i64 {
        1_795_269_780_000
    }
}

fn clock() -> Arc<TestClock> {
    Arc::new(TestClock(AtomicU64::new(0)))
}

/// Open a room on `service`, add an editor who types, and step until the worker has written.
async fn open_and_save(nc: &FakeNextcloud, service: Arc<FakeService>) -> Vec<(String, Vec<u8>)> {
    let relay = MemRelay::new();
    let hub = relay.connect(craft_live_worker::SERVICE_UID, "service", true);
    let clock = clock();
    let files = files_for(nc);
    let mut room = Room::open_with(service.clone(), hub, files, clock.clone()).await.expect("room opens");
    let bytes = service.opened_with().expect("the service was opened");
    let mut alice = Window::join(&relay, "alice", &bytes);
    for _ in 0..8 {
        room.step().await;
        alice.pump();
    }
    alice.type_text("edited");
    for _ in 0..40 {
        clock.0.fetch_add(1_000, Ordering::SeqCst);
        alice.pump();
        if room.step().await == Flow::Done || !nc.puts().is_empty() {
            break;
        }
    }
    nc.puts()
}

#[tokio::test]
async fn pinned_service_opens_from_the_base() {
    let nc = FakeNextcloud::start(FILE_BYTES, FILE_ETAG, Some(BASE_BYTES), None).await;
    let service = Arc::new(FakeService::new(true));
    let puts = open_and_save(&nc, service.clone()).await;
    assert_eq!(service.opened_with().as_deref(), Some(BASE_BYTES), "opened from the base");
    assert_ne!(service.opened_with().as_deref(), Some(FILE_BYTES));
    let (if_match, _) = puts.first().expect("the room wrote the file");
    assert_eq!(if_match.trim_matches('"'), FILE_ETAG, "the first write is over the file's ETag, not the base's");
}

#[tokio::test]
async fn unpinned_service_opens_from_the_file() {
    let nc = FakeNextcloud::start(FILE_BYTES, FILE_ETAG, Some(BASE_BYTES), None).await;
    let service = Arc::new(FakeService::new(false));
    let puts = open_and_save(&nc, service.clone()).await;
    assert_eq!(service.opened_with().as_deref(), Some(FILE_BYTES));
    assert_eq!(nc.base_requests(), 0, "an unpinned service never asks for the base");
    assert!(!puts.is_empty());
}

/// A refused base: the room is not opened, the app is told to close it, and what the worker
/// would log names no ticket, signature or secret.
async fn refused_base(nc: FakeNextcloud) {
    let service = Arc::new(FakeService::new(true));
    let secret = Secret::new("CRAFT_RELAY_SECRET", Some(&"r".repeat(64))).unwrap();
    let connects = Arc::new(AtomicU64::new(0));
    let seen = connects.clone();
    let connect = move |_join: craft_live_worker::Join| {
        seen.fetch_add(1, Ordering::SeqCst);
        async { Err::<craft_live::testing::MemHub, String>("no relay in this test".into()) }
    };
    serve_grant(service.clone(), &secret, files_for(&nc), clock(), connect).await;
    assert_eq!(service.opened_with(), None, "the service was opened");
    assert_eq!(connects.load(Ordering::SeqCst), 0, "the relay was reached for a room that cannot open");
    assert_eq!(nc.closes(), 1, "the room was closed");

    let got = files_for(&nc).get().await.unwrap();
    let Err(err) = pinned_source(service.as_ref(), &files_for(&nc), got).await else { panic!("the base was accepted") };
    let line = format!("{err}");
    for secret in [fake::TOKEN, &worker_signature(&Secret::new("S", Some(&"w".repeat(64))).unwrap(), fake::ROOM, fake::TOKEN).unwrap()] {
        assert!(!line.contains(secret), "the log line names a secret: {line}");
    }
    assert!(!line.contains("127.0.0.1"), "the log line names the server: {line}");
}

/// A file the service refuses (a password-protected PDF): the worker tries once, then ends the
/// grant without `idle`, so the app's stale-room job does not re-notify it on every run (the
/// heartbeat the worker sent before opening kept the grant fresh, so prod asked again every five
/// minutes for the whole 24 h grant).
#[tokio::test]
async fn a_refused_file_ends_the_grant_so_it_is_not_asked_again() {
    let nc = FakeNextcloud::start(FILE_BYTES, FILE_ETAG, Some(BASE_BYTES), None).await;
    let mut service = FakeService::new(true);
    service.refuse = Some("This file needs a password to open".to_owned());
    let service = Arc::new(service);
    let secret = Secret::new("CRAFT_RELAY_SECRET", Some(&"r".repeat(64))).unwrap();
    let relay = MemRelay::new();
    let connects = Arc::new(AtomicU64::new(0));
    let seen = connects.clone();
    let connect = move |_join: craft_live_worker::Join| {
        seen.fetch_add(1, Ordering::SeqCst);
        let hub = relay.connect(craft_live_worker::SERVICE_UID, "service", true);
        async move { Ok::<_, String>(hub) }
    };
    serve_grant(service.clone(), &secret, files_for(&nc), clock(), connect).await;
    assert_eq!(service.opened_with().as_deref(), Some(BASE_BYTES), "the service was asked to open the file");
    assert_eq!(connects.load(Ordering::SeqCst), 1, "one attempt");
    assert_eq!(nc.closes(), 1, "the grant was ended");
    assert_eq!(nc.unconditional_closes(), 1, "closed without idle, so a ticket just handed out cannot keep it");
    assert!(nc.puts().is_empty(), "nothing was written");
}

#[tokio::test]
async fn base_hash_mismatch_is_refused() {
    let nc = FakeNextcloud::start(FILE_BYTES, FILE_ETAG, Some(BASE_BYTES), Some(sha_hex(b"something else"))).await;
    refused_base(nc).await;
}

#[tokio::test]
async fn missing_base_ends_the_room() {
    let nc = FakeNextcloud::start(FILE_BYTES, FILE_ETAG, None, None).await;
    refused_base(nc).await;
    // And the error is the server's answer, not a hash problem.
    let nc = FakeNextcloud::start(FILE_BYTES, FILE_ETAG, None, None).await;
    let err = files_for(&nc).base().await.expect_err("404");
    assert_ne!(err, FileError::BaseMismatch);
}

#[test]
fn the_default_is_not_pinned() {
    assert!(!FakeService::new(false).pinned_base());
}

#[tokio::test]
async fn every_worker_call_is_signed() {
    let nc = FakeNextcloud::start(FILE_BYTES, FILE_ETAG, Some(BASE_BYTES), None).await;
    let service = Arc::new(FakeService::new(true));
    open_and_save(&nc, service).await;
    assert!(nc.all_signed());
}

/// Step the room and alice, a second apart, until `done` (or 60 turns).
async fn run(
    room: &mut Room<craft_live::testing::MemHub, FakeService>,
    alice: &mut Window,
    clock: &TestClock,
    mut done: impl FnMut(&Window) -> bool,
) {
    for _ in 0..60 {
        clock.0.fetch_add(1_000, Ordering::SeqCst);
        alice.pump();
        room.step().await;
        alice.pump();
        if done(alice) {
            return;
        }
    }
    panic!("the room never got there");
}

/// FX2b (PX F4b): a save the document reports partial is written, and the editors get the new
/// ETag, but `saved` stays at the sequence of the last complete save, so their edits after it
/// still read unsaved; re-announcing after quiet does not move it either. The next complete save
/// moves it on.
#[tokio::test]
async fn a_partial_save_is_announced_only_up_to_the_last_complete_save() {
    let nc = FakeNextcloud::start(FILE_BYTES, FILE_ETAG, None, None).await;
    let service = Arc::new(FakeService::new(false));
    let relay = MemRelay::new();
    let hub = relay.connect(craft_live_worker::SERVICE_UID, "service", true);
    let clock = clock();
    let mut room = Room::open_with(service.clone(), hub, files_for(&nc), clock.clone()).await.expect("room opens");
    let mut alice = Window::join(&relay, "alice", FILE_BYTES);
    run(&mut room, &mut alice, &clock, |a| a.saved().is_some()).await;
    // The first checkpoint of an untouched room is ordered at 1 and taken again: let it settle.
    for _ in 0..10 {
        clock.0.fetch_add(1_000, Ordering::SeqCst);
        alice.pump();
        room.step().await;
        alice.pump();
    }
    let (complete, etag) = alice.saved().expect("the first checkpoint is announced");
    assert!(alice.edits_saved());
    assert_eq!(etag, FILE_ETAG);

    service.set_complete(false);
    alice.type_text("edited");
    run(&mut room, &mut alice, &clock, |a| a.saved().is_some_and(|(_, e)| e != FILE_ETAG)).await;
    assert_eq!(nc.puts().len(), 1, "the partial save is written");
    assert_eq!(alice.saved(), Some((complete, "etag-after-1".to_owned())), "the new ETag at the last complete sequence");
    assert!(alice.saved_partial(), "the editors know the save is partial");
    assert!(!alice.edits_saved(), "alice's edit is not reported saved");

    // Quiet: nothing re-announces past the last complete save.
    for _ in 0..20 {
        clock.0.fetch_add(1_000, Ordering::SeqCst);
        alice.pump();
        room.step().await;
        alice.pump();
    }
    assert_eq!(alice.saved(), Some((complete, "etag-after-1".to_owned())), "re-announced past the partial save");
    assert!(!alice.edits_saved());

    // The held-back part is here: the next save is complete and covers alice's edits.
    service.set_complete(true);
    alice.type_text("edited again");
    run(&mut room, &mut alice, &clock, |a| a.saved().is_some_and(|(_, e)| e == "etag-after-2")).await;
    let (seq, _) = alice.saved().expect("saved");
    assert!(seq > complete, "a complete save moves the sequence on");
    assert!(!alice.saved_partial());
    assert!(alice.edits_saved(), "alice's edits are saved");
}

/// The worker names the service's replica schema (and capabilities) on every connection, so the
/// relay can pin the room to it and refuse an older worker in a newer room.
#[tokio::test]
async fn the_worker_names_the_service_schema_when_it_connects() {
    let nc = FakeNextcloud::start(FILE_BYTES, FILE_ETAG, None, None).await;
    let service = Arc::new(FakeService::new(false));
    let secret = Secret::new("CRAFT_RELAY_SECRET", Some(&"r".repeat(64))).unwrap();
    let clock = clock();
    let joins = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (seen, ticking) = (joins.clone(), clock.clone());
    let connect = move |join: craft_live_worker::Join| {
        seen.lock().unwrap().push(join);
        // Past the give-up, so the one failed attempt ends the room.
        ticking.0.fetch_add(10 * 60 * 1000, Ordering::SeqCst);
        async { Err::<craft_live::testing::MemHub, String>("no relay in this test".into()) }
    };
    serve_grant(service.clone(), &secret, files_for(&nc), clock, connect).await;
    let joins = joins.lock().unwrap();
    assert_eq!(joins.len(), 1, "{joins:?}");
    assert_eq!(joins[0].schema, fake::SCHEMA);
    assert!(joins[0].caps.is_empty());
    assert!(!joins[0].ticket.is_empty());
}

/// A service naming a schema the relay would refuse (none, in effect) never reaches the relay.
#[tokio::test]
async fn a_service_without_a_valid_schema_serves_nothing() {
    for bad in ["", "lines 1", &"x".repeat(65)] {
        let nc = FakeNextcloud::start(FILE_BYTES, FILE_ETAG, None, None).await;
        let mut service = FakeService::new(false);
        service.schema = bad.to_owned();
        let service = Arc::new(service);
        let secret = Secret::new("CRAFT_RELAY_SECRET", Some(&"r".repeat(64))).unwrap();
        let connects = Arc::new(AtomicU64::new(0));
        let seen = connects.clone();
        let connect = move |_join: craft_live_worker::Join| {
            seen.fetch_add(1, Ordering::SeqCst);
            async { Err::<craft_live::testing::MemHub, String>("no relay in this test".into()) }
        };
        serve_grant(service.clone(), &secret, files_for(&nc), clock(), connect).await;
        assert_eq!(connects.load(Ordering::SeqCst), 0, "{bad:?} reached the relay");
        assert_eq!(service.opened_with(), None, "{bad:?} opened the file");
    }
}
