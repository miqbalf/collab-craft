//! Lane R4: the `step` capability and its kill switch, the blob gate on checkpoints, and the step
//! audit batches posted to the app (against the fake Nextcloud's stub route).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use craft_collab::{CAP_STEP, Hub, STEP_SCOPE, ServerMsg};
use craft_live::testing::{MemHub, MemRelay};
use craft_live_worker::{AuditTiming, Flow, Join, Room, Secret, StepSettings, announced_caps, serve_grant_with, steps_signature, worker_signature};

use super::fake::{self, FakeNextcloud, FakeService, Window, files_for};
use super::{FILE_BYTES, FILE_ETAG, TestClock, clock};
use craft_live_worker::{blob_waiting_rooms, flush_audits};

// ---- the handshake ---------------------------------------------------------------------------

fn off() -> StepSettings {
    StepSettings { enabled: false, ..StepSettings::default() }
}

#[test]
fn the_cap_is_announced_only_by_a_service_that_saves_steps_while_steps_are_on() {
    let saving = FakeService::with_steps();
    let plain = FakeService::new(false);
    assert_eq!(announced_caps(&saving, &StepSettings::default()), [CAP_STEP]);
    assert!(announced_caps(&saving, &off()).is_empty(), "off announces nothing");
    assert!(announced_caps(&plain, &StepSettings::default()).is_empty(), "a service that does not save steps announces none");
}

#[test]
fn a_service_cannot_opt_in_through_caps() {
    struct Names(FakeService);
    impl craft_live_worker::DocumentService for Names {
        type Doc<H: Hub> = fake::FakeDoc<H>;
        fn accepts(&self, n: &str) -> bool {
            self.0.accepts(n)
        }
        fn open<H: Hub>(&self, hub: H, room: &str, name: &str, bytes: &[u8]) -> Result<fake::FakeDoc<H>, String> {
            self.0.open(hub, room, name, bytes)
        }
        fn schema(&self) -> &str {
            self.0.schema()
        }
        fn caps(&self) -> Vec<String> {
            vec!["other".into(), CAP_STEP.into()]
        }
    }
    // Steps on, the service names `step` but does not save steps: no cap.
    let s = Names(FakeService::new(false));
    assert_eq!(announced_caps(&s, &StepSettings::default()), ["other"]);
    assert_eq!(announced_caps(&s, &off()), ["other"]);
}

#[test]
fn the_kill_switch_reads_its_values_and_refuses_a_typo() {
    for on in [None, Some(""), Some("1"), Some("on"), Some(" ON "), Some("true"), Some("yes")] {
        assert!(StepSettings::from_values(on, None).unwrap().enabled, "{on:?}");
    }
    for no in [Some("0"), Some("off"), Some("OFF"), Some("false"), Some("no")] {
        assert!(!StepSettings::from_values(no, None).unwrap().enabled, "{no:?}");
    }
    for bad in ["of", "disabled", "2"] {
        assert!(StepSettings::from_values(Some(bad), None).is_err(), "{bad:?} must not read as on");
    }
    assert_eq!(StepSettings::from_values(None, None).unwrap().audit_route.as_deref(), Some(craft_live_worker::AUDIT_ROUTE));
    assert_eq!(StepSettings::from_values(None, Some("off")).unwrap().audit_route, None);
    assert_eq!(StepSettings::from_values(None, Some("a/{room}/b")).unwrap().audit_route.as_deref(), Some("a/{room}/b"));
    assert!(StepSettings::from_values(None, Some("https://evil.example/x")).is_err());
}

async fn joined_caps(service: FakeService, steps: StepSettings) -> Vec<Join> {
    let nc = FakeNextcloud::start(FILE_BYTES, FILE_ETAG, None, None).await;
    let secret = Secret::new("CRAFT_RELAY_SECRET", Some(&"r".repeat(64))).unwrap();
    let clock = clock();
    let joins = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (seen, ticking) = (joins.clone(), clock.clone());
    let connect = move |join: Join| {
        seen.lock().unwrap().push(join);
        ticking.0.fetch_add(10 * 60 * 1000, Ordering::SeqCst);
        async { Err::<MemHub, String>("no relay in this test".into()) }
    };
    serve_grant_with(Arc::new(service), &secret, files_for(&nc), clock, steps, connect).await;
    let guard = joins.lock().unwrap();
    guard.clone()
}

#[tokio::test]
async fn the_handshake_names_the_step_cap_unless_it_is_off() {
    let on = joined_caps(FakeService::with_steps(), StepSettings::default()).await;
    assert_eq!(on[0].caps, [CAP_STEP]);
    assert_eq!(on[0].schema, fake::SCHEMA);
    let no = joined_caps(FakeService::with_steps(), off()).await;
    assert!(no[0].caps.is_empty(), "{:?}", no[0].caps);
    let plain = joined_caps(FakeService::new(false), StepSettings::default()).await;
    assert!(plain[0].caps.is_empty());
}

// ---- a tap that makes alice's ops steps ------------------------------------------------------

/// The worker's hub, with alice's ops marked as steps (and the grant that came before each).
struct Tap {
    inner: MemHub,
    mark: Rc<Cell<bool>>,
    token: u64,
}

impl Hub for Tap {
    fn send(&mut self, msg: craft_collab::ClientMsg) -> craft_collab::Result<()> {
        self.inner.send(msg)
    }
    fn poll(&mut self) -> Vec<ServerMsg> {
        let mut out = Vec::new();
        for mut m in self.inner.poll() {
            if let ServerMsg::Op { origin, step, doc, .. } = &mut m
                && self.mark.get()
                && origin.starts_with("alice~")
                && step.is_none()
            {
                self.token += 1;
                *step = Some(self.token);
                out.push(ServerMsg::PresenceLock {
                    doc: doc.clone(),
                    scope: STEP_SCOPE.to_owned(),
                    holder: origin.clone(),
                    kind: Some("pagenum".into()),
                    token: Some(self.token),
                    lease_ms: Some(10_000),
                });
            }
            out.push(m);
        }
        out
    }
    fn connected(&self) -> bool {
        self.inner.connected()
    }
    fn set_token(&mut self, token: String) {
        self.inner.set_token(token);
    }
    fn set_space(&mut self, space: u32) {
        self.inner.set_space(space);
    }
}

fn quick() -> AuditTiming {
    AuditTiming { batch_wait_ms: 30, backoff_first_ms: 10, backoff_max_ms: 40, unsupported_pause_ms: 100 }
}

fn audited() -> StepSettings {
    StepSettings { audit_timing: quick(), ..StepSettings::default() }
}

/// Rigs run one at a time: `flush_audits` flushes every room's poster in this process, so a
/// test that calls it would send another test's batch out of its window, or hurry its retries.
/// The lock is not re-entrant: a test must never hold two `Rig`s at once (drop one before making
/// the next), or it waits on itself for good.
static RIGS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct Rig {
    _one_at_a_time: tokio::sync::MutexGuard<'static, ()>,
    nc: FakeNextcloud,
    room: Room<Tap, FakeService>,
    alice: Window,
    relay: MemRelay,
    clock: Arc<TestClock>,
    mark: Rc<Cell<bool>>,
    n: u32,
}

impl Rig {
    async fn new(settings: &StepSettings) -> Rig {
        let one_at_a_time = RIGS.lock().await;
        let nc = FakeNextcloud::start(FILE_BYTES, FILE_ETAG, None, None).await;
        let relay = MemRelay::new();
        let mark = Rc::new(Cell::new(false));
        let hub = Tap { inner: relay.connect(craft_live_worker::SERVICE_UID, "service", true), mark: mark.clone(), token: 0 };
        let clock = clock();
        let service = Arc::new(FakeService::with_steps());
        let mut room = Room::open_with(service.clone(), hub, files_for(&nc), clock.clone()).await.expect("room opens");
        room.with_step_audit(settings);
        let bytes = service.opened_with().expect("opened");
        let mut alice = Window::join(&relay, "alice", &bytes);
        for _ in 0..8 {
            room.step().await;
            alice.pump();
        }
        Rig { _one_at_a_time: one_at_a_time, nc, room, alice, relay, clock, mark, n: 0 }
    }

    /// Alice changes the text as a step: the worker sees the grant and the op.
    async fn step(&mut self) {
        self.n += 1;
        self.mark.set(true);
        self.alice.type_text(&format!("edit {}", self.n));
        for _ in 0..6 {
            self.alice.pump();
            self.room.step().await;
        }
        self.mark.set(false);
    }

    async fn posts(&self, n: usize) -> Vec<(String, String, Vec<u8>)> {
        for _ in 0..200 {
            if self.nc.audit_posts().len() >= n {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        self.nc.audit_posts()
    }
}

fn parsed(body: &[u8]) -> serde_json::Value {
    serde_json::from_slice(body).expect("the batch is JSON")
}

// ---- the audit batch -------------------------------------------------------------------------

#[tokio::test]
async fn a_step_is_posted_with_who_what_which_file_and_when() {
    let mut rig = Rig::new(&audited()).await;
    rig.step().await;
    let posts = rig.posts(1).await;
    let (worker_sig, body_sig, body) = posts.first().expect("a batch was posted");
    let v = parsed(body);
    assert_eq!(v["v"], 1);
    assert_eq!(v["room"], fake::ROOM);
    assert_eq!(v["file"], "Budget.xlsx");
    assert_eq!(v["dropped"], 0);
    let steps = v["steps"].as_array().expect("steps");
    assert!(!steps.is_empty());
    let mut last = 0;
    for s in steps {
        assert_eq!(s["user"], "alice");
        assert_eq!(s["kind"], "pagenum");
        assert_eq!(s["at"], 1_795_269_780_000i64, "the worker's clock when it saw the op");
        let seq = s["seq"].as_u64().unwrap();
        assert!(seq > last, "in the relay's order");
        last = seq;
        assert!(s["token"].as_u64().unwrap() > 0);
    }
    // Both signatures verify against the worker secret, and bind the room, grant and body.
    let secret = Secret::new("CRAFT_WORKER_SECRET", Some(&"w".repeat(64))).unwrap();
    assert_eq!(worker_sig, &worker_signature(&secret, fake::ROOM, fake::TOKEN).unwrap());
    assert_eq!(body_sig, &steps_signature(&secret, fake::ROOM, fake::TOKEN, body).unwrap());
    assert_ne!(body_sig, &steps_signature(&secret, "dev:43:1", fake::TOKEN, body).unwrap(), "another room");
    assert_ne!(body_sig, &steps_signature(&secret, fake::ROOM, fake::TOKEN, b"{}").unwrap(), "another body");
    assert!(rig.nc.all_signed());
    // No secret, grant token or file content in the batch.
    let text = String::from_utf8_lossy(body).into_owned();
    for secret in [fake::TOKEN, &"w".repeat(64), &"r".repeat(64), "edit 1"] {
        assert!(!text.contains(secret), "the batch names {secret}");
    }
}

#[tokio::test]
async fn the_step_is_saved_as_usual() {
    let mut rig = Rig::new(&audited()).await;
    rig.step().await;
    for _ in 0..40 {
        rig.clock.0.fetch_add(1_000, Ordering::SeqCst);
        rig.alice.pump();
        if rig.room.step().await == Flow::Done || !rig.nc.puts().is_empty() {
            break;
        }
    }
    assert_eq!(rig.nc.puts().len(), 1, "the step's change is written like any edit");
    assert_eq!(rig.nc.puts()[0].1, b"edit 1");
}

/// A comment is a step that writes only the `extras` root: the body the worker compares stays
/// the same. It must still be saved on its own, without anyone saving by hand.
#[tokio::test]
async fn a_step_that_changes_only_extras_is_saved_without_a_manual_save() {
    let mut rig = Rig::new(&audited()).await;
    let before = rig.nc.puts().len();
    rig.mark.set(true);
    rig.alice.set_extra("comments", r#"{"1":"a note"}"#);
    for _ in 0..6 {
        rig.alice.pump();
        rig.room.step().await;
    }
    rig.mark.set(false);
    for _ in 0..90 {
        rig.clock.0.fetch_add(1_000, Ordering::SeqCst);
        rig.alice.pump();
        if rig.room.step().await == Flow::Done || rig.nc.puts().len() > before {
            break;
        }
    }
    assert!(rig.nc.puts().len() > before, "the comment's step is written to the file by the worker's own save");
}

#[tokio::test]
async fn a_failed_post_is_sent_again_with_the_same_bytes() {
    let mut rig = Rig::new(&audited()).await;
    rig.nc.script_audit(&[503, 429, 200]);
    rig.step().await;
    let posts = rig.posts(3).await;
    assert_eq!(posts.len(), 3, "two refusals, then the batch lands");
    assert!(posts.iter().all(|p| p == &posts[0]), "the same batch each time (the route is idempotent per room and seq)");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(rig.nc.audit_posts().len(), 3, "an accepted batch is not sent again");
}

#[tokio::test]
async fn a_batch_the_app_refuses_for_good_is_dropped_not_retried() {
    let mut rig = Rig::new(&audited()).await;
    rig.nc.script_audit(&[403]);
    rig.step().await;
    rig.posts(1).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(rig.nc.audit_posts().len(), 1, "a 403 is not retried");
    // The next step still goes out.
    rig.step().await;
    let posts = rig.posts(2).await;
    assert_eq!(posts.len(), 2);
    assert!(parsed(&posts[1].2)["dropped"].as_u64().unwrap() > 0, "the refused batch shows as a gap");
}

#[tokio::test]
async fn an_app_without_the_route_is_paused_then_tried_again_with_new_steps_only() {
    let mut rig = Rig::new(&audited()).await;
    rig.nc.script_audit(&[404]);
    rig.step().await;
    let first = rig.posts(1).await;
    rig.step().await;
    let posts = rig.posts(2).await;
    assert_eq!(posts.len(), 2);
    let seqs = |i: usize| -> Vec<u64> { parsed(&posts[i].2)["steps"].as_array().unwrap().iter().map(|s| s["seq"].as_u64().unwrap()).collect() };
    assert!(seqs(1).iter().all(|s| !seqs(0).contains(s)), "the dropped batch is not repeated");
    assert_eq!(first.len(), 1);
    assert_eq!(parsed(&posts[1].2)["dropped"].as_u64(), Some(seqs(0).len() as u64), "the gap is reported");
}

/// N2 review M7: a dropped batch that itself reported a gap gives that gap back with its own
/// steps, so the next batch that lands reports every step lost, not only the last batch's. Both
/// ways a batch is dropped at once: refused for good (403) and no route (404).
#[tokio::test]
async fn a_dropped_batch_keeps_the_gap_it_carried() {
    for refusal in [403, 404] {
        let mut rig = Rig::new(&audited()).await;
        rig.nc.script_audit(&[refusal, refusal, 200]);
        let steps = |posts: &[(String, String, Vec<u8>)], i: usize| parsed(&posts[i].2)["steps"].as_array().unwrap().len() as u64;
        rig.step().await;
        let posts = rig.posts(1).await;
        assert_eq!(parsed(&posts[0].2)["dropped"], 0);
        rig.step().await;
        let posts = rig.posts(2).await;
        assert_eq!(parsed(&posts[1].2)["dropped"].as_u64(), Some(steps(&posts, 0)), "{refusal}: the first batch's gap");
        rig.step().await;
        let posts = rig.posts(3).await;
        assert_eq!(posts.len(), 3, "{refusal}");
        assert_eq!(
            parsed(&posts[2].2)["dropped"].as_u64(),
            Some(steps(&posts, 0) + steps(&posts, 1)),
            "{refusal}: the gap the second batch carried was lost with it"
        );
    }
}

#[tokio::test]
async fn steps_off_or_no_route_posts_nothing() {
    for settings in [StepSettings { enabled: false, ..audited() }, StepSettings { audit_route: None, ..audited() }] {
        let mut rig = Rig::new(&settings).await;
        rig.step().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(rig.nc.audit_posts().is_empty());
    }
}

// ---- the blob gate ---------------------------------------------------------------------------

#[tokio::test]
async fn no_checkpoint_while_a_blob_reference_is_unresolved() {
    let nc = FakeNextcloud::start(FILE_BYTES, FILE_ETAG, None, None).await;
    let service = Arc::new(FakeService::with_steps());
    service.set_unresolved(2);
    let relay = MemRelay::new();
    let hub = relay.connect(craft_live_worker::SERVICE_UID, "service", true);
    let clock = clock();
    let mut room = Room::open_with(service.clone(), hub, files_for(&nc), clock.clone()).await.expect("room opens");
    let mut alice = Window::join(&relay, "alice", FILE_BYTES);
    for _ in 0..8 {
        room.step().await;
        alice.pump();
    }
    alice.type_text("edited");
    for _ in 0..60 {
        clock.0.fetch_add(1_000, Ordering::SeqCst);
        alice.pump();
        room.step().await;
    }
    assert!(nc.puts().is_empty(), "the file was written with a reference unresolved");
    assert!(alice.saved().is_none(), "a checkpoint went out: the room announced a save");
    assert!(room.blob_waits() > 0, "the worker did not say it waited");

    // The app resolved them: the held-back save goes out, with the edit.
    service.set_unresolved(0);
    for _ in 0..60 {
        clock.0.fetch_add(1_000, Ordering::SeqCst);
        alice.pump();
        room.step().await;
        if !nc.puts().is_empty() {
            break;
        }
    }
    assert_eq!(nc.puts().len(), 1);
    assert_eq!(nc.puts()[0].1, b"edited");
}

// ---- flushing the audit ----------------------------------------------------------------------

/// A window of 60 s: only a flush sends the batch.
fn slow() -> StepSettings {
    StepSettings { audit_timing: AuditTiming { batch_wait_ms: 60_000, ..quick() }, ..StepSettings::default() }
}

#[tokio::test]
async fn the_audit_is_flushed_before_the_room_is_closed() {
    let mut rig = Rig::new(&slow()).await;
    rig.step().await;
    assert!(rig.nc.audit_posts().is_empty(), "the batch is still waiting in its window");
    // Everyone leaves; after the grace the worker closes the room (the stub then refuses audit posts).
    rig.alice.leave(&rig.relay);
    for _ in 0..40 {
        rig.clock.0.fetch_add(1_000, Ordering::SeqCst);
        if rig.room.step().await == Flow::Done {
            break;
        }
    }
    assert_eq!(rig.nc.closes(), 1, "the room closed");
    assert!(!rig.nc.audit_posts().is_empty(), "the step was posted before the close");
    assert_eq!(rig.nc.late_audit_posts(), 0, "nothing came after the grant was gone");
}

/// N2 review M7, the last drop path: a batch that carried a gap is given up while flushing (the
/// app answers 503 until the final tries run out). The next batch that lands reports both the
/// gap and the given-up batch's own steps.
#[tokio::test]
async fn a_batch_given_up_while_flushing_keeps_the_gap_it_carried() {
    let mut rig = Rig::new(&slow()).await;
    rig.nc.script_audit(&[403, 503, 503, 503, 200]);
    let steps = |posts: &[(String, String, Vec<u8>)], i: usize| parsed(&posts[i].2)["steps"].as_array().unwrap().len() as u64;
    rig.step().await;
    flush_audits(Duration::from_secs(5)).await;
    assert_eq!(rig.nc.audit_posts().len(), 1, "the first batch, refused for good");
    rig.step().await;
    flush_audits(Duration::from_secs(10)).await;
    let posts = rig.nc.audit_posts();
    assert_eq!(posts.len(), 4, "the second batch, tried until the final tries ran out");
    assert_eq!(parsed(&posts[1].2)["dropped"].as_u64(), Some(steps(&posts, 0)));
    rig.step().await;
    flush_audits(Duration::from_secs(5)).await;
    let posts = rig.posts(5).await;
    assert_eq!(posts.len(), 5);
    assert_eq!(parsed(&posts[4].2)["dropped"].as_u64(), Some(steps(&posts, 0) + steps(&posts, 1)), "the gap the given-up batch carried was lost");
}

#[tokio::test]
async fn the_shutdown_flush_sends_every_rooms_batch() {
    let mut rig = Rig::new(&slow()).await;
    rig.step().await;
    assert!(rig.nc.audit_posts().is_empty());
    flush_audits(Duration::from_secs(5)).await;
    let posts = rig.nc.audit_posts();
    assert_eq!(posts.len(), 1, "flushed at once, not after the window");
    assert_eq!(parsed(&posts[0].2)["steps"][0]["user"], "alice");
}

#[tokio::test]
async fn a_room_with_unsaved_edits_and_unresolved_blobs_is_never_closed_at_the_app() {
    let nc = FakeNextcloud::start(FILE_BYTES, FILE_ETAG, None, None).await;
    let service = Arc::new(FakeService::with_steps());
    service.set_unresolved(1);
    let relay = MemRelay::new();
    let hub = relay.connect(craft_live_worker::SERVICE_UID, "service", true);
    let clock = clock();
    let mut room = Room::open_with(service.clone(), hub, files_for(&nc), clock.clone()).await.expect("room opens");
    let mut alice = Window::join(&relay, "alice", FILE_BYTES);
    for _ in 0..8 {
        room.step().await;
        alice.pump();
    }
    alice.type_text("edited");
    for _ in 0..4 {
        clock.0.fetch_add(1_000, Ordering::SeqCst);
        alice.pump();
        room.step().await;
    }
    alice.leave(&relay);
    let mut done = false;
    for _ in 0..200 {
        clock.0.fetch_add(1_000, Ordering::SeqCst);
        if room.step().await == Flow::Done {
            done = true;
            break;
        }
        assert!(blob_waiting_rooms() >= 1, "the room is counted as waiting");
    }
    assert!(done, "the worker leaves the room after the give-up");
    assert_eq!(nc.closes(), 0, "the room was closed at the app with edits unsaved");
    assert!(nc.puts().is_empty());
}
