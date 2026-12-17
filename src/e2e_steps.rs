//! End-to-end tests of exclusive steps on the relay (step lane R2): the `doc/step` lock, its
//! lease and single-shot fence, staging (section 15's three guarantees), the room's step terms,
//! the strict schema rule, the kill switch, and that a client from before steps keeps working and
//! never hears a step code. Raw wire, against a real relay and a throwaway Valkey in
//! `REVIEW_VALKEY_URL`; ignored without it.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt;
use rust_socketio::asynchronous::{Client, ClientBuilder};
use rust_socketio::{Payload, TransportType};
use serde_json::{Value, json};
use socketioxide::SocketIo;
use tokio::sync::Mutex;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

use crate::bus::Bus;
use crate::e2e_reconnect::{SECRET, now, unique_room};
use crate::steps::StepConfig;
use crate::test_text::Replica;
use crate::token::{PERMISSION_READ, PERMISSION_STEP, PERMISSION_UPDATE, sign_perm_at};
use crate::{Relay, on_connect};

const STEP: &str = craft_collab::STEP_SCOPE;
const SCHEMA: &str = "wordcraft/2_x1";
const EDIT: u32 = PERMISSION_READ | PERMISSION_UPDATE;
const EDIT_STEP: u32 = EDIT | PERMISSION_STEP;

struct Harness {
    relay: Arc<Relay>,
    url: String,
}

/// A relay with these step settings, on the Valkey at `valkey` (`REVIEW_VALKEY_URL` unless a
/// test puts something in between).
async fn start_on(valkey: &str, steps: StepConfig) -> Harness {
    let mut bus = Bus::connect(valkey).await.expect("valkey");
    bus.check_writable().await.expect("writable");
    let relay = Arc::new(Relay {
        text_cap: crate::DEFAULT_TEXT_BYTES,
        service_uid: "craft_office".to_owned(),
        secret: SECRET.to_vec(),
        bus: Mutex::new(bus),
        rooms: Mutex::new(Default::default()),
        gates: Default::default(),
        room_grace: crate::ROOM_GRACE,
        steps,
        step_loops: Default::default(),
        live_builds: Default::default(),
        io: Default::default(),
    });
    let (layer, io): (_, SocketIo) = crate::sized(SocketIo::builder(), crate::DEFAULT_TEXT_BYTES).with_state(relay.clone()).build_layer();
    io.ns("/", on_connect);
    let _ = relay.io.set(io.clone());
    let app = axum::Router::new().layer(layer);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Harness { relay, url: format!("http://{addr}") }
}

async fn start_with(steps: StepConfig) -> Option<Harness> {
    let valkey = std::env::var("REVIEW_VALKEY_URL").ok()?;
    Some(start_on(&valkey, steps).await)
}

async fn start() -> Option<Harness> {
    start_with(StepConfig::default()).await
}

/// Who connects, and how.
struct Who<'a> {
    pid: &'a str,
    uid: &'a str,
    perm: u32,
    caps: &'a [&'a str],
    schema: Option<&'a str>,
}

/// An editor with steps: the step right, `caps: ["steps"]`, the room's schema.
fn editor(pid: &str) -> Who<'_> {
    Who { pid, uid: pid, perm: EDIT_STEP, caps: &["steps"], schema: Some(SCHEMA) }
}

/// The document service that saves steps.
fn saver() -> Who<'static> {
    Who { pid: "svc", uid: "craft_office", perm: EDIT, caps: &["step"], schema: Some(SCHEMA) }
}

/// An editor on a build from before steps: no caps, no schema.
fn old(pid: &str) -> Who<'_> {
    Who { pid, uid: pid, perm: EDIT, caps: &[], schema: None }
}

/// One socket speaking the wire directly.
struct Wire {
    client: Client,
    heard: UnboundedReceiver<(String, Value)>,
    joined: Value,
}

const EVENTS: [&str; 13] = [
    "saved_ack",
    "op",
    "lock_granted",
    "lock_denied",
    "lock_released",
    "lock_lost",
    "presence_lock",
    "error",
    "joined",
    "room_caps",
    "ephemeral",
    "text_ops",
    "presence",
];

impl Wire {
    async fn connect(url: &str, room: &str, who: Who<'_>) -> Wire {
        Wire::try_connect(url, room, who).await.expect("joins")
    }

    /// Connect, and the `joined` message; or the error the relay refused it with.
    async fn try_connect(url: &str, room: &str, who: Who<'_>) -> Result<Wire, Value> {
        let token = sign_perm_at(SECRET, room, who.uid, who.pid, who.perm, who.pid, now()).unwrap();
        let (tx, heard) = unbounded_channel();
        let mut builder = ClientBuilder::new(url.to_owned()).reconnect(false).transport_type(TransportType::Websocket);
        for event in EVENTS {
            let tx = tx.clone();
            builder = builder.on(event, move |payload, _| {
                let tx = tx.clone();
                async move {
                    if let Payload::Text(values) = payload {
                        for v in values {
                            let _ = tx.send((event.to_owned(), v));
                        }
                    }
                }
                .boxed()
            });
        }
        let mut auth = json!({ "token": token, "proto": craft_collab::PROTO });
        if let Some(schema) = who.schema {
            auth["schema"] = json!(schema);
        }
        if !who.caps.is_empty() {
            auth["caps"] = json!(who.caps);
        }
        let client = builder.auth(auth).connect().await.expect("connects");
        let mut wire = Wire { client, heard, joined: Value::Null };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            match tokio::time::timeout(left, wire.heard.recv()).await {
                Ok(Some((name, body))) if name == "joined" => {
                    wire.joined = body;
                    return Ok(wire);
                }
                Ok(Some((name, body))) if name == "error" => return Err(body),
                Ok(Some(_)) => {}
                _ => panic!("neither joined nor refused within ten seconds"),
            }
        }
    }

    async fn send(&self, event: &str, body: Value) {
        self.client.emit(event.to_owned(), body).await.expect("emits");
    }

    /// The next event named `event`, skipping others, within ten seconds.
    async fn next(&mut self, event: &str) -> Value {
        self.next_within(event, Duration::from_secs(10)).await.unwrap_or_else(|| panic!("no {event} within ten seconds"))
    }

    async fn next_within(&mut self, event: &str, d: Duration) -> Option<Value> {
        let deadline = tokio::time::Instant::now() + d;
        loop {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            match tokio::time::timeout(left, self.heard.recv()).await {
                Ok(Some((name, body))) if name == event => return Some(body),
                Ok(Some(_)) => {}
                _ => return None,
            }
        }
    }

    /// Everything heard for `d`, in order.
    async fn drain(&mut self, d: Duration) -> Vec<(String, Value)> {
        let deadline = tokio::time::Instant::now() + d;
        let mut out = Vec::new();
        while let Ok(Some(e)) = tokio::time::timeout(deadline.saturating_duration_since(tokio::time::Instant::now()), self.heard.recv()).await {
            out.push(e);
        }
        out
    }

    /// Ask for the step lock with `kind`.
    async fn ask(&self, kind: &str) {
        self.send("lock", json!({ "scope": STEP, "kind": kind })).await;
    }

    /// Ask for the step lock and return the grant.
    async fn take(&mut self) -> Value {
        self.ask("layout").await;
        self.next("lock_granted").await
    }

    async fn submit(&self, local: u64, params: Value) {
        self.send("submit", json!({ "local": local, "command": craft_collab::CRDT_TEXT, "params": params })).await;
    }

    async fn submit_step(&self, local: u64, params: Value, token: u64) {
        let fence = json!({ "scope": STEP, "token": token });
        self.send("submit", json!({ "local": local, "command": craft_collab::CRDT_TEXT, "params": params, "fence": fence })).await;
    }

    async fn stage(&self, grant: u64, n: u32, of: u32, bytes: &[u8]) {
        self.send("stage_part", json!({ "grant": grant, "n": n, "of": of, "bytes": craft_collab::update_to_wire(bytes) })).await;
    }

    async fn commit(&self, grant: u64, local: u64) {
        self.send("commit", json!({ "grant": grant, "local": local })).await;
    }
}

fn token_of(v: &Value) -> u64 {
    v["token"].as_u64().unwrap_or_else(|| panic!("no token in {v}"))
}

/// The yrs update a typed `text` makes, raw, and its `crdt.text` params.
fn update(r: &mut Replica, at: usize, text: &str) -> (Vec<u8>, Value) {
    let params = r.insert(at, text);
    let bytes = craft_collab::update_from_wire(params["ops"][0].as_str().unwrap()).unwrap();
    (bytes, params)
}

/// A room with the saver and two editors with steps.
async fn trio(h: &Harness, tag: &str) -> (String, Wire, Wire, Wire) {
    let room = unique_room(tag);
    let svc = Wire::connect(&h.url, &room, saver()).await;
    let a = Wire::connect(&h.url, &room, editor("alice")).await;
    let b = Wire::connect(&h.url, &room, editor("bob")).await;
    (room, svc, a, b)
}

async fn lease_holder(h: &Harness, room: &str) -> Option<String> {
    h.relay.bus.lock().await.current_holder(room, STEP).await.expect("the bus answers")
}

async fn room_step_token(h: &Harness, room: &str) -> Option<u64> {
    h.relay.rooms.lock().await.get(room).and_then(|r| r.step().map(|g| g.token))
}

/// The whole path: terms in `joined`, the grant with its lease, the presence with kind and
/// token, one fenced op marked with the token, the relay's own release (`done`, with the op's
/// seq), and a second op under the same token refused as `fenced`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_step_is_granted_ordered_once_and_released_by_the_relay() {
    let Some(h) = start().await else { return };
    let (room, _svc, mut a, mut b) = trio(&h, "step-once").await;
    let caps = &a.joined["step"];
    assert_eq!(caps["available"], true, "{caps}");
    assert_eq!(caps["lease_ms"], 10_000);
    assert_eq!(caps["max_bytes"], crate::steps::STEP_MAX_BYTES as u64);
    assert_eq!(caps["multipart"], true);
    assert_eq!(caps["max_total"], crate::max_staged_bytes(crate::DEFAULT_TEXT_BYTES) as u64, "the commit total is told (review M-6)");
    let granted = a.take().await;
    assert_eq!(granted["lease_ms"], 10_000, "{granted}");
    let token = token_of(&granted);
    let presence = b.next("presence_lock").await;
    assert_eq!((presence["scope"].as_str(), presence["holder"].as_str(), presence["kind"].as_str()), (Some(STEP), Some("alice"), Some("layout")));
    assert_eq!((token_of(&presence), presence["lease_ms"].as_u64()), (token, Some(10_000)));

    let mut text = Replica::seeded(1, "hello");
    a.submit_step(1, text.insert(0, "x"), token).await;
    for wire in [&mut a, &mut b] {
        let op = wire.next("op").await;
        assert_eq!(op["step"].as_u64(), Some(token), "{op}");
        let released = wire.next("lock_released").await;
        assert_eq!((released["scope"].as_str(), released["reason"].as_str()), (Some(STEP), Some("done")));
        assert_eq!(released["seq"], op["seq"]);
    }
    assert_eq!(lease_holder(&h, &room).await, None, "the relay gave the lease back");
    assert_eq!(room_step_token(&h, &room).await, None);

    a.submit_step(2, text.insert(0, "y"), token).await;
    let refused = a.next("error").await;
    assert_eq!((refused["code"].as_str(), refused["local"].as_u64()), (Some("fenced"), Some(2)), "a second op under one grant");
    assert!(b.next_within("op", Duration::from_millis(500)).await.is_none(), "the second op was ordered");

    // The step's op keeps its mark in a joiner's replay.
    let c = Wire::connect(&h.url, &room, editor("carol")).await;
    let mut c = c;
    let replayed = c.next("op").await;
    assert_eq!(replayed["step"].as_u64(), Some(token), "{replayed}");
}

/// The lease is short and nothing extends it: neither a refresh nor waiting. At its end the
/// relay releases the step (`timeout`) to everybody, the holder included, and an op sent after
/// is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_step_lease_is_not_extended_and_times_out() {
    let lease = Duration::from_millis(1_500);
    let Some(h) = start_with(StepConfig { lease, ..StepConfig::default() }).await else { return };
    let (room, _svc, mut a, mut b) = trio(&h, "step-timeout").await;
    let granted = a.take().await;
    assert_eq!(granted["lease_ms"], 1_500);
    let token = token_of(&granted);
    tokio::time::sleep(Duration::from_millis(500)).await;
    a.send("refresh", json!({ "scope": STEP, "token": token })).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let left = h.relay.bus.lock().await.lease_left_ms(&room, STEP).await.expect("still held");
    assert!(left <= 900, "the refresh extended the lease: {left} ms left");
    for wire in [&mut a, &mut b] {
        let released = wire.next("lock_released").await;
        assert_eq!((released["scope"].as_str(), released["reason"].as_str()), (Some(STEP), Some("timeout")), "{released}");
    }
    assert_eq!(room_step_token(&h, &room).await, None);
    let mut text = Replica::seeded(1, "hello");
    a.submit_step(1, text.insert(0, "late"), token).await;
    assert_eq!(a.next("error").await["code"], "fenced");
    assert!(b.next_within("op", Duration::from_millis(500)).await.is_none());
}

/// One connection's lock messages are handled, and answered, in the order it sent them (review
/// INT J-1): `lock`, `unlock`, `lock` sent back to back are answered grant, release (the first
/// grant, named by its token for a step), grant, never with the second request answered first.
/// A client counts on it to tell the answer to a request it gave up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn lock_messages_are_answered_in_the_order_sent() {
    let Some(h) = start().await else { return };
    let (_room, _svc, mut a, _b) = trio(&h, "lock-order").await;
    let lock_events = |heard: Vec<(String, Value)>| -> Vec<(String, Value)> {
        heard.into_iter().filter(|(name, _)| name.starts_with("lock_") || name == "error").collect()
    };
    let rounds = [(STEP, 3), ("part/7", 20)];
    for (scope, times) in rounds {
        for round in 0..times {
            let ask = if scope == STEP { json!({ "scope": STEP, "kind": "layout" }) } else { json!({ "scope": scope }) };
            a.send("lock", ask.clone()).await;
            a.send("unlock", json!({ "scope": scope })).await;
            a.send("lock", ask).await;
            let mut heard = Vec::new();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            while heard.len() < 3 && tokio::time::Instant::now() < deadline {
                heard.extend(lock_events(a.drain(Duration::from_millis(100)).await));
            }
            let names: Vec<&str> = heard.iter().map(|(n, _)| n.as_str()).collect();
            assert_eq!(names, ["lock_granted", "lock_released", "lock_granted"], "{scope} round {round}: {heard:?}");
            let (first, second) = (token_of(&heard[0].1), token_of(&heard[2].1));
            assert!(second > first, "{scope} round {round}: {heard:?}");
            assert_eq!(heard[1].1["reason"], "unlocked");
            if scope == STEP {
                assert_eq!(heard[1].1["token"], first, "the release names the first grant: {heard:?}");
            }
            a.send("unlock", json!({ "scope": scope, "token": second })).await;
            let released = a.next("lock_released").await;
            assert_eq!(released["scope"], scope);
        }
    }
}

/// The long lease only when the request says `slow: true`, never chosen by `kind` (one kind
/// serves slow and quick commands alike): the same kind gets 10 s without the flag, with
/// `slow: false`, or with a `slow` that is not `true`, and 30 s with it. The grant, the presence
/// and the bus lease all say so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_slow_step_gets_the_long_lease() {
    let Some(h) = start().await else { return };
    let (room, _svc, mut a, mut b) = trio(&h, "step-slow").await;
    let asks = [
        (json!({ "scope": STEP, "kind": "refs" }), 10_000_i64),
        (json!({ "scope": STEP, "kind": "refs", "slow": true }), 30_000),
        (json!({ "scope": STEP, "kind": "refs", "slow": false }), 10_000),
        (json!({ "scope": STEP, "kind": "refs", "slow": "true" }), 10_000),
        (json!({ "scope": STEP, "kind": "layout", "slow": true }), 30_000),
    ];
    for (ask, lease) in asks {
        a.send("lock", ask.clone()).await;
        let granted = a.next("lock_granted").await;
        assert_eq!(granted["lease_ms"], lease, "{ask}");
        assert_eq!(b.next("presence_lock").await["lease_ms"], lease, "{ask}");
        let left = h.relay.bus.lock().await.lease_left_ms(&room, STEP).await.expect("held");
        assert!(left > lease - 2_000 && left <= lease, "{ask}: the bus lease has {left} ms left");
        a.send("unlock", json!({ "scope": STEP, "token": token_of(&granted) })).await;
        let released = b.next("lock_released").await;
        assert_eq!(released["reason"], "unlocked");
        assert_eq!(released["token"], granted["token"], "an unlocked step's release names its grant");
    }
}

/// Steps run one after another: a second request is denied while one runs, and granted once
/// the relay released the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn steps_run_one_after_another() {
    let Some(h) = start().await else { return };
    let (_room, _svc, mut a, mut b) = trio(&h, "step-queue").await;
    let token = token_of(&a.take().await);
    b.ask("table").await;
    assert_eq!(b.next("lock_denied").await["holder"], "alice");
    let mut text = Replica::seeded(1, "hello");
    a.submit_step(1, text.insert(0, "x"), token).await;
    assert_eq!(b.next("lock_released").await["reason"], "done");
    let second = token_of(&b.take().await);
    assert!(second > token);
}

/// Staged parts (section 15.2): never broadcast, ordered, retained or replayed before their
/// commit, while the room goes on (another editor's typing is ordered meanwhile, and a joiner
/// sees nothing of them); at the commit, one op carrying the step's token whose update is the
/// parts in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn staged_parts_are_never_seen_before_their_commit() {
    let Some(h) = start().await else { return };
    let (room, _svc, mut a, mut b) = trio(&h, "stage-hidden").await;
    let token = token_of(&a.take().await);
    b.next("presence_lock").await;
    let mut text = Replica::seeded(1, "hello");
    let (whole, _) = update(&mut text, 0, "a much longer change that goes in parts");
    let thirds = whole.len().div_ceil(3);
    let parts: Vec<&[u8]> = whole.chunks(thirds).collect();
    assert_eq!(parts.len(), 3);
    a.stage(token, 1, 3, parts[0]).await;
    a.stage(token, 2, 3, parts[1]).await;

    // Bob types meanwhile: ordered, and the only op anybody hears.
    let seq_before = h.relay.rooms.lock().await.get(&room).unwrap().seq();
    let mut bobs = Replica::seeded(2, "hello");
    b.submit(1, bobs.insert(5, "!")).await;
    let Some(bob_op) = b.next_within("op", Duration::from_secs(10)).await else {
        panic!("bob's op was not ordered; bob heard {:?}", b.drain(Duration::from_millis(200)).await);
    };
    assert_eq!(bob_op["seq"].as_u64(), Some(seq_before + 1), "a part took a sequence number");
    let heard = a.drain(Duration::from_millis(500)).await;
    assert!(heard.iter().filter(|(e, _)| e == "op").all(|(_, v)| v["origin"] == "bob"), "{heard:?}");
    {
        let rooms = h.relay.rooms.lock().await;
        let r = rooms.get(&room).unwrap();
        assert_eq!(r.step().unwrap().staged_bytes(), parts[0].len() + parts[1].len());
        let retained: usize = r.texts().values().map(|log| log.ops().len()).sum();
        assert_eq!(retained, 1, "only bob's op is retained for joiners or a checkpoint");
        assert_eq!(r.since(0).map(|ops| ops.len()), Some(1), "only bob's op is in the history");
    }
    let mut carol = Wire::connect(&h.url, &room, editor("carol")).await;
    let caught: Vec<Value> =
        carol.drain(Duration::from_millis(500)).await.into_iter().filter(|(e, _)| e == "op" || e == "text_ops").map(|(_, v)| v).collect();
    assert!(caught.len() == 1 && caught[0]["origin"] == "bob", "a joiner saw {caught:?}");

    a.stage(token, 3, 3, parts[2]).await;
    a.commit(token, 9).await;
    let Some(op) = b.next_within("op", Duration::from_secs(10)).await else {
        panic!("the commit was not ordered; alice heard {:?}", a.drain(Duration::from_millis(200)).await);
    };
    assert_eq!((op["step"].as_u64(), op["origin"].as_str(), op["local"].as_u64()), (Some(token), Some("alice"), Some(9)), "{op}");
    let ordered = craft_collab::update_from_wire(op["params"]["ops"][0].as_str().unwrap()).unwrap();
    assert_eq!(ordered, whole, "the parts in order are the update");
    assert_eq!(b.next("lock_released").await["reason"], "done");
    let mut seen = Replica::seeded(3, "hello");
    seen.apply(&[bob_op["params"]["ops"][0].clone(), op["params"]["ops"][0].clone()]);
    assert_eq!(seen.render(), "a much longer change that goes in partshello!");
}

/// Staged parts go at every end of their grant (section 15.1): the holder giving it back, the
/// lease running out, and the holder's link closing; a commit after any of them orders nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn staged_parts_go_at_every_end_of_their_grant() {
    let lease = Duration::from_millis(1_200);
    let Some(h) = start_with(StepConfig { lease, ..StepConfig::default() }).await else { return };
    let (room, _svc, mut a, mut b) = trio(&h, "stage-ends").await;
    let mut text = Replica::seeded(1, "hello");
    let (whole, _) = update(&mut text, 0, "parts");
    let (one, two) = whole.split_at(whole.len() / 2);

    // Given back.
    let token = token_of(&a.take().await);
    a.stage(token, 1, 2, one).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(h.relay.rooms.lock().await.get(&room).unwrap().step().unwrap().has_staged());
    a.send("unlock", json!({ "scope": STEP, "token": token })).await;
    let released = b.next("lock_released").await;
    assert_eq!(released["reason"], "unlocked");
    assert_eq!(released["token"], token, "the release names the grant given back");
    assert_eq!(room_step_token(&h, &room).await, None, "the grant and its parts are gone");
    a.stage(token, 2, 2, two).await;
    assert_eq!(a.next("error").await["code"], "stage_grant_ended");
    a.commit(token, 1).await;
    let refused = a.next("error").await;
    assert_eq!((refused["code"].as_str(), refused["local"].as_u64()), (Some("stage_grant_ended"), Some(1)));

    // The lease ran out.
    let token = token_of(&a.take().await);
    a.stage(token, 1, 2, one).await;
    assert_eq!(b.next("lock_released").await["reason"], "timeout");
    assert_eq!(room_step_token(&h, &room).await, None);
    a.stage(token, 2, 2, two).await;
    assert_eq!(a.next("error").await["code"], "stage_grant_ended");
    a.commit(token, 2).await;
    assert_eq!(a.next("error").await["code"], "stage_grant_ended");

    // A new grant starts with nothing staged: the old grant's parts do not carry over.
    let token = token_of(&a.take().await);
    a.commit(token, 3).await;
    assert_eq!(a.next("error").await["code"], "stage_incomplete");
    a.send("unlock", json!({ "scope": STEP, "token": token })).await;
    b.next("lock_released").await;

    // The holder's link closed.
    let token = token_of(&a.take().await);
    a.stage(token, 1, 2, one).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    a.client.disconnect().await.expect("disconnects");
    let released = b.next("lock_released").await;
    assert_eq!((released["scope"].as_str(), released["reason"].as_str()), (Some(STEP), Some("left")));
    assert_eq!(room_step_token(&h, &room).await, None);
    assert_eq!(lease_holder(&h, &room).await, None);
    assert!(b.next_within("op", Duration::from_millis(500)).await.is_none(), "a part was ordered");
}

/// The link that staged closes while the peer stays in the room on another connection (a
/// reconnect before the old socket is reaped): the parts go with that link all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn staged_parts_go_with_the_link_that_sent_them() {
    let Some(h) = start().await else { return };
    let (room, _svc, mut a, _b) = trio(&h, "stage-link").await;
    let second = Wire::connect(&h.url, &room, editor("alice")).await;
    let token = token_of(&a.take().await);
    let mut text = Replica::seeded(1, "hello");
    let (whole, _) = update(&mut text, 0, "parts");
    a.stage(token, 1, 2, &whole[..2]).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(h.relay.rooms.lock().await.get(&room).unwrap().step().unwrap().has_staged());
    a.client.disconnect().await.expect("disconnects");
    tokio::time::sleep(Duration::from_millis(300)).await;
    let rooms = h.relay.rooms.lock().await;
    let grant = rooms.get(&room).unwrap().step().expect("alice is still in the room and holds the step");
    assert!(!grant.has_staged(), "the parts outlived the link that sent them");
    drop(second);
}

/// A commit under a grant that ended, or was fenced out by a newer grant to somebody else, is
/// refused (section 15.3), and so is a part; nothing is ordered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_commit_under_an_ended_or_fenced_out_grant_is_refused() {
    let Some(h) = start().await else { return };
    let (_room, _svc, mut a, mut b) = trio(&h, "stage-fenced").await;
    let mut text = Replica::seeded(1, "hello");
    let (whole, _) = update(&mut text, 0, "parts");
    let old = token_of(&a.take().await);
    a.stage(old, 1, 1, &whole).await;
    a.send("unlock", json!({ "scope": STEP, "token": old })).await;
    b.next("lock_released").await;
    let newer = token_of(&b.take().await);
    assert!(newer > old);
    a.stage(old, 1, 1, &whole).await;
    let refused = a.next("error").await;
    assert_eq!((refused["code"].as_str(), refused["scope"].as_str()), (Some("stage_grant_ended"), Some(STEP)));
    a.commit(old, 4).await;
    assert_eq!(a.next("error").await["code"], "stage_grant_ended");
    // Not alice's under the newer token either.
    a.commit(newer, 5).await;
    assert_eq!(a.next("error").await["code"], "stage_grant_ended");
    assert!(b.next_within("op", Duration::from_millis(500)).await.is_none(), "something was ordered");
}

/// Parts and their commit sent back to back, many times over, are taken in the order sent:
/// socketioxide runs each event on its own task, and the relay must not let a commit overtake
/// the part before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn parts_and_their_commit_are_taken_in_the_order_sent() {
    let Some(h) = start().await else { return };
    let (_room, _svc, mut a, mut b) = trio(&h, "stage-order").await;
    let mut text = Replica::seeded(1, "hello");
    for round in 0..20u64 {
        let token = token_of(&a.take().await);
        let (whole, _) = update(&mut text, 0, "z");
        let parts: Vec<&[u8]> = whole.chunks(whole.len().div_ceil(4)).collect();
        let of = u32::try_from(parts.len()).unwrap();
        for (n, part) in (1..).zip(&parts) {
            a.stage(token, n, of, part).await;
        }
        a.commit(token, round).await;
        let Some(op) = b.next_within("op", Duration::from_secs(10)).await else {
            panic!("round {round}: the commit was not ordered; alice heard {:?}", a.drain(Duration::from_millis(200)).await);
        };
        assert_eq!(op["step"].as_u64(), Some(token));
        assert_eq!(b.next("lock_released").await["reason"], "done");
        a.next("lock_released").await;
    }
}

/// A part out of order, a part too large, and a commit before every part arrived are each
/// refused with their code, and drop what was staged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn bad_parts_are_refused_with_their_codes() {
    let Some(h) = start_with(StepConfig { max_bytes: 8, ..StepConfig::default() }).await else { return };
    let (room, _svc, mut a, _b) = trio(&h, "stage-bad").await;
    let token = token_of(&a.take().await);
    a.stage(token, 2, 3, &[1, 2]).await;
    assert_eq!(a.next("error").await["code"], "stage_order");
    a.stage(token, 1, 3, &[0; 9]).await;
    assert_eq!(a.next("error").await["code"], "stage_too_large");
    a.stage(token, 1, 2, &[1, 2]).await;
    a.commit(token, 1).await;
    assert_eq!(a.next("error").await["code"], "stage_incomplete");
    assert!(!h.relay.rooms.lock().await.get(&room).unwrap().step().unwrap().has_staged());
    a.send("stage_part", json!({ "grant": token, "n": 1, "of": 1, "bytes": "!!not base64!!" })).await;
    let refused = a.next("error").await;
    assert_eq!((refused["code"].as_str(), refused["scope"].as_str()), (Some("invalid"), Some(STEP)));
    // A step op past the cap in one submit.
    let mut text = Replica::seeded(1, "hello");
    a.submit_step(7, text.insert(0, "far more than eight bytes"), token).await;
    let refused = a.next("error").await;
    assert_eq!((refused["code"].as_str(), refused["local"].as_u64()), (Some("step_too_large"), Some(7)));
}

/// The room's terms: without a saver steps are unavailable (`no_saver`); a saver joining opens
/// them (`room_caps`), an older editor joining closes them (`old_peer`), and its leaving opens
/// them again. Only `steps` connections hear `room_caps`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn the_room_s_terms_follow_who_is_in_it() {
    let Some(h) = start().await else { return };
    let room = unique_room("step-terms");
    // An open family, so an older editor may still join it.
    let schema = Some("wordcraft/1_x1");
    let mut a = Wire::connect(&h.url, &room, Who { schema, ..editor("alice") }).await;
    assert_eq!((a.joined["step"]["available"].as_bool(), a.joined["step"]["reason"].as_str()), (Some(false), Some("no_saver")));
    a.ask("layout").await;
    let refused = a.next("error").await;
    assert_eq!(
        (refused["code"].as_str(), refused["reason"].as_str(), refused["scope"].as_str()),
        (Some("step_unavailable"), Some("no_saver"), Some(STEP))
    );

    let _svc = Wire::connect(&h.url, &room, Who { schema, ..saver() }).await;
    let caps = a.next("room_caps").await;
    assert_eq!(caps["step"]["available"], true, "{caps}");

    let o = Wire::connect(&h.url, &room, old("olga")).await;
    assert!(o.joined.get("step").is_none(), "an older client was told about steps: {}", o.joined);
    let caps = a.next("room_caps").await;
    assert_eq!((caps["step"]["available"].as_bool(), caps["step"]["reason"].as_str()), (Some(false), Some("old_peer")));
    a.ask("layout").await;
    assert_eq!(a.next("error").await["reason"], "old_peer");

    o.client.disconnect().await.expect("disconnects");
    assert_eq!(a.next("room_caps").await["step"]["available"], true);
    assert!(a.take().await["token"].as_u64().is_some());
}

/// A client from before steps keeps working beside them: it joins, edits and is ordered; it is
/// sent no step code, no `room_caps` and no `step` on its join; a step request from it gets an
/// error with no code (which it reads as advice, not a refused connection) and it stays
/// connected; it sees another editor's step as an ordinary lock and op.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn an_older_client_keeps_working_and_never_hears_a_step_code() {
    let Some(h) = start().await else { return };
    let room = unique_room("step-old");
    let schema = Some("wordcraft/1_x1");
    let _svc = Wire::connect(&h.url, &room, Who { schema, ..saver() }).await;
    let mut a = Wire::connect(&h.url, &room, Who { schema, ..editor("alice") }).await;
    let mut o = Wire::connect(&h.url, &room, old("olga")).await;
    assert!(o.joined.get("step").is_none());
    assert_eq!(a.next("room_caps").await["step"]["reason"], "old_peer");

    // Asking for the step scope by name (it never would): advice, no code, still connected.
    o.ask("layout").await;
    let advice = o.next("error").await;
    assert!(advice.get("code").is_none(), "an older client was sent a code: {advice}");
    assert!(advice.get("scope").is_none(), "{advice}");
    // A staged part or a commit from it is dropped unanswered.
    o.stage(1, 1, 1, &[1]).await;
    o.commit(1, 1).await;

    // It edits as before.
    let mut text = Replica::seeded(9, "hello");
    o.submit(1, text.insert(5, "?")).await;
    let op = o.next("op").await;
    assert_eq!((op["origin"].as_str(), op["local"].as_u64()), (Some("olga"), Some(1)));
    assert!(op.get("step").is_none());
    assert_eq!(a.next("op").await["origin"], "olga");

    // The room's terms are never sent to it, nor any step code, whatever happens.
    let heard = o.drain(Duration::from_millis(500)).await;
    for (event, body) in &heard {
        assert_ne!(event, "room_caps", "{body}");
        if event == "error" {
            assert!(body.get("code").is_none_or(|c| !craft_collab::proto::is_step_refusal(c.as_str().unwrap_or(""))), "{body}");
        }
    }
    assert!(o.client.emit("alive", json!({})).await.is_ok(), "still connected");
    o.submit(2, text.insert(0, ">")).await;
    assert_eq!(o.next("op").await["local"], 2);
}

/// An older client in a room where steps run (an open family, joined before any step client
/// made the room step-capable): it sees the step's lock and op as an ordinary lock and op, and
/// its edits during the step are ordered (the relay never refuses other peers' ops during a
/// step, design 2.5).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn an_older_reader_sees_a_step_as_an_ordinary_lock_and_op() {
    let Some(h) = start().await else { return };
    let (room, _svc, mut a, _b) = trio(&h, "step-old-reader").await;
    // A reader from before steps that names the room's schema (a strict room refuses one that
    // does not): read-only, so it pauses nothing and steps stay available.
    let mut r = Wire::connect(&h.url, &room, Who { perm: PERMISSION_READ, caps: &[], ..editor("rita") }).await;
    assert!(r.joined.get("step").is_none());
    let token = token_of(&a.take().await);
    let presence = r.next("presence_lock").await;
    assert_eq!(presence["scope"], STEP);
    let mut text = Replica::seeded(1, "hello");
    a.submit_step(1, text.insert(0, "x"), token).await;
    assert_eq!(r.next("op").await["step"].as_u64(), Some(token));
    assert_eq!(r.next("lock_released").await["reason"], "done");
}

/// The schema rule on the wire (review C-1, I-2): a room pinned to a WordCraft build admits a
/// join that names no schema, and one naming the bare family; one naming another family
/// (`wordcraft/1`) or another build of the family is refused (`schema`, disconnected), the
/// latter told to reload; the pinned schema enters.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_strict_room_refuses_another_family_and_admits_the_rest() {
    let Some(h) = start().await else { return };
    let (room, _svc, _a, _b) = trio(&h, "step-strict").await;
    let refused = Wire::try_connect(&h.url, &room, Who { caps: &[], ..old("olga") }.with_schema("wordcraft/1")).await.err().expect("refused");
    assert_eq!(refused["code"], "schema", "{refused}");
    assert!(Wire::try_connect(&h.url, &room, Who { caps: &[], ..old("olga") }.with_schema(SCHEMA)).await.is_ok());
    assert!(Wire::try_connect(&h.url, &room, old("nils")).await.is_ok(), "a join naming no schema is admitted");
    let refused = Wire::try_connect(&h.url, &room, Who { caps: &[], ..old("xavi") }.with_schema("wordcraft/2_x9")).await.err().expect("refused");
    assert_eq!(refused["code"], "schema", "{refused}");
    assert!(refused["detail"].as_str().is_some_and(|d| d.contains("Reload the page")), "{refused}");
    assert!(Wire::try_connect(&h.url, &room, Who { caps: &[], ..old("bea") }.with_schema(BARE)).await.is_ok(), "the bare family");
}

const X3: &str = "wordcraft/2_x3";
/// The bare family: a client that names no live build.
const BARE: &str = "wordcraft/2";

fn step_terms(v: &Value) -> (Option<bool>, Option<&str>) {
    (v["step"]["available"].as_bool(), v["step"]["reason"].as_str())
}

/// The production document worker (no schema, no caps) joins a room that a new web editor
/// pinned to `wordcraft/2_x3`: it is admitted, saves (`saved` is acknowledged), and steps stay
/// off with a reason (`no_saver`: it names no `step` capability).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_worker_naming_no_schema_joins_a_pinned_room_saves_and_steps_stay_off() {
    let Some(h) = start().await else { return };
    let room = unique_room("step-oldworker");
    let mut a = Wire::connect(&h.url, &room, Who { schema: Some(X3), ..editor("alice") }).await;
    let worker = Who { pid: "svc", uid: "craft_office", perm: EDIT, caps: &[], schema: None };
    let mut svc = Wire::connect(&h.url, &room, worker).await;
    let mut text = Replica::seeded(1, "hello");
    a.submit(1, text.insert(5, "!")).await;
    let seq = a.next("op").await["seq"].as_u64().expect("seq");
    // The saver checkpoints (a snapshot op right after the edit) and reports the save.
    assert_eq!(svc.next("op").await["seq"].as_u64(), Some(seq), "the worker hears the edit");
    svc.submit(1, text.snapshot()).await;
    assert_eq!(svc.next("op").await["seq"].as_u64(), Some(seq + 1));
    svc.send("saved", json!({ "seq": seq })).await;
    assert_eq!(svc.next("saved_ack").await["seq"].as_u64(), Some(seq), "the room is saved");
    let b = Wire::connect(&h.url, &room, Who { schema: Some(X3), ..editor("bob") }).await;
    assert_eq!(step_terms(&b.joined), (Some(false), Some("no_saver")));
    a.ask("layout").await;
    let refused = a.next("error").await;
    assert_eq!((refused["code"].as_str(), refused["reason"].as_str()), (Some("step_unavailable"), Some("no_saver")));
}

/// A no-schema editor (an old tab or the desktop) enters a pinned room with a step-capable
/// saver: admitted, steps go off (`old_peer`), and come back when it leaves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_schemaless_editor_in_a_pinned_room_turns_steps_off_until_it_leaves() {
    let Some(h) = start().await else { return };
    let room = unique_room("step-oldeditor");
    let _svc = Wire::connect(&h.url, &room, Who { schema: Some(X3), ..saver() }).await;
    let mut a = Wire::connect(&h.url, &room, Who { schema: Some(X3), ..editor("alice") }).await;
    assert_eq!(step_terms(&a.joined), (Some(true), None), "all x3 with a step-capable saver");
    let o = Wire::connect(&h.url, &room, old("olga")).await;
    assert!(o.joined.get("step").is_none());
    let caps = a.next("room_caps").await;
    assert_eq!((caps["step"]["available"].as_bool(), caps["step"]["reason"].as_str()), (Some(false), Some("old_peer")));
    a.ask("layout").await;
    assert_eq!(a.next("error").await["reason"], "old_peer");
    o.client.disconnect().await.expect("disconnects");
    assert_eq!(a.next("room_caps").await["step"]["available"], true);
    assert!(a.take().await["token"].as_u64().is_some());
}

/// A bare-family editor joins a `_x3` room: it names no build, so it is admitted, but steps
/// need the identical full string, so they go off (`old_peer`) for everybody until it leaves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_bare_family_editor_is_admitted_and_turns_steps_off() {
    let Some(h) = start().await else { return };
    let room = unique_room("step-x4");
    let _svc = Wire::connect(&h.url, &room, Who { schema: Some(X3), ..saver() }).await;
    let mut a = Wire::connect(&h.url, &room, Who { schema: Some(X3), ..editor("alice") }).await;
    assert_eq!(step_terms(&a.joined), (Some(true), None));
    let b = Wire::connect(&h.url, &room, Who { schema: Some(BARE), ..editor("bob") }).await;
    assert_eq!(step_terms(&b.joined), (Some(false), Some("old_peer")));
    let caps = a.next("room_caps").await;
    assert_eq!((caps["step"]["available"].as_bool(), caps["step"]["reason"].as_str()), (Some(false), Some("old_peer")));
    a.ask("layout").await;
    assert_eq!(a.next("error").await["reason"], "old_peer");
    b.client.disconnect().await.expect("disconnects");
    assert_eq!(a.next("room_caps").await["step"]["available"], true);
    assert!(a.take().await["token"].as_u64().is_some());
}

/// Another family is still refused: `wordcraft/1` into a `wordcraft/2` room.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn another_family_is_still_refused() {
    let Some(h) = start().await else { return };
    let room = unique_room("step-family");
    let _a = Wire::connect(&h.url, &room, Who { schema: Some(X3), ..editor("alice") }).await;
    let refused = Wire::try_connect(&h.url, &room, Who { schema: Some("wordcraft/1"), ..editor("bob") }).await.err().expect("refused");
    assert_eq!(refused["code"], "schema", "{refused}");
}

impl<'a> Who<'a> {
    fn with_schema(self, schema: &'a str) -> Who<'a> {
        Who { schema: Some(schema), ..self }
    }
}

/// Rights: an editor without the step bit is told `no_right` and refused `step_no_right`; a
/// reader is refused `step_read_only`. Both with the scope.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_step_needs_the_step_right_and_the_edit_right() {
    let Some(h) = start().await else { return };
    let (room, _svc, _a, _b) = trio(&h, "step-right").await;
    let mut e = Wire::connect(&h.url, &room, Who { perm: EDIT, ..editor("ed") }).await;
    assert_eq!((e.joined["step"]["available"].as_bool(), e.joined["step"]["reason"].as_str()), (Some(false), Some("no_right")));
    e.ask("layout").await;
    let refused = e.next("error").await;
    assert_eq!(
        (refused["code"].as_str(), refused["reason"].as_str(), refused["scope"].as_str()),
        (Some("step_no_right"), Some("no_right"), Some(STEP))
    );
    let mut r = Wire::connect(&h.url, &room, Who { perm: PERMISSION_READ | PERMISSION_STEP, ..editor("rita") }).await;
    assert_eq!(r.joined["step"]["reason"], "no_right");
    r.ask("layout").await;
    let refused = r.next("error").await;
    assert_eq!((refused["code"].as_str(), refused["scope"].as_str()), (Some("step_read_only"), Some(STEP)));
    assert_eq!(lease_holder(&h, &room).await, None);
}

/// The kill switch: off, every room reports steps off and every request is refused
/// (`step_unavailable` / `off`); ordinary locks and edits go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn the_kill_switch_turns_every_step_away() {
    let Some(h) = start_with(StepConfig::from_env_value("off")).await else { return };
    let (room, _svc, mut a, mut b) = trio(&h, "step-off").await;
    assert_eq!((a.joined["step"]["available"].as_bool(), a.joined["step"]["reason"].as_str()), (Some(false), Some("off")));
    a.ask("layout").await;
    let refused = a.next("error").await;
    assert_eq!((refused["code"].as_str(), refused["reason"].as_str()), (Some("step_unavailable"), Some("off")));
    assert_eq!(lease_holder(&h, &room).await, None);
    a.send("lock", json!({ "scope": "grid/struct" })).await;
    assert!(a.next("lock_granted").await["token"].as_u64().is_some());
    let mut text = Replica::seeded(1, "hello");
    a.submit(1, text.insert(0, "x")).await;
    assert_eq!(b.next("op").await["origin"], "alice");
}

/// A lock the bus could not take (Valkey unreachable, design row 20) is answered `retry`, with
/// the request's scope and no `local`, so the client asks again; the connection stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_lock_the_bus_could_not_take_is_retried_by_scope() {
    let Some(valkey) = std::env::var("REVIEW_VALKEY_URL").ok() else { return };
    let (authority, target) = valkey_authority(&valkey);
    let (proxy, hole) = crate::e2e_reconnect::black_hole(target).await;
    let through = valkey.replacen(&authority, proxy.trim_start_matches("http://"), 1);
    let h = start_on(&through, StepConfig::default()).await;
    let (_room, _svc, mut a, mut b) = trio(&h, "step-retry").await;
    hole.notify_one();
    tokio::time::sleep(Duration::from_millis(100)).await;
    a.ask("layout").await;
    let refused = a.next("error").await;
    assert_eq!((refused["code"].as_str(), refused["scope"].as_str()), (Some("retry"), Some(STEP)), "{refused}");
    assert!(refused.get("local").is_none());
    // Not a refused connection: both editors are still in the room.
    a.send("ephemeral", json!({ "kind": "cursor", "payload": { "at": 1 } })).await;
    assert_eq!(b.next("ephemeral").await["origin"], "alice");
}

/// The `host:port` part of a Valkey URL, and its address.
fn valkey_authority(url: &str) -> (String, std::net::SocketAddr) {
    let rest = url.split_once("://").map_or(url, |(_, r)| r);
    let rest = rest.rsplit_once('@').map_or(rest, |(_, r)| r);
    let authority = rest.split('/').next().unwrap().to_owned();
    let addr = authority.parse().expect("the test Valkey is at an IP and port");
    (authority, addr)
}

/// A paused editor's `step_ready` reaches the others and is never kept for a joiner; an ordinary
/// ephemeral still is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn step_ready_is_passed_on_and_never_replayed() {
    let Some(h) = start().await else { return };
    let (room, _svc, mut a, b) = trio(&h, "step-ready").await;
    b.send("ephemeral", json!({ "kind": "step_ready", "payload": { "token": 3, "seq": 7 } })).await;
    b.send("ephemeral", json!({ "kind": "cursor", "payload": { "at": 1 } })).await;
    let heard = a.next("ephemeral").await;
    assert_eq!((heard["kind"].as_str(), heard["payload"]["token"].as_u64()), (Some("step_ready"), Some(3)));
    a.next("ephemeral").await;
    let mut c = Wire::connect(&h.url, &room, editor("carol")).await;
    let kinds: Vec<String> = c
        .drain(Duration::from_millis(500))
        .await
        .into_iter()
        .filter(|(e, _)| e == "ephemeral")
        .map(|(_, v)| v["kind"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(kinds, vec!["cursor".to_owned()], "a joiner was replayed {kinds:?}");
}

/// A client asking for steps in a loop is paused (`step_rate`, with `retry_ms`); the others are
/// not, and it is told how long.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_client_asking_in_a_loop_is_paused() {
    let Some(h) = start().await else { return };
    let (_room, _svc, mut a, mut b) = trio(&h, "step-loop").await;
    let _held = token_of(&a.take().await);
    for _ in 0..crate::steps::LOOP_MAX {
        b.ask("layout").await;
    }
    for _ in 0..crate::steps::LOOP_MAX {
        b.next("lock_denied").await;
    }
    b.ask("layout").await;
    let refused = b.next("error").await;
    assert_eq!((refused["code"].as_str(), refused["scope"].as_str()), (Some("step_rate"), Some(STEP)), "{refused}");
    assert!(refused["retry_ms"].as_u64().is_some_and(|ms| ms > 0 && ms <= 5_000));
    // Alice was never paused.
    a.send("unlock", json!({ "scope": STEP })).await;
    assert!(a.take().await["token"].as_u64().is_some());
}

/// A joiner during a step learns of it from `joined.locks`, with kind, token and the lease it was
/// granted (30 s for a slow step), so it pauses like the rest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_joiner_during_a_step_is_told_its_token() {
    let Some(h) = start().await else { return };
    let (room, _svc, mut a, _b) = trio(&h, "step-joiner").await;
    let token = token_of(&a.take().await);
    let c = Wire::connect(&h.url, &room, editor("carol")).await;
    let locks = c.joined["locks"].as_array().unwrap();
    let step = locks.iter().find(|l| l["scope"] == STEP).expect("the step is listed");
    assert_eq!((step["holder"].as_str(), step["kind"].as_str(), step["token"].as_u64()), (Some("alice"), Some("layout"), Some(token)));
    assert_eq!(step["lease_ms"], 10_000);

    // A slow step: the join names the long lease it was granted.
    a.send("unlock", json!({ "scope": STEP, "token": token })).await;
    a.next("lock_released").await;
    a.send("lock", json!({ "scope": STEP, "kind": "layout", "slow": true })).await;
    let granted = a.next("lock_granted").await;
    assert_eq!(granted["lease_ms"], 30_000);
    let d = Wire::connect(&h.url, &room, editor("dave")).await;
    let locks = d.joined["locks"].as_array().unwrap();
    let step = locks.iter().find(|l| l["scope"] == STEP).expect("the slow step is listed");
    assert_eq!((step["token"].as_u64(), step["lease_ms"].as_u64()), (Some(token_of(&granted)), Some(30_000)));
}

/// Review I-1: the holder asking for the step again is not granted it again, and its lease is
/// not extended: it is told it holds it, and the step times out when its first lease ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_holder_asking_again_gets_no_new_lease() {
    let lease = Duration::from_millis(2_000);
    let Some(h) = start_with(StepConfig { lease, ..StepConfig::default() }).await else { return };
    let (room, _svc, mut a, mut b) = trio(&h, "step-again").await;
    let token = token_of(&a.take().await);
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    a.ask("layout").await;
    let denied = a.next("lock_denied").await;
    assert_eq!(denied["holder"], "alice", "{denied}");
    let left = h.relay.bus.lock().await.lease_left_ms(&room, STEP).await.expect("still held");
    assert!(left <= 1_000, "asking again extended the lease: {left} ms left");
    assert!(a.next_within("lock_granted", Duration::from_millis(200)).await.is_none(), "granted again");
    assert_eq!(room_step_token(&h, &room).await, Some(token), "the grant was replaced");
    let released = b.next_within("lock_released", Duration::from_millis(1_800)).await.expect("the step ended with its first lease");
    assert_eq!((released["reason"].as_str(), released["token"].as_u64()), (Some("timeout"), Some(token)));
}

/// Review I-2: a commit refused for now (`retry`: the bus did not hand out a sequence number)
/// keeps its staged parts; the same commit sent again, with no parts, is ordered under the
/// step's token.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_commit_refused_for_now_is_ordered_when_sent_again() {
    let Some(h) = start().await else { return };
    let (room, _svc, mut a, mut b) = trio(&h, "stage-retry").await;
    let token = token_of(&a.take().await);
    let mut text = Replica::seeded(1, "hello");
    let (whole, _) = update(&mut text, 0, "staged then retried");
    let (one, two) = whole.split_at(whole.len() / 2);
    a.stage(token, 1, 2, one).await;
    a.stage(token, 2, 2, two).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    h.relay.bus.lock().await.fail_next_seq = 1;
    a.commit(token, 5).await;
    let refused = a.next("error").await;
    assert_eq!((refused["code"].as_str(), refused["local"].as_u64()), (Some("retry"), Some(5)), "{refused}");
    assert!(h.relay.rooms.lock().await.get(&room).unwrap().step().unwrap().has_staged(), "a refusal for now dropped the parts");
    assert!(b.next_within("op", Duration::from_millis(300)).await.is_none());
    // Sent again as it was (R1's rule: the same commit, no parts).
    a.commit(token, 5).await;
    let op = b.next("op").await;
    assert_eq!((op["step"].as_u64(), op["local"].as_u64()), (Some(token), Some(5)), "{op}");
    assert_eq!(craft_collab::update_from_wire(op["params"]["ops"][0].as_str().unwrap()).unwrap(), whole);
    assert_eq!(b.next("lock_released").await["reason"], "done");
    assert_eq!(room_step_token(&h, &room).await, None, "the grant and its parts ended with the op");
}

/// Review I-3: a plain submit sent before a step's parts and commit is ordered before the step,
/// every time: the step's update may depend on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_submit_sent_before_a_commit_is_ordered_before_it() {
    let Some(h) = start().await else { return };
    let (_room, _svc, mut a, mut b) = trio(&h, "submit-order").await;
    let mut text = Replica::seeded(1, "hello");
    for round in 0..20u64 {
        let token = token_of(&a.take().await);
        let typed = text.insert(0, "t");
        let (whole, _) = update(&mut text, 0, "step");
        let parts: Vec<&[u8]> = whole.chunks(whole.len().div_ceil(3)).collect();
        let of = u32::try_from(parts.len()).unwrap();
        a.submit(1_000 + round, typed).await;
        for (n, part) in (1..).zip(&parts) {
            a.stage(token, n, of, part).await;
        }
        a.commit(token, 2_000 + round).await;
        let first = b.next("op").await;
        let second = b.next("op").await;
        assert_eq!(first["local"].as_u64(), Some(1_000 + round), "round {round}: the step overtook the submit before it: {first}");
        assert_eq!(second["step"].as_u64(), Some(token), "round {round}: {second}");
        assert!(first["seq"].as_u64() < second["seq"].as_u64());
        b.next("lock_released").await;
        a.next("lock_released").await;
    }
}

/// Review I-4: steps go in the order their requests were first refused. Alice holds; Bob, then
/// Carol, are refused; Alice asks again right after her step and must wait her turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn steps_go_to_the_waiters_in_order() {
    let Some(h) = start().await else { return };
    let (room, _svc, mut a, mut b) = trio(&h, "step-fair").await;
    let mut c = Wire::connect(&h.url, &room, editor("carol")).await;
    let mut text = Replica::seeded(1, "hello");
    let alice = token_of(&a.take().await);
    b.ask("layout").await;
    assert_eq!(b.next("lock_denied").await["holder"], "alice");
    c.ask("layout").await;
    assert_eq!(c.next("lock_denied").await["holder"], "alice");
    a.submit_step(alice, text.insert(0, "s"), alice).await;
    assert_eq!(a.next("lock_released").await["reason"], "done");
    // Alice at once: Bob waited first.
    a.ask("layout").await;
    assert_eq!(a.next("lock_denied").await["holder"], "bob");
    c.ask("layout").await;
    assert_eq!(c.next("lock_denied").await["holder"], "bob");
    let bob = token_of(&b.take().await);
    b.submit_step(bob, text.insert(0, "s"), bob).await;
    assert_eq!(b.next("lock_released").await["reason"], "done");
    // Then Carol, then Alice.
    a.ask("layout").await;
    assert_eq!(a.next("lock_denied").await["holder"], "carol");
    let carol = token_of(&c.take().await);
    c.submit_step(carol, text.insert(0, "s"), carol).await;
    assert_eq!(c.next("lock_released").await["reason"], "done");
    assert!(token_of(&a.take().await) > carol);
}

/// Review M-9: the lease ends while the holder's socket that took the step has closed and the
/// holder stays on another connection: the room still hears `timeout`, the holder's other
/// connection included.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_step_s_timeout_is_heard_after_the_link_that_took_it_closed() {
    let lease = Duration::from_millis(1_500);
    let Some(h) = start_with(StepConfig { lease, ..StepConfig::default() }).await else { return };
    let (room, _svc, mut a, mut b) = trio(&h, "step-timer-link").await;
    let mut second = Wire::connect(&h.url, &room, editor("alice")).await;
    let token = token_of(&a.take().await);
    a.client.disconnect().await.expect("disconnects");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(room_step_token(&h, &room).await, Some(token), "alice is still in the room and holds the step");
    for wire in [&mut b, &mut second] {
        let released = wire.next("lock_released").await;
        assert_eq!((released["reason"].as_str(), released["token"].as_u64()), (Some("timeout"), Some(token)), "{released}");
    }
}

/// Review M-4: a joiner is told what is left of the lease, not only the whole lease.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_joiner_is_told_what_is_left_of_the_lease() {
    let Some(h) = start().await else { return };
    let (room, _svc, mut a, _b) = trio(&h, "step-left").await;
    a.take().await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    let c = Wire::connect(&h.url, &room, editor("carol")).await;
    let step = c.joined["locks"].as_array().unwrap().iter().find(|l| l["scope"] == STEP).cloned().expect("listed");
    let left = step["lease_left_ms"].as_u64().expect("the lease left is told");
    assert_eq!(step["lease_ms"], 10_000);
    assert!(left <= 9_400 && left > 8_000, "{step}");
}

/// Review M-1: a step op with less than the fence margin left of its lease is refused, so it
/// is never ordered after the lease lapsed and the step went to somebody else.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_step_op_at_the_end_of_its_lease_is_refused() {
    let lease = Duration::from_millis(1_200);
    let Some(h) = start_with(StepConfig { lease, ..StepConfig::default() }).await else { return };
    let (_room, _svc, mut a, mut b) = trio(&h, "step-margin").await;
    let token = token_of(&a.take().await);
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    let mut text = Replica::seeded(1, "hello");
    a.submit_step(1, text.insert(0, "late"), token).await;
    assert_eq!(a.next("error").await["code"], "fenced");
    assert!(b.next_within("op", Duration::from_millis(500)).await.is_none(), "ordered at the end of its lease");
}

/// Review M-10: a commit after the step's op was ordered, under the same token, is refused
/// `stage_grant_ended` and orders nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_commit_after_the_step_s_op_is_refused() {
    let Some(h) = start().await else { return };
    let (_room, _svc, mut a, mut b) = trio(&h, "stage-after-op").await;
    let token = token_of(&a.take().await);
    let mut text = Replica::seeded(1, "hello");
    a.submit_step(1, text.insert(0, "x"), token).await;
    assert!(b.next("op").await["step"].as_u64() == Some(token));
    a.commit(token, 2).await;
    let refused = a.next("error").await;
    assert_eq!((refused["code"].as_str(), refused["local"].as_u64()), (Some("stage_grant_ended"), Some(2)));
    assert!(b.next_within("op", Duration::from_millis(500)).await.is_none());
}

/// Review M-10: an older client's staged part or commit is answered with nothing at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn an_older_client_s_part_or_commit_is_not_answered() {
    let Some(h) = start().await else { return };
    let room = unique_room("stage-old");
    let schema = Some("wordcraft/1_x1");
    let _svc = Wire::connect(&h.url, &room, Who { schema, ..saver() }).await;
    let mut o = Wire::connect(&h.url, &room, old("olga")).await;
    o.drain(Duration::from_millis(200)).await;
    o.stage(1, 1, 1, &[1]).await;
    o.commit(1, 1).await;
    let heard = o.drain(Duration::from_millis(700)).await;
    assert!(heard.is_empty(), "an older client was answered: {heard:?}");
}

/// Review M-10: a step refresh from a peer that does not hold the step is answered `lock_lost`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_step_refresh_that_does_not_hold_is_told_lock_lost() {
    let Some(h) = start().await else { return };
    let (_room, _svc, mut a, mut b) = trio(&h, "step-lost").await;
    let token = token_of(&a.take().await);
    b.send("refresh", json!({ "scope": STEP, "token": token })).await;
    let lost = b.next("lock_lost").await;
    assert_eq!((lost["scope"].as_str(), lost["token"].as_u64()), (Some(STEP), Some(token)));
    a.send("unlock", json!({ "scope": STEP, "token": token })).await;
    a.next("lock_released").await;
    a.send("refresh", json!({ "scope": STEP, "token": token })).await;
    assert_eq!(a.next("lock_lost").await["token"].as_u64(), Some(token), "a refresh after the step ended");
}

/// Review N-1: a waiter that stopped asking holds a new requester up only for the claim window
/// after the release: the requester is told when it lapses (`retry_ms`) and is granted then,
/// well within R1's 10 s give-up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn an_abandoned_waiter_holds_nobody_up_past_its_claim_window() {
    let Some(h) = start().await else { return };
    let (room, _svc, mut a, mut b) = trio(&h, "step-abandoned").await;
    let mut c = Wire::connect(&h.url, &room, editor("carol")).await;
    let token = token_of(&a.take().await);
    b.ask("layout").await;
    assert_eq!(b.next("lock_denied").await["holder"], "alice");
    // Bob gives up without a word.
    let mut text = Replica::seeded(1, "hello");
    a.submit_step(1, text.insert(0, "x"), token).await;
    assert_eq!(c.next("lock_released").await["reason"], "done");
    let released = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(500)).await;
    c.ask("layout").await;
    let denied = c.next("lock_denied").await;
    assert_eq!(denied["holder"], "bob", "{denied}");
    let retry = denied["retry_ms"].as_u64().expect("told when bob's claim lapses");
    assert!(retry > 0 && retry <= 2_000, "{denied}");
    tokio::time::sleep(Duration::from_millis(retry + 100)).await;
    c.ask("layout").await;
    assert!(c.next("lock_granted").await["token"].as_u64().is_some());
    assert!(released.elapsed() < Duration::from_secs(4), "carol waited {:?}", released.elapsed());
}

/// Review N-1: a waiter that gives up (`unlock` of the step scope, holding nothing) leaves the
/// queue at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_waiter_that_unlocks_is_dropped_from_the_queue() {
    let Some(h) = start().await else { return };
    let (room, _svc, mut a, mut b) = trio(&h, "step-gave-up").await;
    let mut c = Wire::connect(&h.url, &room, editor("carol")).await;
    let token = token_of(&a.take().await);
    b.ask("layout").await;
    assert_eq!(b.next("lock_denied").await["holder"], "alice");
    b.send("unlock", json!({ "scope": STEP })).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(room_step_token(&h, &room).await, Some(token), "bob's unlock ended alice's step");
    let mut text = Replica::seeded(1, "hello");
    a.submit_step(1, text.insert(0, "x"), token).await;
    assert_eq!(c.next("lock_released").await["reason"], "done");
    c.ask("layout").await;
    assert!(c.next("lock_granted").await["token"].as_u64().is_some(), "bob, who gave up, was still ahead");
}

/// Review N-2: a waiter behind a slow step keeps its place past any expiry while the step runs,
/// and is granted first at the release though somebody else asked meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_waiter_keeps_its_place_while_a_slow_step_runs() {
    let Some(h) = start().await else { return };
    let (room, _svc, mut a, mut b) = trio(&h, "step-slow-wait").await;
    let mut c = Wire::connect(&h.url, &room, editor("carol")).await;
    a.send("lock", json!({ "scope": STEP, "kind": "refs", "slow": true })).await;
    let token = token_of(&a.next("lock_granted").await);
    b.ask("layout").await;
    assert_eq!(b.next("lock_denied").await["holder"], "alice");
    // Longer than the claim window, with the step still running.
    tokio::time::sleep(crate::steps::STEP_CLAIM_WINDOW + Duration::from_millis(500)).await;
    c.ask("layout").await;
    let denied = c.next("lock_denied").await;
    assert_eq!(denied["holder"], "alice");
    assert!(denied.get("retry_ms").is_none(), "no retry while a step runs: {denied}");
    let mut text = Replica::seeded(1, "hello");
    a.submit_step(1, text.insert(0, "x"), token).await;
    assert_eq!(b.next("lock_released").await["reason"], "done");
    c.ask("layout").await;
    assert_eq!(c.next("lock_denied").await["holder"], "bob", "bob lost his place during the step");
    assert!(b.take().await["token"].as_u64().is_some());
}

/// Review N-4: a step whose op was ordered but that the bus did not take back lingers until its
/// lease ends. Meanwhile an asker is refused in its holder's name with `retry_ms` (the lease
/// left), and the release is announced (`timeout`) when the timer ends it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_done_step_the_bus_kept_is_released_when_its_lease_ends() {
    let lease = Duration::from_millis(1_500);
    let Some(h) = start_with(StepConfig { lease, ..StepConfig::default() }).await else { return };
    let (room, _svc, mut a, mut b) = trio(&h, "step-done-kept").await;
    let token = token_of(&a.take().await);
    h.relay.bus.lock().await.fail_next_release = 1;
    let mut text = Replica::seeded(1, "hello");
    a.submit_step(1, text.insert(0, "x"), token).await;
    assert_eq!(b.next("lock_released").await["reason"], "done");
    assert_eq!(lease_holder(&h, &room).await.as_deref(), Some("alice"), "the bus kept the step");
    b.ask("layout").await;
    let denied = b.next("lock_denied").await;
    assert_eq!(denied["holder"], "alice", "{denied}");
    let retry = denied["retry_ms"].as_u64().expect("told when the lease ends");
    assert!(retry > 0 && retry <= 1_500, "{denied}");
    let released = b.next("lock_released").await;
    assert_eq!((released["reason"].as_str(), released["token"].as_u64()), (Some("timeout"), Some(token)), "{released}");
    assert_eq!(lease_holder(&h, &room).await, None);
    b.ask("layout").await;
    assert!(b.next("lock_granted").await["token"].as_u64().is_some());
}

/// Grants ended by a join (review I-2) and the grant race (review I-1).
mod joins_during_steps {
    use super::*;

    /// A holder in a room with a saver and a second editor, its grant live.
    async fn granted(h: &Harness, tag: &str) -> (String, Wire, Wire, Wire, u64) {
        let (room, svc, mut a, b) = trio(h, tag).await;
        let token = token_of(&a.take().await);
        (room, svc, a, b, token)
    }

    /// The holder is told its step ended, and an op fenced by the ended grant is refused and
    /// never ordered.
    async fn assert_ended(h: &Harness, room: &str, a: &mut Wire, b: &mut Wire, token: u64) {
        // Well inside the 10 s lease: the lease timer's own release would not do.
        let released = a.next_within("lock_released", Duration::from_secs(3)).await.expect("the grant ended at the join, not at its lease");
        assert_eq!((released["scope"].as_str(), released["token"].as_u64()), (Some(STEP), Some(token)), "{released}");
        assert_eq!(lease_holder(h, room).await, None, "the lease was given back");
        assert_eq!(room_step_token(h, room).await, None, "the room holds no grant");
        let mut text = Replica::seeded(1, "hello");
        a.submit_step(1, text.insert(0, "x"), token).await;
        assert_eq!(a.next("error").await["code"], "fenced");
        assert!(b.next_within("op", Duration::from_millis(500)).await.is_none(), "a fenced op landed after the grant ended");
    }

    /// A no-schema editor joins while a step is granted and while it has staged parts.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "needs REVIEW_VALKEY_URL"]
    async fn a_schemaless_editor_joining_ends_a_granted_step() {
        let Some(h) = start().await else { return };
        let (room, _svc, mut a, mut b, token) = granted(&h, "step-join-granted").await;
        let _o = Wire::connect(&h.url, &room, old("olga")).await;
        assert_eq!(b.next("room_caps").await["step"]["reason"], "old_peer");
        assert_ended(&h, &room, &mut a, &mut b, token).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "needs REVIEW_VALKEY_URL"]
    async fn a_schemaless_editor_joining_ends_a_draining_step_and_drops_its_parts() {
        let Some(h) = start().await else { return };
        let (room, _svc, mut a, mut b, token) = granted(&h, "step-join-drain").await;
        a.stage(token, 1, 2, &[1, 2, 3]).await;
        let _o = Wire::connect(&h.url, &room, old("olga")).await;
        assert_ended(&h, &room, &mut a, &mut b, token).await;
        a.commit(token, 2).await;
        assert!(b.next_within("op", Duration::from_millis(500)).await.is_none(), "staged parts survived the ended grant");
    }

    /// After the step's op the grant is done: a later join ends nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "needs REVIEW_VALKEY_URL"]
    async fn a_schemaless_editor_joining_after_the_op_ends_nothing() {
        let Some(h) = start().await else { return };
        let (room, _svc, a, mut b, token) = granted(&h, "step-join-after").await;
        let mut text = Replica::seeded(1, "hello");
        a.submit_step(1, text.insert(0, "x"), token).await;
        assert_eq!(b.next("op").await["step"].as_u64(), Some(token));
        assert_eq!(b.next("lock_released").await["reason"], "done");
        let _o = Wire::connect(&h.url, &room, old("olga")).await;
        let heard = b.drain(Duration::from_millis(500)).await;
        assert!(heard.iter().all(|(e, body)| e != "lock_released" || body["reason"] != "timeout"), "{heard:?}");
    }

    /// An editor naming only the bare family joining mid-step ends it too, and so does such a
    /// saver.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "needs REVIEW_VALKEY_URL"]
    async fn a_bare_family_joining_mid_step_ends_it() {
        let Some(h) = start().await else { return };
        let (room, _svc, mut a, mut b, token) = granted(&h, "step-join-x4").await;
        let _x = Wire::connect(&h.url, &room, Who { schema: Some(BARE), ..editor("xavi") }).await;
        assert_ended(&h, &room, &mut a, &mut b, token).await;

        let (room, _svc, mut a, mut b, token) = granted(&h, "step-join-x4-saver").await;
        let _s = Wire::connect(&h.url, &room, Who { pid: "svc2", schema: Some(BARE), ..saver() }).await;
        assert_ended(&h, &room, &mut a, &mut b, token).await;
    }

    /// The holder's own peer reconnecting on a build without steps, the old connection still
    /// registered, ends the grant.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "needs REVIEW_VALKEY_URL"]
    async fn a_same_peer_reconnect_without_steps_ends_the_step() {
        let Some(h) = start().await else { return };
        let (room, _svc, mut a, mut b, token) = granted(&h, "step-join-same").await;
        let _again = Wire::connect(&h.url, &room, old("alice")).await;
        assert_ended(&h, &room, &mut a, &mut b, token).await;
    }

    /// Review I-1: a join lands between the step's admission and its grant (the bus has granted,
    /// the room has not recorded): no grant is recorded, the lease is given back, the asker is
    /// refused with the reason.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "needs REVIEW_VALKEY_URL"]
    async fn a_join_between_admission_and_grant_refuses_the_step() {
        let Some(h) = start().await else { return };
        let (room, _svc, mut a, _b) = trio(&h, "step-race").await;
        let (reached, go) = crate::grant_hold::set(&room);
        a.ask("layout").await;
        reached.notified().await;
        let _o = Wire::connect(&h.url, &room, old("olga")).await;
        go.notify_one();
        let refused = a.next("error").await;
        assert_eq!((refused["code"].as_str(), refused["reason"].as_str()), (Some("step_unavailable"), Some("old_peer")), "{refused}");
        assert!(a.next_within("lock_granted", Duration::from_millis(500)).await.is_none());
        assert_eq!(lease_holder(&h, &room).await, None, "the lease was given back");
        assert_eq!(room_step_token(&h, &room).await, None);
    }

    /// A no-schema editor that names the `steps` capability is not step-capable in a strict
    /// room: `old_peer` for everybody, and its own request is refused.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "needs REVIEW_VALKEY_URL"]
    async fn a_schemaless_editor_naming_the_steps_cap_is_old_in_a_strict_room() {
        let Some(h) = start().await else { return };
        let (room, _svc, mut a, _b) = trio(&h, "step-nschema-caps").await;
        let mut o = Wire::connect(&h.url, &room, Who { schema: None, ..editor("olga") }).await;
        assert_eq!(step_terms(&o.joined), (Some(false), Some("old_peer")));
        assert_eq!(a.next("room_caps").await["step"]["reason"], "old_peer");
        o.ask("layout").await;
        assert_eq!(o.next("error").await["reason"], "old_peer");
    }

    /// Pin order: a no-schema steps-capable editor first (unpinned room), then a saver naming
    /// `_x3` pins the room: `room_caps` goes `old_peer`, not available.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "needs REVIEW_VALKEY_URL"]
    async fn pinning_the_room_after_a_schemaless_editor_joined_reads_old_peer() {
        let Some(h) = start().await else { return };
        let room = unique_room("step-pin-order");
        let mut o = Wire::connect(&h.url, &room, Who { schema: None, ..editor("olga") }).await;
        let _svc = Wire::connect(&h.url, &room, Who { schema: Some(X3), ..saver() }).await;
        let caps = o.next("room_caps").await;
        assert_eq!((caps["step"]["available"].as_bool(), caps["step"]["reason"].as_str()), (Some(false), Some("old_peer")), "{caps}");
        let a = Wire::connect(&h.url, &room, Who { schema: Some(X3), ..editor("alice") }).await;
        assert_eq!(step_terms(&a.joined), (Some(false), Some("old_peer")));
    }

    /// README: a saver that names no schema, in a room that already holds a step's op, is
    /// replayed the body text too, and its checkpoint is accepted (saved): body text is kept.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "needs REVIEW_VALKEY_URL"]
    async fn a_schemaless_saver_after_a_step_is_replayed_the_body_and_saves_it() {
        let Some(h) = start().await else { return };
        let (room, svc, mut a, _b) = trio(&h, "step-old-saver").await;
        let token = token_of(&a.take().await);
        let mut text = Replica::seeded(1, "hello");
        a.submit_step(1, text.insert(0, "x"), token).await;
        a.next("lock_released").await;
        a.submit(2, text.insert(6, "!")).await;
        let body_seq = a.next("op").await["seq"].as_u64().expect("seq");
        svc.client.disconnect().await.expect("disconnects");
        let worker = Who { pid: "svc2", uid: "craft_office", perm: EDIT, caps: &[], schema: None };
        let mut w = Wire::connect(&h.url, &room, worker).await;
        let heard = w.drain(Duration::from_secs(1)).await;
        assert!(heard.iter().any(|(e, _)| e == "text_ops" || e == "op"), "no replay: {heard:?}");
        w.submit(1, text.snapshot()).await;
        assert_eq!(w.next("op").await["seq"].as_u64(), Some(body_seq + 1));
        w.send("saved", json!({ "seq": body_seq })).await;
        assert_eq!(w.next("saved_ack").await["seq"].as_u64(), Some(body_seq), "the body text was saved");
    }
}
