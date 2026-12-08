//! End-to-end tests of a socket that closes while its join is still on its way into the room
//! (prod 2026-12-08: a worker socket dropped about 2 ms after it connected was still counted
//! into the room after its `peer left` never came, and some fourteen such ghosts later every
//! join was refused with "the document is full"). The test parks the join on the room's gate,
//! as the bus calls before it do in production, closes the socket, and only then lets the join
//! go on. Ignored by default; they need a throwaway Valkey in `REVIEW_VALKEY_URL`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::time::Duration;

use futures_util::FutureExt;
use rust_socketio::asynchronous::{Client, ClientBuilder};
use rust_socketio::{Payload, TransportType};
use serde_json::{Value, json};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

use crate::e2e_reconnect::{Harness, SECRET, now, start, unique_room};
use crate::room::MAX_PEERS_PER_UID;

/// The user every connection here is signed for: one user, as the document worker is.
const WORKER: &str = "worker";

/// A raw socket whose first `joined` or `error` it can wait for.
struct Raw {
    client: Client,
    heard: UnboundedReceiver<(String, Value)>,
}

impl Raw {
    /// Connect as peer `pid` of [`WORKER`], not waiting for the join.
    async fn connect(url: &str, room: &str, pid: &str) -> Raw {
        let token = crate::token::sign_at(SECRET, room, WORKER, WORKER, true, pid, now()).unwrap();
        let (tx, heard) = unbounded_channel();
        let mut builder = ClientBuilder::new(url.to_owned()).reconnect(false).transport_type(TransportType::Websocket);
        for event in ["joined", "error"] {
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
        let client = builder.auth(json!({ "token": token, "proto": craft_collab::PROTO })).connect().await.expect("connects");
        Raw { client, heard }
    }

    /// The first `joined` or `error`, within ten seconds.
    async fn answer(&mut self) -> (String, Value) {
        tokio::time::timeout(Duration::from_secs(10), self.heard.recv()).await.expect("no answer within ten seconds").expect("the socket closed")
    }
}

/// Poll `done` every 20 ms until it holds or `d` passes. Whether it held.
async fn within(d: Duration, mut done: impl AsyncFnMut() -> bool) -> bool {
    let end = tokio::time::Instant::now() + d;
    loop {
        if done().await {
            return true;
        }
        if tokio::time::Instant::now() >= end {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The peers the relay counts in `room`, `None` while it has no such room.
async fn peers_in(h: &Harness, room: &str) -> Option<usize> {
    h.relay.rooms.lock().await.get(room).map(|r| r.peers().len())
}

/// Open `n` sockets into `room` whose joins are parked on the room's gate, close every one of
/// them, wait until the relay has run their disconnects, and only then let the joins go on.
async fn ghosts(h: &Harness, room: &str, n: usize) {
    let gate = h.relay.gate(room);
    let parked = gate.lock().await;
    let mut raws = Vec::new();
    for i in 0..n {
        raws.push(Raw::connect(&h.url, room, &format!("ghost-{i}")).await);
    }
    // Every join has passed its bus calls and waits on the gate.
    tokio::time::sleep(Duration::from_millis(300)).await;
    for raw in raws {
        raw.client.disconnect().await.expect("disconnects");
    }
    // The relay forgets a socket only once its disconnect handler has returned.
    assert!(within(Duration::from_secs(10), async || h.io.sockets().is_empty()).await, "the relay never closed the sockets");
    drop(parked);
}

/// A socket closed between its connect and its join is not left in the room: the join that
/// goes on after the close takes it out again, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn a_socket_closed_mid_join_leaves_no_ghost() {
    let Some(h) = start().await else { return };
    let room = unique_room("ghost");
    ghosts(&h, &room, 1).await;
    // The join still goes through the room (it creates it), and must not stay in it.
    let settled = within(Duration::from_secs(5), async || peers_in(&h, &room).await == Some(0)).await;
    assert!(settled, "a socket closed mid-join is still counted in the room: {:?} peers", peers_in(&h, &room).await);
    // A live peer still joins and is counted once.
    let mut live = Raw::connect(&h.url, &room, "live").await;
    assert_eq!(live.answer().await.0, "joined");
    assert_eq!(peers_in(&h, &room).await, Some(1));
    live.client.disconnect().await.expect("disconnects");
    assert!(within(Duration::from_secs(5), async || peers_in(&h, &room).await == Some(0)).await, "the live peer never left");
}

/// More ghosts than one user may hold connections do not lock that user out: the join after
/// them is admitted, not refused as full.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs REVIEW_VALKEY_URL"]
async fn ghosts_do_not_fill_a_document() {
    let Some(h) = start().await else { return };
    let room = unique_room("ghost-full");
    ghosts(&h, &room, MAX_PEERS_PER_UID + 1).await;
    assert!(
        within(Duration::from_secs(10), async || peers_in(&h, &room).await == Some(0)).await,
        "ghosts are still counted: {:?}",
        peers_in(&h, &room).await
    );
    let mut live = Raw::connect(&h.url, &room, "live").await;
    let (event, body) = live.answer().await;
    assert_eq!(event, "joined", "the join after the ghosts was refused: {body}");
}
