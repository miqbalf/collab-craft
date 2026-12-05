//! The step audit: who changed what in a live room by an exclusive step, posted to the app in
//! batches so it can write its audit trail.
//!
//! The saver sees every step: the relay tells the room who took the step lock (`presence_lock`
//! with `holder`, `kind` and `token`) and then orders the step's one op marked with that token.
//! [`StepWatch`] joins the two into a [`StepRecord`]; [`AuditHandle`] hands records to a task of
//! its own that posts them, so a slow or failing app never stalls the room's saves.
//!
//! # The contract with the app (lane N2)
//!
//! `POST {nextcloud}/index.php/apps/craft_office/api/v1/<route>` with `<route>` =
//! [`AUDIT_ROUTE`] (`room/{room}/steps`) unless `CRAFT_STEP_AUDIT_ROUTE` names another path under
//! the app's base (`{room}` is replaced by the room id).
//!
//! Headers:
//!
//! * `X-Craft-Worker`: hex `HMAC_SHA256(worker secret, room ":" token)`, exactly as on the worker's
//!   file and room calls (`worker_signature`). It authenticates the grant. Verify it the way the
//!   existing worker routes do.
//! * `X-Craft-Body-Sig`: hex `HMAC_SHA256(worker secret, "steps:" room ":" token ":" hex(SHA256(body)))`
//!   ([`crate::steps_signature`]). It binds the body, the room and the grant, so a batch cannot be
//!   altered or replayed into another room. Compare in constant time, over the raw request bytes.
//! * `Content-Type: application/json`.
//!
//! Body (JSON, at most [`BATCH_MAX`] steps):
//!
//! ```json
//! {"v":1,"room":"dev:42:1","file":"Budget.docx","sent_at":1795269780000,"dropped":0,
//!  "steps":[{"seq":812,"token":7,"user":"alice","kind":"pagenum","at":1795269779000}]}
//! ```
//!
//! * `steps` are in the order the relay ordered them (`seq` increasing). `seq` is the room
//!   sequence of the step's op, `token` the step grant's fencing token, `user` the uid part of the
//!   holder's peer id (null when the worker did not see the grant, for example in a catch-up
//!   replay), `kind` the command class the holder named (1 to 16 ASCII letters, null when none),
//!   `at` the worker's wall clock in Unix ms when it saw the step ordered.
//! * `dropped` counts records the worker had to discard since the last accepted batch because the
//!   app stayed unreachable and its queue was full (0 normally). Show it as a gap in the trail.
//! * Every field is untrusted text: escape it. The app resolves `user` to a display name.
//! * **Best effort.** The trail has no disk spool: records still waiting when the worker is killed
//!   (not stopped by SIGTERM), or after the retries were given up, are lost. The worker flushes
//!   what it holds before it closes a room (up to [`FLUSH_MS`]) and on SIGTERM or SIGINT (up to
//!   [`SHUTDOWN_FLUSH_MS`] for all rooms; the container needs a stop grace period of at least 20 s). Gaps the worker knows of are reported in `dropped`
//!   (queue overflow, batches the app refused or had no route for); show them in the trail.
//!
//! Answers: any 2xx accepts the batch. The worker sends the same batch again (same bytes) after a
//! network error, 408, 429 or 5xx, so the route must be **idempotent per `(room, seq, token)`**: a
//! step seen twice (a retry, or a replay after a worker restart) writes one entry. Keyed on the
//! token too, because a relay that lost a room's history may number a new step with a `seq` an
//! old one had; its grant token differs. `404`, `405` and
//! `501` mean the app has no such route yet: the batch is dropped and the worker tries again with
//! the next batch after [`UNSUPPORTED_PAUSE_MS`]. Any other 4xx (including `403`, the grant is
//! gone) drops the batch.
//!
//! Retry: exponential backoff, [`BACKOFF_FIRST_MS`] doubling to [`BACKOFF_MAX_MS`] (each wait
//! plus or minus 20 %, so rooms do not retry in step), for as long as
//! the room lives; the queue holds [`QUEUE_MAX`] records (oldest dropped first, counted in
//! `dropped`). When the room ends, the rest is sent with a few last tries.
//!
//! Nothing secret is logged or sent: the batch holds no ticket, token or document content.

use std::collections::VecDeque;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use craft_collab::{LockEvent, ReleaseReason, STEP_SCOPE, step_kind};
use serde::Serialize;
use tokio::sync::{mpsc, oneshot};

use crate::{PostFail, RoomFiles, say};

/// The default route, under the app's API base. `{room}` is the room id.
pub const AUDIT_ROUTE: &str = "room/{room}/steps";
/// Steps in one batch at most.
pub const BATCH_MAX: usize = 50;
/// A batch goes out this long after its first step, or at [`BATCH_MAX`].
pub const BATCH_WAIT_MS: u64 = 5_000;
/// Records waiting to be sent at most; past it the oldest are dropped (and counted).
pub const QUEUE_MAX: usize = 1_000;
/// Step grants remembered while waiting for their op.
const HOLDERS_MAX: usize = 64;
/// First wait after a failed post, doubling each time.
pub const BACKOFF_FIRST_MS: u64 = 2_000;
/// The longest wait between tries.
pub const BACKOFF_MAX_MS: u64 = 300_000;
/// After an answer that says the app has no such route, wait this long before the next try.
pub const UNSUPPORTED_PAUSE_MS: u64 = 600_000;
/// Tries made for the last batch once the room has ended.
const FINAL_TRIES: u32 = 3;
const FINAL_WAIT_MS: u64 = 1_000;
const USER_MAX: usize = 128;
/// A room's audit is flushed this long at most before the room is closed at the app.
pub const FLUSH_MS: u64 = 10_000;
/// All rooms' audits are flushed this long at most on SIGTERM or SIGINT.
pub const SHUTDOWN_FLUSH_MS: u64 = 8_000;

/// One step, as the audit trail records it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct StepRecord {
    pub seq: u64,
    pub token: u64,
    /// The holder's uid (the part of its peer id before `~`), when the worker saw the grant.
    pub user: Option<String>,
    /// The command class the holder named.
    pub kind: Option<String>,
    /// Unix ms on the worker when it saw the step ordered.
    pub at: i64,
}

/// The wait before try number `attempt` (1 is the first retry): `first` doubling, up to `most`.
#[must_use]
pub fn backoff_ms(attempt: u32, first: u64, most: u64) -> u64 {
    let shift = attempt.saturating_sub(1).min(32);
    first.saturating_mul(1u64 << shift).min(most)
}

/// `ms` changed by a factor from 0.8 to 1.2: `r` (any number) picks where in that range.
#[must_use]
pub fn jittered(ms: u64, r: u32) -> u64 {
    ms.saturating_mul(u64::from(80 + r % 41)) / 100
}

fn jitter(ms: u64) -> u64 {
    let mut b = [0u8; 4];
    if getrandom::fill(&mut b).is_err() {
        return ms;
    }
    jittered(ms, u32::from_le_bytes(b))
}

/// Timing of the poster; the defaults are the constants above. Tests shorten it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AuditTiming {
    pub batch_wait_ms: u64,
    pub backoff_first_ms: u64,
    pub backoff_max_ms: u64,
    pub unsupported_pause_ms: u64,
}

impl Default for AuditTiming {
    fn default() -> Self {
        AuditTiming {
            batch_wait_ms: BATCH_WAIT_MS,
            backoff_first_ms: BACKOFF_FIRST_MS,
            backoff_max_ms: BACKOFF_MAX_MS,
            unsupported_pause_ms: UNSUPPORTED_PAUSE_MS,
        }
    }
}

/// Check a configured route: a relative path of plain characters, with at most one `{room}`.
pub fn checked_route(route: &str) -> Result<String, String> {
    let r = route.trim().trim_matches('/');
    let plain = r.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '/' | '_' | '-' | '.' | '{' | '}'));
    let rooms = r.matches("{room}").count();
    let braces_ok = r.matches('{').count() == rooms && r.matches('}').count() == rooms;
    if r.is_empty() || r.len() > 120 || !plain || !braces_ok || rooms > 1 || r.contains("..") || r.contains("//") {
        return Err("CRAFT_STEP_AUDIT_ROUTE must be a plain path under the app's API, with at most one {room} (for example room/{room}/steps)".into());
    }
    Ok(r.to_owned())
}

// ---- joining the grant and the op ------------------------------------------------------------

/// Joins what the relay says about a step: who took the lock, then the step's op.
#[derive(Default)]
pub struct StepWatch {
    /// `(token, holder peer id, kind)`, oldest first.
    holders: VecDeque<(u64, String, Option<String>)>,
    /// The last grant [`seed`](Self::seed) took, so a lock that stays held is taken once.
    seeded: Option<u64>,
}

impl StepWatch {
    /// A step grant the worker did not hear announced (one held when it joined): remember who
    /// holds it, once per `token`.
    pub fn seed(&mut self, holder: &str, kind: Option<&str>, token: u64) {
        if self.seeded == Some(token) || self.holders.iter().any(|(t, ..)| *t == token) {
            return;
        }
        self.seeded = Some(token);
        self.see(
            &LockEvent::HeldByOther {
                scope: STEP_SCOPE.to_owned(),
                holder: holder.to_owned(),
                kind: kind.map(str::to_owned),
                token: Some(token),
                lease_ms: None,
            },
            0,
        );
    }

    /// Take one lock answer; a record when it is a step's op ordered.
    pub fn see(&mut self, event: &LockEvent, at: i64) -> Option<StepRecord> {
        match event {
            LockEvent::HeldByOther { scope, holder, kind, token: Some(token), .. } if scope == STEP_SCOPE => {
                self.holders.retain(|(t, ..)| t != token);
                if self.holders.len() >= HOLDERS_MAX {
                    self.holders.pop_front();
                }
                self.holders.push_back((*token, holder.clone(), kind.clone()));
                None
            }
            LockEvent::StepOrdered { token, seq } => {
                let known = self.holders.iter().position(|(t, ..)| t == token).and_then(|i| self.holders.remove(i));
                let (user, kind) = match known {
                    Some((_, holder, kind)) => (Some(uid_of(&holder)), kind.as_deref().and_then(step_kind).map(str::to_owned)),
                    None => (None, None),
                };
                Some(StepRecord { seq: *seq, token: *token, user, kind, at })
            }
            // A step that ended without an op (given back, the lease ran out, the holder left)
            // is no change. A release naming its grant drops exactly that one. One naming none
            // (`left`, or an older relay) with one grant waiting is that one; otherwise the
            // bound above clears the rest.
            LockEvent::Released { scope, reason: Some(reason), token, .. } if scope == STEP_SCOPE && *reason != ReleaseReason::Done => {
                match token {
                    Some(token) => self.holders.retain(|(t, ..)| t != token),
                    None if self.holders.len() == 1 => self.holders.clear(),
                    None => {}
                }
                None
            }
            _ => None,
        }
    }
}

fn uid_of(peer: &str) -> String {
    peer.split('~').next().unwrap_or("").chars().filter(|c| !c.is_control()).take(USER_MAX).collect()
}

// ---- the poster ------------------------------------------------------------------------------

/// Where a room's step records go: a task that batches and posts them.
pub struct AuditHandle {
    tx: mpsc::UnboundedSender<Msg>,
}

enum Msg {
    Record(StepRecord),
    /// Send everything held now; answer when it is delivered or given up.
    Flush(oneshot::Sender<()>),
}

/// Every running poster, for the shutdown flush.
static POSTERS: Mutex<Vec<mpsc::WeakUnboundedSender<Msg>>> = Mutex::new(Vec::new());

/// Flush every room's audit, waiting at most `deadline` for all of them (SIGTERM).
pub async fn flush_audits(deadline: Duration) {
    let senders: Vec<mpsc::UnboundedSender<Msg>> =
        POSTERS.lock().unwrap_or_else(PoisonError::into_inner).iter().filter_map(mpsc::WeakUnboundedSender::upgrade).collect();
    let waits: Vec<oneshot::Receiver<()>> = senders
        .iter()
        .filter_map(|tx| {
            let (done, wait) = oneshot::channel();
            tx.send(Msg::Flush(done)).ok().map(|()| wait)
        })
        .collect();
    let all = async {
        for w in waits {
            let _ = w.await;
        }
    };
    let _ = tokio::time::timeout(deadline, all).await;
}

impl AuditHandle {
    /// Start the poster for `files`' room on the current runtime; `None` without one.
    pub fn start(files: RoomFiles, route: String, file_name: String, timing: AuditTiming) -> Option<AuditHandle> {
        let rt = tokio::runtime::Handle::try_current().ok()?;
        let (tx, rx) = mpsc::unbounded_channel();
        let mut posters = POSTERS.lock().unwrap_or_else(PoisonError::into_inner);
        posters.retain(|w| w.upgrade().is_some());
        posters.push(tx.downgrade());
        drop(posters);
        rt.spawn(run(files, route, file_name, rx, timing));
        Some(AuditHandle { tx })
    }

    pub fn record(&self, rec: StepRecord) {
        // The poster ends only after this handle is dropped, so a failed send cannot happen.
        let _ = self.tx.send(Msg::Record(rec));
    }

    /// Send everything held now and wait, at most `deadline`, for the app to take it (or for the
    /// poster to give up on it). Call before the room is closed at the app: after that its
    /// grant is gone and every batch is refused.
    pub async fn flush(&self, deadline: Duration) {
        let (done, wait) = oneshot::channel();
        if self.tx.send(Msg::Flush(done)).is_ok() {
            let _ = tokio::time::timeout(deadline, wait).await;
        }
    }
}

#[derive(Serialize)]
struct Batch<'a> {
    v: u32,
    room: &'a str,
    file: &'a str,
    sent_at: i64,
    dropped: u64,
    steps: &'a [StepRecord],
}

fn unix_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

struct Poster {
    queue: VecDeque<StepRecord>,
    dropped: u64,
    closed: bool,
    /// Flush requests waiting for the queue to be sent.
    flushes: Vec<oneshot::Sender<()>>,
}

impl Poster {
    fn take(&mut self, msg: Msg) {
        match msg {
            Msg::Record(rec) => self.push(rec),
            Msg::Flush(done) => self.flushes.push(done),
        }
    }

    /// Whether the queue should go out now, not after the batch window.
    fn hurry(&self) -> bool {
        self.closed || !self.flushes.is_empty()
    }

    /// Everything held is sent (or given up): answer the flush requests.
    fn answer_flushes(&mut self) {
        for done in self.flushes.drain(..) {
            let _ = done.send(());
        }
    }

    fn push(&mut self, rec: StepRecord) {
        if self.queue.len() >= QUEUE_MAX {
            self.queue.pop_front();
            self.dropped += 1;
        }
        self.queue.push_back(rec);
    }

    /// Wait until `until`, taking records as they come; stop early when the queue holds a batch
    /// and `stop_at_batch`, or the channel closed.
    async fn collect(&mut self, rx: &mut mpsc::UnboundedReceiver<Msg>, until: Instant, stop_at_batch: bool) {
        loop {
            if (stop_at_batch && self.queue.len() >= BATCH_MAX) || self.hurry() {
                return;
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return;
            }
            match tokio::time::timeout(left, rx.recv()).await {
                Ok(Some(msg)) => self.take(msg),
                Ok(None) => {
                    self.closed = true;
                    return;
                }
                Err(_) => return,
            }
        }
    }
}

async fn run(files: RoomFiles, route: String, file_name: String, mut rx: mpsc::UnboundedReceiver<Msg>, t: AuditTiming) {
    let room = files.room().to_owned();
    let mut p = Poster { queue: VecDeque::new(), dropped: 0, closed: false, flushes: Vec::new() };
    let mut told_unsupported = false;
    loop {
        if p.queue.is_empty() {
            p.answer_flushes();
            if p.closed {
                return;
            }
            match rx.recv().await {
                Some(msg) => p.take(msg),
                None => return,
            }
            if p.queue.is_empty() {
                continue;
            }
        }
        if !p.hurry() && p.queue.len() < BATCH_MAX {
            p.collect(&mut rx, Instant::now() + Duration::from_millis(t.batch_wait_ms), true).await;
        }
        let n = p.queue.len().min(BATCH_MAX);
        let steps: Vec<StepRecord> = p.queue.drain(..n).collect();
        // The gap this batch reports. When the batch itself is dropped, that gap is lost with it,
        // so it goes back into the count together with the batch's own steps (N2 review M7).
        let dropped = std::mem::take(&mut p.dropped);
        let lost = dropped + steps.len() as u64;
        let body = match serde_json::to_vec(&Batch { v: 1, room: &room, file: &file_name, sent_at: unix_ms(), dropped, steps: &steps }) {
            Ok(b) => b,
            Err(e) => {
                say(&room, format_args!("step audit: a batch could not be encoded ({e}); dropped"));
                p.dropped += lost;
                continue;
            }
        };
        let mut attempt = 0u32;
        let mut final_tries = 0u32;
        loop {
            match files.post_signed(&route, body.clone()).await {
                Ok(()) => break,
                Err(PostFail::Drop(why)) => {
                    say(&room, format_args!("step audit: the app refused a batch of {} ({why}); dropped", steps.len()));
                    p.dropped += lost;
                    break;
                }
                Err(PostFail::Unsupported) => {
                    if !std::mem::replace(&mut told_unsupported, true) {
                        say(&room, "step audit: the app has no audit route yet; batches are dropped and tried again later");
                    }
                    p.dropped += lost;
                    p.collect(&mut rx, Instant::now() + Duration::from_millis(t.unsupported_pause_ms), false).await;
                    break;
                }
                Err(PostFail::Retry(why)) => {
                    attempt += 1;
                    let wait = jitter(backoff_ms(attempt, t.backoff_first_ms, t.backoff_max_ms));
                    if p.hurry() {
                        final_tries += 1;
                        if final_tries >= FINAL_TRIES {
                            say(&room, format_args!("step audit: {} steps not delivered ({why})", steps.len() + p.queue.len()));
                            p.dropped += lost;
                            if p.closed {
                                p.answer_flushes();
                                return;
                            }
                            p.answer_flushes();
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(wait.min(FINAL_WAIT_MS))).await;
                    } else {
                        say(&room, format_args!("step audit: a batch of {} was not delivered ({why}); trying again in {wait} ms", steps.len()));
                        p.collect(&mut rx, Instant::now() + Duration::from_millis(wait), false).await;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn held(token: u64, holder: &str, kind: Option<&str>) -> LockEvent {
        LockEvent::HeldByOther {
            scope: STEP_SCOPE.to_owned(),
            holder: holder.to_owned(),
            kind: kind.map(str::to_owned),
            token: Some(token),
            lease_ms: Some(10_000),
        }
    }

    #[test]
    fn backoff_doubles_and_caps() {
        let seen: Vec<u64> = (1..=10).map(|a| backoff_ms(a, 2_000, 300_000)).collect();
        assert_eq!(seen, [2_000, 4_000, 8_000, 16_000, 32_000, 64_000, 128_000, 256_000, 300_000, 300_000]);
        assert_eq!(backoff_ms(0, 2_000, 300_000), 2_000);
        assert_eq!(backoff_ms(u32::MAX, 2_000, 300_000), 300_000);
    }

    #[test]
    fn a_step_joins_its_holder_and_kind() {
        let mut w = StepWatch::default();
        assert_eq!(w.see(&held(7, "alice~0000001f", Some("pagenum")), 10), None);
        let rec = w.see(&LockEvent::StepOrdered { token: 7, seq: 812 }, 99).expect("a record");
        assert_eq!(rec, StepRecord { seq: 812, token: 7, user: Some("alice".into()), kind: Some("pagenum".into()), at: 99 });
        // The grant is used up: the same op seen again (a replay) has no holder.
        let again = w.see(&LockEvent::StepOrdered { token: 7, seq: 812 }, 100).expect("a record");
        assert_eq!((again.user, again.kind), (None, None));
    }

    #[test]
    fn a_kind_the_relay_would_refuse_is_not_recorded() {
        let mut w = StepWatch::default();
        w.see(&held(1, "bob~aa", Some("not ok!")), 0);
        let rec = w.see(&LockEvent::StepOrdered { token: 1, seq: 5 }, 0).expect("a record");
        assert_eq!(rec.user.as_deref(), Some("bob"));
        assert_eq!(rec.kind, None);
    }

    #[test]
    fn other_scopes_and_grants_without_a_token_are_not_steps() {
        let mut w = StepWatch::default();
        let part = LockEvent::HeldByOther { scope: "part/h1".into(), holder: "c~1".into(), kind: Some("x".into()), token: Some(3), lease_ms: None };
        assert_eq!(w.see(&part, 0), None);
        let tokenless = LockEvent::HeldByOther { scope: STEP_SCOPE.into(), holder: "c~1".into(), kind: None, token: None, lease_ms: None };
        assert_eq!(w.see(&tokenless, 0), None);
        let rec = w.see(&LockEvent::StepOrdered { token: 3, seq: 9 }, 0).expect("a record");
        assert_eq!(rec.user, None, "a part hold is not remembered as the step's holder");
    }

    /// Review INT M-8: a release naming its grant drops exactly that grant's holder; one naming
    /// none drops the only one waiting.
    #[test]
    fn a_release_drops_exactly_the_grant_it_names() {
        let released = |token| LockEvent::Released { scope: STEP_SCOPE.into(), reason: Some(ReleaseReason::Timeout), seq: None, token };
        let mut w = StepWatch::default();
        w.see(&held(1, "alice~1", Some("table")), 0);
        w.see(&held(2, "bob~2", Some("table")), 0);
        assert_eq!(w.see(&released(Some(1)), 0), None);
        assert_eq!(w.see(&LockEvent::StepOrdered { token: 2, seq: 5 }, 0).and_then(|r| r.user).as_deref(), Some("bob"));
        w.see(&held(3, "carol~3", None), 0);
        w.see(&released(None), 0);
        assert!(w.holders.is_empty(), "a tokenless release left the only grant");
    }

    #[test]
    fn remembered_grants_are_bounded() {
        let mut w = StepWatch::default();
        for t in 0..(HOLDERS_MAX as u64 + 10) {
            w.see(&held(t, "u~1", None), 0);
        }
        assert_eq!(w.holders.len(), HOLDERS_MAX);
        assert_eq!(w.see(&LockEvent::StepOrdered { token: 0, seq: 1 }, 0).and_then(|r| r.user), None);
    }

    #[test]
    fn jitter_stays_within_twenty_percent() {
        for r in 0..1000 {
            let j = jittered(10_000, r);
            assert!((8_000..=12_000).contains(&j), "{j}");
        }
        assert_eq!(jittered(10_000, 40), 12_000);
        assert_eq!(jittered(10_000, 0), 8_000);
        assert_eq!(jittered(0, 7), 0);
    }

    #[test]
    fn a_grant_held_at_the_join_is_seeded_once() {
        let mut w = StepWatch::default();
        w.seed("carol~9", Some("lists"), 4);
        let rec = w.see(&LockEvent::StepOrdered { token: 4, seq: 30 }, 1).expect("a record");
        assert_eq!((rec.user.as_deref(), rec.kind.as_deref()), (Some("carol"), Some("lists")));
        // The lock is still reported held next turn: it is not taken again after its op.
        w.seed("carol~9", Some("lists"), 4);
        assert_eq!(w.see(&LockEvent::StepOrdered { token: 4, seq: 30 }, 2).and_then(|r| r.user), None);
    }

    #[test]
    fn routes_are_checked() {
        assert_eq!(checked_route("/room/{room}/steps/").as_deref(), Ok("room/{room}/steps"));
        assert_eq!(checked_route("audit/steps").as_deref(), Ok("audit/steps"));
        for bad in ["", "../x", "http://evil/x", "a//b", "a/{room}/{room}", "a/{x}", "a b", "a?x=1", "a/{room"] {
            assert!(checked_route(bad).is_err(), "{bad:?} was accepted");
        }
    }

    #[test]
    fn the_poster_queue_is_bounded_and_counts_what_it_drops() {
        let mut p = Poster { queue: VecDeque::new(), dropped: 0, closed: false, flushes: Vec::new() };
        for i in 0..(QUEUE_MAX as u64 + 5) {
            p.push(StepRecord { seq: i, token: 1, user: None, kind: None, at: 0 });
        }
        assert_eq!(p.queue.len(), QUEUE_MAX);
        assert_eq!(p.dropped, 5);
        assert_eq!(p.queue.front().map(|r| r.seq), Some(5));
    }
}
