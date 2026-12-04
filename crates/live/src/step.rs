//! Exclusive steps (step design 2.7): the holder's and the peers' side of a short, room-wide
//! lock for one change live editing cannot merge yet.
//!
//! A **step** asks for [`STEP_SCOPE`]; the relay grants it to one editor (the **holder**) under
//! a fencing token and tells the others (the **peers**). Each peer pauses: its window keeps the
//! input it takes, its own edits go out, and once they are all ordered it sends `step_ready`.
//! The holder waits until it has applied the room up to the grant and every waited peer is
//! ready (or [`DRAIN_MS`] have passed since the grant), runs the command once, and sends the
//! whole change as **one** fenced op ([`craft_collab::Live::step_edit`]). The relay orders it,
//! marks it with the token and releases the lock itself; the peers apply it and resume.
//!
//! This module is the state machine. It holds no hub and no clock: [`crate::LiveEditing`] feeds
//! it the relay's lock answers and the `step_ready` and `standby` ephemerals as its pump reads
//! them, and carries out what it asks for (a lock, an unlock, an ephemeral). The holder side
//! wraps [`Ordered`] unchanged, so the queue, the fence, the re-ask on a release, the ten-second
//! give-up and the take-back are GridCraft's ordered path; the drain, the peer side and the
//! standby are what a step adds.
//!
//! # For the app (the holder)
//!
//! The calls mirror a lock the app polls, one answer at a time ([`LockAnswer`]):
//!
//! 1. [`crate::LiveEditing::step_request`] with the step's `kind` (a short code, see
//!    [`craft_collab::step_kind`]) and whether it is on the slow list.
//! 2. Each frame, after [`crate::LiveEditing::pump`], take [`crate::LiveEditing::step_poll`]:
//!    [`LockAnswer::Busy`] (another editor's step runs: show "Waiting for {holder}'s change…";
//!    this machine asks again by itself when that step ends, or when the relay said to ask
//!    again, its `retry_ms`; a refusal naming this window itself is its own older step still
//!    ending, which is waited for the same way and never told as `Busy`), [`LockAnswer::Granted`],
//!    [`LockAnswer::Drained`] (run the command now, once), [`LockAnswer::Ordered`] (the room
//!    took it; the lock is already given back) or [`LockAnswer::Failed`].
//! 3. On `Drained`: run the command, then send its edits as the step with
//!    [`crate::LiveEditing::step_flush`] (the edits the engine reported, through
//!    [`crate::LiveApp::local`]) or [`crate::LiveEditing::step_with`] (edits made on the
//!    replica directly). A command that changed nothing gives the lock back with
//!    [`crate::LiveEditing::step_release`].
//!
//! A step that gives up waiting for its grant ([`StepFailure::GaveUp`]) tells the relay with an
//! unlock, so the relay drops its place in the queue. A step is never sent with less than the
//! relay's fence margin (min([`FENCE_MARGIN_MS`], lease / 4)) plus a round trip of its lease
//! left: the relay would refuse it, so it ends as [`StepFailure::Timeout`], unsent. A command
//! that may run long asks for the slow lease. A `lock_released` naming a grant older than the
//! newest this window heard of is a late word on a step already over, and is ignored.
//!
//! Exactly one terminal word per step: `Ordered`, or `Failed` from `step_poll`, or an `Err` from
//! the send. A send that returned `Err` is never followed by a `Failed` answer for the same step.
//! [`StepEvent::Failed`] goes out exactly once per failed step, whatever path ended it, so a
//! window shows failures from the events only.
//!
//! # For the app (a peer)
//!
//! [`crate::LiveEditing::paused`] is `Some` from [`StepEvent::Paused`] to the one
//! [`StepEvent::Resumed`] that ends it. While paused, keep input in the window's own queue and
//! replay it after `Resumed`. The contract this side keeps for that queue:
//!
//! - **Landed**: [`StepEvent::Applied`] then [`StepEvent::Resumed`] with [`Resume::Landed`],
//!   both after the step's op is in the replica and the engine ([`crate::LiveApp::apply`] ran
//!   in the same pump, before), so the replay runs on the document with the step in it.
//! - The pause never outlasts the relay's lease by more than [`WATCHDOG_EXTRA_MS`]
//!   ([`Resume::Watchdog`]), nor the link ([`Resume::LinkDropped`]), nor the page
//!   ([`crate::LiveEditing::closing`], [`Resume::Closing`]).
//! - Edits that reach the pump while paused are still shared as usual: the pause is
//!   cooperative, nothing is refused for it. `step_ready` goes out only once every own edit
//!   is ordered ([`crate::LiveEditing::local_settled`]), so such an edit is in the room before
//!   the holder runs, or, after [`DRAIN_MS`], merges as any concurrent edit does.
//! - A read-only window pauses too (it shows the bar) but sends no `step_ready`; the holder
//!   does not wait for it.
//!
//! A hidden window says so with [`crate::LiveEditing::set_standby`]: once its edits are
//! settled it sends `standby {on: true}`, and a holder does not wait for it.

use std::collections::{HashMap, VecDeque};

use craft_collab::{LockEvent, LockState, ReleaseReason, STEP_SCOPE, Standby, StepCaps, StepReady};
use serde_json::{Value, json};

use crate::ordered::{Action, Ordered, Polled};

pub use crate::ordered::GIVE_UP_MS;

/// The longest a holder waits for the other editors to drain, from its grant (step design 2.7).
pub const DRAIN_MS: f64 = 1_500.0;
/// A paused window resumes by itself this long after the lease it was told ends.
pub const WATCHDOG_EXTRA_MS: f64 = 2_000.0;
/// After the lease, how long a sent step waits for the room's answer before the replica is
/// marked for a resync from the room (step design section 15, merge condition).
pub const ORDER_SLACK_MS: f64 = 2_000.0;
/// The step lease when neither the grant nor the room's terms say (step design 2.5).
pub const STEP_LEASE_MS: u64 = 10_000;
/// The lease a relay grants a step on the slow list (the holder times its step by the grant's
/// own lease, never by this).
pub const STEP_SLOW_LEASE_MS: u64 = 30_000;
pub use craft_collab::{FENCE_MARGIN_MS, MAX_ROUND_TRIP_MS, MIN_ROUND_TRIP_MS};

/// Why this editor's own step did not happen, as the transport sees it. An app adds its own
/// reasons (a change it cannot carry, an undo conflict) on top.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StepFailure {
    /// Asked for [`GIVE_UP_MS`] without a grant.
    GaveUp,
    /// The lease ran out before the op was ordered (`lock_released {reason: "timeout"}`).
    Timeout,
    /// The grant was lost (`fenced`, `lock_lost`, a staged step's grant ended).
    LockLost,
    /// The link dropped before the step could be sent, or its grant went with the link.
    LinkLost,
    /// The replica broke while the step ran.
    ReplicaBroken,
    /// The relay could not take the lock now and stopped asking again (`retry`).
    Retry,
    /// The app's own mapping refused the step's edit (it is put back).
    NotShared,
    /// Larger than the room takes (`step_too_large`, `stage_too_large`, or measured here).
    TooLarge,
    /// No link to the other editors when the step was asked for or sent.
    Offline,
    /// `step_unavailable`, or the room said steps are not available: why is
    /// [`crate::LiveEditing::steps_off_reason`].
    Unavailable,
    /// `step_rate`: the guard against a client looping (not a user-visible limit).
    Rate,
    /// `step_no_right`: this editor's ticket has no step right.
    NoRight,
    /// `step_read_only`, or a read-only ticket.
    ReadOnly,
    /// The step was sent, its outcome unknown, and no answer came by the lease plus
    /// [`ORDER_SLACK_MS`] while the link stayed up: the replica was given up for a resync from
    /// the room (the link ends as broken, its unconfirmed state handed to
    /// [`crate::LiveApp::unmerged`]).
    Unsettled,
}

impl StepFailure {
    /// A short stable code, for logs and the host report.
    #[must_use]
    pub fn code(self) -> &'static str {
        match self {
            StepFailure::GaveUp => "gave_up",
            StepFailure::Timeout => "timeout",
            StepFailure::LockLost => "lock_lost",
            StepFailure::LinkLost => "link_lost",
            StepFailure::ReplicaBroken => "replica_broken",
            StepFailure::Retry => "retry",
            StepFailure::NotShared => "not_shared",
            StepFailure::TooLarge => "too_large",
            StepFailure::Offline => "offline",
            StepFailure::Unavailable => "unavailable",
            StepFailure::Rate => "rate",
            StepFailure::NoRight => "no_right",
            StepFailure::ReadOnly => "read_only",
            StepFailure::Unsettled => "unsettled",
        }
    }

    /// The failure a relay code means (a step refusal, `fenced`, `retry`).
    #[must_use]
    pub fn of_code(code: Option<&str>) -> StepFailure {
        match code {
            Some(craft_collab::STEP_UNAVAILABLE) => StepFailure::Unavailable,
            Some(craft_collab::STEP_RATE) => StepFailure::Rate,
            Some(craft_collab::STEP_TOO_LARGE | craft_collab::STAGE_TOO_LARGE) => StepFailure::TooLarge,
            Some(craft_collab::STEP_NO_RIGHT) => StepFailure::NoRight,
            Some(craft_collab::STEP_READ_ONLY) => StepFailure::ReadOnly,
            Some(craft_collab::RETRY) => StepFailure::Retry,
            Some(craft_collab::STEP_TOO_LATE) => StepFailure::Timeout,
            _ => StepFailure::LockLost,
        }
    }
}

/// How sending a step went (review P-1): whether any byte of it can be ordered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendError {
    /// Nothing reached the transport, and the engine's edits were put back (or, for
    /// [`crate::LiveEditing::step_with`], the closure never ran or made nothing that stays).
    NotSent(StepFailure),
    /// The room will never have it, and the replica is already back at the room's state (the
    /// take-back runs at once; [`crate::LiveApp::reset`] and `resync` follow at the next pump).
    /// The app does not rebuild anything itself.
    Refused(StepFailure),
    /// It was handed to the transport and the link failed: the room may have it. The replica
    /// keeps it; the room's answer settles it ([`LockAnswer::Ordered`], or [`LockAnswer::Failed`]
    /// after a take-back), or the replica is given up for a resync ([`StepFailure::Unsettled`]).
    ///
    /// The step is already in the undo history as its [`StepUndo`] mode said, with
    /// `undo_steps` replica undo steps, as for [`StepSent::Sent`]: an app that keeps its own
    /// record of steps (W1's `StepRecord.steps`) records that count now, and drops the record
    /// only if the step is taken back.
    Unknown { why: StepFailure, undo_steps: usize },
}

impl SendError {
    /// The failure to report.
    #[must_use]
    pub fn why(self) -> StepFailure {
        match self {
            SendError::NotSent(f) | SendError::Refused(f) | SendError::Unknown { why: f, .. } => f,
        }
    }
}

/// The room's next word on this editor's step, one per [`crate::LiveEditing::step_poll`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LockAnswer {
    /// Another editor's step holds the lock: `holder` is its display name. The request stays;
    /// it is asked again when that step ends, until [`GIVE_UP_MS`].
    Busy { holder: String },
    /// The lock is this editor's under fencing token `token`; the room drains.
    Granted { token: u64 },
    /// The room drained (or [`DRAIN_MS`] passed): run the command now, once, and send it.
    Drained { token: u64 },
    /// The room ordered the step's op; the lock is given back.
    Ordered { token: u64 },
    /// The step did not happen (or, after a send, was taken back: the replica is the room's).
    Failed(StepFailure),
}

/// How a step's edits enter this window's undo history
/// ([`crate::LiveEditing::step_flush`], [`crate::LiveEditing::step_with`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StepUndo {
    /// A new edit: one undo step (of the replica steps it added; its untracked edits add
    /// none), and the redo history is dropped.
    Edit,
    /// The step undoes the newest undo step (Undo run as a step): that step moves to redo.
    Undo,
    /// The step redoes the newest redo step: it moves back to undo.
    Redo,
    /// Outside the undo history: nothing changes in it.
    Untracked,
}

/// What became of a step the window sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StepSent {
    /// Sent as the step's one op (or its outcome is the room's to settle). `undo_steps` is how
    /// many replica undo steps it added to the history it went into ([`StepUndo`]): to undo for
    /// an edit or a redo, to redo for an undo; `0` when untracked.
    Sent { undo_steps: usize },
    /// The command changed nothing: the lock went back at once.
    Unchanged,
}

/// Why the relay released a step's lock ([`craft_collab::ReleaseReason`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Release {
    Done,
    Left,
    Timeout,
    Unlocked,
    /// A reason this build does not know, or none (an older relay).
    Other,
}

impl Release {
    fn of(reason: Option<ReleaseReason>) -> Release {
        match reason {
            Some(ReleaseReason::Done) => Release::Done,
            Some(ReleaseReason::Left) => Release::Left,
            Some(ReleaseReason::Timeout) => Release::Timeout,
            Some(ReleaseReason::Unlocked) => Release::Unlocked,
            Some(ReleaseReason::Other) | None => Release::Other,
        }
    }
}

/// Why a paused window resumed (the peer table of step design 2.7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Resume {
    /// The step's op was applied here.
    Landed,
    /// `lock_released` came without the op.
    Released(Release),
    /// The link dropped, or a rejoin found no step held.
    LinkDropped,
    /// `lease_ms` + [`WATCHDOG_EXTRA_MS`] on the local clock.
    Watchdog,
    /// The page is closing.
    Closing,
}

/// Another editor's step pausing this window.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pause {
    /// The step's fencing token (0 from a relay that gives none).
    pub token: u64,
    /// The holder's relay peer id.
    pub holder_id: String,
    /// The holder's display name from the roster (the relay takes it from the signed ticket).
    pub holder: String,
    /// The step's kind code (`layout`, `table`); empty when the relay gave none.
    pub kind: String,
    /// How long the lock lasts at most from when this pause began, in milliseconds: the whole
    /// lease for a step heard of at its grant, what was left of it for one found running at a
    /// join (`Joined.locks[].lease_left_ms`).
    pub lease_ms: u64,
}

/// Where this window's own step stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HolderPhase {
    /// Asked; no answer yet.
    Asking,
    /// Another step runs: `holder` is its holder's display name.
    Denied { holder: String },
    /// Granted; the replica catches up with the grant.
    Granted,
    /// Waiting for the other editors' `step_ready`, at most [`DRAIN_MS`].
    Draining,
    /// Drained: the command runs and is sent.
    Running,
    /// Sent: waiting for the room to order it.
    Sent,
}

/// This window's own step, from the request until its last answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Holding {
    pub phase: HolderPhase,
    pub kind: String,
    /// On the slow list (the long lease).
    pub slow: bool,
    /// The grant's fencing token, once granted.
    pub token: Option<u64>,
}

/// A transition, at the machine's clock in milliseconds (the window takes its latency marks
/// from these).
#[derive(Clone, Debug, PartialEq)]
pub enum StepEvent {
    /// Another editor's step paused this window.
    Paused { at_ms: f64, pause: Pause },
    /// That step's op was applied here (just before its [`StepEvent::Resumed`]).
    Applied { at_ms: f64, token: u64 },
    /// The pause ended.
    Resumed { at_ms: f64, token: u64, why: Resume },
    /// This window asked for a step.
    Asked { at_ms: f64, kind: String, slow: bool },
    /// Another step runs; this one waits.
    Denied { at_ms: f64, holder: String },
    /// The lock is this window's.
    Granted { at_ms: f64, token: u64 },
    /// The room drained: the command runs now.
    Drained { at_ms: f64, token: u64 },
    /// The step's edits are being sent ([`crate::LiveEditing::step_flush`] was called).
    Ran { at_ms: f64 },
    /// The step's op went out (or its outcome is unknown and the room settles it).
    Sent { at_ms: f64 },
    /// The own op was ordered (`changed`), or the command changed nothing and the lock went
    /// back.
    Done { at_ms: f64, changed: bool },
    /// The step did not happen, or was taken back. Exactly once per failed step.
    Failed { at_ms: f64, why: StepFailure },
}

/// What [`Steps`] needs from the link at each tick.
pub(crate) struct Ctx<'a> {
    pub now: f64,
    pub applied: u64,
    pub connected: bool,
    /// [`crate::LiveEditing::local_settled`].
    pub settled: bool,
    /// May edit (an edit ticket).
    pub edit: bool,
    pub me: Option<&'a str>,
    pub service_uid: &'a str,
    /// `(peer id, display, may edit)` of everyone in the room.
    pub roster: Vec<(&'a str, &'a str, bool)>,
    pub caps: Option<&'a StepCaps>,
    /// The join's catch-up is over ([`craft_collab::Live::catching_up`] false).
    pub caught_up: bool,
    /// Bytes of this window's own free edits the room has not confirmed
    /// ([`craft_collab::Live::backlog_bytes`]): the step's op carries them.
    pub backlog_bytes: usize,
    /// From the last step request the link actually sent to its grant
    /// ([`craft_collab::Live::lock_round_trip`]): a request refused for now goes again later,
    /// and the wait before that is no part of the link's round trip.
    pub lock_round_trip: Option<f64>,
}

impl Ctx<'_> {
    fn display(&self, peer: &str) -> String {
        self.roster.iter().find(|(p, _, _)| *p == peer).map_or_else(|| crate::uid_of(peer).to_owned(), |(_, d, _)| (*d).to_owned())
    }
    /// The room's step lease, for a grant or a lock that did not name one.
    fn lease(&self) -> u64 {
        self.caps.map(|c| c.lease_ms).filter(|l| *l > 0).unwrap_or(STEP_LEASE_MS)
    }
}

/// What the link carries out for the machine.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Out {
    /// `lock_step(kind, slow)`.
    Lock { kind: String, slow: bool },
    /// `unlock(STEP_SCOPE)`.
    Unlock,
    /// The `step_ready` ephemeral.
    Ready { token: u64, seq: u64 },
    /// The `standby` ephemeral.
    Standby { on: bool, token: Option<u64> },
    /// No answer to a sent step: give the replica up for a resync from the room.
    Break,
}

/// The lock answers and joins a step reads, in wire order.
#[derive(Clone, Debug)]
pub(crate) enum Feed {
    Lock(LockEvent),
    /// A join: the step lock it lists as held by somebody else, if any.
    Joined {
        step_lock: Option<LockState>,
    },
}

/// The holder's progress past [`Ordered`]'s grant.
#[derive(Clone, Debug, PartialEq)]
enum Own {
    /// No step, or [`Ordered`] is still asking or waiting for the grant's sequence.
    Waiting,
    /// [`Ordered`] said run: the other editors drain.
    Draining { token: u64, peers: Vec<String> },
    /// Drained: the app runs and sends.
    Running { token: u64 },
    /// Sent at `since`. After a rejoin `since` is the end of the join's catch-up (`None`
    /// until then), and the resend gets a whole lease for its answer.
    /// `rejoined` is when the last rejoin came; the wait for its catch-up is bounded by a lease.
    Sent { token: u64, since: Option<f64>, rejoined: Option<f64> },
}

/// The pause this window is in.
#[derive(Debug)]
struct Paused {
    pause: Pause,
    since: f64,
    ready_sent: bool,
    /// Released `done` at this sequence before the op was applied: resume once it is.
    until: Option<u64>,
}

/// The step machine of one window: holder and peer side.
pub(crate) struct Steps {
    ordered: Ordered<()>,
    own: Own,
    /// The open request's kind and lease class.
    kind: String,
    slow: bool,
    open: bool,
    /// The current grant's token, its lease as the relay granted it, and when it came.
    token: Option<u64>,
    lease_ms: Option<u64>,
    granted_at: f64,
    /// A release of the held grant came with `timeout`.
    timed_out: bool,
    /// The peer id the last `Denied` named.
    denied_by: Option<String>,
    /// The last `Denied` named this window itself: a step of its own is still ending (the
    /// relay holds an older grant of this peer's). It waits for that release, or for the
    /// denial's `retry_ms`, and never says "waiting for" its own name.
    own_step_ending: bool,
    /// When to ask again after a denial that said `retry_ms` (no release may follow it).
    retry_at: Option<f64>,
    /// The newest step grant this window has heard of (its own, a `presence_lock`, a join's,
    /// an op's, a release's): a release naming an older one is a late word on a step already
    /// over, and is ignored.
    newest_token: u64,
    /// When the last lock request went out, and the round trip its grant took.
    asked_at: f64,
    round_trip: Option<f64>,
    answers: VecDeque<LockAnswer>,
    events: Vec<StepEvent>,
    out: Vec<Out>,
    paused: Option<Paused>,
    /// The latest `step_ready` and `standby` payload from each peer.
    ready: HashMap<String, Value>,
    standby: HashMap<String, Value>,
    /// This window is hidden, and what it told the room last.
    hidden: bool,
    standby_told: Option<(bool, Option<u64>)>,
    closing: bool,
    joins: u64,
}

impl Steps {
    pub fn new() -> Steps {
        Steps {
            ordered: Ordered::new(STEP_SCOPE),
            own: Own::Waiting,
            kind: String::new(),
            slow: false,
            open: false,
            token: None,
            lease_ms: None,
            granted_at: 0.0,
            timed_out: false,
            denied_by: None,
            own_step_ending: false,
            retry_at: None,
            newest_token: 0,
            asked_at: 0.0,
            round_trip: None,
            answers: VecDeque::new(),
            events: Vec::new(),
            out: Vec::new(),
            paused: None,
            ready: HashMap::new(),
            standby: HashMap::new(),
            hidden: false,
            standby_told: None,
            closing: false,
            joins: 0,
        }
    }

    // ---- holder ------------------------------------------------------------------------------

    /// Ask for a step. A request while one is open is the same request: nothing changes.
    pub fn request(&mut self, kind: &str, slow: bool, ctx: &Ctx<'_>) {
        if self.open {
            return;
        }
        self.events.push(StepEvent::Asked { at_ms: ctx.now, kind: kind.to_owned(), slow });
        let refused = if !ctx.edit {
            Some(StepFailure::ReadOnly)
        } else if !ctx.connected {
            Some(StepFailure::Offline)
        } else if !ctx.caps.is_some_and(|c| c.available) {
            Some(StepFailure::Unavailable)
        } else {
            None
        };
        if let Some(why) = refused {
            self.fail(why, ctx.now);
            return;
        }
        self.open = true;
        kind.clone_into(&mut self.kind);
        self.slow = slow;
        self.own = Own::Waiting;
        self.token = None;
        self.timed_out = false;
        self.denied_by = None;
        self.own_step_ending = false;
        self.retry_at = None;
        match self.ordered.request((), ctx.now) {
            Ok(actions) => self.act(actions, ctx.now),
            // The queue still runs an old item (it cannot: `open` guards it). Start over.
            Err(_) => {
                self.ordered = Ordered::new(STEP_SCOPE);
                self.open = false;
                self.fail(StepFailure::LockLost, ctx.now);
            }
        }
    }

    /// The lock request did not go out because the room does not take steps now.
    pub fn lock_refused(&mut self, now: f64) {
        let refusal = LockEvent::Failed {
            scope: STEP_SCOPE.to_owned(),
            code: Some(craft_collab::STEP_UNAVAILABLE.to_owned()),
            detail: String::new(),
            reason: None,
            retry_ms: None,
            token: None,
        };
        let actions = self.ordered.on_lock(&refusal, now);
        self.act(actions, now);
    }

    /// The lock request did not go out (the link is down): a rejoin asks again.
    pub fn ask_failed(&mut self) {
        self.ordered.ask_failed();
    }

    pub fn poll_answer(&mut self) -> Option<LockAnswer> {
        self.answers.pop_front()
    }

    /// The token the app may send the step under now, if it is drained.
    pub fn sendable(&self) -> Option<u64> {
        match self.own {
            Own::Running { token } => Some(token),
            _ => None,
        }
    }

    /// The app's send began.
    pub fn ran(&mut self, now: f64) {
        self.events.push(StepEvent::Ran { at_ms: now });
    }

    /// The app's send ended: `Ok(true)` sent, `Ok(false)` nothing to send.
    pub fn sent(&mut self, outcome: Result<bool, SendError>, now: f64) {
        let Own::Running { token } = self.own else { return };
        match outcome {
            Ok(true) | Err(SendError::Unknown { .. }) => {
                self.own = Own::Sent { token, since: Some(now), rejoined: None };
                self.events.push(StepEvent::Sent { at_ms: now });
            }
            Ok(false) => {
                self.events.push(StepEvent::Done { at_ms: now, changed: false });
                self.finish();
            }
            Err(e) => {
                // Told by the return value: no `Failed` answer follows, only the event.
                self.events.push(StepEvent::Failed { at_ms: now, why: e.why() });
                self.finish();
            }
        }
    }

    /// The app gives the step up, or gives back a lock it no longer needs. A step already sent
    /// is left to the room's answer.
    pub fn release(&mut self, token: Option<u64>, now: f64) {
        if !self.open {
            return;
        }
        if token.is_some() && token != self.token {
            return;
        }
        match self.own {
            Own::Sent { .. } => {}
            Own::Draining { .. } | Own::Running { .. } => {
                self.events.push(StepEvent::Done { at_ms: now, changed: false });
                self.finish();
            }
            Own::Waiting => {
                // Not run yet: drop the request; a grant that still arrives is given back.
                self.ordered = Ordered::new(STEP_SCOPE);
                self.open = false;
                self.token = None;
                self.out.push(Out::Unlock);
                self.events.push(StepEvent::Done { at_ms: now, changed: false });
            }
        }
    }

    /// The replica broke: the step can never be ordered.
    pub fn replica_broken(&mut self, now: f64) {
        if !self.open {
            return;
        }
        let actions = self.ordered.replica_broken();
        self.act(actions, now);
        self.fail(StepFailure::ReplicaBroken, now);
        self.finish();
    }

    pub fn holding(&self, ctx_display: impl Fn(&str) -> String) -> Option<Holding> {
        if !self.open {
            return None;
        }
        let phase = match &self.own {
            Own::Waiting => match (self.ordered.waiting_for(), self.token) {
                // Its own older step is still ending: not "waiting for" itself.
                (Some(_), _) if self.own_step_ending => HolderPhase::Asking,
                (Some(holder), _) => HolderPhase::Denied { holder: ctx_display(holder) },
                (None, Some(_)) => HolderPhase::Granted,
                (None, None) => HolderPhase::Asking,
            },
            Own::Draining { .. } => HolderPhase::Draining,
            Own::Running { .. } => HolderPhase::Running,
            Own::Sent { .. } => HolderPhase::Sent,
        };
        Some(Holding { phase, kind: self.kind.clone(), slow: self.slow, token: self.token })
    }

    // ---- peer --------------------------------------------------------------------------------

    pub fn paused(&self) -> Option<&Pause> {
        self.paused.as_ref().map(|p| &p.pause)
    }

    pub fn set_standby(&mut self, on: bool) {
        self.hidden = on;
    }

    pub fn closing(&mut self, now: f64) {
        self.closing = true;
        self.resume(Resume::Closing, now);
    }

    /// A `step_ready` or `standby` ephemeral from `origin`.
    pub fn ephemeral(&mut self, origin: &str, kind: &str, payload: &Value) {
        match kind {
            craft_collab::STEP_READY_KIND => {
                self.ready.insert(origin.to_owned(), payload.clone());
            }
            craft_collab::STANDBY_KIND => {
                self.standby.insert(origin.to_owned(), payload.clone());
            }
            _ => {}
        }
    }

    pub fn take_events(&mut self) -> Vec<StepEvent> {
        std::mem::take(&mut self.events)
    }

    pub fn take_out(&mut self) -> Vec<Out> {
        std::mem::take(&mut self.out)
    }

    /// The ephemeral asked for did not go out: try again at the next tick.
    pub fn ready_unsent(&mut self) {
        if let Some(p) = self.paused.as_mut() {
            p.ready_sent = false;
        }
    }

    pub fn standby_unsent(&mut self) {
        self.standby_told = None;
    }

    // ---- the tick ----------------------------------------------------------------------------

    /// One pump: the lock answers and joins read since the last one, in order, then the timers.
    pub fn tick(&mut self, feed: Vec<Feed>, ctx: &Ctx<'_>) {
        for item in feed {
            match item {
                Feed::Lock(event) => self.on_lock(&event, ctx),
                Feed::Joined { step_lock } => self.on_join(step_lock, ctx),
            }
        }
        // The give-up first: a request due again at the same time is not sent just before it.
        self.poll_ordered(ctx);
        self.ask_again(ctx.now);
        self.drain(ctx);
        self.timers(ctx);
        self.peer_tick(ctx);
    }

    fn on_lock(&mut self, event: &LockEvent, ctx: &Ctx<'_>) {
        let now = ctx.now;
        match event {
            LockEvent::Granted { token: Some(token), lease_ms, .. } if self.open && self.token.is_none() => {
                self.newest_token = self.newest_token.max(*token);
                let round_trip = ctx.lock_round_trip.unwrap_or(now - self.asked_at);
                self.round_trip = Some(round_trip.clamp(MIN_ROUND_TRIP_MS, MAX_ROUND_TRIP_MS));
                self.retry_at = None;
                self.own_step_ending = false;
                self.token = Some(*token);
                self.lease_ms = *lease_ms;
                self.granted_at = now;
                self.timed_out = false;
                self.answers.push_back(LockAnswer::Granted { token: *token });
                self.events.push(StepEvent::Granted { at_ms: now, token: *token });
            }
            LockEvent::Denied { holder, retry_ms, .. } if self.open && matches!(self.own, Own::Waiting) && self.token.is_none() => {
                // No release may follow (the step goes to a waiter that never claims it, or a
                // done step's lease still holds it): ask again then, if nothing comes first.
                self.retry_at = retry_ms.map(|ms| now + ms as f64);
                self.denied_by = Some(holder.clone());
                self.own_step_ending = Some(holder.as_str()) == ctx.me;
                if self.own_step_ending {
                    // A step of this window's own is still ending (an older link's, or one
                    // whose lease the relay still holds): ask again on its release.
                    log::debug!("live: a step request waits for this window's own last step to end");
                } else {
                    let name = ctx.display(holder);
                    self.answers.push_back(LockAnswer::Busy { holder: name.clone() });
                    self.events.push(StepEvent::Denied { at_ms: now, holder: name });
                }
            }
            LockEvent::HeldByOther { holder, token, kind, lease_ms, .. } => {
                if let Some(token) = token {
                    self.newest_token = self.newest_token.max(*token);
                }
                if self.open && self.ordered.waiting_for().is_some() && self.denied_by.as_deref() != Some(holder) && Some(holder.as_str()) != ctx.me {
                    self.own_step_ending = false;
                    // The step this one waits for changed hands.
                    self.denied_by = Some(holder.clone());
                    let name = ctx.display(holder);
                    self.answers.push_back(LockAnswer::Busy { holder: name.clone() });
                    self.events.push(StepEvent::Denied { at_ms: now, holder: name });
                }
                let lease = lease_ms.unwrap_or_else(|| ctx.lease());
                self.pause(holder, ctx.display(holder), token.unwrap_or(0), kind.clone().unwrap_or_default(), lease, ctx);
            }
            LockEvent::StepOrdered { token, .. } => {
                self.newest_token = self.newest_token.max(*token);
                if let Own::Sent { token: mine, .. } = self.own
                    && mine == *token
                {
                    self.answers.push_back(LockAnswer::Ordered { token: *token });
                    self.events.push(StepEvent::Done { at_ms: now, changed: true });
                    self.finish();
                }
                if self.paused.as_ref().is_some_and(|p| p.pause.token == *token) {
                    self.events.push(StepEvent::Applied { at_ms: now, token: *token });
                    self.resume(Resume::Landed, now);
                }
            }
            // The grant this window was given is gone before it ran under it: `Ordered` gives it
            // back and asks again, and the next grant is the one to take.
            LockEvent::Lost { token, .. } if Some(*token) == self.token && matches!(self.own, Own::Waiting) => {
                self.token = None;
                self.lease_ms = None;
                self.granted_at = 0.0;
                self.timed_out = false;
            }
            LockEvent::Released { reason, seq, token, .. } => {
                if let Some(token) = *token {
                    // A late word on a step already over (a `timeout` after its `done`, the
                    // lease of a step the relay's bus kept) is nothing this window waits on.
                    // The steps it waits on, when it knows them, are named; only otherwise does
                    // an older token tell (tokens may start lower after the bus lost its count).
                    let waited: Vec<u64> = self.paused.iter().map(|p| p.pause.token).filter(|t| *t != 0).chain(self.token).collect();
                    let late = if waited.is_empty() { token < self.newest_token } else { !waited.contains(&token) };
                    if late {
                        log::debug!("live: ignored the release of step {token}, not one this window waits on");
                        return;
                    }
                    self.newest_token = token;
                }
                match (reason, seq, self.paused.as_mut()) {
                    // Done, but the op is not in this replica yet (a catch-up, a gap): the
                    // pause lasts until it is, bounded by the watchdog.
                    (Some(ReleaseReason::Done), Some(seq), Some(p)) if ctx.applied < *seq => p.until = Some(*seq),
                    (_, _, Some(_)) => self.resume(Resume::Released(Release::of(*reason)), now),
                    _ => {}
                }
                if self.token.is_some() && token.is_none_or(|t| Some(t) == self.token) && *reason == Some(ReleaseReason::Timeout) {
                    self.timed_out = true;
                }
            }
            _ => {}
        }
        // Fed whatever the state: an idle queue gives back a grant nobody waits for any more.
        let actions = self.ordered.on_lock(event, now);
        self.act(actions, now);
    }

    fn on_join(&mut self, step_lock: Option<LockState>, ctx: &Ctx<'_>) {
        let now = ctx.now;
        self.joins += 1;
        // Peer: a pause the rejoin does not confirm ends; one it lists begins.
        let held = step_lock.as_ref().map(|l| (l.holder.clone(), l.token.unwrap_or(0)));
        if let Some(p) = &self.paused
            && held.as_ref().is_none_or(|(h, t)| *h != p.pause.holder_id || *t != p.pause.token)
        {
            self.resume(Resume::LinkDropped, now);
        }
        // Tokens start over with the join (a relay restarted with a new bus counts afresh).
        self.newest_token = step_lock.as_ref().and_then(|l| l.token).unwrap_or(0);
        if let Some(lock) = step_lock {
            // A step already running: its watchdog counts what is left of its lease, not all of it.
            let lease = lock.lease_left_ms.or(lock.lease_ms).unwrap_or_else(|| ctx.lease());
            self.pause(&lock.holder, ctx.display(&lock.holder), lock.token.unwrap_or(0), lock.kind.unwrap_or_default(), lease, ctx);
        }
        // Holder.
        if !self.open || self.joins <= 1 {
            return;
        }
        let actions = self.ordered.rejoined(now);
        self.act(actions, now);
        match self.own {
            Own::Draining { .. } | Own::Running { .. } => {
                // The grant went with the old link before anything was sent.
                self.fail(StepFailure::LinkLost, now);
                self.finish();
            }
            // The resend settles it; its answer is timed from the end of the catch-up.
            Own::Sent { token, .. } => self.own = Own::Sent { token, since: None, rejoined: Some(now) },
            Own::Waiting => {
                // A grant not run under yet is asked for again by `Ordered`.
                self.token = None;
            }
        }
    }

    fn poll_ordered(&mut self, ctx: &Ctx<'_>) {
        if !self.open {
            return;
        }
        let now = ctx.now;
        match self.ordered.poll(ctx.applied, now) {
            Polled::Nothing => {}
            Polled::Run(_) => match self.token {
                Some(token) => {
                    let peers = self.waited_peers(token, ctx);
                    self.own = Own::Draining { token, peers };
                }
                None => {
                    // A grant with no fencing token: a relay without steps. Never run unfenced.
                    self.fail(StepFailure::Unavailable, now);
                    self.finish();
                }
            },
            Polled::GaveUp { .. } => {
                // Tell the relay this window no longer waits, so it holds nobody up behind it.
                self.out.push(Out::Unlock);
                self.open = false;
                self.retry_at = None;
                self.fail(StepFailure::GaveUp, now);
            }
            Polled::Refused { code, .. } => {
                self.open = false;
                self.fail(StepFailure::of_code(code.as_deref()), now);
            }
            Polled::LockLost { .. } => {
                let why = if self.timed_out { StepFailure::Timeout } else { StepFailure::LockLost };
                self.fail(why, now);
                self.finish();
            }
            Polled::RunRefused { code, .. } => {
                let why = match code.as_deref() {
                    Some(craft_collab::STAGE_GRANT_ENDED | craft_collab::STAGE_INCOMPLETE | craft_collab::STAGE_ORDER) => StepFailure::LockLost,
                    c => StepFailure::of_code(c),
                };
                self.fail(why, now);
                self.finish();
            }
        }
    }

    /// The editors the holder waits for: everyone in the room who may edit, but this window,
    /// the document service and windows on standby for this step.
    fn waited_peers(&self, token: u64, ctx: &Ctx<'_>) -> Vec<String> {
        ctx.roster
            .iter()
            .filter(|(peer, _, edit)| *edit && Some(*peer) != ctx.me && crate::uid_of(peer) != ctx.service_uid)
            .filter(|(peer, _, _)| !self.on_standby(peer, token))
            .map(|(peer, _, _)| (*peer).to_owned())
            .collect()
    }

    fn on_standby(&self, peer: &str, token: u64) -> bool {
        self.standby.get(peer).and_then(|p| Standby::for_step(p, token)).unwrap_or(false)
    }

    fn drain(&mut self, ctx: &Ctx<'_>) {
        let Own::Draining { token, peers } = &mut self.own else { return };
        let token = *token;
        // Gone, or gone hidden: not waited for.
        peers.retain(|p| ctx.roster.iter().any(|(r, _, _)| r == p));
        let standby = &self.standby;
        peers.retain(|p| !standby.get(p).and_then(|v| Standby::for_step(v, token)).unwrap_or(false));
        let ready = &self.ready;
        let all = peers.iter().all(|p| ready.get(p).and_then(|v| StepReady::for_step(v, token)).is_some_and(|r| ctx.applied >= r.seq));
        // The op carries this window's own unconfirmed edits: in a room that does not stage,
        // they could push a step past `max_bytes` alone, so the drain also waits for them to be
        // confirmed (within the same bound).
        let backlog_clear = ctx.backlog_bytes == 0 || ctx.caps.is_some_and(|c| c.multipart);
        if (all && backlog_clear) || ctx.now - self.granted_at >= DRAIN_MS {
            self.own = Own::Running { token };
            self.answers.push_back(LockAnswer::Drained { token });
            self.events.push(StepEvent::Drained { at_ms: ctx.now, token });
        }
    }

    fn timers(&mut self, ctx: &Ctx<'_>) {
        if !self.open || self.token.is_none() {
            return;
        }
        let now = ctx.now;
        let lease = self.lease_ms.unwrap_or_else(|| ctx.lease()) as f64;
        // After a rejoin the slack starts once the catch-up is over, or a lease after the
        // rejoin at the latest: a catch-up that never ends does not hold the step for ever.
        if let Own::Sent { since, rejoined: Some(at), .. } = &mut self.own
            && since.is_none()
            && ctx.connected
            && (ctx.caught_up || now - *at >= lease)
        {
            *since = Some(now);
        }
        match self.own {
            // Too little of the lease is left for the op to reach the relay in time: it would be
            // refused (`fenced`), so the step ends here, unsent.
            Own::Waiting | Own::Draining { .. } | Own::Running { .. }
                if self.timed_out || now - self.granted_at >= lease - self.send_guard(lease) =>
            {
                self.fail(StepFailure::Timeout, now);
                self.finish();
            }
            Own::Sent { since: Some(since), rejoined, .. }
                if ctx.connected
                    && if rejoined.is_some() {
                        now - since >= lease + ORDER_SLACK_MS
                    } else {
                        now - self.granted_at >= lease + ORDER_SLACK_MS && now - since >= ORDER_SLACK_MS
                    } =>
            {
                // Sent, and no answer by the lease plus the slack on a link that stayed up (or,
                // after a rejoin, a whole lease past its catch-up for the resend's answer): the
                // room's word on it is lost. R1 has no resync from the room's state on a healthy
                // link (its resync is a reopen), so the replica is given up. The replica may hold an op the room does not (or
                // miss one it does), so it is given up for a resync from the room, never
                // released silently (step design 15).
                log::warn!("live: a step's op got no answer by its lease; giving the replica up for a resync from the room");
                self.out.push(Out::Break);
                self.fail(StepFailure::Unsettled, now);
                self.finish();
            }
            _ => {}
        }
    }

    fn peer_tick(&mut self, ctx: &Ctx<'_>) {
        let now = ctx.now;
        if self.paused.is_some() && !ctx.connected {
            self.resume(Resume::LinkDropped, now);
        }
        if let Some(p) = &self.paused
            && p.until.is_some_and(|seq| ctx.applied >= seq)
        {
            self.resume(Resume::Released(Release::Done), now);
        }
        if let Some(p) = &self.paused
            && now - p.since >= p.pause.lease_ms as f64 + WATCHDOG_EXTRA_MS
        {
            self.resume(Resume::Watchdog, now);
        }
        let paused_token = self.paused.as_ref().map(|p| p.pause.token);
        if let Some(p) = self.paused.as_mut()
            && !p.ready_sent
            && ctx.settled
            && ctx.connected
            && ctx.edit
        {
            p.ready_sent = true;
            self.out.push(Out::Ready { token: p.pause.token, seq: ctx.applied });
        }
        // Standby: on once settled (naming the step it answers, if any), off at once.
        let want =
            if self.hidden { ctx.settled.then_some((true, paused_token)) } else { self.standby_told.filter(|(on, _)| *on).map(|_| (false, None)) };
        if let Some(want) = want
            && ctx.connected
            && self.standby_told != Some(want)
        {
            self.standby_told = Some(want);
            self.out.push(Out::Standby { on: want.0, token: want.1 });
        }
    }

    fn pause(&mut self, holder_id: &str, holder: String, token: u64, kind: String, lease_ms: u64, ctx: &Ctx<'_>) {
        if self.closing || Some(holder_id) == ctx.me {
            return;
        }
        if let Some(p) = &self.paused {
            if p.pause.token == token && p.pause.holder_id == holder_id {
                return;
            }
            // A new step while the last one's end was never heard.
            self.resume(Resume::Released(Release::Other), ctx.now);
        }
        let pause = Pause { token, holder_id: holder_id.to_owned(), holder, kind, lease_ms };
        self.events.push(StepEvent::Paused { at_ms: ctx.now, pause: pause.clone() });
        self.paused = Some(Paused { pause, since: ctx.now, ready_sent: false, until: None });
    }

    fn resume(&mut self, why: Resume, now: f64) {
        if let Some(p) = self.paused.take() {
            self.events.push(StepEvent::Resumed { at_ms: now, token: p.pause.token, why });
        }
    }

    /// A denial said when to ask again (`retry_ms`) and that time came with no release: ask
    /// again. The give-up still counts from the first request.
    fn ask_again(&mut self, now: f64) {
        if !self.open || self.retry_at.is_none_or(|at| now < at) {
            return;
        }
        self.retry_at = None;
        let actions = self.ordered.ask_again(now);
        self.act(actions, now);
    }

    /// How much of the lease must be left for a step op to be sent: the relay's fence margin,
    /// min([`FENCE_MARGIN_MS`], lease / 4), plus one round trip (the grant's, at least
    /// [`MIN_ROUND_TRIP_MS`]).
    fn send_guard(&self, lease: f64) -> f64 {
        craft_collab::step_send_guard(lease, self.round_trip)
    }

    /// Whether the drained step is too late to send now: less than [`Steps::send_guard`] of
    /// its lease is left, so the relay would refuse its op.
    pub fn too_late(&self, ctx: &Ctx<'_>) -> bool {
        let lease = self.lease_ms.unwrap_or_else(|| ctx.lease()) as f64;
        self.token.is_some() && (self.timed_out || ctx.now - self.granted_at >= lease - self.send_guard(lease))
    }

    // ---- helpers -----------------------------------------------------------------------------

    /// Carry out `actions` at `now` (a lock request starts the round trip its grant measures).
    fn act(&mut self, actions: Vec<Action>, now: f64) {
        if actions.contains(&Action::SendLock) {
            self.asked_at = now;
            self.retry_at = None;
        }
        self.do_actions(actions);
    }

    fn do_actions(&mut self, actions: Vec<Action>) {
        for a in actions {
            self.out.push(match a {
                Action::SendLock => Out::Lock { kind: self.kind.clone(), slow: self.slow },
                Action::SendUnlock => Out::Unlock,
            });
        }
    }

    fn fail(&mut self, why: StepFailure, now: f64) {
        self.answers.push_back(LockAnswer::Failed(why));
        self.events.push(StepEvent::Failed { at_ms: now, why });
    }

    /// The run ends: the lock goes back (the unlock also ends the client's fence) and the
    /// machine is idle.
    fn finish(&mut self) {
        let actions = self.ordered.finish(true);
        if actions.is_empty() {
            // Not running (asking, or granted and still catching up), or the unlock already
            // went (a broken replica): start the queue over and give back whatever it held.
            self.ordered = Ordered::new(STEP_SCOPE);
            self.out.push(Out::Unlock);
        }
        self.do_actions(actions);
        self.retry_at = None;
        self.own_step_ending = false;
        self.own = Own::Waiting;
        self.open = false;
        self.token = None;
        self.lease_ms = None;
        self.timed_out = false;
    }
}

/// The `step_ready` payload.
pub(crate) fn ready_payload(token: u64, seq: u64) -> Value {
    json!({"token": token, "seq": seq})
}

/// The `standby` payload.
pub(crate) fn standby_payload(on: bool, token: Option<u64>) -> Value {
    match token {
        Some(t) => json!({"on": on, "token": t}),
        None => json!({"on": on}),
    }
}
