//! A connected relay session with a shared yrs document, for native and browser hubs.
//!
//! The app maps its own content onto the blocks of a [`LiveDoc`] (a paragraph, a text frame).
//! This type owns the socket, the ordering session and the document replica, so WordCraft and
//! DeckCraft do not each carry a copy, and a wasm build uses the same code path as a desktop one.
//!
//! # The wire
//!
//! Every edit is one yrs update (v1), sent as a [`CRDT_TEXT`] submit whose params are
//! [`TextPayload`]: `{"scope": "doc", "ops": [<base64 update>]}`. The relay retains `ops` per
//! scope for joiners and never reads them, so its replay keeps working unchanged.
//!
//! # Checkpoints
//!
//! A saved file cannot be a joiner's starting point once the room has edited it: seeding its
//! text as client 0 gives different items from the ones the live replicas hold, and every later
//! edit anchored on those items would never land. So a checkpoint is a snapshot op instead,
//! `{"scope": "doc", "snap": true, "ops": [<base64 full state>]}`, made by [`Live::checkpoint`].
//! Once the relay orders it at `S` and nothing remote landed in between, the saver reports
//! `Saved{S - 1}`, so the relay keeps the snapshot plus everything after it.
//!
//! A peer joining for the first time whose first catch-up op is a snapshot starts from that
//! snapshot and ignores the file. Without a snapshot it seeds the file. It never mixes the two.
//!
//! # The join sequence an app has to respect
//!
//! 1. The relay grants an id space in its join payload. [`Live`] makes it the replica's client
//!    id. Nothing may be typed before that, and [`edit`](Live::edit) refuses until it arrives.
//! 2. The relay replays the updates this peer missed. Until the file is loaded they are held.
//! 3. The app seeds the document from the file through [`seed`](Live::seed). The held updates
//!    land on top, and [`seed`] answers with what they changed. When the catch-up began with a
//!    snapshot, `seed` restores that instead and the file's blocks are not used.
//!
//! The order of 2 and 3 does not matter, which is the point of holding. An app that seeds
//! on first paint and a relay that replays immediately both work.

use std::collections::BTreeMap;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{Error, Result};
use crate::hub::Hub;
use crate::proto::{CRDT_TEXT, ClientMsg, FENCED, Fence, PeerId, RETRY, ReleaseReason, STEP_SCOPE, Scope, ServerMsg, StepCaps, is_step_refusal};
use crate::replica::Replica;
use crate::session::{Effect, Session};
use crate::ydoc::{BlockChange, LiveDoc, LiveError};

/// The one scope the document's updates travel under.
pub const DOC_SCOPE: &str = "doc";

/// What rides as `params` on a [`CRDT_TEXT`] command.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TextPayload {
    /// Always [`DOC_SCOPE`]. Kept on the wire because the relay retains updates per scope.
    pub scope: String,
    /// yrs updates (v1), base64.
    pub ops: Vec<String>,
    /// The first of `ops` is a checkpoint snapshot: a full document state.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub snap: bool,
}

impl TextPayload {
    /// The payload for one update.
    #[must_use]
    pub fn new(update: &[u8]) -> TextPayload {
        TextPayload { scope: DOC_SCOPE.to_owned(), ops: vec![update_to_wire(update)], snap: false }
    }

    /// The payload for a checkpoint snapshot of a full state ([`LiveDoc::state`]).
    #[must_use]
    pub fn snapshot(state: &[u8]) -> TextPayload {
        TextPayload { scope: DOC_SCOPE.to_owned(), ops: vec![update_to_wire(state)], snap: true }
    }
}

/// One yrs update as the wire carries it.
#[must_use]
pub fn update_to_wire(update: &[u8]) -> String {
    STANDARD.encode(update)
}

/// One yrs update back from the wire.
pub fn update_from_wire(op: &str) -> std::result::Result<Vec<u8>, LiveError> {
    STANDARD.decode(op).map_err(|_| LiveError::Decode)
}

/// Work the app must do after one [`Live::pump`].
///
/// What the relay said about a lock scope, in the order it said it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LockEvent {
    /// This client holds `scope`. `seq` is the room's sequence at the grant, when the relay says;
    /// an edit under the lock is safe once the replica has applied up to it. `token` is the
    /// grant's fencing token when the relay fences: [`Live`] then sends every edit made while
    /// it holds the lock as an ordered edit under it, and gives it back with [`Live::unlock`].
    ///
    /// `lease_ms` is the lease the relay granted, when it says (a step's: the long one for a
    /// slow step). A holder times its step by it, never by its own guess.
    Granted { scope: Scope, seq: Option<u64>, token: Option<u64>, lease_ms: Option<u64> },
    /// The request was refused; `holder` has the scope. For [`STEP_SCOPE`] it may be the next
    /// waiter instead, or this client itself (a step of its own is still ending), and
    /// `retry_ms`, when the relay says, is when to ask again if no release comes first.
    Denied { scope: Scope, holder: PeerId, retry_ms: Option<u64> },
    /// A scope this client held, or was refused, is free or no longer held. `reason` says why
    /// and `seq` is the step op's sequence when the reason is [`ReleaseReason::Done`], when the
    /// relay says (an older relay says neither). `token` names the step grant that ended, when
    /// the relay says: one older than the grant a client waits on is a late word on a step
    /// already over.
    Released { scope: Scope, reason: Option<ReleaseReason>, seq: Option<u64>, token: Option<u64> },
    /// Somebody else took `scope`. For a step, `kind` is what it is for (a short code, see
    /// [`crate::proto::step_kind`]), `token` the grant's fencing token that the step's op will
    /// carry ([`LockEvent::StepOrdered`]) and `lease_ms` how long the lock lasts at most; an
    /// older relay says none of them.
    HeldByOther { scope: Scope, holder: PeerId, kind: Option<String>, token: Option<u64>, lease_ms: Option<u64> },
    /// The relay refused this client's request for `scope` outright (a step the room cannot
    /// take now: `code` is [`crate::STEP_UNAVAILABLE`] or [`crate::STEP_RATE`]). Unlike
    /// [`LockEvent::Denied`] nobody holds it; asking again on a release does not help.
    ///
    /// `reason` and `retry_ms` are the relay's: why steps are not available (the app's text for
    /// it, as [`crate::StepCaps::reason`]) and how long the relay pauses this client. `token` is
    /// set when this refuses the step's own op, made under that grant (for example
    /// [`crate::STEP_TOO_LARGE`]): the run is already taken back, and no [`LockEvent::Lost`]
    /// follows for it, so this is the end of that grant's run.
    ///
    /// A refusal for now ([`crate::RETRY`], the relay's bus did not answer) is not told: the
    /// request goes again after a backoff, and only after five such answers in a row does
    /// it end here, with that code.
    Failed { scope: Scope, code: Option<String>, detail: String, reason: Option<String>, retry_ms: Option<u64>, token: Option<u64> },
    /// The op at `seq`, made under the step grant `token`, was ordered and is in the replica
    /// now (any [`Work::Doc`] for it came first). A paused editor resumes on its own step's.
    StepOrdered { token: u64, seq: u64 },
    /// This client no longer holds `scope` under the grant `token`: the relay refused an edit
    /// made under it (the lease lapsed and the scope may have been granted again), or a lease
    /// refresh found it gone. When an edit was refused, the edits under the lock that the relay
    /// did not order are taken out of the replica ([`Work::Reset`]) as soon as the relay has
    /// answered every edit made under it, usually in the same pump.
    Lost { scope: Scope, token: u64 },
    /// The room's step terms changed ([`Work::RoomCaps`] says the same from [`Live`]). Never
    /// raised by [`Live`] itself: for a consumer that reads lock answers off the wire in one
    /// stream (craft-live's `take_lock_events`), so a step that became unavailable is told in
    /// order with the refusals that follow.
    RoomCaps { step: Option<StepCaps> },
}

/// Document updates are already merged here. [`Work::Doc`] says what changed, in the replica
/// schema's own terms (`C`, [`BlockChange`] for [`LiveDoc`]), to re-read through [`Live::doc`].
/// Other commands still go through the app's `apply_remote`.
#[derive(Debug)]
pub enum Work<C = BlockChange> {
    /// The relay answered a lock request, released one, or announced somebody else's.
    Lock(LockEvent),
    /// A lock-scoped command that is not a document update.
    Command { command: String, params: Value },
    /// Remote updates landed. Re-read what they changed.
    Doc { changes: Vec<C> },
    /// Load the document from the file, through [`Live::seed`].
    ///
    /// Raised when updates arrive before this replica has loaded it. They are held until it
    /// does, so the app can answer at its own pace.
    SeedWanted { scope: String },
    /// The document cannot be rebuilt from the file plus what the relay kept.
    ///
    /// The relay dropped updates, so the content has to come from somewhere else. The honest
    /// answers are to leave the collaboration or to reopen the file.
    TextIncomplete { scope: String },
    /// An opaque frame from another peer. The relay did not read it and neither did this crate.
    Frame { origin: String, payload: String },
    /// Latest-wins state about another peer: a camera, a selection, a caret.
    Ephemeral { origin: String, kind: String, payload: Value },
    /// The document was replaced by the room's checkpoint snapshot. Re-read every block.
    ///
    /// Raised when the app seeded the file before the catch-up showed that the room had
    /// checkpointed since that file was written.
    Reset,
    /// This replica's checkpoint was ordered at `seq`, and the relay acknowledged the save
    /// report through `seq - 1`: the room's join baseline is that snapshot now. Write the file
    /// now, from the same state the snapshot was taken of.
    Checkpointed { seq: u64 },
    /// The checkpoint was dropped for a reason that can pass, so retrying makes sense. Call
    /// [`Live::checkpoint`] again. Raised when:
    ///
    /// * a remote edit landed between this replica's snapshot and its ordering, so the snapshot
    ///   may miss it;
    /// * the link rejoined, the relay replaced the document, or the replica was reset onto the
    ///   room's own snapshot, so the submit may never be ordered or was taken of a state the
    ///   room does not share;
    /// * the relay refused the snapshot submit or the save report for a reason that may pass
    ///   (it could not order the edit, or no retained snapshot follows the reported sequence);
    /// * the save report never left this client;
    /// * no answer came within the checkpoint timeout (10 s unless
    ///   [`Live::set_checkpoint_timeout`] says otherwise) plus the snapshot's own transfer
    ///   time at [`crate::SLOW_LINK_BYTES_PER_SEC`]. A relay too old to acknowledge a save
    ///   never answers, so against one every checkpoint ends here.
    CheckpointRaced,
    /// The relay refused the checkpoint for a reason a retry does not change: this peer may
    /// only read, or the snapshot is larger than the relay carries. `reason` is the relay's
    /// own words, for the user. Do not retry until something changes (a smaller document, a
    /// ticket that may edit).
    ///
    /// Only a refusal the relay tied to this checkpoint (the snapshot submit's counter, or the
    /// save report's sequence) counts. Other relay errors leave a checkpoint in flight alone.
    CheckpointRefused { reason: String },
    /// The relay refused the connection itself and closed it: `code` is
    /// [`crate::REFUSED_AUTH`] (a bad or expired ticket), [`crate::REFUSED_PROTO`] or
    /// [`crate::REFUSED_FULL`]. The hub stops reconnecting; give it a new ticket with
    /// [`Hub::set_token`] (through [`Live::hub_mut`]) and it connects again.
    ConnectionRefused { code: String, reason: String },
    /// The replica holds local edits the room does not have, and they are about to be dropped:
    /// taken back after a lost ordered run ([`Work::Reset`] follows), or given up with the replica
    /// ([`Work::TextIncomplete`] follows, or the replica broke on a local edit). Raised before the
    /// work that drops them, at the front of the pump's work (or of the next pump's, when the
    /// replica broke inside [`Live::edit`]).
    ///
    /// `state` is this replica's full state (yrs update v1) with those edits in it, taken just
    /// before the drop: restore it ([`Replica::from_state`]) and save it as an "unmerged copy"
    /// so the user loses nothing. `edits` is how many local updates the room lacks, an upper
    /// bound (it counts free edits a take-back keeps and sends again). Raised once per drop; for
    /// a replica yrs found damaged, once, and that state may hold part of a broken update.
    Unmerged { state: Vec<u8>, edits: usize },
    /// The relay joined this link to a room that lost its history (`Joined.history_lost`): it
    /// restarted, or the room was dropped after its grace period, and nobody has checkpointed
    /// since. Raised once per such join.
    ///
    /// * A replica that held a settled document before this join (the document service's
    ///   saver, an editor that stayed open) keeps working. The saver should checkpoint at once
    ///   ([`Live::checkpoint`]): that snapshot is what every other replica restarts from.
    /// * A replica that held nothing from before (a fresh file seed) cannot trust the file: its
    ///   items are not the ones the running replicas hold. It refuses edits
    ///   ([`Live::awaiting_snapshot`]) until the room's next checkpoint snapshot arrives, then
    ///   restarts from it ([`Work::Reset`], or the snapshot is what [`Live::seed`] restores).
    HistoryLost,
    /// Whether the room can take steps changed (on a join, or later): `None` means no steps
    /// here (also from a relay without steps). [`Live::step_caps`] holds the latest.
    RoomCaps { step: Option<StepCaps> },
}

/// Whether a relay error says something a retry cannot change.
///
/// The relay's errors carry no code, so this reads its wording: a read-only ticket, a message
/// past what the relay carries, and a checkpoint past what it retains for joiners.
#[must_use]
pub fn refusal_is_permanent(detail: &str) -> bool {
    // ReadOnly, NotTheSaver and TooLarge (both a submit and a checkpoint snapshot), and nothing
    // else: every other refusal of an edit is sent again.
    detail.starts_with("read-only access")
        || detail.starts_with("only the document service may checkpoint")
        || detail.contains("more than this relay will carry")
        || detail.contains("too large to retain")
        || detail.contains(INVALID_UPDATE)
}

/// The relay's wording (with `code: "invalid"`) for an update it will not order: it does not
/// decode, or its ids overflow. The same bytes would be refused again.
const INVALID_UPDATE: &str = "not a valid document update";

/// [`ServerMsg::Error`]'s `code` for it.
const INVALID: &str = "invalid";

/// The most local edit bytes a replica holds unconfirmed while the link is up. Past it, new local
/// edits are refused ([`Live::buffer_full`]) until the relay has ordered some; nothing held is
/// dropped. Also the most an ordered run's take-back log holds.
pub const MAX_UNCONFIRMED_BYTES: usize = 32 * 1024 * 1024;

/// The most local edit bytes a replica buffers while the link is down. Past it, new local edits
/// are refused until the link is back and the buffer has gone out; nothing buffered is dropped.
///
/// Half the relay's default retention per scope (`TEXT_BYTES`, 2 MiB, and every text edit is in
/// one scope): a reconnect bundle leaves at least half of what the relay keeps for joiners to
/// what the room edited since its last save, so one rejoin alone does not make their replay
/// incomplete. It uploads
/// in about 16 s on a slow link ([`crate::SLOW_LINK_BYTES_PER_SEC`]).
pub const OFFLINE_MAX_BYTES: usize = 1024 * 1024;

/// The detail of the `Error::Malformed` a local edit is refused with past twice the bound
/// ([`Live::edit`], [`Live::edit_all`]), so a caller can tell this refusal (nothing changed; try
/// again once the waiting edits are sent) from a broken or damaged replica.
pub const PAST_BOUND: &str = "too many edits are waiting for the other editors; nothing was changed";

/// The most local edits (separate updates) a replica holds unconfirmed, online or offline. About
/// half an hour of typing at one edit per keystroke; it bounds the per-edit bookkeeping and the
/// merge on the reconnect.
pub const MAX_UNCONFIRMED_EDITS: usize = 10_000;

/// How long a checkpoint may wait for its ordering and the save acknowledgement.
pub const CHECKPOINT_TIMEOUT: Duration = Duration::from_secs(10);

/// The first wait before an edit the relay refused for now is sent again. It doubles on each
/// refusal in a row, up to [`RETRY_MOST`], and starts over once an edit is confirmed.
const RETRY_FIRST: Duration = Duration::from_millis(250);

/// The longest wait before an edit refused for now is sent again.
const RETRY_MOST: Duration = Duration::from_secs(5);

/// How many times a lock request the relay refused for now ([`RETRY`]: its bus did not answer,
/// step design row 20) is sent again before the refusal reaches the app as
/// [`LockEvent::Failed`]. The waits are the relay's `retry_ms`, or [`RETRY_FIRST`] doubling up
/// to [`RETRY_MOST`].
const LOCK_RETRIES: u32 = 5;

/// The longest a lock request refused for now is asked again for, from its first ask, in
/// milliseconds: craft-live's `Ordered` gives up waiting for a lock after as long
/// (`GIVE_UP_MS`), so nothing is asked for after the app stopped waiting.
const LOCK_RETRY_MOST_MS: f64 = 10_000.0;

/// How many of the latest lock answers judged stale [`Live::stale_answer`] remembers: far more
/// than one pump reads. Past it the oldest are forgotten, and a host's copy of such an answer
/// is then taken as fresh, as before stale answers were told apart: it fails open.
pub const STALE_ANSWERS_KEPT: usize = 64;

/// The relay refuses a step op that reaches it with less than min(this, lease / 4) of the lease
/// left (`fenced`): its fence margin.
pub const FENCE_MARGIN_MS: f64 = 1_000.0;
/// The least round trip a holder allows for its op to reach the relay, whatever it measured.
pub const MIN_ROUND_TRIP_MS: f64 = 250.0;
/// The most a measured round trip counts for (a grant held up behind a long catch-up is not
/// the link's speed).
pub const MAX_ROUND_TRIP_MS: f64 = 2_000.0;

/// How much of a step's lease must be left for its op to be sent: the relay's fence margin,
/// min([`FENCE_MARGIN_MS`], lease / 4), plus one round trip (`round_trip`, the grant's, clamped
/// to [`MIN_ROUND_TRIP_MS`]..[`MAX_ROUND_TRIP_MS`]).
pub fn step_send_guard(lease_ms: f64, round_trip: Option<f64>) -> f64 {
    FENCE_MARGIN_MS.min(lease_ms / 4.0) + round_trip.map_or(MIN_ROUND_TRIP_MS, |rt| rt.clamp(MIN_ROUND_TRIP_MS, MAX_ROUND_TRIP_MS))
}

/// Whether a scoped refusal with `code` answers a lock request: no code (a plain lock),
/// `retry`, or a step request's own refusals. A staging code or `step_too_large` refuses a
/// step's parts or op, never a request (review INT J-4).
pub fn answers_lock_request(code: Option<&str>) -> bool {
    use crate::proto::{STEP_NO_RIGHT, STEP_RATE, STEP_READ_ONLY, STEP_UNAVAILABLE};
    matches!(code, None | Some(RETRY | STEP_RATE | STEP_UNAVAILABLE | STEP_NO_RIGHT | STEP_READ_ONLY))
}

/// The scope a lock request's answer from the relay is for, when `msg` is one: a grant, a
/// denial, or a refusal that answers a request ([`answers_lock_request`]). The relay answers one
/// link's lock messages in the order they were sent, so these come in request order.
/// [`Live::stale_answer`] numbers them in that order, from 1, over the link's whole life.
pub fn lock_answer_scope(msg: &ServerMsg) -> Option<&str> {
    match msg {
        ServerMsg::LockGranted { scope, .. } | ServerMsg::LockDenied { scope, .. } => Some(scope),
        ServerMsg::Error { local: None, scope: Some(scope), code, .. } if answers_lock_request(code.as_deref()) => Some(scope),
        ServerMsg::Error { local: None, scope: None, code: Some(code), .. }
            if crate::proto::is_step_refusal(code) && answers_lock_request(Some(code)) =>
        {
            Some(STEP_SCOPE)
        }
        _ => None,
    }
}

/// The lock requests of one scope on the wire ([`Live::lock_asks`]).
#[derive(Debug, Default)]
struct LockAsks {
    /// Sent and not answered yet.
    out: u32,
    /// Of those, the ones sent before the scope was last given back ([`Live::unlock`]): their
    /// answers come first, and are nobody's any more.
    stale: u32,
    /// When the last one went, on [`Live::retry_clock`].
    sent_at: Option<f64>,
    /// From the last request sent to its grant, in milliseconds, for the last grant.
    round_trip: Option<f64>,
}

/// A lock request sent and not answered yet: sent again when the relay refuses it for now.
struct AskedLock {
    /// The request as it went, sent again as it is.
    msg: ClientMsg,
    /// How many refusals for now it has had.
    tries: u32,
    /// When it was first asked for, on [`Live::retry_clock`].
    first_at: Option<f64>,
    /// Refused for now: send it again at this time on [`Live::retry_clock`] (`None` with no
    /// clock: the next pump).
    again: Option<Option<f64>>,
}

/// A checkpoint snapshot this replica sent and the relay has not acknowledged yet.
struct PendingCheckpoint {
    /// The session's counter for the snapshot submit.
    local: u64,
    /// A remote update landed while it was in flight. Those are ordered before it and may be
    /// missing from it, so it must not be reported as saved.
    raced: bool,
    /// Once ordered: the snapshot's sequence, with the save report through the one before it
    /// sent and waiting for the relay's answer.
    ordered: Option<u64>,
    /// When it was sent, on [`now_ms`]. `None` where there is no clock.
    sent_at: Option<f64>,
    /// The time its own bytes take on a slow link ([`crate::transfer_time`]), on top of the
    /// checkpoint timeout: a large snapshot on a slow link is not an unanswered one.
    allowance: Duration,
}

impl PendingCheckpoint {
    /// The sequence its save report names, once sent.
    fn saved_through(&self) -> Option<u64> {
        self.ordered.map(|seq| seq.saturating_sub(1))
    }
}

/// An ordered run's fence: the lock the edits are made under, and what the replica needs to go
/// back to the room's state when the relay refuses one of them ([`FENCED`]).
///
/// From the grant until [`Live::unlock`], every local edit is made under the fence. The relay
/// orders a fenced edit only while this peer still holds the scope under the token, so a holder
/// that was paused or cut off past its lease can never append an edit after somebody else was
/// granted the lock. Edits under the fence go out one submit at a time: the next waits until the
/// relay has ordered the one before, so a refusal can never leave a later edit ordered behind a
/// refused one.
///
/// Once the grant is gone (an edit refused, a refresh answered, or a newer grant of the scope)
/// the fence is dead but stays until [`Live::unlock`]: edits made under it are never sent, and
/// whatever of the run the relay did not order is taken back. The replica is rebuilt from its
/// state at the grant plus everything the room has ordered since, which is the room's state, and
/// the app is told ([`Work::Reset`] and [`LockEvent::Lost`]).
struct Fenced {
    scope: Scope,
    token: u64,
    /// The replica's full state at the grant. `None` when it had none (not loaded, broken), or
    /// when [`Fenced::log`] outgrew [`MAX_UNCONFIRMED_BYTES`]: a take-back then breaks the replica.
    base: Option<Vec<u8>>,
    /// The updates the room ordered since [`Fenced::base`], in the order this replica took them:
    /// other peers' it applied, and its own fenced ones the relay ordered. Each says whether it
    /// was a checkpoint snapshot, which a take-back replays under the state item cap.
    log: Vec<(Vec<u8>, bool)>,
    log_bytes: usize,
    /// Edits made under the fence and not sent yet, oldest first, each with what it is (a
    /// plain edit, merged with its neighbours on the way out, or a step's one update
    /// ([`Live::step_edit`]), which goes alone) and its own clock ([`Own`]).
    queue: Vec<(Vec<u8>, Queued, Option<u32>)>,
    /// The one fenced submit sent and not answered yet.
    inflight: Option<InFlight>,
    /// Every counter a submit under this fence went out with: a refusal of any of them as
    /// [`FENCED`] means the grant is gone.
    sent: std::collections::BTreeSet<u64>,
    /// The relay refused [`Fenced::inflight`] for now: it goes again after the backoff.
    retry: bool,
    /// An edit made under the fence was refused, or never sent once the fence died: the replica
    /// holds what the room does not.
    owed_back: bool,
    /// The grant is gone. Nothing more is sent under the fence.
    dead: bool,
    /// The app gave the lock back. The unlock goes out once every edit under the fence is
    /// answered, and the fence ends then.
    unlocked: bool,
    /// Edits made after [`Live::unlock`] while the fence drains, or from the grant on under the
    /// step lock (the relay orders the first fenced submit of a step grant as its step): those
    /// made before the step go into the step's op ([`Live::step_edit`]), those after it wait.
    /// Sent free once it ends cleanly; dropped with the run if it is taken back (they were made
    /// on state the room may not have). A step grant that ends with no step made and nothing of
    /// it refused sends them free too: nothing they follow is missing from the room.
    held_back: Vec<Own>,
    /// A step was queued under this fence ([`Live::step_edit`]). The relay orders one op per
    /// step grant and refuses any other submit under it, so plain edits made after the step
    /// wait in [`Fenced::held_back`] instead of going under the fence.
    stepped: bool,
    /// The step's op was ordered (its echo came, by any counter it went out with): the room has
    /// it, so what was held behind it follows only what the room has.
    step_ordered: bool,
    /// Bytes of free unconfirmed edits the step's op carries a copy of ([`Live::step_edit`]):
    /// they are counted once, in [`Live::unconfirmed`], not again in the op.
    backlog_in_step: usize,
    /// [`LockEvent::Lost`] went out for this fence.
    told: bool,
    /// The relay refused the run with a step code ([`LockEvent::Failed`] went out): the app
    /// explains the take-back in its own words, so no notice in the library's.
    refused: bool,
    /// How long the relay's lease lasts unrefreshed.
    lease_ms: u64,
    /// When the lease was last granted or refreshed, on the clock [`Live::refresh_lease`] is given.
    refreshed_at: Option<f64>,
    /// A newer grant of this scope that starts its fence once this one ends.
    next: Option<Parked>,
    /// For a step grant, on [`Live::retry_clock`]: the last moment its op may still be sent
    /// ([`step_send_guard`] before the lease ends). A staged step checks it again right before
    /// its commit, which may go out well after the step was made (behind earlier fenced edits,
    /// or many parts).
    send_by: Option<f64>,
}

/// A local update, with this replica's own clock when it was made ([`Live::own_ats`]). The
/// bytes of an edit that only deletes do not say when it was made; the clock does, so a resend
/// never merges such an edit into a group from before an own edit sent apart (review R2-I1).
/// `None` where the replica cannot tell: the update is then judged by its bytes alone.
type Own = (Vec<u8>, Option<u32>);

/// A newer grant of the fenced scope, waiting for the old fence to settle. The app hears of it
/// ([`LockEvent::Granted`]) only once its fence starts, so no edit meant for it can land in the
/// old, dead fence and be taken back. Its lease is refreshed meanwhile.
struct Parked {
    token: u64,
    lease_ms: u64,
    /// The lease the relay named in this grant, `None` when it named none (then `lease_ms` is
    /// the default this client times its fence by, and the app is told `None`).
    granted_lease: Option<u64>,
    seq: Option<u64>,
    refreshed_at: Option<f64>,
    send_by: Option<f64>,
}

/// What a queued edit under a fence is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Queued {
    /// A plain edit: merged with the plain edits next to it.
    Edit,
    /// A step's whole edit as one update: one fenced submit of its own.
    Step,
    /// A step past [`StepCaps::max_bytes`] in a room that stages: sent as
    /// [`ClientMsg::StagePart`]s of at most `max_bytes` each, then one [`ClientMsg::Commit`].
    Staged { part_bytes: usize },
}

/// The fenced submit in flight.
struct InFlight {
    update: Vec<u8>,
    /// How it went out: plain or a step as one submit, or staged.
    kind: Queued,
    /// Every counter it was sent under, oldest first. A rejoin sends it again under a new one,
    /// and the relay's order for an old one can still arrive in the rejoin's catch-up (it was
    /// ordered just before the link dropped), which counts as its order too.
    locals: Vec<u64>,
}

impl Fenced {
    fn new(scope: &str, token: u64, lease_ms: u64, base: Option<Vec<u8>>) -> Fenced {
        Fenced {
            scope: scope.to_owned(),
            token,
            base,
            log: Vec::new(),
            log_bytes: 0,
            queue: Vec::new(),
            inflight: None,
            sent: std::collections::BTreeSet::new(),
            retry: false,
            owed_back: false,
            dead: false,
            unlocked: false,
            held_back: Vec::new(),
            stepped: false,
            step_ordered: false,
            backlog_in_step: 0,
            told: false,
            refused: false,
            lease_ms,
            refreshed_at: None,
            next: None,
            send_by: None,
        }
    }

    fn fence(&self) -> Fence {
        Fence { scope: self.scope.clone(), token: self.token }
    }

    /// Edits made under the fence (or held back behind it) the room has not ordered yet.
    fn outstanding(&self) -> usize {
        self.queue.len() + usize::from(self.inflight.is_some()) + self.held_back.len()
    }

    /// Note an update the room ordered since the grant (`snapshot`: a checkpoint snapshot).
    fn record(&mut self, update: &[u8], snapshot: bool) {
        if self.base.is_none() {
            return;
        }
        self.log_bytes += update.len();
        if self.log_bytes > MAX_UNCONFIRMED_BYTES {
            // Too much to replay: the run can no longer be taken back, only given up on.
            log::warn!("collab: an ordered run outgrew what it can take back; a take-back will break the replica");
            self.base = None;
            self.log.clear();
            self.log_bytes = 0;
            return;
        }
        self.log.push((update.to_vec(), snapshot));
    }
}

/// The lease an older relay grants without saying how long, in milliseconds.
const DEFAULT_LEASE_MS: u64 = 60_000;

/// A submit's `params` in wire bytes, as the relay measures them.
fn measure(params: &serde_json::Value) -> u64 {
    serde_json::to_vec(params).map_or(u64::MAX, |v| v.len() as u64)
}

/// Milliseconds on a clock that only moves forward.
#[cfg(not(target_arch = "wasm32"))]
pub fn now_ms() -> Option<f64> {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    Some(START.get_or_init(std::time::Instant::now).elapsed().as_secs_f64() * 1000.0)
}

/// Milliseconds on the page's clock.
#[cfg(all(target_arch = "wasm32", feature = "web-hub"))]
pub fn now_ms() -> Option<f64> {
    Some(js_sys::Date::now())
}

/// A wasm build without the page has no clock, so a checkpoint there never times out.
#[cfg(all(target_arch = "wasm32", not(feature = "web-hub")))]
pub fn now_ms() -> Option<f64> {
    None
}

/// Where this link's first join said its ordered catch-up sits.
#[derive(Clone, Copy)]
struct Catchup {
    /// The sequence the join started from. The catch-up's first op is `joined + 1`.
    joined: u64,
    /// The last sequence of the ordered replay, when the relay says (`Joined.replay_until`).
    until: Option<u64>,
}

impl Catchup {
    /// Whether the join replays anything a restart could start from.
    ///
    /// A baseline of 0 never had a save, and a save is only accepted just before a snapshot,
    /// so there is no snapshot to start from: the file is the room's own seed. A replay that
    /// ends where it starts is empty.
    fn replays_anything(self) -> bool {
        self.joined > 0 && self.until.is_none_or(|until| until > self.joined)
    }

    /// Whether the op ordered at `seq` belongs to the replay. An older relay does not mark
    /// the replay's end, so there the first op is taken to.
    fn covers(self, seq: u64) -> bool {
        self.until.is_none_or(|until| seq <= until)
    }

    /// Whether the op ordered at `seq` is the first op of the catch-up replay.
    fn starts_at(self, seq: u64) -> bool {
        self.joined > 0 && seq == self.joined + 1 && self.covers(seq)
    }
}

/// One live shared-editing link, over any [`Hub`], with a replica of any [`Replica`] schema
/// ([`LiveDoc`] unless named).
pub struct Live<H, R: Replica = LiveDoc> {
    hub: H,
    wire: Session,
    /// The replica, once the app has seeded it from the file.
    doc: Option<R>,
    /// Updates that arrived before the file was loaded, in arrival order. Each says whether it
    /// is a checkpoint snapshot (a second one before the load lands as an ordinary update, but
    /// is still checked under the state item cap).
    held: Vec<(Vec<u8>, bool)>,
    /// The id space the relay granted, once it has.
    space: Option<u32>,
    /// A snapshot to start from, waiting for [`Live::seed`].
    snapshot: Option<Vec<u8>>,
    /// The first join's ordered catch-up, until its first op has been handled. `None` when
    /// the join replays nothing.
    catchup: Option<Catchup>,
    /// The first join's catch-up comes as [`ServerMsg::TextOps`], which has not arrived yet.
    /// Kept apart from [`Live::catchup`] because a live op can reach the socket first, and
    /// that op must not use up the restart the text ops are owed.
    text_catchup: bool,
    /// The relay marks its replay (`Joined.replay_until`), so [`Live::text_catchup`] is known
    /// to be owed rather than assumed.
    marked: bool,
    /// Updates applied to a file-seeded replica while [`Live::text_catchup`] was pending.
    /// A restart onto the room's snapshot replaces that replica, so they are applied again.
    since_join: Vec<(Vec<u8>, bool)>,
    /// Some catch-up has been handled, or the link has gone live. A later join then shares
    /// the room's history and never restarts.
    settled: bool,
    /// Whether this link has joined before.
    joined_once: bool,
    /// The replica was seeded from the file, not restored from a snapshot.
    from_file: bool,
    /// A local edit has been sent from this replica.
    edited: bool,
    /// This replica can no longer be trusted: a snapshot did not restore, or yrs panicked. It
    /// never seeds the file afterwards and takes no more edits.
    broken: bool,
    /// A checkpoint in flight.
    checkpoint: Option<PendingCheckpoint>,
    /// How long [`Live::checkpoint`] waits for an answer.
    checkpoint_timeout: Duration,
    /// The largest submit, as the relay measures its params, the relay takes and retains
    /// (`Joined.text_cap`).
    text_cap: Option<u64>,
    /// A piece of the `text_ops` catch-up arrived and more follow (`TextOps.more`). The
    /// catch-up is not over, so a rejoin re-arms it and no checkpoint goes out.
    text_more: bool,
    /// This catch-up already told the app its text is incomplete. Told once, not per piece.
    told_incomplete: bool,
    /// Local updates sent and not yet confirmed, by submit counter. Sent again on a rejoin, and
    /// what tells a refused edit (broken replica) from any other refused submit.
    unconfirmed: std::collections::BTreeMap<u64, Own>,
    /// The bytes in [`Live::unconfirmed`], bounded by [`MAX_UNCONFIRMED_BYTES`].
    unconfirmed_bytes: usize,
    /// Edits that were unconfirmed when the replica broke: the room will never order them.
    abandoned: usize,
    /// Submits in [`Live::unconfirmed`] the relay refused for now (a transient failure), to be
    /// sent again at [`Live::retry_at`].
    retrying: std::collections::BTreeSet<u64>,
    /// When to send [`Live::retrying`] again, on [`Live::retry_clock`]. `None` with no clock:
    /// next pump.
    retry_at: Option<f64>,
    /// The host's clock ([`Live::set_clock`]): refusals for now (a submit's, a lock request's)
    /// wait out their backoff on it. Without one, on [`now_ms`].
    clock: Option<std::sync::Arc<dyn Fn() -> f64 + Send + Sync>>,
    /// The wait before the next resend, doubling from [`RETRY_FIRST`] to [`RETRY_MOST`].
    retry_wait: Duration,
    /// Lock requests not answered yet, by scope: one refused for now goes again.
    asked_locks: std::collections::BTreeMap<String, AskedLock>,
    /// Lock requests on the wire, by scope. The relay answers one link's lock messages in
    /// order, so after an unlock the next answers are those of the requests sent before it: a
    /// grant among them was already given back by that unlock (or is not wanted), so it is
    /// released again under its own token and never adopted; a refusal among them is dropped.
    /// The app's next request is then answered on its own (review INT I-1).
    lock_asks: std::collections::BTreeMap<String, LockAsks>,
    /// Lock answers heard ([`lock_answer_scope`]), counted over the link's life, and the
    /// numbers of the recent ones judged stale ([`Live::stale_answer`]).
    answers_heard: u64,
    stale_answers: std::collections::BTreeSet<u64>,
    /// This replica joined a room that lost its history holding nothing from before, so the
    /// file it seeded is not the room's: it takes no edit until the room's snapshot restarts it.
    awaiting_snapshot: bool,
    /// [`Work::HistoryLost`] was raised for the current join.
    told_lost: bool,
    /// The ordered run's fence, from a fenced grant until [`Live::unlock`].
    fence: Option<Fenced>,
    /// The newest fencing token granted per scope, for [`Live::unlock`].
    grants: std::collections::HashMap<Scope, u64>,
    /// Unmerged local states taken before a drop, for [`Work::Unmerged`] at the next pump's front.
    unmerged: Vec<(Vec<u8>, usize)>,
    /// Work raised outside a pump ([`Live::step_edit`] refusing a step), for the next pump.
    deferred: Vec<Work<R::Change>>,
    /// The join being handled lost the room's history: take the space it grants, even though
    /// this replica already has one.
    adopt_space: bool,
    /// The replica was found damaged and its unmerged state handed over once already.
    told_damaged: bool,
    /// Lines for the user, drained by the app each frame.
    pub notices: Vec<String>,
    /// Who else is in the document: the relay's peer id (a badge's colour is derived from it),
    /// the display name, and what the member may do ([`PeerAccess`](crate::PeerAccess)).
    pub roster: Vec<crate::Presence>,
    /// Whether the hub was connected at the last pump. Starts false: a hub may still be
    /// connecting when the app first pumps.
    was_connected: bool,
    /// Whether the hub has ever been connected. Before that, nothing about the connection is
    /// told: the first connect is not a drop and a reconnect.
    been_connected: bool,
}

impl<H: Hub> Live<H> {
    /// Takes an already-connected hub. The relay admits a peer from the token in the
    /// handshake; nothing is sent here on purpose. The replica is a [`LiveDoc`]; another schema
    /// starts with [`Live::with_replica`].
    pub fn new(hub: H, doc: impl Into<String>) -> Live<H> {
        Live::with_replica(hub, doc)
    }
}

impl<H: Hub, R: Replica> Live<H, R> {
    /// [`Live::new`] for a replica of schema `R`.
    pub fn with_replica(hub: H, doc: impl Into<String>) -> Live<H, R> {
        Live {
            hub,
            wire: Session::new(doc.into()),
            doc: None,
            held: Vec::new(),
            // No id space until the relay grants one. A default would be a client id another
            // peer is also minting with, and the two would corrupt each other's items.
            space: None,
            snapshot: None,
            catchup: None,
            text_catchup: false,
            marked: false,
            since_join: Vec::new(),
            settled: false,
            joined_once: false,
            from_file: false,
            edited: false,
            broken: false,
            checkpoint: None,
            checkpoint_timeout: CHECKPOINT_TIMEOUT,
            text_cap: None,
            text_more: false,
            told_incomplete: false,
            unconfirmed: std::collections::BTreeMap::new(),
            unconfirmed_bytes: 0,
            abandoned: 0,
            retrying: std::collections::BTreeSet::new(),
            retry_at: None,
            clock: None,
            retry_wait: RETRY_FIRST,
            asked_locks: std::collections::BTreeMap::new(),
            lock_asks: std::collections::BTreeMap::new(),
            answers_heard: 0,
            stale_answers: std::collections::BTreeSet::new(),
            awaiting_snapshot: false,
            told_lost: false,
            fence: None,
            grants: std::collections::HashMap::new(),
            unmerged: Vec::new(),
            deferred: Vec::new(),
            adopt_space: false,
            told_damaged: false,
            notices: Vec::new(),
            roster: Vec::new(),
            was_connected: false,
            been_connected: false,
        }
    }

    /// The hub this link runs on.
    pub fn hub(&self) -> &H {
        &self.hub
    }

    /// The hub this link runs on, for a host that steers its transport (a fresh ticket).
    pub fn hub_mut(&mut self) -> &mut H {
        &mut self.hub
    }

    /// The replica, once seeded.
    pub fn doc(&self) -> Option<&R> {
        self.doc.as_ref()
    }

    /// Load the document and get what the held updates changed on top of it.
    ///
    /// When a checkpoint snapshot has arrived, the document is restored from that and `blocks`
    /// are not used: the file is behind the snapshot and its items are not the room's. If that
    /// restore fails the replica is broken for good and the file is never seeded instead,
    /// because the room has moved past it. A document already seeded is left alone and nothing
    /// is reported.
    pub fn seed(&mut self, blocks: &R::Seed) -> std::result::Result<Vec<R::Change>, LiveError> {
        if self.broken {
            return Err(LiveError::Decode);
        }
        if self.doc.is_some() {
            return Ok(Vec::new());
        }
        let mut doc = match self.snapshot.take() {
            Some(snapshot) => match R::from_state(&snapshot) {
                Ok(doc) => {
                    self.awaiting_snapshot = false;
                    doc
                }
                Err(e) => {
                    self.break_replica(&format!("the room's checkpoint did not restore: {e}"));
                    return Err(e);
                }
            },
            None => {
                let doc = R::seeded(blocks)?;
                self.from_file = true;
                doc
            }
        };
        if let Some(space) = self.space
            && let Err(e) = doc.set_client(space)
        {
            self.break_replica(&format!("the granted client id did not take: {e}"));
            return Err(e);
        }
        let mut changes = Vec::new();
        let held = std::mem::take(&mut self.held);
        if self.from_file && self.text_catchup && self.marked {
            // The text ops may still restart this file-seeded replica onto the room's
            // snapshot, and these would be lost with it.
            self.since_join.extend(held.iter().cloned());
        }
        for (update, snapshot) in held {
            let applied = if snapshot { doc.apply_state(&update) } else { doc.apply(&update) };
            match applied {
                Ok(found) => merge_changes(&mut changes, found),
                Err(e) => {
                    log::warn!("collab: a held update did not apply: {e}");
                    self.notices.push("could not apply a change from another editor".to_owned());
                }
            }
        }
        self.doc = Some(doc);
        Ok(changes)
    }

    /// How many local edit updates the relay has not ordered yet, counting one the relay refused
    /// for now and one waiting to be sent again after a rejoin. Tracked by update, not by wire
    /// counter: a resend takes a new counter, and the old one is gone. Edits dropped when the
    /// replica broke still count: the room never got them.
    pub fn unconfirmed_edits(&self) -> usize {
        self.unconfirmed.len() + self.abandoned + self.fence.as_ref().map_or(0, Fenced::outstanding)
    }

    /// The fence edits go out under now: the scope and the grant's token, while this replica
    /// holds a fenced grant it has not given back.
    pub fn fence(&self) -> Option<Fence> {
        self.fence.as_ref().filter(|f| !f.dead && !f.unlocked).map(Fenced::fence)
    }

    /// The fence of the ordered run this replica has not given back yet, in any state: live,
    /// lost (dead until [`Live::unlock`]) or draining towards its unlock. `None` once unlocked,
    /// or with no fenced grant. While it is `Some`, a local edit is part of the ordered run, not
    /// a free edit.
    pub fn open_fence(&self) -> Option<Fence> {
        self.fence.as_ref().filter(|f| !f.unlocked).map(Fenced::fence)
    }

    /// Bytes of this replica's free edits the room has not confirmed yet. A step's op carries
    /// them ([`Live::step_edit`]), so a holder can wait for them before it runs.
    pub fn backlog_bytes(&self) -> usize {
        self.unconfirmed_bytes
    }

    /// Whether a step was handed over under the current step grant ([`Live::step_edit`]) and
    /// is not settled yet: sent, or queued to go (again) under its fence. Its outcome is then the
    /// room's to say ([`LockEvent::StepOrdered`], or a refusal and a take-back), whatever the
    /// hub said when it went out.
    pub fn step_handed_over(&self) -> bool {
        self.fence.as_ref().is_some_and(|f| f.stepped && !f.step_ordered && !f.dead && (f.inflight.is_some() || !f.queue.is_empty()))
    }

    /// The client id space this replica mints in: the first the relay granted, kept across
    /// rejoins so the replica's own items, its undo history and an app's minted ids carry on
    /// (a new connection's space is taken only when the room lost its history). An app that
    /// mints its own ids takes the space from here, not from each join.
    pub fn space(&self) -> Option<u32> {
        self.space
    }

    /// Whether a new local command must be refused because too much is waiting for the relay:
    /// [`MAX_UNCONFIRMED_EDITS`] edits or more, or [`OFFLINE_MAX_BYTES`] or more while the link is
    /// down ([`MAX_UNCONFIRMED_BYTES`] while it is up). Nothing waiting is dropped; it clears as
    /// the relay orders what waits. `craft-live` refuses commands on it; an app on [`Live`]
    /// directly checks it before each command.
    pub fn buffer_full(&self) -> bool {
        self.past_bound(1)
    }

    /// Whether what waits for the relay is at `times` the bound or more. Edits made under a
    /// fence or held back behind one count, as do free ones.
    fn past_bound(&self, times: usize) -> bool {
        let bytes = if self.hub.connected() { MAX_UNCONFIRMED_BYTES } else { OFFLINE_MAX_BYTES };
        let (fenced, fenced_bytes) = self.fence.as_ref().map_or((0, 0), |f| {
            let parts = f.queue.iter().map(|(u, _, _)| u).chain(f.held_back.iter().map(|(u, _)| u)).chain(f.inflight.as_ref().map(|i| &i.update));
            // The step's copy of free edits still unconfirmed is counted with those, not twice.
            let copies = f.backlog_in_step.min(self.unconfirmed_bytes);
            (f.outstanding(), parts.map(Vec::len).sum::<usize>().saturating_sub(copies))
        });
        self.unconfirmed.len() + fenced >= MAX_UNCONFIRMED_EDITS.saturating_mul(times)
            || self.unconfirmed_bytes + fenced_bytes >= bytes.saturating_mul(times)
    }

    /// The hard stop behind [`Live::buffer_full`], for an app that does not check it: past twice
    /// the bound, a local edit is refused before it touches the replica.
    fn backstop(&self) -> Result<()> {
        if self.past_bound(2) {
            return Err(Error::malformed("client", PAST_BOUND));
        }
        Ok(())
    }

    /// The highest relay sequence applied to the replica in order. An op that arrived ahead of
    /// a gap is held, not counted, until the ops before it have been applied.
    pub fn applied(&self) -> u64 {
        self.wire.applied()
    }

    /// Whether the relay has granted an id space and the document is loaded and sound, and the
    /// replica is not [waiting for a snapshot](Live::awaiting_snapshot). Editing is refused
    /// until all of that holds.
    pub fn ready_to_type(&self) -> bool {
        self.space.is_some() && self.doc.as_ref().is_some_and(|d| !d.damaged()) && !self.broken && !self.awaiting_snapshot
    }

    /// Whether this replica waits for the room's checkpoint snapshot before it may edit.
    ///
    /// Set when it joined a room that lost its history ([`Work::HistoryLost`]) holding nothing
    /// from before: the file it seeded has other item identities than the replicas still
    /// running, so an edit from it would never land right. Cleared when the room's next
    /// snapshot restarts it ([`Work::Reset`], or [`Live::seed`] restoring it). Meanwhile
    /// [`edit`](Live::edit), undo, redo and [`checkpoint`](Live::checkpoint) are refused, and
    /// the room's ordinary updates are not applied (the snapshot carries them).
    pub fn awaiting_snapshot(&self) -> bool {
        self.awaiting_snapshot
    }

    /// Whether the join's catch-up may still restart this replica onto the room's snapshot.
    /// A checkpoint is refused meanwhile: it would snapshot a replica about to be replaced.
    ///
    /// An older relay does not say whether text ops follow its join, so there only the ordered
    /// catch-up counts; a reset by its text ops still drops any checkpoint in flight.
    pub fn catching_up(&self) -> bool {
        self.catchup.is_some() || (self.text_catchup && self.marked)
    }

    /// Whether the transport believes it is connected.
    pub fn connected(&self) -> bool {
        self.hub.connected()
    }

    /// Make one local edit and send the update it produced. Lock-free.
    ///
    /// For example `live.edit(|d| d.insert_text(id, at, "x", &attrs))`.
    ///
    /// An edit whose update is past the relay's advertised cap (`Joined.text_cap`) is refused
    /// with [`Error::Refused`], permanently: the replica is broken and the file has to be
    /// reopened. Split very large pastes so each stays under it.
    ///
    /// Works while the link is down: the edit lands in the replica and goes out, merged with the
    /// others made meanwhile, when the link rejoins. Check [`buffer_full`](Live::buffer_full)
    /// before each user command and refuse the command while it holds: the bound is per command,
    /// so a command made of several updates (send those with [`Live::edit_all`]) is never cut in
    /// half. Past twice the bound this refuses by itself, before the replica changes.
    pub fn edit<F>(&mut self, edit: F) -> Result<()>
    where
        F: FnOnce(&mut R) -> std::result::Result<Vec<u8>, LiveError>,
    {
        self.backstop()?;
        let doc = self.sound_doc()?;
        let update = edit(doc).map_err(refusal)?;
        self.edited = true;
        self.send_update(&update)
    }

    /// [`Live::edit`] for one command that makes several updates: the bounds are checked once,
    /// before `edit` runs, and every update it returns is sent in order, so a command is never
    /// cut in half. `Ok(false)` when some update did not go out (it is in the replica, and the
    /// room will not have it); `Err` when the edit was refused before it ran, or failed.
    pub fn edit_all<F>(&mut self, edit: F) -> Result<bool>
    where
        F: FnOnce(&mut R) -> std::result::Result<Vec<Vec<u8>>, LiveError>,
    {
        self.backstop()?;
        self.edit_unbounded(edit)
    }

    /// Make a step under the step lock ([`STEP_SCOPE`], fenced): `edit` makes the whole step,
    /// in as many transactions as it likes (body edits and [`LiveDoc::set_extras`] alike, made
    /// [`untracked`](LiveDoc::untracked) by the app so undo never splits it), and every update
    /// it returns is merged into **one** update, never chunked, which leaves as one fenced
    /// submit: the relay orders it as the step's one op.
    ///
    /// Plain edits made under the lock before the step (the holder typing during the drain)
    /// were held back, not sent: the relay takes the grant's first fenced submit as the step.
    /// They go **into** the step's op, ahead of the step's own updates, so the op is everything
    /// this replica made since the grant and depends on nothing unsent: a peer applies it whole
    /// on arrival. They stay their own undo steps (the app counted them when it sent them); only
    /// what `edit` adds counts as the step's. A step that makes nothing leaves them held, to go
    /// free at the unlock.
    ///
    /// The op also carries this replica's free edits still unconfirmed, merged as they are, not
    /// by the hole rule of [`Live::chunked_own`]: an own edit the room ordered alone while an
    /// earlier one is unconfirmed leaves a hole in the op's clocks (the D0 shape). That is safe
    /// only because every peer of a step room applies such an update (the receiver's hole fix):
    /// a peer without the `steps` cap blocks steps (`old_peer`), and every build with `steps`
    /// has the fix.
    ///
    /// Past the room's [`StepCaps::max_bytes`] (the decoded update), a room that stages
    /// ([`StepCaps::multipart`]) gets it as [`ClientMsg::StagePart`]s and one
    /// [`ClientMsg::Commit`], up to [`StepCaps::max_total`] when the room names one. Any other
    /// step, a room that does not stage, or past that total, never goes out: it is refused here
    /// as the relay would refuse it, with [`LockEvent::Failed`] (code [`crate::STEP_TOO_LARGE`], the
    /// grant's token) and the run taken back ([`Work::Reset`]) at the next [`pump`](Self::pump),
    /// and this returns [`Error::Refused`].
    ///
    /// Plain edits made under the lock after the step ([`Live::edit`], the holder typing on)
    /// never go under the fence: the relay orders one op per step grant and would refuse them,
    /// taking the run back with them. They are held, unsent, until the lock is given back
    /// ([`Live::unlock`]) and the step is answered, then go free, merged where they fit. Should
    /// the run be taken back instead (the step refused, or the grant lost), they go with it:
    /// their clocks follow the step's, so no peer could apply them without it.
    ///
    /// Refused before `edit` runs, with nothing changed, unless this replica holds a live step
    /// grant ([`fence`](Self::fence) on [`STEP_SCOPE`]).
    pub fn step_edit<F>(&mut self, edit: F) -> Result<()>
    where
        F: FnOnce(&mut R) -> std::result::Result<Vec<Vec<u8>>, LiveError>,
    {
        self.backstop()?;
        let Some((scope, token)) =
            self.fence.as_ref().filter(|f| f.scope == STEP_SCOPE && !f.dead && !f.unlocked).map(|f| (f.scope.clone(), f.token))
        else {
            return Err(Error::Refused("no step lock is held".to_owned()));
        };
        let (max_bytes, multipart, max_total) = self.step_caps().map_or((0, false, None), |c| {
            let bytes = |n: u64| usize::try_from(n).unwrap_or(usize::MAX);
            (bytes(c.max_bytes), c.multipart, c.max_total.map(bytes))
        });
        let doc = self.sound_doc()?;
        let updates = edit(doc).map_err(refusal)?;
        if updates.is_empty() {
            return Ok(());
        }
        self.edited = true;
        // The op is the step against what the room has confirmed of this replica's own edits:
        // every own update not confirmed yet (a free edit refused for now and waiting for its
        // resend, or one still in flight) and the typing held back since the grant go in it,
        // ahead of the step, so it depends on nothing the room may lack. The free ones stay
        // where they are too (their resend or echo settles them; an update the room already has
        // merges as a no-op).
        let mut all: Vec<Vec<u8>> = self.unconfirmed.values().map(|(u, _)| u.clone()).collect();
        let backlog = self.unconfirmed_bytes;
        if let Some(f) = self.fence.as_mut().filter(|f| !f.stepped) {
            all.extend(f.held_back.drain(..).map(|(u, _)| u));
            f.backlog_in_step = backlog;
        }
        all.extend(updates);
        let updates = all;
        let step = match updates.as_slice() {
            [one] => one.clone(),
            many => yrs::merge_updates_v1(many.iter().map(Vec::as_slice)).map_err(|e| Error::malformed("client", e.to_string()))?,
        };
        let kind = match (max_bytes, multipart) {
            (0, _) => Queued::Step,
            (max, _) if step.len() <= max => Queued::Step,
            // In parts, up to the most the room's parts may add up to (the one op a commit
            // becomes); past it the relay would refuse the commit, so nothing is staged at all.
            (max, true) if max_total.is_none_or(|total| step.len() <= total) => Queued::Staged { part_bytes: max },
            (max, multipart) => {
                // Never sent: the run is taken back as for the relay's own refusal.
                let most = if multipart { max_total.unwrap_or(max) } else { max };
                let detail = format!("the step is {} bytes, more than the {most} this room takes", step.len());
                self.refuse_step(&scope, token, detail.clone());
                return Err(Error::Refused(detail));
            }
        };
        if let Some(f) = self.fence.as_mut() {
            f.queue.push((step, kind, None));
            f.stepped = true;
        }
        self.send_fenced()
    }

    /// Refuse the step under `token` here, as the relay would refuse it: [`LockEvent::Failed`]
    /// (code [`crate::STEP_TOO_LARGE`], the grant's token) and the run taken back
    /// ([`Work::Reset`]), with no [`LockEvent::Lost`] and no notice. The work goes out at the
    /// next [`pump`](Self::pump).
    fn refuse_step(&mut self, scope: &str, token: u64, detail: String) {
        self.refuse_step_with(scope, token, crate::proto::STEP_TOO_LARGE, detail);
    }

    /// [`Live::refuse_step`] with `code`.
    fn refuse_step_with(&mut self, scope: &str, token: u64, code: &str, detail: String) {
        let mut work = Vec::new();
        if let Some(f) = self.fence.as_mut() {
            f.owed_back = true;
            f.told = true;
            f.refused = true;
        }
        log::info!("collab: {detail}; taking it back");
        work.push(Work::Lock(LockEvent::Failed {
            scope: scope.to_owned(),
            code: Some(code.to_owned()),
            detail,
            reason: None,
            retry_ms: None,
            token: Some(token),
        }));
        self.lose_fence(scope, token, &mut work);
        self.deferred.extend(work);
    }

    /// Whether the room stages steps ([`StepCaps::multipart`]), as the relay said last.
    fn stages(&self) -> bool {
        self.step_caps().is_some_and(|c| c.multipart)
    }

    /// A step staged in parts ([`Queued::Staged`]) in a room that no longer stages (`stages`
    /// false: [`StepCaps::multipart`] off, or no steps at all, as after a rejoin to an older
    /// relay). Its parts and commit would be dropped unanswered there, so it is refused instead.
    fn staging_gone(kind: Queued, stages: bool) -> bool {
        matches!(kind, Queued::Staged { .. }) && !stages
    }

    /// [`Live::edit_all`] without the bound, for what the app writes in answer to remote changes
    /// (text it recovered or forwarded). That is not a user command, and skipping it would lose
    /// the answer, so the bound on local edits does not apply. Still refused when the replica is
    /// broken, damaged or not loaded.
    pub fn answer_all<F>(&mut self, edit: F) -> Result<bool>
    where
        F: FnOnce(&mut R) -> std::result::Result<Vec<Vec<u8>>, LiveError>,
    {
        self.edit_unbounded(edit)
    }

    fn edit_unbounded<F>(&mut self, edit: F) -> Result<bool>
    where
        F: FnOnce(&mut R) -> std::result::Result<Vec<Vec<u8>>, LiveError>,
    {
        let doc = self.sound_doc()?;
        let updates = edit(doc).map_err(refusal)?;
        let ats = self.own_ats(&updates);
        let mut sent = true;
        for (update, at) in updates.into_iter().zip(ats) {
            if self.broken {
                // An update past the relay's cap broke the replica: the rest never goes out.
                sent = false;
                break;
            }
            self.edited = true;
            if let Err(e) = self.send_update_at(&update, at) {
                log::warn!("collab: an update of a local edit did not go out: {e}");
                sent = false;
            }
        }
        Ok(sent)
    }

    /// Send a checkpoint snapshot of the whole document.
    ///
    /// For the service saver only: the replica that saves the file, connected with the
    /// relay's service identity (`COLLABCRAFT_SERVICE_UID`). The relay refuses a snapshot from
    /// any other peer, permanently ([`Work::CheckpointRefused`]). When the relay orders it, [`pump`](Live::pump)
    /// reports [`Work::Checkpointed`] and tells the relay the save covers everything before it.
    /// [`Work::CheckpointRaced`] means try again; [`Work::CheckpointRefused`] means a retry
    /// will not help. One at a time.
    ///
    /// The order a saver keeps: call this, wait for [`Work::Checkpointed`], and only then
    /// write the file, from the state the snapshot was taken of. A file written before the
    /// checkpoint is accepted can get ahead of the room's join baseline, and a joiner that
    /// loads it would apply the same edits twice. [`Work::Checkpointed`] is raised only once
    /// the relay acknowledged the save report (`saved_ack`), so it means exactly that.
    ///
    /// Refused until [`ready_to_type`](Live::ready_to_type) holds and while the join's
    /// catch-up can still replace this replica with the room's snapshot. A snapshot larger
    /// than the relay retains (`Joined.text_cap`) is refused here with [`Error::Refused`],
    /// which, like [`Work::CheckpointRefused`], a retry does not change.
    ///
    /// Returns the snapshot: the full document state (yrs update v1) that was checkpointed.
    /// The saver writes the file from exactly these bytes, by restoring a document from them
    /// ([`LiveDoc::from_state`]) once [`Work::Checkpointed`] arrives, never from the live
    /// replica, which may have taken edits since.
    pub fn checkpoint(&mut self) -> Result<Vec<u8>> {
        if self.checkpoint.is_some() {
            return Err(Error::malformed("client", "a checkpoint is already in flight"));
        }
        if !self.ready_to_type() {
            return Err(Error::malformed("client", "the shared document is not ready to checkpoint"));
        }
        if self.catching_up() {
            return Err(Error::malformed("client", "the join's catch-up has not arrived yet"));
        }
        let doc = self.sound_doc()?;
        if doc.needs_resync() {
            // It dropped updates the room holds, so its state is not the room's: written as the
            // checkpoint it would take those edits out of the file and out of the replay.
            return Err(Error::malformed("client", "this replica is behind the room; reopen the file before saving"));
        }
        let state = doc.state();
        let params = serde_json::to_value(TextPayload::snapshot(&state)).map_err(|e| Error::malformed("client", e.to_string()))?;
        let bytes = measure(&params);
        if self.text_cap.is_some_and(|cap| bytes > cap) {
            return Err(Error::Refused(format!("that checkpoint is {bytes} bytes, too large to retain for joining editors")));
        }
        let allowance = crate::transfer_time(usize::try_from(bytes).unwrap_or(usize::MAX));
        let msg = self.wire.submit_crdt(CRDT_TEXT, params);
        let ClientMsg::Submit { local, .. } = &msg else {
            return Err(Error::malformed("client", "a checkpoint must be a submit"));
        };
        self.checkpoint = Some(PendingCheckpoint { local: *local, raced: false, ordered: None, sent_at: now_ms(), allowance });
        self.hub.send(msg)?;
        Ok(state)
    }

    /// How long a checkpoint waits for its ordering and the relay's acknowledgement before it
    /// is reported as [`Work::CheckpointRaced`], on top of the snapshot's own transfer time at
    /// [`crate::SLOW_LINK_BYTES_PER_SEC`]. [`CHECKPOINT_TIMEOUT`] by default.
    ///
    /// Measured from the submit, and checked at the end of each [`pump`](Live::pump), after
    /// that pump's messages: an answer that arrived in time is never beaten by the timer, and
    /// a checkpoint is reported as timed out on the first pump at or past the deadline.
    pub fn set_checkpoint_timeout(&mut self, timeout: Duration) {
        self.checkpoint_timeout = timeout;
    }

    /// Undo this replica's last local edit and send it. `false` when there is nothing to undo.
    pub fn undo(&mut self) -> Result<bool> {
        self.backstop()?;
        match self.sound_doc()?.undo() {
            Some(update) => {
                self.edited = true;
                self.send_update(&update).map(|()| true)
            }
            None => Ok(false),
        }
    }

    /// Whether undoing the newest `steps` local edits would take away another replica's text
    /// ([`Replica::undo_takes_others_text`]). `false` before the replica is seeded.
    #[must_use]
    pub fn undo_takes_others_text(&self, steps: usize) -> bool {
        self.doc.as_ref().is_some_and(|d| d.undo_takes_others_text(steps))
    }

    /// Whether redoing the newest `steps` undone edits would take away another replica's text
    /// ([`Replica::redo_takes_others_text`]). `false` before the replica is seeded.
    #[must_use]
    pub fn redo_takes_others_text(&self, steps: usize) -> bool {
        self.doc.as_ref().is_some_and(|d| d.redo_takes_others_text(steps))
    }

    /// Redo the last undone local edit and send it. `false` when there is nothing to redo.
    pub fn redo(&mut self) -> Result<bool> {
        self.backstop()?;
        match self.sound_doc()?.redo() {
            Some(update) => {
                self.edited = true;
                self.send_update(&update).map(|()| true)
            }
            None => Ok(false),
        }
    }

    /// Send a lock-scoped command. Document edits go through [`edit`](Live::edit).
    pub fn submit(&mut self, command: impl Into<String>, params: Value, scope: Option<String>) -> Result<()> {
        let msg = self.wire.submit(command, params, scope);
        self.hub.send(msg)
    }

    /// Ask the relay for `scope`. The answer arrives from [`pump`](Live::pump) as
    /// [`Work::Lock`].
    pub fn lock(&mut self, scope: &str) -> Result<()> {
        let msg = self.wire.request_lock(scope);
        self.ask_lock(scope, msg)
    }

    /// Send a lock request, kept until it is answered so that a refusal for now sends it again.
    fn ask_lock(&mut self, scope: &str, msg: ClientMsg) -> Result<()> {
        self.asked_locks.insert(scope.to_owned(), AskedLock { msg: msg.clone(), tries: 0, first_at: self.retry_clock(), again: None });
        self.hub.send(msg)?;
        self.lock_sent(scope);
        Ok(())
    }

    /// A lock request for `scope` went out.
    fn lock_sent(&mut self, scope: &str) {
        let now = self.retry_clock();
        let asks = self.lock_asks.entry(scope.to_owned()).or_default();
        asks.out += 1;
        asks.sent_at = now;
    }

    /// Whether lock answer number `n` ([`lock_answer_scope`], counted from 1 in the order the
    /// link heard them) was the answer to a request given up, which this link dropped (or gave
    /// back, for a grant). A host that also reads the link's messages itself skips those. The
    /// last [`STALE_ANSWERS_KEPT`] are remembered.
    pub fn stale_answer(&self, n: u64) -> bool {
        self.stale_answers.contains(&n)
    }

    /// Judge a message the relay sent before the session takes it: whether it is the answer to
    /// a lock request given up, which the session must never take. Every lock answer is
    /// counted, in order, as [`lock_answer_scope`] numbers them.
    fn judge_answer(&mut self, msg: &ServerMsg) -> bool {
        let Some(scope) = lock_answer_scope(msg) else { return false };
        self.answers_heard += 1;
        if msg.doc() != self.wire.doc() {
            // Another room's: the session ignores it.
            return false;
        }
        let granted = match msg {
            // The same grant again: the relay never sends one (a re-grant always takes a new
            // token, and `refresh` is not answered with a grant), so this is only a guard. Were
            // one to answer a request, the request is no longer out: counted as answered, so the
            // next unlock does not mark one too many stale; it is never itself taken as stale.
            ServerMsg::LockGranted { token: Some(token), .. } if self.grants.get(scope) == Some(token) => {
                if let Some(asks) = self.lock_asks.get_mut(scope) {
                    asks.out = asks.out.saturating_sub(1);
                    asks.stale = asks.stale.min(asks.out);
                }
                return false;
            }
            // A grant with no token comes from a relay without fencing; for the step scope, one
            // without steps, and `Steps` never runs unfenced. It cannot be given back under its
            // own token, and a tokenless unlock might release a newer grant, so it is passed on
            // as before this counter: the app's own queue gives it back (review INT, concern 3).
            ServerMsg::LockGranted { token: None, .. } => {
                let scope = scope.to_owned();
                self.lock_answered(&scope, true);
                return false;
            }
            ServerMsg::LockGranted { .. } => true,
            _ => false,
        };
        let scope = scope.to_owned();
        if !self.lock_answered(&scope, granted) {
            return false;
        }
        self.stale_answers.insert(self.answers_heard);
        while self.stale_answers.len() > STALE_ANSWERS_KEPT {
            self.stale_answers.pop_first();
        }
        match msg {
            ServerMsg::LockGranted { token: Some(token), .. } => {
                // Asked for before the scope was given back: nobody waits for it. The unlock
                // that gave it back may have reached the relay first (then this releases
                // nothing) or not; either way the grant goes back under its own token, so it
                // never releases the grant the next request gets.
                log::info!("collab: {scope} was granted ({token}) for a request given up; giving it back");
                let unlock = ClientMsg::Unlock { doc: self.wire.doc().to_owned(), scope, token: Some(*token) };
                if let Err(e) = self.hub.send(unlock) {
                    log::debug!("collab: the unlock of a grant given up was not sent: {e}");
                }
            }
            _ => log::debug!("collab: dropped the answer to a lock request on {scope} given up"),
        }
        true
    }

    /// The relay answered a lock request for `scope` (`granted` when with a grant). Whether the
    /// answer is a stale one's ([`Live::lock_asks`]): one asked before the scope was given back.
    fn lock_answered(&mut self, scope: &str, granted: bool) -> bool {
        let now = self.retry_clock();
        let Some(asks) = self.lock_asks.get_mut(scope) else { return false };
        asks.out = asks.out.saturating_sub(1);
        if asks.stale > 0 {
            asks.stale -= 1;
            return true;
        }
        if granted {
            asks.round_trip = now.zip(asks.sent_at).map(|(now, at)| now - at);
        }
        false
    }

    /// From the last lock request for `scope` actually sent (a refusal for now sends it again)
    /// to its grant, in milliseconds, for the last grant; `None` before one, or with no clock.
    pub fn lock_round_trip(&self, scope: &str) -> Option<f64> {
        self.lock_asks.get(scope).and_then(|a| a.round_trip)
    }

    /// The relay refused the lock request for `scope` for now. Schedules it again and says so,
    /// or says it has been refused for now too often (or was never asked) and is refused.
    fn retry_lock(&mut self, scope: &str, retry_ms: Option<u64>) -> bool {
        let now = self.retry_clock();
        let Some(asked) = self.asked_locks.get_mut(scope) else { return false };
        if asked.tries >= LOCK_RETRIES || self.broken {
            return false;
        }
        let wait = retry_ms.map_or_else(|| (RETRY_FIRST * 2u32.pow(asked.tries)).min(RETRY_MOST), Duration::from_millis);
        let at = now.map(|now| now + wait.as_secs_f64() * 1000.0);
        if let (Some(at), Some(first)) = (at, asked.first_at)
            && at - first > LOCK_RETRY_MOST_MS
        {
            return false;
        }
        asked.tries += 1;
        asked.again = Some(at);
        true
    }

    /// Send again the lock requests refused for now whose wait is over, while the link is up.
    fn send_lock_retries(&mut self) {
        if self.broken || !self.hub.connected() {
            return;
        }
        let now = self.retry_clock();
        let due: Vec<(String, ClientMsg)> = self
            .asked_locks
            .iter_mut()
            .filter(|(_, a)| matches!(a.again, Some(at) if at.is_none_or(|at| now.is_none_or(|now| now >= at))))
            .map(|(scope, a)| {
                a.again = None;
                (scope.clone(), a.msg.clone())
            })
            .collect();
        for (scope, msg) in due {
            match self.hub.send(msg) {
                Ok(()) => self.lock_sent(&scope),
                Err(e) => log::warn!("collab: a lock request refused for now could not be sent again: {e}"),
            }
        }
    }

    /// [`lock`](Self::lock), saying what the lock is for: `kind` is a short code the other
    /// editors see ([`crate::proto::step_kind`]). A step asks for [`crate::STEP_SCOPE`].
    ///
    /// A step is refused here, with nothing sent, unless the room said it takes steps now
    /// ([`step_caps`](Self::step_caps) `available`): a relay without steps would grant
    /// [`STEP_SCOPE`] as a plain lock, with no lease end and no release on the op, and the other
    /// editors would pause on it.
    pub fn lock_for(&mut self, scope: &str, kind: &str) -> Result<()> {
        if scope == STEP_SCOPE {
            return self.lock_step(kind, false);
        }
        let msg = self.wire.request_lock_for(scope, kind);
        self.ask_lock(scope, msg)
    }

    /// Ask for a step ([`STEP_SCOPE`]) with `kind`, saying whether it is for a slow command:
    /// the relay then grants the long lease, and [`LockEvent::Granted::lease_ms`] says which.
    /// Refused here as [`lock_for`](Self::lock_for) refuses a step.
    pub fn lock_step(&mut self, kind: &str, slow: bool) -> Result<()> {
        if !self.step_caps().is_some_and(|c| c.available) {
            return Err(Error::Refused("this room does not take steps now".to_owned()));
        }
        let msg = self.wire.request_step_lock(STEP_SCOPE, kind, slow);
        self.ask_lock(STEP_SCOPE, msg)
    }

    /// Whether the room can take steps, as the relay said last ([`Work::RoomCaps`]): `None`
    /// before a join, and from a relay without steps.
    pub fn step_caps(&self) -> Option<&StepCaps> {
        self.wire.step_caps()
    }

    /// The lock somebody else holds on `scope`, as the relay described it (a step's kind,
    /// token and lease, when the relay says).
    pub fn remote_lock(&self, scope: &str) -> Option<&crate::proto::LockState> {
        self.wire.remote_lock(scope)
    }

    /// The host's clock, in milliseconds on a clock that only moves forward: a refusal for now
    /// (a submit's, a lock request's) waits out its backoff on it. Without one the link uses
    /// [`now_ms`]. A host that runs its other timers on a clock of its own (a test's, a worker's)
    /// gives the same one here, so every wait of the link moves together.
    ///
    /// The clock must only move forward, and must move: a backoff waits for it. One set while
    /// a backoff waits moves that wait onto the new clock: a resend refused for now goes at the
    /// next pump, and a lock request keeps what is left of its wait and of its time to ask.
    pub fn set_clock(&mut self, clock: std::sync::Arc<dyn Fn() -> f64 + Send + Sync>) {
        let was = self.retry_clock();
        self.clock = Some(clock);
        let now = self.retry_clock();
        // On the new clock: `at` was on the old one (`None`: unknown there, so from now).
        let rebase = |at: Option<f64>| match (at, was) {
            (Some(at), Some(was)) => now.map(|now| now + (at - was)),
            _ => now,
        };
        self.retry_at = None;
        for asked in self.asked_locks.values_mut() {
            asked.first_at = rebase(asked.first_at);
            if let Some(again) = asked.again.as_mut() {
                *again = again.and_then(|at| rebase(Some(at)));
            }
        }
        for asks in self.lock_asks.values_mut() {
            asks.sent_at = asks.sent_at.and_then(|at| rebase(Some(at)));
        }
        if let Some(f) = self.fence.as_mut() {
            f.send_by = f.send_by.and_then(|at| rebase(Some(at)));
            if let Some(next) = f.next.as_mut() {
                next.send_by = next.send_by.and_then(|at| rebase(Some(at)));
            }
        }
    }

    /// Now on [`Live::set_clock`]'s clock, else on [`now_ms`].
    fn retry_clock(&self) -> Option<f64> {
        match &self.clock {
            Some(clock) => Some(clock()),
            None => now_ms(),
        }
    }

    /// Give `scope` back. Nothing waits on it: a release cannot be refused.
    ///
    /// Carries the grant's fencing token when the relay gave one, so the relay releases only
    /// that grant: a late unlock never releases a newer one. Ends the fence: later edits are free
    /// again. While edits made under the lock are still unanswered the unlock waits for them
    /// (it would otherwise reach the relay first and get the holder's own last edit refused),
    /// and edits made meanwhile wait behind them. A dead fence (the grant was lost) ends here,
    /// once what the relay did not order is taken back.
    pub fn unlock(&mut self, scope: &str) -> Result<()> {
        // A request still being asked again is given up with the lock, and those on the wire
        // are answered for nobody (review INT I-1).
        self.asked_locks.remove(scope);
        if let Some(asks) = self.lock_asks.get_mut(scope) {
            asks.stale = asks.out;
        }
        let token = self.grants.get(scope).copied();
        match self.fence.as_mut() {
            Some(f) if f.scope == scope => {
                f.unlocked = true;
                let drained = f.inflight.is_none() && f.queue.is_empty() && !f.owed_back;
                if drained {
                    // Nothing waits: end it now (a dead one owes no unlock, but sending it is harmless).
                    let mut work = Vec::new();
                    self.settle_fence(&mut work);
                    debug_assert!(work.is_empty(), "a drained fence needs no take-back");
                }
                Ok(())
            }
            _ => {
                self.grants.remove(scope);
                let msg = self.wire.release_grant(scope, token);
                self.hub.send(msg)
            }
        }
    }

    /// Extend the lease of the fenced grant, at half the lease, while it is held. `now_ms` is the
    /// host's clock in milliseconds. A long ordered run (a macro) keeps its lock this way; the
    /// relay also extends it on each fenced edit. When the lease is gone the relay answers and
    /// [`pump`](Live::pump) reports [`LockEvent::Lost`].
    pub fn refresh_lease(&mut self, now_ms: f64) {
        let Some(f) = self.fence.as_mut() else { return };
        let scope = f.scope.clone();
        // The live grant, or a newer one parked behind a dead fence.
        let (token, lease_ms, refreshed_at) = match f.next.as_mut() {
            Some(next) => (next.token, next.lease_ms, &mut next.refreshed_at),
            None if !f.dead && !f.unlocked => (f.token, f.lease_ms, &mut f.refreshed_at),
            None => return,
        };
        let at = *refreshed_at.get_or_insert(now_ms);
        if now_ms - at < lease_ms as f64 / 2.0 {
            return;
        }
        *refreshed_at = Some(now_ms);
        let msg = self.wire.refresh_lock(scope, token);
        if let Err(e) = self.hub.send(msg) {
            log::debug!("collab: a lease refresh was not sent: {e}");
        }
    }

    /// Pass an opaque frame to the room, unread by the relay.
    ///
    /// For a caller holding its own ordering, signing and encryption. Nothing here inspects
    /// the payload, and the relay keeps no copy.
    pub fn send_frame(&mut self, payload: impl Into<String>) -> Result<()> {
        let msg = self.wire.frame(payload);
        self.hub.send(msg)
    }

    /// Tell the room where this peer is: a camera, a selection, a caret.
    ///
    /// Latest-wins and never journaled. The relay keeps only the newest value per kind and
    /// hands it to a joining peer, so somebody arriving late sees where everyone is without
    /// waiting for them to move.
    pub fn send_ephemeral(&mut self, kind: impl Into<String>, payload: Value) -> Result<()> {
        let msg = self.wire.ephemeral(kind, payload);
        self.hub.send(msg)
    }

    /// One frame of inbound work. Outbound is the app's: it calls edit/submit
    /// first, then this.
    pub fn pump(&mut self) -> Vec<Work<R::Change>> {
        let now = self.hub.connected();
        if now != self.was_connected && self.been_connected {
            self.notices.push(if now {
                "reconnected to the other editors".to_owned()
            } else {
                "not connected to the other editors; your edits are waiting".to_owned()
            });
        }
        self.was_connected = now;
        self.been_connected |= now;

        let mut work = std::mem::take(&mut self.deferred);
        // The only place the link reads the hub, and every message read is judged
        // (`judge_answer`) before anything else may skip it: a host that numbers lock answers
        // as it reads them (craft-live's `Tap`) numbers exactly these, in this order.
        for msg in self.hub.poll() {
            if let (Some(code), ServerMsg::Error { detail, .. }) = (msg.refuses_connection(), &msg) {
                log::warn!("collab: the relay refused the connection ({code}): {detail}");
                work.push(Work::ConnectionRefused { code: code.to_owned(), reason: detail.clone() });
            }
            if let ServerMsg::Joined { seq, replay_until, fallback, text_cap, history_lost, step, .. } = &msg {
                self.text_cap = *text_cap;
                // The join's own step terms: the session takes them in only after this.
                let stages = step.as_ref().is_some_and(|c| c.multipart);
                self.joined(*seq, *replay_until, *fallback, *history_lost, stages, &mut work);
                let named = msg.doc().to_owned();
                if named != self.wire.doc() {
                    log::info!("collab: the relay named the room {named}");
                    self.wire = Session::new(named);
                }
            }
            if self.judge_answer(&msg) {
                continue;
            }
            let effects = self.wire.handle(msg);
            for effect in effects {
                self.act(effect, &mut work);
            }
        }
        self.time_out_checkpoint(&mut work);
        self.send_retries();
        self.send_lock_retries();
        self.settle_fence(&mut work);
        // Unmerged states go first: each was taken before the work that drops its edits.
        let unmerged = std::mem::take(&mut self.unmerged).into_iter().map(|(state, edits)| Work::Unmerged { state, edits });
        work.splice(0..0, unmerged);
        work
    }

    /// Keep the replica's state for [`Work::Unmerged`] when it holds local edits the room does
    /// not (`extra` more than the ones tracked), before they are dropped. Taken once per drop: a
    /// state already waiting for the next pump covers it.
    fn keep_unmerged(&mut self, extra: usize) {
        let edits = self.unconfirmed.len() + self.fence.as_ref().map_or(0, Fenced::outstanding) + extra;
        if edits == 0 || !self.unmerged.is_empty() {
            return;
        }
        if let Some(doc) = self.doc.as_ref() {
            log::info!("collab: keeping this replica's {edits} unmerged edits for the app before they are dropped");
            self.unmerged.push((doc.state(), edits));
        }
    }

    /// The document, when it may take a local edit.
    fn sound_doc(&mut self) -> Result<&mut R> {
        if self.broken {
            return Err(Error::malformed("client", "the shared document is broken; reopen the file"));
        }
        if self.awaiting_snapshot {
            return Err(Error::malformed("client", "the live session lost its history; editing waits for the document service's snapshot"));
        }
        let doc = self.doc.as_mut().ok_or_else(|| Error::malformed("client", "the document was never seeded"))?;
        if doc.damaged() {
            return Err(Error::malformed("client", LiveError::Damaged.to_string()));
        }
        Ok(doc)
    }

    /// Give up on this replica for good, and say so.
    fn break_replica(&mut self, why: &str) {
        log::warn!("collab: {why}");
        self.keep_unmerged(0);
        self.broken = true;
        self.snapshot = None;
        self.abandoned += self.unconfirmed.len();
        self.unconfirmed.clear();
        self.unconfirmed_bytes = 0;
        self.retrying.clear();
        self.held.clear();
        if let Some(f) = self.fence.take() {
            self.abandoned += f.outstanding();
        }
        self.notices.push("the shared document could not be restored; reopen the file".to_owned());
    }

    /// A join, first or not. Only the first one's catch-up can restart the replica; a later one
    /// re-arms it only if no catch-up was handled and nothing went live since. A checkpoint in
    /// flight is treated as lost, because the submit may not survive the reconnect.
    ///
    /// On a join that lost the room's history, a replica that held nothing from before waits
    /// for a snapshot, and [`Work::HistoryLost`] is raised either way.
    fn joined(&mut self, seq: u64, replay_until: Option<u64>, fallback: bool, history_lost: bool, stages: bool, work: &mut Vec<Work<R::Change>>) {
        if history_lost {
            // What it held before is only the room's if it settled on the room's history,
            // which a replica still waiting for a snapshot never did.
            let held_before = self.joined_once && self.settled && !self.awaiting_snapshot && self.doc.is_some();
            if !held_before && !self.broken && !self.awaiting_snapshot {
                log::warn!("collab: the relay lost this room's history; waiting for the room's snapshot");
                self.awaiting_snapshot = true;
                self.notices.push("the live session restarted; waiting for the document service before editing".to_owned());
            }
            if !std::mem::replace(&mut self.told_lost, true) {
                work.push(Work::HistoryLost);
            }
        } else {
            self.told_lost = false;
        }
        // Only a room that lost its history may hand this replica a new client id space: then
        // the counter behind the spaces may have started over, and the old one could be granted
        // to somebody else. Otherwise the replica keeps minting in its own (see `Live::space`).
        self.adopt_space = history_lost;
        if !self.joined_once || !self.settled {
            let catchup = Catchup { joined: seq, until: replay_until };
            self.catchup = catchup.replays_anything().then_some(catchup);
            // A relay that marks the replay also says whether text ops follow. An older one
            // does not, and its text ops have always been the catch-up.
            self.text_catchup = fallback || replay_until.is_none();
            if self.catchup.is_none() && !self.text_catchup && !self.awaiting_snapshot && self.doc.is_some() {
                // A marked join with nothing to replay: there is no snapshot to restart from, so
                // the loaded replica is the room's. Settled now, a later join (a reconnect after
                // edits made offline) never restarts it onto a snapshot and drops those edits.
                self.settled = true;
            }
        } else {
            self.catchup = None;
            self.text_catchup = false;
        }
        self.marked = replay_until.is_some();
        self.since_join.clear();
        // Pieces of an earlier catch-up that never finished are abandoned: the relay sends the
        // whole catch-up again from its first piece.
        self.text_more = false;
        self.told_incomplete = false;
        if self.joined_once {
            self.drop_old_grants(work);
            self.resend_unconfirmed();
            // The fenced edit in flight goes again under its own fence. If the relay ordered it
            // just before the drop, the catch-up above carries that order and it counts; if
            // not, the relay answers this one.
            self.resend_fenced(stages);
        }
        self.asked_locks.clear();
        // Requests on the old link are never answered on this one.
        for asks in self.lock_asks.values_mut() {
            asks.out = 0;
            asks.stale = 0;
        }
        self.retrying.clear();
        self.retry_at = None;
        self.joined_once = true;
        self.lose_checkpoint(work, "the link rejoined");
    }

    /// A rejoin: grants the old link was given and the app has not heard of yet are gone with
    /// that link (the relay released them on the disconnect), and nobody would ever unlock their
    /// fences. A grant announced earlier in this same pump is taken out of `work` again (a join
    /// drops every lock answer before it), and its fence, which nothing was made under yet, is
    /// given back. A newer grant parked behind the fence is dropped the same way. The app asks
    /// again on the rejoin.
    fn drop_old_grants(&mut self, work: &mut Vec<Work<R::Change>>) {
        let mut untold = Vec::new();
        work.retain(|w| match w {
            Work::Lock(LockEvent::Granted { scope, token: Some(token), .. }) => {
                untold.push((scope.clone(), *token));
                false
            }
            _ => true,
        });
        if let Some(f) = self.fence.as_mut()
            && let Some(next) = f.next.take()
        {
            log::info!("collab: a grant parked behind an ordered run went with the old link");
            if self.grants.get(&f.scope) == Some(&next.token) {
                self.grants.remove(&f.scope);
            }
            let msg = self.wire.release_grant(&f.scope, Some(next.token));
            if let Err(e) = self.hub.send(msg) {
                log::debug!("collab: an unlock was not sent: {e}");
            }
        }
        for (scope, token) in untold {
            let empty = self.fence.as_ref().is_some_and(|f| f.scope == scope && f.token == token && f.outstanding() == 0 && !f.owed_back);
            if empty && let Some(f) = self.fence.take() {
                log::info!("collab: a grant the app never heard of went with the old link; giving it back");
                self.end_fence(&f);
            }
        }
    }

    /// Drop a checkpoint whose submit may never be ordered, reported as raced so it is retried.
    fn lose_checkpoint(&mut self, work: &mut Vec<Work<R::Change>>, why: &str) {
        if self.checkpoint.take().is_some() {
            log::info!("collab: a checkpoint in flight was dropped: {why}");
            work.push(Work::CheckpointRaced);
        }
    }

    /// Drop the checkpoint in flight on a refusal the relay tied to it. Permanent refusals are
    /// told apart from the rest, so an app that retries on [`Work::CheckpointRaced`] does not
    /// loop on them.
    fn refuse_checkpoint(&mut self, work: &mut Vec<Work<R::Change>>, detail: &str) {
        if refusal_is_permanent(detail) {
            if self.checkpoint.take().is_some() {
                log::info!("collab: the relay refused a checkpoint: {detail}");
                work.push(Work::CheckpointRefused { reason: detail.to_owned() });
            }
        } else {
            self.lose_checkpoint(work, "the relay refused it for now");
        }
    }

    /// Give up on a checkpoint that got no answer in time.
    fn time_out_checkpoint(&mut self, work: &mut Vec<Work<R::Change>>) {
        let Some((sent_at, allowance)) = self.checkpoint.as_ref().and_then(|p| p.sent_at.map(|at| (at, p.allowance))) else { return };
        let Some(now) = now_ms() else { return };
        if now - sent_at >= (self.checkpoint_timeout + allowance).as_secs_f64() * 1000.0 {
            self.lose_checkpoint(work, "no answer came in time");
        }
    }

    /// The submit's size as the relay measures it, when that is past the cap it advertised.
    ///
    /// The relay measures a submit by its serialized params, the same bytes counted here, and
    /// takes any up to the cap; the ops it retains are a part of them. The transport carries
    /// the cap plus a margin for the message around the params, so a submit within the cap is
    /// never dropped at the socket.
    fn over_cap(&self, params: &serde_json::Value) -> Option<u64> {
        let bytes = measure(params);
        self.text_cap.is_some_and(|cap| bytes > cap).then_some(bytes)
    }

    /// Send one local update.
    ///
    /// An update past the relay's cap would be dropped with the socket, and the reconnect
    /// would send it again, so it is refused here for good with [`Error::Refused`]. It has
    /// already landed in this replica, which the room will never see, so the replica is
    /// broken too: carrying on would let the two drift apart for the rest of the session.
    fn send_update(&mut self, update: &[u8]) -> Result<()> {
        let at = self.own_ats(&[update.to_vec()]).pop().flatten();
        self.send_update_at(update, at)
    }

    /// [`Live::send_update`] of an update made at own clock `at`.
    fn send_update_at(&mut self, update: &[u8], at: Option<u32>) -> Result<()> {
        match self.fence.as_mut() {
            None => self.send_with(update, at, None).map(|_| ()),
            Some(f) if f.unlocked || ((f.stepped || f.scope == STEP_SCOPE) && !f.dead) => {
                // The lock is given back and edits under it are still unanswered, or this is a
                // step grant, whose first fenced submit the relay takes as the step's one op: a
                // keystroke between the grant and the step must not use it up. This one waits,
                // unsent, for the fence to end (see `Fenced::held_back`).
                f.held_back.push((update.to_vec(), at));
                Ok(())
            }
            Some(f) => {
                // Under the lock: queued, and sent once the edit before it is ordered. Under a
                // dead fence it is never sent, and is taken back with the run.
                f.queue.push((update.to_vec(), Queued::Edit, at));
                if f.dead {
                    f.owed_back = true;
                }
                self.send_fenced()
            }
        }
    }

    /// This replica's own clock when each of `updates` (the local edits of one command, in
    /// order, all made just now) was made: where its own blocks start, or, for one that writes
    /// none (it only deletes, which takes no clock), where the next one that writes blocks
    /// starts, or else the replica's own clock now ([`Replica::own_clock`]). An update the walk
    /// cannot read has none, and leaves the ones before it as they would be without it.
    fn own_ats(&self, updates: &[Vec<u8>]) -> Vec<Option<u32>> {
        let mut ats = vec![None; updates.len()];
        let Some(own) = self.space.map(u64::from) else { return ats };
        let mut next = self.doc.as_ref().and_then(Replica::own_clock);
        for (at, update) in ats.iter_mut().zip(updates).rev() {
            let Some(shape) = std::panic::catch_unwind(|| crate::walk::read(update)).ok().flatten() else { continue };
            match shape.blocks.get(&own).and_then(|ranges| ranges.first()) {
                Some((start, _)) => {
                    *at = Some(*start);
                    next = Some(*start);
                }
                None => *at = next,
            }
        }
        ats
    }

    /// Send the next queued edit under the fence, merged with the ones after it where they fit,
    /// when none is in flight and the grant is still current.
    fn send_fenced(&mut self) -> Result<()> {
        let Some(f) = self.fence.as_mut() else { return Ok(()) };
        if f.dead || f.inflight.is_some() || f.queue.is_empty() || self.broken {
            return Ok(());
        }
        let mut queue = std::mem::take(&mut f.queue);
        let fence = f.fence();
        // A step goes alone, as it was made. The plain edits before it go first, merged where
        // they fit, and never with the step: its op is the step and nothing else.
        let (first, kind) = if queue[0].1 == Queued::Edit {
            let plain = queue.iter().position(|(_, k, _)| *k != Queued::Edit).unwrap_or(queue.len());
            let rest = queue.split_off(plain);
            let mut chunks = self.chunked_own(queue.into_iter().map(|(u, _, at)| (u, at))).into_iter();
            let Some((first, _)) = chunks.next() else { return Ok(()) };
            queue = chunks.map(|(c, at)| (c, Queued::Edit, at)).chain(rest).collect();
            (first, Queued::Edit)
        } else {
            let (step, kind, _) = queue.remove(0);
            (step, kind)
        };
        if Self::staging_gone(kind, self.stages()) {
            if let Some(f) = self.fence.as_mut() {
                f.queue = queue;
                f.owed_back = true;
            }
            self.refuse_step(&fence.scope, fence.token, "the room no longer takes a step in parts".to_owned());
            return Ok(());
        }
        if let Some(f) = self.fence.as_mut() {
            f.queue = queue;
        }
        let local = self.send_fenced_one(&first, kind, fence.clone(), true);
        if matches!(local, Ok(None)) && kind != Queued::Edit {
            // Too late to commit: never ordered now, so the step is taken back with the fence.
            if let Some(f) = self.fence.as_mut() {
                f.inflight = Some(InFlight { update: first, kind, locals: Vec::new() });
                f.retry = true;
            }
            let detail = "too little of the step's lease is left to commit it".to_owned();
            self.refuse_step_with(&fence.scope, fence.token, crate::proto::STEP_TOO_LATE, detail);
            return Ok(());
        }
        // Kept unless it never left for good (too large: the replica broke, and the fence went
        // with it). One the hub could not send goes again after the backoff, or on the rejoin.
        if let Some(f) = self.fence.as_mut() {
            // After an error too: the hub may have delivered the bytes before it failed, and the
            // room then echoes this counter, which must count as the step's own order.
            let locals: Vec<u64> = match &local {
                Ok(l) | Err((_, l)) => l.iter().copied().collect(),
            };
            f.sent.extend(locals.iter().copied());
            f.inflight = Some(InFlight { update: first, kind, locals });
            if local.is_err() {
                f.retry = true;
                if self.retry_at.is_none() {
                    self.retry_at = self.retry_clock().map(|now| now + self.retry_wait.as_secs_f64() * 1000.0);
                    self.retry_wait = (self.retry_wait * 2).min(RETRY_MOST);
                }
            }
        }
        local.map(|_| ()).map_err(|(e, _)| e)
    }

    /// Send the fenced edit in flight again, under the fence it was made under, with a new
    /// counter: after a rejoin, or once a refusal for now has waited out its backoff. A staged
    /// step goes again only while the room still stages ([`Live::staging_gone`]); otherwise the
    /// run is taken back with [`LockEvent::Failed`] ([`crate::STEP_TOO_LARGE`], the grant's
    /// token), as [`Live::step_edit`] refuses a step too large for the room.
    ///
    /// `stages`: whether the room stages now. A rejoin passes its join's terms, which the
    /// session has not taken in yet when the resend goes.
    fn resend_fenced(&mut self, stages: bool) {
        let Some(f) = self.fence.as_mut() else { return };
        let Some((update, kind, old)) = f.inflight.as_ref().map(|i| (i.update.clone(), i.kind, i.locals.last().copied())) else { return };
        f.retry = false;
        let fence = f.fence();
        // The new counter is the one awaited from now on (each resend forgets the one before,
        // so a step sent again on every rejoin leaves one). An order of the old one still counts
        // ([`InFlight::locals`]).
        if let Some(old) = old {
            self.wire.forget(old);
        }
        if Self::staging_gone(kind, stages) {
            if let Some(f) = self.fence.as_mut() {
                // Never ordered, and never sent again now: the replica holds what the room does not.
                f.inflight = None;
                f.owed_back = true;
            }
            self.refuse_step(&fence.scope, fence.token, "the room no longer takes a step in parts".to_owned());
            return;
        }
        match self.send_fenced_one(&update, kind, fence, false) {
            Ok(local) => {
                if let Some(local) = local {
                    self.record_local(local);
                }
            }
            Err((e, lost)) => {
                log::warn!("collab: an edit made under the lock could not be sent again: {e}");
                // Maybe delivered before the error: its echo still counts.
                if let Some(local) = lost {
                    self.record_local(local);
                }
                if let Some(f) = self.fence.as_mut().filter(|f| f.inflight.is_some()) {
                    f.retry = true;
                    if self.retry_at.is_none() {
                        self.retry_at = self.retry_clock().map(|now| now + self.retry_wait.as_secs_f64() * 1000.0);
                        self.retry_wait = (self.retry_wait * 2).min(RETRY_MOST);
                    }
                }
            }
        }
    }

    /// Note `local`, a counter the in-flight fenced edit went out with, so the room's echo of it
    /// counts as that edit's order.
    fn record_local(&mut self, local: u64) {
        if let Some(f) = self.fence.as_mut() {
            f.sent.insert(local);
            if let Some(i) = f.inflight.as_mut() {
                i.locals.push(local);
            }
        }
    }

    /// Send one edit under `fence` as `kind` says: one submit, or a staged step's parts and its
    /// commit (sent again whole on a retry or a rejoin: the relay drops parts the commit did not
    /// order). Returns the counter the relay will echo; with `first` (not a resend, which the
    /// relay's own margin judges), `None` for a staged step too late to commit
    /// ([`Fenced::send_by`]).
    fn send_fenced_one(&mut self, update: &[u8], kind: Queued, fence: Fence, first: bool) -> std::result::Result<Option<u64>, (Error, Option<u64>)> {
        let Queued::Staged { part_bytes } = kind else { return self.send_with_lost(update, None, Some(fence)) };
        let parts: Vec<&[u8]> = update.chunks(part_bytes.max(1)).collect();
        let of = u32::try_from(parts.len()).map_err(|_| (Error::Refused("a step in too many parts".to_owned()), None))?;
        for (n, part) in (1..=of).zip(parts) {
            let msg = ClientMsg::StagePart { doc: self.wire.doc().to_owned(), grant: fence.token, n, of, bytes: update_to_wire(part) };
            self.hub.send(msg).map_err(|e| (e, None))?;
        }
        // The parts took their time, or the step waited behind earlier fenced edits: too little
        // of the lease may be left for the commit to reach the relay. Then it is not sent (the
        // relay drops the parts with the grant), and the step is taken back.
        if first
            && self
                .fence
                .as_ref()
                .filter(|f| f.token == fence.token)
                .and_then(|f| f.send_by)
                .zip(self.retry_clock())
                .is_some_and(|(by, now)| now >= by)
        {
            return Ok(None);
        }
        let (local, commit) = self.wire.commit(fence.token);
        self.hub.send(commit).map_err(|e| (e, Some(local)))?;
        Ok(Some(local))
    }

    /// Send one local update, fenced or free. A free one is tracked in [`Live::unconfirmed`],
    /// with its own clock `at`, until the relay orders it; a fenced one is
    /// [`Fenced::inflight`]'s. Returns its counter.
    fn send_with(&mut self, update: &[u8], at: Option<u32>, fence: Option<Fence>) -> Result<Option<u64>> {
        self.send_with_lost(update, at, fence).map_err(|(e, _)| e)
    }

    /// [`Live::send_with`], with the error carrying the counter too when the hub failed after
    /// the message was handed over: the bytes may have arrived, and the room then echoes it.
    fn send_with_lost(&mut self, update: &[u8], at: Option<u32>, fence: Option<Fence>) -> std::result::Result<Option<u64>, (Error, Option<u64>)> {
        let params = serde_json::to_value(TextPayload::new(update)).map_err(|e| (Error::malformed("client", e.to_string()), None))?;
        if let Some(bytes) = self.over_cap(&params) {
            // The edit itself is in the replica and tracked nowhere: count it.
            self.keep_unmerged(1);
            self.break_replica(&format!("a local edit of {bytes} bytes is past what the relay carries"));
            self.notices.push("that change is too large to share with the other editors; reopen the file".to_owned());
            return Err((Error::Refused(format!("that change is {bytes} bytes, more than this relay will carry")), None));
        }
        let fenced = fence.is_some();
        let msg: ClientMsg = self.wire.submit_fenced(CRDT_TEXT, params, fence);
        let local = match &msg {
            ClientMsg::Submit { local, .. } => Some(*local),
            _ => None,
        };
        if let (Some(local), false) = (local, fenced) {
            self.unconfirmed.insert(local, (update.to_vec(), at));
            self.unconfirmed_bytes += update.len();
        }
        // Past the buffer's bounds, the next local edit is refused (`Live::buffer_full`); what
        // is held here is never dropped for it.
        self.hub.send(msg).map_err(|e| (e, local))?;
        Ok(local)
    }

    /// Send again every local update the relay has not confirmed, after a rejoin.
    ///
    /// A link that drops can take submits with it: sent into a socket that was already dying,
    /// or refused at a hub that was reconnecting. They are in this replica and maybe never in
    /// the room. Sending them again is safe either way: an update the room already has merges
    /// as a no-op.
    ///
    /// They go as one update, merged. A hub drops what is sent while its link is down
    /// ([`crate::native::NativeHub`]), so this is the one path an edit made in an outage takes.
    fn resend_unconfirmed(&mut self) {
        let updates = std::mem::take(&mut self.unconfirmed);
        self.unconfirmed_bytes = 0;
        if self.broken || self.doc.is_none() || updates.is_empty() {
            return;
        }
        log::info!("collab: sending {} unconfirmed edits again after the rejoin", updates.len());
        self.resend(updates.into_iter().collect(), "unconfirmed edits could not be sent again");
    }

    /// Send free `updates` (by their old counters) again, merged where they fit. Edits made under
    /// a fence are never in here: [`Live::resend_fenced`] sends those, under their own fence.
    /// The old counters are no longer awaited ([`Session::forget`]): the new ones are. An order
    /// of an old one that still arrives is confirmed all the same.
    fn resend(&mut self, updates: Vec<(u64, Own)>, why: &str) {
        let mut parts = Vec::with_capacity(updates.len());
        for (local, own) in updates {
            self.wire.forget(local);
            parts.push(own);
        }
        for (chunk, at) in self.chunked_own(parts) {
            if self.broken {
                return;
            }
            if let Err(e) = self.send_with(&chunk, at, None) {
                log::warn!("collab: {why}: {e}");
            }
        }
    }

    /// Send again the edits the relay refused for now, once their backoff is over and the link
    /// is up. While it is down they wait for the rejoin, which sends every unconfirmed edit.
    fn send_retries(&mut self) {
        let fenced = self.fence.as_ref().is_some_and(|f| f.retry);
        if (self.retrying.is_empty() && !fenced) || self.broken || !self.hub.connected() {
            return;
        }
        if let (Some(at), Some(now)) = (self.retry_at, self.retry_clock())
            && now < at
        {
            return;
        }
        self.retry_at = None;
        let mut updates = Vec::new();
        for local in std::mem::take(&mut self.retrying) {
            if let Some(own) = self.unconfirmed.remove(&local) {
                self.unconfirmed_bytes -= own.0.len();
                updates.push((local, own));
            }
        }
        log::info!("collab: sending {} edits the relay refused for now again", updates.len());
        self.resend(updates, "an edit refused for now could not be sent again");
        if fenced {
            self.resend_fenced(self.stages());
        }
    }

    /// Merge `updates` in order into updates that surely fit the relay's caps: the text cap
    /// and the op block cap ([`MAX_OP_BLOCKS`](crate::MAX_OP_BLOCKS), counted as
    /// [`update_blocks`](crate::update_blocks) counts it), past which the relay refuses an op for
    /// good. Bytes alone do not bound the blocks: at the default text cap (just under 16 MiB) a
    /// chunk of letters each typed apart from the last (about 152 k blocks per MiB) would pass
    /// 2^20 blocks (re-review R3-M6). An update that does not fit with anything goes as it was:
    /// it was sent once, so it fits alone.
    ///
    /// Merging only joins the updates' own items: no clock is minted, so an update the room
    /// already holds merges and lands as a no-op. Each group is merged once, so a reconnect
    /// bundle of thousands of small edits costs about its own size, not a pass per edit. The
    /// grouping is greedy and judged on the parts' summed size and blocks, not on the merged
    /// update, so it is not the fewest chunks possible: near the caps a chunk can be smaller
    /// than it needs to be, never larger.
    ///
    /// Each update comes with its own clock ([`Own`]), and a chunk carries its first part's.
    /// An update joins a group only in this replica's own time order (review R2-I1): its clock
    /// is where the group's own blocks end, or, in a group with none (it only deletes), the
    /// clock of the update before. An edit that only deletes another client's text made after
    /// an own edit sent apart (that text names the edit) so never joins a group from before it.
    /// Where a clock is unknown, the bytes alone decide, as follows.
    ///
    /// A group never spans a hole in its own clocks (D0 divergence): an update joins only when
    /// each of its clients' blocks starts where the group's blocks of that client end, and, with
    /// the update in, every delete of
    /// a client the group writes ends at or before that client's block end (a delete of what
    /// sits in a hole would wait on the hole just as a block past it does). The hole is an edit sent apart
    /// (ordered alone, or fenced) that a peer may hold until the group's first part lands;
    /// merged across it, the group would wait on that edit while the edit waits on the group,
    /// and the peer would stay behind for good with nothing to tell it so.
    fn chunked_own(&self, updates: impl IntoIterator<Item = Own>) -> Vec<Own> {
        // The params a submit of `bytes` of update would serialize to, about: base64, the
        // quotes, and the scope around it. Merged updates are no larger than the parts summed,
        // so a group within 90% of the cap by this estimate surely fits.
        let estimate = |bytes: usize| bytes.div_ceil(3) * 4 + 32;
        let budget = self.text_cap.map(|cap| usize::try_from(cap).unwrap_or(usize::MAX) / 10 * 9);
        let fits = |summed: usize| budget.is_none_or(|budget| estimate(summed) <= budget);
        // A merge writes no more real blocks, client sections or delete entries than its parts
        // (it drops or trims overlap, never splits a block), and at most one skip per real
        // block: so twice the parts' summed count bounds the merged count, and a group whose
        // summed count is under half the cap surely fits. An update the walk cannot read counts
        // as past the cap, so it goes alone.
        let shape_of = |update: &[u8]| std::panic::catch_unwind(|| crate::walk::read(update)).ok().flatten();
        let blocks_fit = |summed: usize| summed.saturating_mul(2) <= crate::MAX_OP_BLOCKS;
        // Where a group's blocks end and its deletes end, per client.
        #[derive(Clone, Default)]
        struct Reach {
            blocks: BTreeMap<u64, u32>,
            deletes: BTreeMap<u64, u32>,
            /// The own clock of the group's last update, when known.
            at: Option<u32>,
        }
        let own = self.space.map(u64::from);
        // Whether an update made at own clock `at` comes next in this replica's own time.
        let in_time = |reach: &Reach, at: Option<u32>| {
            let (Some(own), Some(at)) = (own, at) else { return true };
            match (reach.blocks.get(&own), reach.at) {
                (Some(end), _) => at == *end,
                (None, Some(before)) => at == before,
                (None, None) => true,
            }
        };
        let extend = |reach: &mut Reach, shape: &crate::walk::Shape| {
            for (client, ranges) in &shape.blocks {
                if let Some((_, last)) = ranges.last() {
                    let end = reach.blocks.entry(*client).or_insert(*last);
                    *end = (*end).max(*last);
                }
            }
            for (client, ranges) in &shape.deletes {
                if let Some(last) = ranges.iter().map(|(_, e)| *e).max() {
                    let end = reach.deletes.entry(*client).or_insert(last);
                    *end = (*end).max(last);
                }
            }
        };
        // The group `reach` extended by `shape`, when the update follows on from the group: its
        // blocks start where the group's end for every client the group writes, and once
        // extended, every delete of a client the group writes ends at or before that client's
        // block end. That second check also covers a delete-only head (review C1): an insert
        // joining it makes the head's deletes of that client count. A head deleting only other
        // clients' content still takes inserts, so an offline bundle stays one update.
        let joined = |reach: &Reach, shape: &crate::walk::Shape, at: Option<u32>| {
            if !in_time(reach, at) {
                return None;
            }
            let follows = shape
                .blocks
                .iter()
                .all(|(client, ranges)| ranges.first().is_none_or(|(start, _)| reach.blocks.get(client).is_none_or(|end| start == end)));
            if !follows {
                return None;
            }
            let mut next = reach.clone();
            extend(&mut next, shape);
            next.at = at.or(next.at);
            let inside = next.deletes.iter().all(|(client, end)| next.blocks.get(client).is_none_or(|blocks| end <= blocks));
            inside.then_some(next)
        };
        // Each group, with the summed size and block count of the updates in it, and how far its
        // blocks and deletes reach. An update the walk cannot read goes alone.
        type Group = (Vec<Own>, usize, usize, Option<Reach>);
        let mut groups: Vec<Group> = Vec::new();
        for (update, at) in updates {
            let shape = shape_of(&update);
            let blocks = shape.as_ref().map_or(usize::MAX / 4, |s| s.count);
            let next = match (groups.last(), &shape) {
                (Some((_, summed, summed_blocks, Some(reach))), Some(shape))
                    if fits(*summed + update.len()) && blocks_fit(summed_blocks.saturating_add(blocks)) =>
                {
                    joined(reach, shape, at)
                }
                _ => None,
            };
            match (next, groups.last_mut()) {
                (Some(next), Some((group, summed, summed_blocks, reach))) => {
                    *summed += update.len();
                    *summed_blocks = summed_blocks.saturating_add(blocks);
                    *reach = Some(next);
                    group.push((update, at));
                }
                _ => {
                    let size = update.len();
                    let reach = shape.as_ref().map(|shape| {
                        let mut reach = Reach { at, ..Reach::default() };
                        extend(&mut reach, shape);
                        reach
                    });
                    groups.push((vec![(update, at)], size, blocks, reach));
                }
            }
        }
        let mut chunks = Vec::new();
        for (group, ..) in groups {
            if group.len() == 1 {
                chunks.extend(group);
                continue;
            }
            match yrs::merge_updates_v1(group.iter().map(|(u, _)| u.as_slice())) {
                Ok(merged) => chunks.push((merged, group[0].1)),
                Err(e) => {
                    log::warn!("collab: {} edits did not merge ({e}); they go one by one", group.len());
                    chunks.extend(group);
                }
            }
        }
        chunks
    }

    /// [`Live::chunked_own`] for updates of unknown clocks: by their bytes alone.
    #[cfg(test)]
    fn chunked(&self, updates: impl IntoIterator<Item = Vec<u8>>) -> Vec<Vec<u8>> {
        self.chunked_own(updates.into_iter().map(|u| (u, None))).into_iter().map(|(u, _)| u).collect()
    }

    /// Merge a batch of wire updates, or hold them until the document is loaded.
    ///
    /// `snap` says the first update is a checkpoint snapshot. `restart` says it is the one this
    /// replica must start from (the first op of its first catch-up).
    fn merge_updates(&mut self, scope: String, ops: &[String], snap: bool, restart: bool, work: &mut Vec<Work<R::Change>>) {
        if scope != DOC_SCOPE {
            log::warn!("collab: ignoring updates for scope {scope:?}, not {DOC_SCOPE:?}");
            return;
        }
        if self.broken {
            return;
        }
        let mut updates = Vec::new();
        for (i, op) in ops.iter().enumerate() {
            match update_from_wire(op) {
                Ok(u) => updates.push(u),
                Err(e) if snap && i == 0 => {
                    self.break_replica(&format!("a checkpoint snapshot did not decode: {e}"));
                    work.push(Work::TextIncomplete { scope });
                    return;
                }
                Err(e) => {
                    log::warn!("collab: an update did not decode: {e}");
                    self.notices.push("could not apply a change from another editor".to_owned());
                }
            }
        }
        // While nothing is loaded, any snapshot is a starting point: the file must never be
        // seeded once the room is known to have checkpointed past it. So is the first one a
        // replica waiting after a lost history sees.
        let restart = restart || (snap && self.awaiting_snapshot);
        // Whether `updates` still starts with the snapshot (checked under the state cap).
        let mut snapshot_first = snap && !updates.is_empty();
        if snap && !updates.is_empty() && (restart || self.doc.is_none()) {
            let snapshot = updates.remove(0);
            match self.restart_from(snapshot, &scope, work) {
                Restart::Done => snapshot_first = false,
                Restart::Refused => return,
                Restart::Ordinary(snapshot) => updates.insert(0, snapshot),
            }
        }
        // Each update with whether it is a checkpoint snapshot (checked under the state cap),
        // a flag kept wherever it is held or replayed.
        let mut updates: Vec<(Vec<u8>, bool)> = updates.into_iter().enumerate().map(|(i, update)| (update, snapshot_first && i == 0)).collect();
        if self.awaiting_snapshot && self.snapshot.is_none() {
            // Ordered before the snapshot this replica waits for, which carries them. Laid
            // over the file they would only show text the room does not have.
            log::debug!("collab: waiting for the room's snapshot; {} updates left to it", updates.len());
            return;
        }
        if restart {
            // Live ops that overtook the text ops landed on the replica the restart may just
            // have replaced. Applying them again is harmless when it did not.
            updates.append(&mut self.since_join);
        } else if self.text_catchup && !self.text_more && self.marked && self.from_file && self.doc.is_some() {
            // Only for a relay that marks its fallback: there the text ops are the very next
            // message, so this holds the few live ops that overtook them and nothing more.
            self.since_join.extend(updates.iter().cloned());
        }
        let Some(doc) = self.doc.as_mut() else {
            self.held.extend(updates);
            work.push(Work::SeedWanted { scope });
            return;
        };
        if let Some(pending) = self.checkpoint.as_mut()
            && !updates.is_empty()
        {
            pending.raced = true;
        }
        let mut changes = Vec::new();
        let mut damaged = false;
        for (update, snapshot) in updates {
            if let Some(f) = self.fence.as_mut() {
                f.record(&update, snapshot);
            }
            // A snapshot holds the whole document: the state item cap.
            let applied = if snapshot { doc.apply_state(&update) } else { doc.apply(&update) };
            match applied {
                Ok(found) => merge_changes(&mut changes, found),
                Err(e) => {
                    log::warn!("collab: an update did not apply: {e}");
                    self.notices.push("could not apply a change from another editor".to_owned());
                    damaged |= doc.damaged();
                }
            }
        }
        if !changes.is_empty() {
            work.push(Work::Doc { changes });
        }
        let resync = doc.needs_resync();
        let newly_damaged = damaged && !std::mem::replace(&mut self.told_damaged, true);
        if (resync && !self.told_incomplete) || newly_damaged {
            // The app gives this replica up next (reopen): keep what only it holds.
            self.keep_unmerged(0);
        }
        if resync && !std::mem::replace(&mut self.told_incomplete, true) {
            // Updates this replica was holding for missing dependencies were dropped to stay
            // within bounds, so it is behind with no way to catch up from the ops alone.
            log::warn!("collab: too many updates waited for dependencies that did not come in {scope}");
            self.notices.push(format!("{scope} has changes this session cannot rebuild; reopen the file"));
            work.push(Work::TextIncomplete { scope: scope.clone() });
        }
        if damaged {
            work.push(Work::TextIncomplete { scope });
        }
    }

    /// Start from a snapshot.
    fn restart_from(&mut self, snapshot: Vec<u8>, scope: &str, work: &mut Vec<Work<R::Change>>) -> Restart {
        if self.doc.is_none() {
            // The common case: the file is not loaded yet, so it never will be. A second
            // snapshot before then is the same history, so it lands as an ordinary update.
            if self.snapshot.is_some() {
                return Restart::Ordinary(snapshot);
            }
            self.snapshot = Some(snapshot);
            return Restart::Done;
        }
        if !self.from_file && !self.awaiting_snapshot {
            return Restart::Ordinary(snapshot);
        }
        if self.edited {
            // Typed against the file before the catch-up arrived. Those edits name items the
            // room does not have, so there is no honest merge.
            self.lose_checkpoint(work, "the replica broke");
            self.break_replica("edits were made against a file the room had already checkpointed past");
            work.push(Work::TextIncomplete { scope: scope.to_owned() });
            return Restart::Refused;
        }
        let restored = R::from_state(&snapshot).and_then(|mut doc| match self.space {
            Some(space) => doc.set_client(space).map(|()| doc),
            None => Ok(doc),
        });
        // Whatever happens next, a snapshot taken of the replica before this one is not the
        // room's and must never be reported as saved.
        self.lose_checkpoint(work, "the replica was reset onto the room's snapshot");
        match restored {
            Ok(doc) => {
                self.doc = Some(doc);
                self.from_file = false;
                // A run's base was taken of the replica just replaced.
                if let Some(f) = self.fence.as_mut() {
                    f.base = None;
                }
                if std::mem::replace(&mut self.awaiting_snapshot, false) {
                    log::info!("collab: restarted from the room's snapshot after its history was lost");
                    self.settled = true;
                }
                work.push(Work::Reset);
                Restart::Done
            }
            Err(e) => {
                self.doc = None;
                self.break_replica(&format!("the room's checkpoint did not restore: {e}"));
                work.push(Work::TextIncomplete { scope: scope.to_owned() });
                Restart::Refused
            }
        }
    }

    /// Whether the ordered op at `seq` is the first of the first catch-up. Consumed by the first
    /// ordered op of any kind inside the replay, so a later checkpoint from a peer is never
    /// mistaken for one. An op past the replay is live and leaves the catch-up alone.
    fn first_of_catchup(&mut self, seq: u64) -> bool {
        match self.catchup {
            Some(catchup) if catchup.covers(seq) => {
                self.catchup = None;
                self.text_catchup = false;
                self.settled = true;
                catchup.starts_at(seq)
            }
            Some(_) => false,
            None => {
                // A live op before a marked fallback's text ops does not end the catch-up:
                // only its last piece does. Nor does one before the snapshot a replica waits
                // for after a lost history: until that, it holds nothing of the room's.
                if !(self.text_catchup && self.marked) && !self.awaiting_snapshot {
                    self.settled = true;
                }
                false
            }
        }
    }

    /// One of this replica's submits was ordered. Finishes a checkpoint when it was that one.
    fn confirmed(&mut self, local: u64, seq: u64, work: &mut Vec<Work<R::Change>>) {
        if self.checkpoint.as_ref().is_none_or(|p| p.local != local) {
            return;
        }
        let (raced, sent_at, allowance) = self.checkpoint.take().map_or((false, None, Duration::ZERO), |p| (p.raced, p.sent_at, p.allowance));
        if raced {
            log::info!("collab: a remote edit landed before checkpoint {seq}; it was not reported as saved");
            work.push(Work::CheckpointRaced);
            return;
        }
        let saved = self.wire.saved_through(seq.saturating_sub(1));
        match self.hub.send(saved) {
            // Not done yet: only the relay's acknowledgement moves the baseline.
            // The timeout keeps running from the submit.
            Ok(()) => self.checkpoint = Some(PendingCheckpoint { local, raced: false, ordered: Some(seq), sent_at, allowance }),
            Err(e) => {
                log::warn!("collab: checkpoint {seq} was ordered but the save report never left: {e}");
                work.push(Work::CheckpointRaced);
            }
        }
    }

    /// The relay answered a save report. Only the answer for the one in flight counts.
    fn save_answered(&mut self, seq: u64, refusal: Option<&str>, work: &mut Vec<Work<R::Change>>) {
        if self.checkpoint.as_ref().and_then(PendingCheckpoint::saved_through) != Some(seq) {
            return;
        }
        match refusal {
            Some(reason) => self.refuse_checkpoint(work, reason),
            None => {
                if let Some(ordered) = self.checkpoint.take().and_then(|p| p.ordered) {
                    work.push(Work::Checkpointed { seq: ordered });
                }
            }
        }
    }

    /// A grant with a fencing token: edits from now on go out under it. A newer grant of the
    /// scope already fenced (the app asked again) makes the old fence dead: its edits stay
    /// under the old token, so the relay refuses them, and the new fence starts once the old
    /// one has settled. An edit made under a grant is never sent under another.
    ///
    /// Announces the grant ([`LockEvent::Granted`]) when its fence starts: at once, or for a
    /// parked one once the old fence has settled.
    fn fenced_grant(&mut self, scope: &str, seq: Option<u64>, token: u64, granted_lease: Option<u64>, work: &mut Vec<Work<R::Change>>) {
        self.grants.insert(scope.to_owned(), token);
        let lease_ms = granted_lease.unwrap_or(DEFAULT_LEASE_MS);
        let send_by = self.step_send_by(scope, lease_ms);
        let announce = match self.fence.as_mut() {
            Some(f) if f.scope == scope && f.token == token => {
                // The same grant again (a refresh of the same holder): the lease is fresh.
                f.refreshed_at = None;
                f.lease_ms = lease_ms;
                true
            }
            Some(f) if f.scope == scope => {
                f.next = Some(Parked { token, lease_ms, granted_lease, seq, refreshed_at: None, send_by });
                let old = f.token;
                self.kill_fence(old, work);
                false
            }
            Some(f) => {
                log::warn!("collab: {scope} was granted while a run under {} is still fenced; its edits go out under that one", f.scope);
                true
            }
            None => {
                self.start_fence(scope, token, lease_ms, send_by);
                true
            }
        };
        if announce {
            work.push(Work::Lock(LockEvent::Granted { scope: scope.to_owned(), seq, token: Some(token), lease_ms: granted_lease }));
        }
        self.settle_fence(work);
    }

    fn start_fence(&mut self, scope: &str, token: u64, lease_ms: u64, send_by: Option<f64>) {
        let base = self.doc.as_ref().filter(|_| !self.broken && !self.awaiting_snapshot).map(Replica::state);
        let mut fence = Fenced::new(scope, token, lease_ms, base);
        fence.send_by = send_by;
        self.fence = Some(fence);
    }

    /// For a step grant of `lease_ms` granted now: the last moment its op may be sent
    /// ([`Fenced::send_by`]). `None` for other scopes, or with no clock.
    fn step_send_by(&self, scope: &str, lease_ms: u64) -> Option<f64> {
        let lease = lease_ms as f64;
        let guard = step_send_guard(lease, self.lock_round_trip(scope));
        self.retry_clock().filter(|_| scope == STEP_SCOPE).map(|now| now + lease - guard)
    }

    /// The grant `token` of `scope` is gone (an edit under it was refused, or a refresh found
    /// the lease gone). The app is told once.
    fn lose_fence(&mut self, scope: &str, token: u64, work: &mut Vec<Work<R::Change>>) {
        if self.grants.get(scope) == Some(&token) {
            self.grants.remove(scope);
        }
        match self.fence.as_ref() {
            Some(f) if f.scope == scope && f.token == token => self.kill_fence(token, work),
            Some(_) => {}
            None => work.push(Work::Lock(LockEvent::Lost { scope: scope.to_owned(), token })),
        }
        self.settle_fence(work);
    }

    /// Mark the fence under `token` dead: nothing more goes out under it, and whatever of the
    /// run the relay did not order is taken back when it settles. It stays until the unlock.
    fn kill_fence(&mut self, token: u64, work: &mut Vec<Work<R::Change>>) {
        let Some(f) = self.fence.as_mut().filter(|f| f.token == token) else { return };
        f.dead = true;
        if !f.queue.is_empty() {
            f.owed_back = true;
        }
        if f.retry {
            // Refused for now and not sent again: never ordered, and never will be now.
            f.retry = false;
            f.inflight = None;
            f.owed_back = true;
        }
        if !std::mem::replace(&mut f.told, true) {
            work.push(Work::Lock(LockEvent::Lost { scope: f.scope.clone(), token }));
        }
    }

    /// Move the fence on once its submit in flight is answered: send the next queued edit, take
    /// back what a dead fence's relay did not order, and end the fence on the unlock (or when a
    /// newer grant waits).
    fn settle_fence(&mut self, work: &mut Vec<Work<R::Change>>) {
        loop {
            let Some(f) = self.fence.as_mut() else { return };
            if f.inflight.is_some() {
                return;
            }
            if !f.dead {
                if !f.queue.is_empty() {
                    if let Err(e) = self.send_fenced() {
                        log::warn!("collab: an edit made under the lock could not be sent: {e}");
                    }
                    return;
                }
                if !f.unlocked {
                    return;
                }
                // Every edit under the lock is ordered: give it back, then what waited goes free.
                let Some(f) = self.fence.take() else { return };
                self.end_fence(&f);
                for (chunk, at) in self.chunked_own(f.held_back) {
                    if self.broken {
                        return;
                    }
                    if let Err(e) = self.send_with(&chunk, at, None) {
                        log::warn!("collab: an edit held back for the end of an ordered run could not be sent: {e}");
                    }
                }
                return;
            }
            if (!f.stepped || f.step_ordered) && !f.owed_back && f.queue.is_empty() && !f.held_back.is_empty() {
                // No step, or the step ordered (its echo came, perhaps in a rejoin's catch-up),
                // and nothing refused or unsent under the grant: what waited follows only what
                // the room has, so it goes free instead of being taken back.
                let held = std::mem::take(&mut f.held_back);
                for (chunk, at) in self.chunked_own(held) {
                    if self.broken {
                        return;
                    }
                    if let Err(e) = self.send_with(&chunk, at, None) {
                        log::warn!("collab: an edit held back behind a step grant could not be sent: {e}");
                    }
                }
            }
            let Some(f) = self.fence.as_mut() else { return };
            if f.owed_back || !f.queue.is_empty() || !f.held_back.is_empty() {
                // What is taken back is in the replica now and nowhere else. A refused edit is
                // no longer in flight or queued, so `owed_back` counts it.
                let owed = usize::from(f.owed_back);
                self.keep_unmerged(owed);
                let Some(f) = self.fence.as_mut() else { return };
                f.owed_back = false;
                f.queue.clear();
                f.held_back.clear();
                self.take_back(work);
                if self.broken {
                    return;
                }
            }
            let Some(f) = self.fence.as_ref() else { return };
            if !f.unlocked && f.next.is_none() {
                return;
            }
            let Some(f) = self.fence.take() else { return };
            if f.unlocked {
                self.end_fence(&f);
            }
            if let Some(next) = f.next {
                self.start_fence(&f.scope, next.token, next.lease_ms, next.send_by);
                if let Some(started) = self.fence.as_mut() {
                    started.refreshed_at = next.refreshed_at;
                }
                work.push(Work::Lock(LockEvent::Granted {
                    scope: f.scope.clone(),
                    seq: next.seq,
                    token: Some(next.token),
                    lease_ms: next.granted_lease,
                }));
                if f.unlocked {
                    return;
                }
                // Asked again without an unlock: the old fence's unlock is moot.
                continue;
            }
            return;
        }
    }

    /// The fence `f` ended: its unlock goes out under its own token, and the token is no longer
    /// a grant this client holds unless a newer one replaced it.
    fn end_fence(&mut self, f: &Fenced) {
        if self.grants.get(&f.scope) == Some(&f.token) {
            self.grants.remove(&f.scope);
        }
        let msg = self.wire.release_grant(&f.scope, Some(f.token));
        if let Err(e) = self.hub.send(msg) {
            log::debug!("collab: an unlock was not sent: {e}");
        }
    }

    /// The relay refused an edit made under the lock, or the lock died with edits unsent.
    /// Rebuild the replica as the room has it: the state at the grant, plus every update the
    /// room ordered since (other peers', and this replica's own fenced ones the relay ordered).
    /// The edits it did not order, and those made after them, are gone from the replica; the
    /// app re-reads it ([`Work::Reset`]). The base and log stay valid for a later take-back.
    fn take_back(&mut self, work: &mut Vec<Work<R::Change>>) {
        let Some(f) = self.fence.as_ref() else { return };
        let (scope, refused) = (f.scope.clone(), f.refused);
        let Some(base) = f.base.as_ref() else {
            self.lose_checkpoint(work, "the replica broke");
            self.break_replica("an edit made under a lost lock was refused and could not be taken back");
            work.push(Work::TextIncomplete { scope: DOC_SCOPE.to_owned() });
            return;
        };
        let rebuilt = R::from_state(base).and_then(|mut doc| {
            if let Some(space) = self.space {
                doc.set_client(space)?;
            }
            for (update, snapshot) in &f.log {
                // A snapshot holds the whole document: the state item cap, as when it landed.
                if *snapshot {
                    doc.apply_state(update)?;
                } else {
                    doc.apply(update)?;
                }
            }
            Ok(doc)
        });
        match rebuilt {
            Ok(doc) => {
                self.doc = Some(doc);
                // A snapshot taken of the replica before this is not the room's.
                self.lose_checkpoint(work, "an ordered run was taken back");
                if !refused {
                    self.notices.push(format!("another editor took {scope} before your change was shared; it was taken back"));
                }
                work.push(Work::Reset);
            }
            Err(e) => {
                self.lose_checkpoint(work, "the replica broke");
                self.break_replica(&format!("an ordered run could not be taken back: {e}"));
                work.push(Work::TextIncomplete { scope: DOC_SCOPE.to_owned() });
            }
        }
    }

    fn act(&mut self, effect: Effect, work: &mut Vec<Work<R::Change>>) {
        match effect {
            Effect::Space { space } => {
                if self.space.is_some_and(|own| own != space) && !std::mem::take(&mut self.adopt_space) {
                    // A rejoin's new space. This replica keeps its own: the rejoin named it
                    // (`Hub::set_space`), so the relay raised its counter past it, and the relay
                    // also floors the counter at the highest space it granted. Not covered: a
                    // relay restart together with lost Valkey grants (see `Hub::set_space`).
                    // A new client id would rebuild the replica and start its
                    // undo history again, so a command made before (or while the link was down)
                    // could no longer be undone as one step.
                    log::debug!("collab: keeping id space {own:?} across the rejoin", own = self.space);
                    return;
                }
                self.adopt_space = false;
                self.space = Some(space);
                // Every rejoin names it from now on, so the relay raises its counter past it.
                self.hub.set_space(space);
                if let Some(doc) = self.doc.as_mut()
                    && let Err(e) = doc.set_client(space)
                {
                    self.break_replica(&format!("the granted client id did not take: {e}"));
                    work.push(Work::TextIncomplete { scope: DOC_SCOPE.to_owned() });
                }
                log::debug!("collab: the relay granted id space {space}");
            }
            Effect::Apply { command, params, seq } if command == CRDT_TEXT => {
                let restart = self.first_of_catchup(seq);
                match serde_json::from_value::<TextPayload>(params) {
                    Ok(payload) => self.merge_updates(payload.scope, &payload.ops, payload.snap, payload.snap && restart, work),
                    Err(e) => {
                        log::warn!("collab: a crdt.text payload did not decode: {e}");
                        self.notices.push("could not apply a change from another editor".to_owned());
                    }
                }
            }
            Effect::Apply { command, params, seq } => {
                self.first_of_catchup(seq);
                work.push(Work::Command { command, params });
            }
            Effect::TextOps { scope, ops, complete, snap, more } => {
                // The fallback catch-up: it replaces the ordered replay, so it is the catch-up.
                // It may come in pieces; only the first can start from a snapshot, and only
                // the last ends it.
                let first = !self.text_more;
                let restart = self.text_catchup && first;
                if !self.marked {
                    // An older relay sends text ops instead of a replay, and does not say so.
                    // They are the catch-up, so the ordered one it seemed to promise is over:
                    // left armed, it would block checkpoints and take a peer's next snapshot
                    // for a restart.
                    self.catchup = None;
                }
                if !complete {
                    if !std::mem::replace(&mut self.told_incomplete, true) {
                        // The app gives this replica up next (reopen): keep what only it holds.
                        self.keep_unmerged(0);
                        log::warn!("collab: the relay could not keep every change to {scope}");
                        self.notices.push(format!("{scope} has changes this session cannot rebuild; reopen the file"));
                        work.push(Work::TextIncomplete { scope });
                    }
                } else {
                    let snap = snap && first;
                    match serde_json::from_value::<Vec<String>>(ops) {
                        Ok(ops) => self.merge_updates(scope, &ops, snap, snap && restart, work),
                        Err(e) => {
                            log::warn!("collab: replayed operations for {scope} did not decode: {e}");
                            if !std::mem::replace(&mut self.told_incomplete, true) {
                                self.keep_unmerged(0);
                                self.notices.push(format!("{scope} could not be caught up; reopen the file"));
                                work.push(Work::TextIncomplete { scope });
                            }
                        }
                    }
                }
                if more {
                    self.text_more = true;
                } else {
                    self.text_more = false;
                    self.text_catchup = false;
                    self.settled |= !self.awaiting_snapshot;
                    self.since_join.clear();
                }
            }
            Effect::Frame { origin, payload } => work.push(Work::Frame { origin, payload }),
            Effect::Ephemeral { origin, kind, payload } => work.push(Work::Ephemeral { origin, kind, payload }),
            Effect::Confirmed { local, seq } => {
                if let Some((update, _)) = self.unconfirmed.remove(&local) {
                    self.unconfirmed_bytes -= update.len();
                    self.retry_wait = RETRY_FIRST;
                }
                if let Some(f) = self.fence.as_mut()
                    && f.inflight.as_ref().is_some_and(|i| i.locals.contains(&local))
                    && let Some(i) = f.inflight.take()
                {
                    // Ordered under the lock, by any counter it went out with (an old one's order
                    // can arrive in a rejoin's catch-up): the room's now, so a take-back keeps it.
                    if matches!(i.kind, Queued::Step | Queued::Staged { .. }) {
                        f.step_ordered = true;
                        f.backlog_in_step = 0;
                    }
                    f.record(&i.update, false);
                    f.retry = false;
                    // No retry is owed now: a later refusal arms the backoff afresh.
                    if self.retrying.is_empty() {
                        self.retry_at = None;
                    }
                    self.retry_wait = RETRY_FIRST;
                }
                self.first_of_catchup(seq);
                self.confirmed(local, seq, work);
                self.settle_fence(work);
            }
            Effect::Replace { document, seq } => {
                self.keep_unmerged(0);
                self.lose_checkpoint(work, "the relay replaced the document");
                // Edits made against what is being replaced cannot be reconciled with it, and
                // the room never ordered them: they stay counted, so they never read as saved.
                self.abandoned += self.unconfirmed.len();
                self.unconfirmed.clear();
                self.unconfirmed_bytes = 0;
                self.retrying.clear();
                if let Some(f) = self.fence.take() {
                    self.abandoned += f.outstanding();
                    if !f.told {
                        work.push(Work::Lock(LockEvent::Lost { scope: f.scope.clone(), token: f.token }));
                    }
                    if let Some(next) = f.next {
                        // Held: the app hears of it, so it can give it back.
                        work.push(Work::Lock(LockEvent::Granted {
                            scope: f.scope,
                            seq: next.seq,
                            token: Some(next.token),
                            lease_ms: next.granted_lease,
                        }));
                    }
                }
                if document.is_null() {
                    // The relay keeps no document, so this is not a recovery. Saying nothing
                    // and carrying on would leave the peer believing it is current when it has
                    // permanently missed edits.
                    log::warn!("collab: fell too far behind at seq {seq} and the relay holds no document");
                    self.notices.push("this window fell too far behind the other editors; reopen the file to catch up".to_owned());
                } else {
                    log::warn!("collab: a snapshot arrived at seq {seq} and this app cannot install one yet");
                    self.notices.push("the other editors sent a document this window cannot install; reopen the file".to_owned());
                }
            }
            // An answer to a request given up never gets here ([`Live::judge_answer`]), but for a
            // grant with no token, on purpose: an old relay's, passed on as before (it cannot be
            // given back under its own token, and `Steps` never runs unfenced).
            Effect::LockHeld { scope, seq, token, lease_ms } => {
                self.asked_locks.remove(&scope);
                match token {
                    Some(token) => self.fenced_grant(&scope, seq, token, lease_ms, work),
                    None => work.push(Work::Lock(LockEvent::Granted { scope, seq, token, lease_ms })),
                }
            }
            Effect::LockLost { scope, token } => self.lose_fence(&scope, token, work),
            Effect::LockDropped { scope, reason, seq, token } => work.push(Work::Lock(LockEvent::Released { scope, reason, seq, token })),
            Effect::RemoteLocks { .. } => {}
            Effect::LockBusy { scope, holder, kind, token, lease_ms } => {
                work.push(Work::Lock(LockEvent::HeldByOther { scope, holder, kind, token, lease_ms }));
            }
            Effect::LockFailed { scope, code, detail, reason, retry_ms } => {
                if code.as_deref() == Some(RETRY) && self.retry_lock(&scope, retry_ms) {
                    log::info!("collab: the relay refused the lock on {scope} for now; asking again: {detail}");
                    return;
                }
                // A refusal of a step's parts or op answers no request: one waiting to be sent
                // again stays.
                if answers_lock_request(code.as_deref()) {
                    self.asked_locks.remove(&scope);
                }
                log::info!("collab: the relay refused the lock on {scope}: {detail}");
                work.push(Work::Lock(LockEvent::Failed { scope, code, detail, reason, retry_ms, token: None }));
            }
            Effect::StepOrdered { token, seq } => work.push(Work::Lock(LockEvent::StepOrdered { token, seq })),
            Effect::RoomCaps { step } => work.push(Work::RoomCaps { step }),
            Effect::LockRefused { scope, holder, retry_ms } => {
                self.asked_locks.remove(&scope);
                work.push(Work::Lock(LockEvent::Denied { scope, holder, retry_ms }));
            }
            Effect::Roster { roster } => {
                let me = self.wire.me().cloned();
                self.roster = roster.into_iter().filter(|p| Some(&p.peer) != me.as_ref()).collect();
            }
            Effect::Notice { detail } => {
                log::info!("collab: {detail}");
                self.notices.push(detail);
            }
            Effect::SubmitRefused { local, code: Some(code), detail, reason, retry_ms }
                if is_step_refusal(&code) && self.fence.as_ref().is_some_and(|f| f.sent.contains(&local)) =>
            {
                // A step's op refused for good (too large, no right): never ordered, never sent
                // again. The run is taken back as for a fenced refusal, and the app hears the
                // code (its own text, never the relay's English) instead of a lost lock.
                let Some(f) = self.fence.as_mut() else { return };
                if f.inflight.as_ref().and_then(|i| i.locals.last()) == Some(&local) {
                    f.inflight = None;
                    f.retry = false;
                    f.owed_back = true;
                }
                f.told = true;
                f.refused = true;
                let (scope, token) = (f.scope.clone(), f.token);
                log::info!("collab: the relay refused the step made under {scope} (grant {token}) with {code}; taking it back");
                work.push(Work::Lock(LockEvent::Failed { scope: scope.clone(), code: Some(code), detail, reason, retry_ms, token: Some(token) }));
                self.lose_fence(&scope, token, work);
            }
            Effect::SubmitRefused { local, code, .. }
                if code.as_deref() == Some(FENCED) && self.fence.as_ref().is_some_and(|f| f.sent.contains(&local)) =>
            {
                // An edit made under the lock, refused because the lock is no longer this
                // grant's. Never ordered and never will be: out of the replica it goes, with
                // every other edit under the lock the relay did not order.
                let Some(f) = self.fence.as_mut() else { return };
                if f.inflight.as_ref().and_then(|i| i.locals.last()) == Some(&local) {
                    f.inflight = None;
                    f.retry = false;
                    f.owed_back = true;
                }
                let (scope, token) = (f.scope.clone(), f.token);
                log::info!("collab: the relay refused an edit made under {scope} (grant {token}); taking the run back");
                self.lose_fence(&scope, token, work);
            }
            Effect::SubmitRefused { local, code, detail, .. }
                if self.fence.as_ref().and_then(|f| f.inflight.as_ref()).and_then(|i| i.locals.last()) == Some(&local) && !self.broken =>
            {
                let retry = code.as_deref() == Some(RETRY)
                    || !(refusal_is_permanent(&detail) || matches!(code.as_deref(), Some(INVALID)) || code.as_deref().is_some_and(is_step_refusal));
                let Some(f) = self.fence.as_mut() else { return };
                if retry && !f.dead {
                    log::info!("collab: the relay refused an edit made under the lock for now; sending it again in {:?}", self.retry_wait);
                    f.retry = true;
                    if self.retry_at.is_none() {
                        self.retry_at = self.retry_clock().map(|now| now + self.retry_wait.as_secs_f64() * 1000.0);
                        self.retry_wait = (self.retry_wait * 2).min(RETRY_MOST);
                    }
                } else if retry {
                    f.inflight = None;
                    f.owed_back = true;
                    self.settle_fence(work);
                } else {
                    self.lose_checkpoint(work, "an edit was refused");
                    self.break_replica(&format!("the relay refused an edit: {detail}"));
                    work.push(Work::TextIncomplete { scope: DOC_SCOPE.to_owned() });
                }
            }
            Effect::SubmitRefused { local, detail, code, .. } => {
                // The relay refused one of this client's submits by its counter. It is the
                // checkpoint's own only while that has not been ordered.
                let retry = code.as_deref() == Some(RETRY)
                    || !(refusal_is_permanent(&detail)
                        || matches!(code.as_deref(), Some(INVALID | FENCED))
                        || code.as_deref().is_some_and(is_step_refusal));
                if self.checkpoint.as_ref().is_some_and(|p| p.local == local && p.ordered.is_none()) {
                    self.refuse_checkpoint(work, &detail);
                } else if self.unconfirmed.contains_key(&local) && !self.broken && retry {
                    // Refused for now (the relay's bus did not answer, or the link was down too
                    // long). Nothing was ordered, so it stays unconfirmed and goes again after a
                    // backoff; only a refusal a retry cannot change breaks the replica.
                    log::info!("collab: the relay refused an edit for now; sending it again in {:?}", self.retry_wait);
                    self.retrying.insert(local);
                    if self.retry_at.is_none() {
                        self.retry_at = self.retry_clock().map(|now| now + self.retry_wait.as_secs_f64() * 1000.0);
                        self.retry_wait = (self.retry_wait * 2).min(RETRY_MOST);
                    }
                } else if self.unconfirmed.contains_key(&local) && !self.broken {
                    // An edit. It already landed in this replica and the room will never order
                    // it, so the two have parted for good.
                    self.lose_checkpoint(work, "an edit was refused");
                    self.break_replica(&format!("the relay refused an edit: {detail}"));
                    work.push(Work::TextIncomplete { scope: DOC_SCOPE.to_owned() });
                }
            }
            Effect::SavedAck { seq } => self.save_answered(seq, None, work),
            Effect::SavedRefused { seq, reason } => self.save_answered(seq, Some(&reason), work),
            Effect::Send { msg } => {
                if let Err(e) = self.hub.send(msg) {
                    log::warn!("collab: a resync request never left: {e}");
                }
            }
        }
    }
}

/// What [`Live::restart_from`] did with a snapshot.
enum Restart {
    /// It is the starting point now, or held as the one [`Live::seed`] will use.
    Done,
    /// The replica could not take it and is broken; drop the rest of the batch.
    Refused,
    /// This replica already shares the room's history, so it is an ordinary update.
    Ordinary(Vec<u8>),
}

/// Add changes not already listed.
fn merge_changes<C: PartialEq>(into: &mut Vec<C>, found: Vec<C>) {
    for c in found {
        if !into.contains(&c) {
            into.push(c);
        }
    }
}

/// A refused edit, as a transport-level error with the reason kept.
fn refusal(e: LiveError) -> Error {
    Error::malformed("client", e.to_string())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use std::cell::RefCell;
    use std::rc::Rc;

    use serde_json::Map;

    use super::*;
    use crate::SeedBlock;

    #[derive(Clone, Default)]
    struct Hub0(Rc<RefCell<(Vec<ClientMsg>, Vec<ServerMsg>)>>);

    impl Hub for Hub0 {
        fn send(&mut self, msg: ClientMsg) -> Result<()> {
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

    fn joined_msg() -> ServerMsg {
        ServerMsg::Joined {
            doc: "d".to_owned(),
            peer: "me".to_owned(),
            seq: 0,
            space: 1,
            roster: Vec::new(),
            locks: Vec::new(),
            replay_until: None,
            fallback: false,
            text_cap: None,
            heartbeat: false,
            history_lost: false,
            step: None,
        }
    }

    #[test]
    fn lock_events_reach_the_app_in_order() {
        let hub = Hub0::default();
        let mut live = Live::new(hub.clone(), "d");
        hub.0.borrow_mut().1.push(joined_msg());
        live.pump();
        let d = || "d".to_owned();
        let b2 = || "B2".to_owned();
        hub.0.borrow_mut().1.extend([
            ServerMsg::LockGranted { doc: d(), scope: b2(), seq: Some(7), token: None, lease_ms: None },
            ServerMsg::LockDenied { doc: d(), scope: "C3".to_owned(), holder: "bob".to_owned(), retry_ms: None },
            ServerMsg::LockReleased { doc: d(), scope: b2(), reason: None, seq: None, token: None },
            ServerMsg::PresenceLock { doc: d(), scope: "D4".to_owned(), holder: "carol".to_owned(), kind: None, token: None, lease_ms: None },
        ]);
        let events: Vec<LockEvent> = live
            .pump()
            .into_iter()
            .filter_map(|w| match w {
                Work::Lock(e) => Some(e),
                _ => None,
            })
            .collect();
        assert_eq!(
            events,
            vec![
                LockEvent::Granted { scope: b2(), seq: Some(7), token: None, lease_ms: None },
                LockEvent::Denied { scope: "C3".to_owned(), holder: "bob".to_owned(), retry_ms: None },
                LockEvent::Released { scope: b2(), reason: None, seq: None, token: None },
                LockEvent::HeldByOther { scope: "D4".to_owned(), holder: "carol".to_owned(), kind: None, token: None, lease_ms: None },
            ]
        );
    }

    #[test]
    fn lock_and_unlock_send_the_scope() {
        let hub = Hub0::default();
        let mut live = Live::new(hub.clone(), "d");
        live.lock("grid/struct").unwrap();
        live.unlock("grid/struct").unwrap();
        let sent = hub.0.borrow().0.clone();
        assert_eq!(
            sent,
            vec![
                ClientMsg::Lock { doc: "d".to_owned(), scope: "grid/struct".to_owned(), kind: None, slow: false },
                ClientMsg::Unlock { doc: "d".to_owned(), scope: "grid/struct".to_owned(), token: None },
            ]
        );
    }

    #[test]
    fn denied_lock_adds_no_notice() {
        let hub = Hub0::default();
        let mut live = Live::new(hub.clone(), "d");
        hub.0.borrow_mut().1.push(joined_msg());
        live.pump();
        let before = live.notices.clone();
        hub.0.borrow_mut().1.push(ServerMsg::LockDenied { doc: "d".to_owned(), scope: "B2".to_owned(), holder: "bob".to_owned(), retry_ms: None });
        live.pump();
        assert_eq!(live.notices, before);
    }

    fn block() -> SeedBlock {
        SeedBlock { id: 1, text: "hello".to_owned(), attrs: Map::new(), runs: Vec::new() }
    }

    /// I3: a damaged replica takes no edit, undo, redo or checkpoint.
    #[test]
    fn a_damaged_replica_refuses_local_work() {
        let hub = Hub0::default();
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.0.borrow_mut().1.push(ServerMsg::Joined {
            doc: "d".to_owned(),
            peer: "me".to_owned(),
            seq: 0,
            space: 1,
            roster: Vec::new(),
            locks: Vec::new(),
            replay_until: None,
            fallback: false,
            text_cap: None,
            heartbeat: false,
            history_lost: false,
            step: None,
        });
        live.pump();
        live.edit(|d| d.insert_text(1, 0, "x", &Map::new())).unwrap();
        live.doc.as_mut().unwrap().force_damaged();
        assert!(!live.ready_to_type());
        assert!(live.edit(|d| d.insert_text(1, 0, "y", &Map::new())).is_err());
        assert!(live.undo().is_err());
        assert!(live.redo().is_err());
        assert!(live.checkpoint().is_err());
        assert_eq!(hub.0.borrow().0.len(), 1, "only the edit before the damage went out");
    }

    fn lock_events<R: Replica>(work: Vec<Work<R::Change>>) -> Vec<LockEvent> {
        work.into_iter()
            .filter_map(|w| match w {
                Work::Lock(e) => Some(e),
                _ => None,
            })
            .collect()
    }

    /// The re-review's N1 and N2: a newer grant of a scope whose old fence still has an edit in
    /// flight is parked. The app hears of it only once the old fence has settled (so nothing
    /// meant for it lands in the dead fence and is taken back), and its lease is refreshed
    /// meanwhile.
    #[test]
    fn a_newer_grant_waits_for_the_old_fence_and_keeps_its_lease() {
        let hub = Hub0::default();
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.0.borrow_mut().1.push(joined_msg());
        live.pump();
        let d = || "d".to_owned();
        let scope = || "grid/struct".to_owned();
        let grant = |token: u64| ServerMsg::LockGranted { doc: d(), scope: scope(), seq: Some(0), token: Some(token), lease_ms: Some(1000) };
        hub.0.borrow_mut().1.push(grant(1));
        assert_eq!(
            lock_events::<LiveDoc>(live.pump()),
            vec![LockEvent::Granted { scope: scope(), seq: Some(0), token: Some(1), lease_ms: Some(1000) }]
        );
        live.edit(|doc| doc.insert_text(1, 0, "x", &Map::new())).unwrap();
        let local = hub
            .0
            .borrow()
            .0
            .iter()
            .rev()
            .find_map(|m| match m {
                ClientMsg::Submit { local, fence: Some(_), .. } => Some(*local),
                _ => None,
            })
            .expect("a fenced submit");
        // Asked again: token 2, while the edit under token 1 is unanswered.
        hub.0.borrow_mut().1.push(grant(2));
        let events = lock_events::<LiveDoc>(live.pump());
        assert_eq!(events, vec![LockEvent::Lost { scope: scope(), token: 1 }], "the parked grant was announced early");
        assert_eq!(live.fence(), None);
        // Its lease is refreshed while it waits.
        hub.0.borrow_mut().0.clear();
        live.refresh_lease(0.0);
        live.refresh_lease(600.0);
        assert!(
            hub.0.borrow().0.iter().any(|m| matches!(m, ClientMsg::Refresh { token: 2, .. })),
            "the parked grant's lease was not refreshed: {:?}",
            hub.0.borrow().0
        );
        // The old edit is refused: taken back, and the new grant starts and is announced.
        hub.0.borrow_mut().1.push(ServerMsg::Error {
            doc: d(),
            detail: "fenced".to_owned(),
            local: Some(local),
            code: Some(FENCED.to_owned()),
            scope: None,
            reason: None,
            retry_ms: None,
        });
        let work = live.pump();
        assert!(work.iter().any(|w| matches!(w, Work::Reset)));
        assert_eq!(lock_events::<LiveDoc>(work), vec![LockEvent::Granted { scope: scope(), seq: Some(0), token: Some(2), lease_ms: Some(1000) }]);
        assert_eq!(live.fence().map(|f| f.token), Some(2));
        assert_eq!(live.doc().unwrap().block(1).unwrap().text, "hello");
    }

    /// What a [`Flaky`] hub sent and has waiting, and whether its link is up.
    #[derive(Default)]
    struct Link {
        sent: Vec<ClientMsg>,
        inbox: Vec<ServerMsg>,
        up: bool,
        /// The space every rejoin names (`Hub::set_space`).
        space: u32,
    }

    /// A hub whose link can drop: while down it drops edits, as the real hubs do.
    #[derive(Clone, Default)]
    struct Flaky(Rc<RefCell<Link>>);

    impl Hub for Flaky {
        fn send(&mut self, msg: ClientMsg) -> Result<()> {
            let mut s = self.0.borrow_mut();
            if s.up {
                s.sent.push(msg);
            }
            Ok(())
        }
        fn poll(&mut self) -> Vec<ServerMsg> {
            std::mem::take(&mut self.0.borrow_mut().inbox)
        }
        fn connected(&self) -> bool {
            self.0.borrow().up
        }
        fn set_space(&mut self, space: u32) {
            self.0.borrow_mut().space = space;
        }
    }

    impl Flaky {
        fn up(&self, up: bool) {
            self.0.borrow_mut().up = up;
        }
        fn deliver(&self, msg: ServerMsg) {
            self.0.borrow_mut().inbox.push(msg);
        }
        fn submits(&self) -> Vec<(u64, Value)> {
            self.0
                .borrow()
                .sent
                .iter()
                .filter_map(|m| match m {
                    ClientMsg::Submit { local, params, .. } => Some((*local, params.clone())),
                    _ => None,
                })
                .collect()
        }
    }

    /// A join as the relay sends it: baseline `seq`, its replay ending at `until`.
    fn join_at(space: u32, seq: u64, until: u64, history_lost: bool) -> ServerMsg {
        ServerMsg::Joined {
            doc: "d".to_owned(),
            peer: format!("p{space}"),
            seq,
            space,
            roster: Vec::new(),
            locks: Vec::new(),
            replay_until: Some(until),
            fallback: false,
            text_cap: None,
            heartbeat: false,
            history_lost,
            step: None,
        }
    }

    /// An ordered `crdt.text` op from another peer carrying `update`.
    fn op(seq: u64, update: &[u8], snap: bool) -> ServerMsg {
        let payload = if snap { TextPayload::snapshot(update) } else { TextPayload::new(update) };
        ServerMsg::Op {
            doc: "d".to_owned(),
            seq,
            origin: "other".to_owned(),
            local: None,
            command: CRDT_TEXT.to_owned(),
            params: serde_json::to_value(payload).unwrap(),
            scope: None,
            step: None,
        }
    }

    /// The text of block 1.
    fn text(live: &Live<Flaky>) -> String {
        live.doc().and_then(|d| d.block(1)).map(|b| b.text).unwrap_or_default()
    }

    /// C9: a replica that falls behind (`needs_resync`) with a local edit the room never ordered
    /// hands that edit's state over (`Work::Unmerged`) before it is given up
    /// (`Work::TextIncomplete`), so the app can save an unmerged copy.
    #[test]
    fn a_replica_given_up_hands_over_its_unmerged_edits_first() {
        let (ha, hb) = (Hub0::default(), Hub0::default());
        let mut a = Live::new(ha.clone(), "d");
        let mut b = Live::new(hb.clone(), "d");
        a.seed(&[block()]).unwrap();
        b.seed(&[block()]).unwrap();
        ha.0.borrow_mut().1.push(joined(1));
        hb.0.borrow_mut().1.push(joined(2));
        a.pump();
        b.pump();
        // A's own edit, never ordered (the relay never answers it).
        a.edit(|d| d.insert_text(1, 0, "mine ", &Map::new())).unwrap();
        // B's edit reaches A while A is behind.
        b.edit(|d| d.insert_text(1, 5, "!", &Map::new())).unwrap();
        let Some(ClientMsg::Submit { command, params, local, .. }) = hb.0.borrow_mut().0.pop() else { panic!("B sent nothing") };
        a.doc.as_mut().unwrap().force_resync(true);
        ha.0.borrow_mut().1.push(ServerMsg::Op {
            doc: "d".to_owned(),
            seq: 1,
            origin: "p2".to_owned(),
            local: Some(local),
            command,
            params,
            scope: None,
            step: None,
        });
        let work = a.pump();
        let unmerged = work.iter().position(|w| matches!(w, Work::Unmerged { .. }));
        let incomplete = work.iter().position(|w| matches!(w, Work::TextIncomplete { .. }));
        assert!(unmerged.is_some() && incomplete.is_some(), "{work:?}");
        assert!(unmerged < incomplete, "the unmerged state came after the drop: {work:?}");
        let Some(Work::Unmerged { state, edits }) = work.into_iter().find(|w| matches!(w, Work::Unmerged { .. })) else {
            panic!("no unmerged state")
        };
        assert!(edits >= 1);
        let copy = LiveDoc::from_state(&state).unwrap();
        assert!(copy.block(1).unwrap().text.contains("mine"), "the copy lacks the unmerged edit");
    }

    /// LI2: a hub that is still connecting when the app first pumps (the web hub: its socket
    /// opens after `connect` returns) says nothing about the connection on the first connect.
    /// A real drop and the rejoin after it are still told.
    #[test]
    fn the_first_connect_is_not_told_as_a_drop_and_a_reconnect() {
        const DOWN: &str = "not connected to the other editors; your edits are waiting";
        const BACK: &str = "reconnected to the other editors";
        let hub = Flaky::default();
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        live.pump();
        live.pump();
        hub.up(true);
        hub.deliver(joined(1));
        live.pump();
        live.pump();
        assert!(live.notices.is_empty(), "the first connect was told: {:?}", live.notices);
        hub.up(false);
        live.pump();
        assert_eq!(live.notices, [DOWN], "a real drop is told");
        hub.up(true);
        hub.deliver(joined(1));
        live.pump();
        assert_eq!(live.notices, [DOWN, BACK], "and the rejoin after it");
    }

    /// C9: edits made while the link is down go out on the rejoin as one merged submit, and a
    /// replica past the offline bound says so (`buffer_full`) without dropping anything.
    #[test]
    fn offline_edits_go_out_merged_and_the_bound_drops_nothing() {
        let hub = Flaky::default();
        hub.up(true);
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.0.borrow_mut().inbox.push(joined(1));
        live.pump();
        hub.0.borrow_mut().up = false;
        let big = "x".repeat(OFFLINE_MAX_BYTES / 2 + 1);
        let mut made = 0;
        while !live.buffer_full() {
            live.edit(|d| d.insert_text(1, 0, &big, &Map::new())).unwrap();
            made += 1;
            assert!(made < 8, "the bound never held");
        }
        assert_eq!(live.unconfirmed_edits(), made, "an edit was dropped at the bound");
        assert!(hub.0.borrow().sent.is_empty());
        // Back: the rejoin sends everything, merged, and it keeps its own space.
        hub.0.borrow_mut().up = true;
        hub.0.borrow_mut().inbox.push(joined(7));
        live.pump();
        assert_eq!(live.space(), Some(1), "the rejoin's space replaced the replica's own");
        assert_eq!(hub.0.borrow().space, 1, "rejoins do not name the space the replica keeps");
        let submits = hub.0.borrow().sent.iter().filter(|m| matches!(m, ClientMsg::Submit { .. })).count();
        assert_eq!(submits, 1, "the offline edits did not go out as one bundle");
        assert!(!live.buffer_full(), "online, the larger bound applies");
    }

    /// C9 fix round 1, I1: the relay's catch-up says the text is incomplete while this replica
    /// holds an edit the room never ordered. The app gets that state before it gives up.
    #[test]
    fn incomplete_text_ops_hand_over_the_unmerged_edits_first() {
        let hub = Flaky::default();
        hub.up(true);
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        live.pump();
        live.edit(|d| d.insert_text(1, 0, "mine ", &Map::new())).unwrap();
        hub.deliver(ServerMsg::TextOps {
            doc: "d".to_owned(),
            scope: DOC_SCOPE.to_owned(),
            ops: Value::Null,
            complete: false,
            snap: false,
            more: false,
        });
        let work = live.pump();
        let unmerged = work.iter().position(|w| matches!(w, Work::Unmerged { .. }));
        let incomplete = work.iter().position(|w| matches!(w, Work::TextIncomplete { .. }));
        assert!(unmerged.is_some() && unmerged < incomplete, "{work:?}");
        let Some(Work::Unmerged { state, .. }) = work.into_iter().find(|w| matches!(w, Work::Unmerged { .. })) else { panic!("no state") };
        assert!(LiveDoc::from_state(&state).unwrap().block(1).unwrap().text.contains("mine"));
    }

    /// C9 fix round 1, I1: the fallback catch-up's ops do not decode. The replica is given up
    /// next, so its edits are handed over first, on this path too.
    #[test]
    fn undecodable_text_ops_hand_over_the_unmerged_edits_first() {
        let hub = Flaky::default();
        hub.up(true);
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        live.pump();
        live.edit(|d| d.insert_text(1, 0, "mine ", &Map::new())).unwrap();
        hub.deliver(ServerMsg::TextOps {
            doc: "d".to_owned(),
            scope: DOC_SCOPE.to_owned(),
            ops: Value::from(5),
            complete: true,
            snap: false,
            more: false,
        });
        let work = live.pump();
        let unmerged = work.iter().position(|w| matches!(w, Work::Unmerged { .. }));
        let incomplete = work.iter().position(|w| matches!(w, Work::TextIncomplete { .. }));
        assert!(incomplete.is_some() && unmerged.is_some() && unmerged < incomplete, "{work:?}");
    }

    /// C9 fix round 1: a damaged replica hands its state over once, not on every batch that
    /// finds it damaged.
    #[test]
    fn a_damaged_replica_hands_over_its_edits_once() {
        let hub = Flaky::default();
        hub.up(true);
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        live.pump();
        live.edit(|d| d.insert_text(1, 0, "mine ", &Map::new())).unwrap();
        live.doc.as_mut().unwrap().force_damaged();
        let mut handed = 0;
        for seq in 1..=3 {
            hub.deliver(op(seq, &[0xff, 0xff, 0xff], false));
            handed += live.pump().iter().filter(|w| matches!(w, Work::Unmerged { .. })).count();
        }
        assert_eq!(handed, 1);
    }

    /// C9 fix round 1: edits made under a fence count in the bound, as free ones do.
    #[test]
    fn fenced_edits_count_in_the_buffer_bound() {
        let hub = Flaky::default();
        hub.up(true);
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        live.pump();
        hub.deliver(ServerMsg::LockGranted {
            doc: "d".to_owned(),
            scope: "grid/struct".to_owned(),
            seq: Some(0),
            token: Some(1),
            lease_ms: Some(1000),
        });
        live.pump();
        assert!(live.fence().is_some());
        for _ in 0..MAX_UNCONFIRMED_EDITS {
            live.edit(|d| d.insert_text(1, 0, "x", &Map::new())).unwrap();
        }
        assert!(live.buffer_full(), "the fenced edits were not counted");
    }

    /// C9 fix round 1, I2: a first join to a room never saved, with nothing to replay, settles the
    /// replica. Edits made offline then survive a rejoin whose replay starts with the snapshot the
    /// room checkpointed meanwhile: it lands as an ordinary update, not a restart.
    #[test]
    fn offline_edits_survive_a_rejoin_onto_the_rooms_new_snapshot() {
        let hub = Flaky::default();
        hub.up(true);
        let mut a = Live::new(hub.clone(), "d");
        a.seed(&[block()]).unwrap();
        hub.deliver(join_at(1, 0, 0, false));
        a.pump();
        // The link drops before any op arrived; A types.
        hub.up(false);
        a.pump();
        a.edit(|d| d.insert_text(1, 0, "offline ", &Map::new())).unwrap();
        // Meanwhile B edited the same file and the service checkpointed it at 2 (saved 1).
        let mut b = LiveDoc::seeded(&[block()]).unwrap();
        b.set_client(2).unwrap();
        b.insert_text(1, 5, " there", &Map::new()).unwrap();
        hub.up(true);
        hub.deliver(join_at(3, 1, 2, false));
        hub.deliver(op(2, &b.state(), true));
        let work = a.pump();
        assert!(!work.iter().any(|w| matches!(w, Work::TextIncomplete { .. } | Work::Reset)), "{work:?}");
        assert!(a.ready_to_type(), "the replica broke on the snapshot");
        assert!(text(&a).contains("offline") && text(&a).contains("there"), "{:?}", text(&a));
        // The resend carries A's edit: applied to B, both agree.
        let resent: Vec<Vec<u8>> = hub
            .submits()
            .into_iter()
            .filter_map(|(_, p)| serde_json::from_value::<TextPayload>(p).ok())
            .flat_map(|p| p.ops)
            .map(|o| update_from_wire(&o).unwrap())
            .collect();
        assert!(!resent.is_empty(), "the offline edit was not sent again");
        for u in &resent {
            b.apply(u).unwrap();
        }
        assert_eq!(b.block(1).unwrap().text, text(&a));
    }

    /// C9 fix round 1, I2: a first join to a room with history (a save, a replay to come) does
    /// not settle early: when the link drops before the replay arrived, the rejoin's replay
    /// snapshot is still the replica's starting point.
    #[test]
    fn a_first_join_with_a_replay_to_come_still_restarts_from_its_snapshot() {
        let hub = Flaky::default();
        hub.up(true);
        let mut a = Live::new(hub.clone(), "d");
        a.seed(&[block()]).unwrap();
        let mut room = LiveDoc::seeded(&[SeedBlock { id: 1, text: "elsewhere".to_owned(), attrs: Map::new(), runs: Vec::new() }]).unwrap();
        room.set_client(2).unwrap();
        hub.deliver(join_at(3, 1, 2, false));
        a.pump();
        hub.up(false);
        a.pump();
        hub.up(true);
        hub.deliver(join_at(4, 1, 2, false));
        hub.deliver(op(2, &room.state(), true));
        let work = a.pump();
        assert!(work.iter().any(|w| matches!(w, Work::Reset)), "the replica did not restart from the room's snapshot: {work:?}");
        assert_eq!(text(&a), "elsewhere");
    }

    /// C9 fix round 1: the count bound holds without dropping anything, and an app that ignores
    /// it meets the backstop at twice the bound, before its edit touches the replica.
    #[test]
    fn the_edit_count_bound_refuses_and_the_backstop_holds() {
        let hub = Flaky::default();
        hub.up(true);
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        live.pump();
        hub.up(false);
        while !live.buffer_full() {
            live.edit(|d| d.insert_text(1, 0, "x", &Map::new())).unwrap();
        }
        assert_eq!(live.unconfirmed_edits(), MAX_UNCONFIRMED_EDITS, "the count bound did not hold at its value");
        let mut made = MAX_UNCONFIRMED_EDITS;
        while live.edit(|d| d.insert_text(1, 0, "x", &Map::new())).is_ok() {
            made += 1;
            assert!(made <= 3 * MAX_UNCONFIRMED_EDITS, "no backstop");
        }
        assert_eq!(made, 2 * MAX_UNCONFIRMED_EDITS);
        let before = text(&live);
        assert!(live.edit(|d| d.insert_text(1, 0, "refused", &Map::new())).is_err());
        assert!(live.undo().is_err());
        assert_eq!(text(&live), before, "a refused edit changed the replica");
        assert_eq!(live.unconfirmed_edits(), made, "an edit was dropped at the backstop");
    }

    /// C9 fix round 1, C1: a rejoin into a room that lost its history adopts the new space (the
    /// counter behind the old one may have started over) and names it on later rejoins.
    #[test]
    fn a_history_lost_rejoin_adopts_the_new_space() {
        let hub = Flaky::default();
        hub.up(true);
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        live.pump();
        live.edit(|d| d.insert_text(1, 0, "x", &Map::new())).unwrap();
        hub.deliver(join_at(9, 0, 0, true));
        live.pump();
        assert_eq!(live.space(), Some(9), "kept a space the lost counter may grant again");
        assert_eq!(hub.0.borrow().space, 9);
        hub.deliver(join_at(12, 0, 0, false));
        live.pump();
        assert_eq!(live.space(), Some(9), "an ordinary rejoin replaced the space");
    }

    /// A replica that dropped held updates (`needs_resync`) never becomes the room's checkpoint.
    #[test]
    fn a_replica_behind_the_room_does_not_checkpoint() {
        let hub = Hub0::default();
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.0.borrow_mut().1.push(joined_msg());
        live.pump();
        live.edit(|d| d.insert_text(1, 0, "x", &Map::new())).unwrap();
        live.doc.as_mut().unwrap().force_resync(true);
        let sent = hub.0.borrow().0.len();
        assert!(live.checkpoint().is_err());
        assert_eq!(hub.0.borrow().0.len(), sent, "nothing went out");
        live.doc.as_mut().unwrap().force_resync(false);
        assert!(live.checkpoint().is_ok(), "the refusal was about being behind");
    }

    thread_local! {
        /// How many times this thread's `Note`s took an update as a snapshot (`apply_state`).
        static STATE_APPLIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    /// A schema that is not `LiveDoc`: one text, written on `YReplica`. What `Live` needs from
    /// a replica is the trait, nothing of the block layout.
    struct Note {
        y: crate::YReplica,
        text: yrs::TextRef,
    }

    impl Note {
        fn assemble(doc: yrs::Doc, client: Option<u32>) -> Note {
            let text = doc.get_or_insert_text("note");
            let t = text.clone();
            Note { y: crate::YReplica::assemble(doc, client, move |doc, undo| undo.expand_scope(doc, &t)), text }
        }
        fn read(&self) -> String {
            use yrs::{GetString, Transact};
            self.text.get_string(&self.y.doc().transact())
        }
        fn append(&mut self, s: &str) -> std::result::Result<Vec<u8>, LiveError> {
            use yrs::Text;
            let text = self.text.clone();
            let at = u32::try_from(self.read().len()).map_err(|_| LiveError::OutOfRange)?;
            self.y.local(|txn| {
                text.insert(txn, at, s);
                Ok(())
            })
        }
    }

    impl Replica for Note {
        type Change = ();
        type Seed = str;
        fn seeded(seed: &str) -> std::result::Result<Note, LiveError> {
            use yrs::{Text, Transact};
            let doc = crate::YReplica::seed_doc();
            let text = doc.get_or_insert_text("note");
            text.insert(&mut doc.transact_mut_with(crate::replica::REMOTE), 0, seed);
            Ok(Note::assemble(doc, None))
        }
        fn from_state(state: &[u8]) -> std::result::Result<Note, LiveError> {
            let doc = crate::YReplica::seed_doc();
            crate::replica::integrate(&doc, state)?;
            Ok(Note::assemble(doc, None))
        }
        fn set_client(&mut self, space: u32) -> std::result::Result<(), LiveError> {
            let doc = self.y.rebuilt(space)?;
            *self = Note::assemble(doc, Some(space));
            Ok(())
        }
        fn apply(&mut self, update: &[u8]) -> std::result::Result<Vec<()>, LiveError> {
            let before = self.read();
            self.y.apply(update)?;
            Ok(if self.read() == before { Vec::new() } else { vec![()] })
        }
        fn apply_state(&mut self, update: &[u8]) -> std::result::Result<Vec<()>, LiveError> {
            STATE_APPLIES.with(|n| n.set(n.get() + 1));
            let before = self.read();
            self.y.apply_state(update)?;
            Ok(if self.read() == before { Vec::new() } else { vec![()] })
        }
        fn state(&self) -> Vec<u8> {
            self.y.state()
        }
        fn undo(&mut self) -> Option<Vec<u8>> {
            self.y.undo()
        }
        fn redo(&mut self) -> Option<Vec<u8>> {
            self.y.redo()
        }
        fn damaged(&self) -> bool {
            self.y.damaged()
        }
    }

    fn joined(space: u32) -> ServerMsg {
        ServerMsg::Joined {
            doc: "d".to_owned(),
            peer: format!("p{space}"),
            seq: 0,
            space,
            roster: Vec::new(),
            locks: Vec::new(),
            replay_until: None,
            fallback: false,
            text_cap: None,
            heartbeat: false,
            history_lost: false,
            step: None,
        }
    }

    /// Two links on another schema: an edit made on one, ordered by the relay, lands on the
    /// other as that schema's own change.
    #[test]
    fn another_schema_rides_the_same_link() {
        let (ha, hb) = (Hub0::default(), Hub0::default());
        let mut a: Live<Hub0, Note> = Live::with_replica(ha.clone(), "d");
        let mut b: Live<Hub0, Note> = Live::with_replica(hb.clone(), "d");
        a.seed("hi").unwrap();
        b.seed("hi").unwrap();
        ha.0.borrow_mut().1.push(joined(1));
        hb.0.borrow_mut().1.push(joined(2));
        a.pump();
        b.pump();
        assert!(a.ready_to_type());
        a.edit(|n| n.append(" there")).unwrap();
        let sent = std::mem::take(&mut ha.0.borrow_mut().0);
        let Some(ClientMsg::Submit { command, params, local, .. }) = sent.into_iter().next() else { panic!("nothing was sent") };
        let op = ServerMsg::Op { doc: "d".to_owned(), seq: 1, origin: "p1".to_owned(), local: Some(local), command, params, scope: None, step: None };
        hb.0.borrow_mut().1.push(op);
        let work = b.pump();
        assert!(work.iter().any(|w| matches!(w, Work::Doc { changes } if !changes.is_empty())), "{work:?}");
        assert_eq!(b.doc().map(Note::read), a.doc().map(Note::read));
        assert_ne!(b.doc().map(Note::read).as_deref(), Some("hi"), "the edit did not land");
    }

    fn snapshot_op(seq: u64, state: &[u8]) -> ServerMsg {
        let params = serde_json::to_value(TextPayload::snapshot(state)).unwrap();
        ServerMsg::Op {
            doc: "d".to_owned(),
            seq,
            origin: "service".to_owned(),
            local: None,
            command: CRDT_TEXT.to_owned(),
            params,
            scope: None,
            step: None,
        }
    }

    /// "hi", and a peer's later state of it with " there" appended.
    fn two_snapshots() -> (Vec<u8>, Vec<u8>) {
        let first = Note::seeded("hi").unwrap().state();
        let mut peer = Note::from_state(&first).unwrap();
        peer.set_client(7).unwrap();
        peer.append(" there").unwrap();
        (first, peer.state())
    }

    /// R3-M5: a second snapshot that arrives before the file is loaded is held as an ordinary
    /// update, and still lands under the state item cap when the document is seeded.
    #[test]
    fn a_held_snapshot_lands_as_a_snapshot() {
        let hub = Hub0::default();
        let mut live: Live<Hub0, Note> = Live::with_replica(hub.clone(), "d");
        let (first, second) = two_snapshots();
        hub.0.borrow_mut().1.extend([joined(1), snapshot_op(1, &first), snapshot_op(2, &second)]);
        live.pump();
        assert!(live.doc().is_none());
        STATE_APPLIES.with(|n| n.set(0));
        live.seed("the file").unwrap();
        assert_eq!(STATE_APPLIES.with(std::cell::Cell::get), 1, "the held snapshot was applied under the op cap");
        assert_eq!(live.doc().map(Note::read).as_deref(), Some("hi there"));
    }

    /// R3-M5: a take-back replays a snapshot the room ordered under the fence as a snapshot
    /// (the state item cap), as it was applied when it landed.
    #[test]
    fn a_take_back_replays_a_snapshot_as_a_snapshot() {
        let hub = Hub0::default();
        let mut live: Live<Hub0, Note> = Live::with_replica(hub.clone(), "d");
        let (first, second) = two_snapshots();
        hub.0.borrow_mut().1.extend([joined(1), snapshot_op(1, &first)]);
        live.pump();
        live.seed("the file").unwrap();
        assert_eq!(live.doc().map(Note::read).as_deref(), Some("hi"));
        let scope = || "grid/struct".to_owned();
        hub.0.borrow_mut().1.push(ServerMsg::LockGranted { doc: "d".to_owned(), scope: scope(), seq: Some(1), token: Some(1), lease_ms: Some(1000) });
        live.pump();
        live.edit(|n| n.append("!")).unwrap();
        let local = hub
            .0
            .borrow()
            .0
            .iter()
            .rev()
            .find_map(|m| match m {
                ClientMsg::Submit { local, fence: Some(_), .. } => Some(*local),
                _ => None,
            })
            .expect("a fenced submit");
        STATE_APPLIES.with(|n| n.set(0));
        hub.0.borrow_mut().1.push(snapshot_op(2, &second));
        live.pump();
        assert_eq!(STATE_APPLIES.with(std::cell::Cell::get), 1, "the snapshot landed under the op cap");
        hub.0.borrow_mut().1.push(ServerMsg::Error {
            doc: "d".to_owned(),
            detail: "fenced".to_owned(),
            local: Some(local),
            code: Some(FENCED.to_owned()),
            scope: None,
            reason: None,
            retry_ms: None,
        });
        let work = live.pump();
        assert!(work.iter().any(|w| matches!(w, Work::Reset)), "{work:?}");
        assert_eq!(STATE_APPLIES.with(std::cell::Cell::get), 2, "the take-back replayed the snapshot under the op cap");
        assert_eq!(live.doc().map(Note::read).as_deref(), Some("hi there"));
    }

    /// `n` letters each typed at the front of the root text `t` by `client`, as one update:
    /// none merge, so each letter is its own block (the densest honest update).
    fn letters_at_the_front(client: u8, n: u32) -> Vec<u8> {
        fn varint(out: &mut Vec<u8>, mut v: u32) {
            while v >= 0x80 {
                out.push((v as u8 & 0x7f) | 0x80);
                v >>= 7;
            }
            out.push(v as u8);
        }
        let mut u = vec![1];
        varint(&mut u, n);
        u.extend([client, 0]);
        // The first letter names its parent, the root `t`; each later one is put before the last.
        u.extend([0x04, 1, 1, b't', 1, b'x']);
        for clock in 1..n {
            u.extend([0x44, client]);
            varint(&mut u, clock - 1);
            u.extend([1, b'x']);
        }
        u.push(0);
        u
    }

    /// R3-M6 (ruled): a resend is chunked under the op block cap as well as the text cap. Three
    /// dense updates of 400 k letters each fit the default text cap together (about 8 MiB), but
    /// merged they would pass 2^20 blocks, which the relay refuses for good. Every chunk stays
    /// under the cap, and no letter is lost.
    #[test]
    fn a_dense_resend_is_chunked_under_the_block_cap() {
        const LETTERS: u32 = 400_000;
        let mut live = Live::new(Hub0::default(), "d");
        live.text_cap = Some(16 * 1024 * 1024 - 64 * 1024);
        let updates: Vec<Vec<u8>> = (1..=3).map(|client| letters_at_the_front(client, LETTERS)).collect();
        for u in &updates {
            assert_eq!(crate::update_blocks(u), Some(LETTERS as usize + 1), "the fixture is not as dense as meant");
        }
        let total: usize = updates.iter().map(Vec::len).sum();
        assert!(total.div_ceil(3) * 4 < 16 * 1024 * 1024 / 10 * 9, "the text cap alone would split it");
        let chunks = live.chunked(updates);
        let counts: Vec<usize> = chunks.iter().map(|c| crate::update_blocks(c).unwrap()).collect();
        assert!(counts.iter().all(|&n| n <= crate::MAX_OP_BLOCKS), "a chunk the relay refuses for good: {counts:?}");
        assert!(chunks.len() >= 2, "{counts:?}");
        assert_eq!(counts.iter().sum::<usize>(), 3 * (LETTERS as usize + 1), "letters were lost or added: {counts:?}");
    }

    /// C7b review M-1: a live checkpoint that overtakes a marked fallback's text ops is kept
    /// in `since_join` with its snapshot flag, so when the text ops restart the file-seeded
    /// replica it is applied again under the state item cap, not the op cap.
    #[test]
    fn a_checkpoint_kept_since_join_is_replayed_as_a_snapshot() {
        let hub = Hub0::default();
        let mut live: Live<Hub0, Note> = Live::with_replica(hub.clone(), "d");
        live.seed("hi").unwrap();
        let (first, second) = two_snapshots();
        let fallback = ServerMsg::Joined {
            doc: "d".to_owned(),
            peer: "p1".to_owned(),
            seq: 0,
            space: 1,
            roster: Vec::new(),
            locks: Vec::new(),
            replay_until: Some(0),
            fallback: true,
            text_cap: None,
            heartbeat: false,
            history_lost: false,
            step: None,
        };
        STATE_APPLIES.with(|n| n.set(0));
        hub.0.borrow_mut().1.extend([fallback, snapshot_op(1, &second)]);
        live.pump();
        assert_eq!(STATE_APPLIES.with(std::cell::Cell::get), 1, "the live checkpoint landed under the op cap");
        let text_ops = ServerMsg::TextOps {
            doc: "d".to_owned(),
            scope: DOC_SCOPE.to_owned(),
            ops: serde_json::json!([update_to_wire(&first)]),
            complete: true,
            snap: true,
            more: false,
        };
        hub.0.borrow_mut().1.push(text_ops);
        let work = live.pump();
        assert!(work.iter().any(|w| matches!(w, Work::Reset)), "the text ops did not restart the replica: {work:?}");
        assert_eq!(STATE_APPLIES.with(std::cell::Cell::get), 2, "the checkpoint kept since the join was replayed under the op cap");
        assert_eq!(live.doc().map(Note::read).as_deref(), Some("hi there"));
    }

    fn refusal(local: u64, code: &str) -> ServerMsg {
        ServerMsg::Error {
            doc: "d".to_owned(),
            detail: "refused".to_owned(),
            local: Some(local),
            code: Some(code.to_owned()),
            scope: None,
            reason: None,
            retry_ms: None,
        }
    }

    /// Regression guard (DeckCraft D0 probe): a submit the relay refuses with `retry` is sent
    /// again, the same update, once its backoff has passed on the real clock, and counts as
    /// confirmed once the relay orders the resend. Nothing is dropped.
    #[test]
    fn a_submit_refused_with_retry_is_sent_again_and_ordered() {
        let hub = Flaky::default();
        hub.up(true);
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        live.pump();
        live.edit(|d| d.insert_text(1, 5, "!", &Map::new())).unwrap();
        let first = hub.submits();
        assert_eq!(first.len(), 1);
        hub.deliver(refusal(first[0].0, RETRY));
        live.pump();
        assert_eq!(hub.submits().len(), 1, "sent again before the backoff");
        assert_eq!(live.unconfirmed_edits(), 1, "the refused edit was dropped");
        let mut resent = None;
        for _ in 0..40 {
            std::thread::sleep(Duration::from_millis(25));
            live.pump();
            if let Some(s) = hub.submits().get(1).cloned() {
                resent = Some(s);
                break;
            }
        }
        let (local, params) = resent.expect("the refused edit was never sent again");
        assert_eq!(params, first[0].1, "the resend is not the same update");
        hub.deliver(ServerMsg::Op {
            doc: "d".to_owned(),
            seq: 1,
            origin: "p1".to_owned(),
            local: Some(local),
            command: CRDT_TEXT.to_owned(),
            params,
            scope: None,
            step: None,
        });
        live.pump();
        assert_eq!(live.unconfirmed_edits(), 0, "the ordered resend was not confirmed");
        assert!(live.notices.is_empty(), "{:?}", live.notices);
    }

    /// A step's op refused with `step_too_large` is final: never sent again, taken back out of
    /// the replica, and told as the step's failure with its code, with no notice in the relay's
    /// words and no lost lock.
    #[test]
    fn a_step_refused_as_too_large_is_taken_back_and_not_resent() {
        let hub = Flaky::default();
        hub.up(true);
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        live.pump();
        hub.deliver(ServerMsg::LockGranted {
            doc: "d".to_owned(),
            scope: STEP_SCOPE.to_owned(),
            seq: Some(0),
            token: Some(4),
            lease_ms: Some(10_000),
        });
        live.pump();
        assert!(live.fence().is_some());
        live.step_edit(|d| Ok(vec![d.insert_text(1, 5, " world", &Map::new())?])).unwrap();
        let sent = hub.submits();
        assert_eq!(sent.len(), 1);
        hub.deliver(refusal(sent[0].0, crate::proto::STEP_TOO_LARGE));
        let mut work = live.pump();
        for _ in 0..12 {
            std::thread::sleep(Duration::from_millis(25));
            work.extend(live.pump());
        }
        assert_eq!(hub.submits().len(), 1, "a step refused as too large was sent again");
        let failed: Vec<&LockEvent> = work
            .iter()
            .filter_map(|w| match w {
                Work::Lock(e @ LockEvent::Failed { .. }) => Some(e),
                _ => None,
            })
            .collect();
        assert_eq!(
            failed,
            [&LockEvent::Failed {
                scope: STEP_SCOPE.to_owned(),
                code: Some(crate::proto::STEP_TOO_LARGE.to_owned()),
                detail: "refused".to_owned(),
                reason: None,
                retry_ms: None,
                token: Some(4),
            }],
            "the refusal names the grant whose run it ends"
        );
        assert!(!work.iter().any(|w| matches!(w, Work::Lock(LockEvent::Lost { .. }))), "{work:?}");
        assert!(work.iter().any(|w| matches!(w, Work::Reset)), "the step was not taken back: {work:?}");
        assert_eq!(live.doc().and_then(|d| d.block(1)).map(|b| b.text).as_deref(), Some("hello"));
        assert!(live.notices.is_empty(), "{:?}", live.notices);
    }

    /// A lock request the relay refused for now (`retry` with its scope and no `local`: its bus,
    /// Valkey, did not answer; step design row 20) is asked again after the wait, not told as a
    /// final refusal. Only refused for now too often in a row does it end as `Failed`, with that
    /// code.
    #[test]
    fn a_lock_refused_for_now_is_asked_again() {
        let hub = Flaky::default();
        hub.up(true);
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        live.pump();
        let asks = |hub: &Flaky| hub.0.borrow().sent.iter().filter(|m| matches!(m, ClientMsg::Lock { scope, .. } if scope == "part/7")).count();
        let later_on = |scope: &str, retry_ms| ServerMsg::Error {
            doc: "d".to_owned(),
            detail: "the lock service did not answer".to_owned(),
            local: None,
            code: Some(RETRY.to_owned()),
            scope: Some(scope.to_owned()),
            reason: None,
            retry_ms,
        };
        let later = |retry_ms| later_on("part/7", retry_ms);
        live.lock_for("part/7", "note").unwrap();
        assert_eq!(asks(&hub), 1);
        hub.deliver(later(None));
        let work = live.pump();
        assert!(!work.iter().any(|w| matches!(w, Work::Lock(_))), "refused for now was told: {work:?}");
        assert_eq!(asks(&hub), 1, "asked again before the wait");
        std::thread::sleep(Duration::from_millis(300));
        live.pump();
        assert_eq!(asks(&hub), 2, "not asked again after the wait");
        // The relay's own wait counts; the grant ends the retries.
        hub.deliver(later(Some(1)));
        live.pump();
        std::thread::sleep(Duration::from_millis(5));
        live.pump();
        assert_eq!(asks(&hub), 3);
        hub.deliver(ServerMsg::LockGranted { doc: "d".to_owned(), scope: "part/7".to_owned(), seq: Some(0), token: None, lease_ms: None });
        let work = live.pump();
        assert!(work.iter().any(|w| matches!(w, Work::Lock(LockEvent::Granted { .. }))), "{work:?}");
        hub.deliver(later(Some(1)));
        let mut work = live.pump();
        std::thread::sleep(Duration::from_millis(5));
        work.extend(live.pump());
        assert_eq!(asks(&hub), 3, "a request already answered was asked again");
        assert!(work.iter().any(|w| matches!(w, Work::Lock(LockEvent::Failed { code: Some(c), .. }) if c == RETRY)), "{work:?}");
        // Refused for now too often: told, with the code, once.
        // Given up with an unlock: never asked again.
        live.lock("part/9").unwrap();
        hub.deliver(later_on("part/9", Some(1)));
        live.pump();
        live.unlock("part/9").unwrap();
        std::thread::sleep(Duration::from_millis(5));
        live.pump();
        let nines = hub.0.borrow().sent.iter().filter(|m| matches!(m, ClientMsg::Lock { scope, .. } if scope == "part/9")).count();
        assert_eq!(nines, 1, "a request given up with the unlock was asked again");
        // A wait past what the app waits for a lock in all: told at once, not asked again.
        live.lock("part/10").unwrap();
        hub.deliver(later_on("part/10", Some(20_000)));
        let work = live.pump();
        assert!(
            work.iter().any(|w| matches!(w, Work::Lock(LockEvent::Failed { scope, code: Some(c), .. }) if scope == "part/10" && c == RETRY)),
            "{work:?}"
        );
        live.lock("part/8").unwrap();
        let mut failed = Vec::new();
        for _ in 0..=LOCK_RETRIES {
            hub.deliver(later_on("part/8", Some(1)));
            failed.extend(live.pump().into_iter().filter(|w| matches!(w, Work::Lock(LockEvent::Failed { .. }))));
            std::thread::sleep(Duration::from_millis(5));
            live.pump();
        }
        assert_eq!(failed.len(), 1, "{failed:?}");
        assert!(matches!(&failed[0], Work::Lock(LockEvent::Failed { scope, code: Some(c), token: None, .. }) if scope == "part/8" && c == RETRY));
    }

    /// No step lock is asked for in a room that did not say it takes steps: an older relay would
    /// grant it as a plain lock with no lease end.
    #[test]
    fn a_step_is_asked_for_only_where_the_room_takes_steps() {
        let hub = Hub0::default();
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.0.borrow_mut().1.push(joined(1));
        live.pump();
        assert!(live.lock_for(STEP_SCOPE, "layout").is_err());
        assert!(hub.0.borrow().0.is_empty(), "{:?}", hub.0.borrow().0);
        // Another scope is a plain lock with a kind, as before.
        live.lock_for("part/7", "note").unwrap();
        assert_eq!(hub.0.borrow_mut().0.drain(..).count(), 1);
        for (caps, ok) in [(StepCaps { available: false, ..StepCaps::default() }, false), (StepCaps { available: true, ..StepCaps::default() }, true)]
        {
            hub.0.borrow_mut().1.push(ServerMsg::RoomCaps { doc: "d".to_owned(), step: Some(caps) });
            live.pump();
            assert_eq!(live.lock_for(STEP_SCOPE, "layout").is_ok(), ok);
            assert_eq!(hub.0.borrow_mut().0.drain(..).count(), usize::from(ok));
        }
    }

    // D0 divergence: a resend must never merge two edits across one the room ordered alone.
    // A peer holds that ordered edit until the earlier one lands, and holds the merge (which
    // has a hole where the ordered edit sits) until the ordered one lands: each waits on the
    // other, and the peer never shows the sender's later edits, with no resync raised.

    fn updates_of(params: &Value) -> Vec<Vec<u8>> {
        let p: TextPayload = serde_json::from_value(params.clone()).unwrap();
        p.ops.iter().map(|o| update_from_wire(o).unwrap()).collect()
    }

    fn text_of(d: &LiveDoc) -> String {
        d.block(1).map(|b| b.text).unwrap_or_default()
    }

    /// A fresh peer applies every op the room ordered, in order, and must show `a`'s text.
    fn assert_a_peer_catches_up(ordered: &[Value], a: &Live<Flaky>) {
        assert_eq!(a.doc().map(text_of).unwrap(), "hello one two three");
        assert_a_peer_has(ordered, a);
    }

    /// A fresh peer that applies `ordered` in order ends with `a`'s text, with nothing raised.
    fn assert_a_peer_has(ordered: &[Value], a: &Live<Flaky>) {
        let mut b = LiveDoc::seeded(&[block()]).unwrap();
        b.set_client(2).unwrap();
        for params in ordered {
            for u in updates_of(params) {
                b.apply(&u).unwrap();
            }
        }
        assert!(!b.needs_resync());
        assert_eq!(text_of(&b), a.doc().map(text_of).unwrap(), "a peer that applied every ordered op is behind, silently");
    }

    /// The sender's own guard (review I3): an update it sends has no hole. Each client's blocks
    /// are one range, and no delete of a client it writes ends past that client's block end. A
    /// peer from before the receiver fix would wait for good on a hole.
    fn assert_no_hole(params: &Value) {
        for u in updates_of(params) {
            let shape = crate::walk::read(&u).expect("an update the walk cannot read");
            for (client, ranges) in &shape.blocks {
                assert_eq!(ranges.len(), 1, "a resend with a hole in client {client}'s blocks: {ranges:?}");
                let end = ranges[0].1;
                for (_, e) in shape.deletes.get(client).into_iter().flatten() {
                    assert!(*e <= end, "a resend deletes client {client}'s clocks up to {e}, past its blocks' end {end}");
                }
            }
        }
    }

    /// The room orders every submit `a` sent after the first `skip`, in order, from `seq` on.
    /// Each must have no hole ([`assert_no_hole`]).
    fn order_the_rest(hub: &Flaky, skip: usize, mut seq: u64, ordered: &mut Vec<Value>) {
        for (local, params) in hub.submits().into_iter().skip(skip) {
            assert_no_hole(&params);
            seq += 1;
            ordered.push(params.clone());
            hub.deliver(ServerMsg::Op {
                doc: "d".to_owned(),
                seq,
                origin: "p1".to_owned(),
                local: Some(local),
                command: CRDT_TEXT.to_owned(),
                params,
                scope: None,
                step: None,
            });
        }
    }

    /// Three edits in flight; the second is ordered, the first and third refused for now. The
    /// retry sends the first and third again: never as one merged update.
    #[test]
    fn two_retry_refusals_around_an_ordered_edit_leave_no_peer_behind() {
        let hub = Flaky::default();
        hub.up(true);
        let mut a = Live::new(hub.clone(), "d");
        a.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        a.pump();
        a.edit(|d| d.insert_text(1, 5, " one", &Map::new())).unwrap();
        a.edit(|d| d.insert_text(1, 9, " two", &Map::new())).unwrap();
        a.edit(|d| d.insert_text(1, 13, " three", &Map::new())).unwrap();
        let sent = hub.submits();
        let mut ordered = vec![sent[1].1.clone()];
        hub.deliver(refusal(sent[0].0, RETRY));
        hub.deliver(ServerMsg::Op {
            doc: "d".to_owned(),
            seq: 1,
            origin: "p1".to_owned(),
            local: Some(sent[1].0),
            command: CRDT_TEXT.to_owned(),
            params: sent[1].1.clone(),
            scope: None,
            step: None,
        });
        hub.deliver(refusal(sent[2].0, RETRY));
        a.pump();
        for _ in 0..40 {
            std::thread::sleep(Duration::from_millis(25));
            a.pump();
            if hub.submits().len() > 3 {
                break;
            }
        }
        assert!(hub.submits().len() > 3, "the refused edits were never sent again");
        order_the_rest(&hub, 3, 1, &mut ordered);
        a.pump();
        assert_eq!(a.unconfirmed_edits(), 0);
        assert_a_peer_catches_up(&ordered, &a);
    }

    /// Three edits in flight; the first is refused for now and the second ordered; the link
    /// drops before the retry and takes the third with it. The rejoin sends the first and third
    /// again: never as one merged update.
    #[test]
    fn a_retry_refusal_then_a_rejoin_leaves_no_peer_behind() {
        let hub = Flaky::default();
        hub.up(true);
        let mut a = Live::new(hub.clone(), "d");
        a.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        a.pump();
        a.edit(|d| d.insert_text(1, 5, " one", &Map::new())).unwrap();
        a.edit(|d| d.insert_text(1, 9, " two", &Map::new())).unwrap();
        a.edit(|d| d.insert_text(1, 13, " three", &Map::new())).unwrap();
        let sent = hub.submits();
        assert_eq!(sent.len(), 3);
        let op1 = ServerMsg::Op {
            doc: "d".to_owned(),
            seq: 1,
            origin: "p1".to_owned(),
            local: Some(sent[1].0),
            command: CRDT_TEXT.to_owned(),
            params: sent[1].1.clone(),
            scope: None,
            step: None,
        };
        let mut ordered = vec![sent[1].1.clone()];
        hub.deliver(refusal(sent[0].0, RETRY));
        hub.deliver(op1.clone());
        a.pump();
        hub.up(false);
        a.pump();
        hub.up(true);
        hub.deliver(join_at(1, 1, 1, false));
        hub.deliver(op1);
        a.pump();
        std::thread::sleep(Duration::from_millis(300));
        a.pump();
        order_the_rest(&hub, 3, 1, &mut ordered);
        a.pump();
        assert_eq!(a.unconfirmed_edits(), 0, "edits are still owed");
        assert_a_peer_catches_up(&ordered, &a);
    }

    /// The receiver's side, for peers from before the fix that still send such merges: a merge
    /// of U1 and U3 across U2, which the room ordered alone, applied in either order with U2,
    /// lands whole.
    #[test]
    fn a_merge_across_an_ordered_edit_from_an_old_peer_is_applied() {
        let mut a = LiveDoc::seeded(&[block()]).unwrap();
        a.set_client(1).unwrap();
        let u1 = a.insert_text(1, 5, " one", &Map::new()).unwrap();
        let u2 = a.insert_text(1, 9, " two", &Map::new()).unwrap();
        let u3 = a.insert_text(1, 13, " three", &Map::new()).unwrap();
        let u4 = a.insert_text(1, 19, " four", &Map::new()).unwrap();
        // By hand, as an old peer sends it.
        let gapped = yrs::merge_updates_v1([u1.as_slice(), u3.as_slice()]).unwrap();
        for order in [[&u2, &gapped, &u4], [&gapped, &u2, &u4], [&u4, &gapped, &u2]] {
            let mut b = LiveDoc::seeded(&[block()]).unwrap();
            b.set_client(2).unwrap();
            for u in order {
                b.apply(u).unwrap();
            }
            assert!(!b.needs_resync());
            assert_eq!(text_of(&b), text_of(&a), "the peer is stuck behind updates it holds");
        }
    }

    /// A step op spans a hole in its own clocks (review INT M-6): an own edit ordered alone
    /// while an earlier one is still unconfirmed sits between that earlier edit, which the op
    /// carries, and the step. Only a receiver with the hole fix applies it; every peer of a step
    /// room has one (a peer without the `steps` cap blocks steps), and it lands whole in either
    /// order with the edit ordered alone.
    #[test]
    fn a_step_op_across_an_own_edit_ordered_alone_is_applied_by_a_new_receiver() {
        let hub = Flaky::default();
        hub.up(true);
        let mut a = Live::new(hub.clone(), "d");
        a.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        hub.deliver(ServerMsg::RoomCaps {
            doc: "d".to_owned(),
            step: Some(StepCaps { available: true, lease_ms: 10_000, max_bytes: 1 << 20, multipart: false, ..StepCaps::default() }),
        });
        a.pump();
        a.edit(|d| d.insert_text(1, 5, " one", &Map::new())).unwrap();
        a.edit(|d| d.insert_text(1, 9, " two", &Map::new())).unwrap();
        let sent = hub.submits();
        assert_eq!(sent.len(), 2);
        // " one" is refused for now, " two" is ordered alone: the hole.
        hub.deliver(refusal(sent[0].0, RETRY));
        hub.deliver(ServerMsg::Op {
            doc: "d".to_owned(),
            seq: 1,
            origin: "p1".to_owned(),
            local: Some(sent[1].0),
            command: CRDT_TEXT.to_owned(),
            params: sent[1].1.clone(),
            scope: None,
            step: None,
        });
        hub.deliver(ServerMsg::LockGranted {
            doc: "d".to_owned(),
            scope: STEP_SCOPE.to_owned(),
            seq: Some(1),
            token: Some(4),
            lease_ms: Some(10_000),
        });
        a.pump();
        assert_eq!(a.fence().map(|f| f.token), Some(4));
        a.step_edit(|d| Ok(vec![d.insert_text(1, 13, " three", &Map::new())?])).unwrap();
        let step = hub.submits().last().cloned().expect("no step op").1;
        let shape = crate::walk::read(&updates_of(&step)[0]).unwrap();
        assert!(shape.blocks.values().any(|r| r.len() > 1), "the step op was meant to span the hole: {:?}", shape.blocks);
        for order in [[&sent[1].1, &step], [&step, &sent[1].1]] {
            let mut b = LiveDoc::seeded(&[block()]).unwrap();
            b.set_client(2).unwrap();
            for params in order {
                for u in updates_of(params) {
                    b.apply(&u).unwrap();
                }
            }
            assert!(!b.needs_resync());
            assert_eq!(text_of(&b), "hello one two three", "a new receiver is stuck behind the step op");
        }
    }

    /// A clock a test moves by hand, for [`Live::set_clock`].
    fn hand_clock(at: f64) -> (std::sync::Arc<std::sync::Mutex<f64>>, std::sync::Arc<dyn Fn() -> f64 + Send + Sync>) {
        let now = std::sync::Arc::new(std::sync::Mutex::new(at));
        let read = std::sync::Arc::clone(&now);
        (now, std::sync::Arc::new(move || *read.lock().unwrap()))
    }

    /// A replica joined as `p1` in a room that takes steps, holding nothing.
    fn step_room() -> (Flaky, Live<Flaky>) {
        let hub = Flaky::default();
        hub.up(true);
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        hub.deliver(ServerMsg::RoomCaps {
            doc: "d".to_owned(),
            step: Some(StepCaps { available: true, lease_ms: 10_000, max_bytes: 1 << 20, multipart: false, ..StepCaps::default() }),
        });
        live.pump();
        (hub, live)
    }

    fn step_granted(token: u64) -> ServerMsg {
        ServerMsg::LockGranted { doc: "d".to_owned(), scope: STEP_SCOPE.to_owned(), seq: Some(0), token: Some(token), lease_ms: Some(10_000) }
    }

    fn step_denied(holder: &str) -> ServerMsg {
        ServerMsg::LockDenied { doc: "d".to_owned(), scope: STEP_SCOPE.to_owned(), holder: holder.to_owned(), retry_ms: None }
    }

    fn step_retry(retry_ms: u64) -> ServerMsg {
        ServerMsg::Error {
            doc: "d".to_owned(),
            detail: "the lock service did not answer".to_owned(),
            local: None,
            code: Some(RETRY.to_owned()),
            scope: Some(STEP_SCOPE.to_owned()),
            reason: None,
            retry_ms: Some(retry_ms),
        }
    }

    fn step_asks(hub: &Flaky) -> usize {
        hub.0.borrow().sent.iter().filter(|m| matches!(m, ClientMsg::Lock { scope, .. } if scope == STEP_SCOPE)).count()
    }

    /// Review INT I-1: the answer to a step request sent before the scope was given back is
    /// nobody's. A grant is given back under its own token and never announced or fenced; a
    /// refusal is dropped. The next request's answer is the one taken.
    #[test]
    fn the_answer_to_a_request_given_up_is_nobody_s() {
        for denied_first in [false, true] {
            let (hub, mut live) = step_room();
            live.lock_step("table", false).unwrap();
            live.unlock(STEP_SCOPE).unwrap();
            live.lock_step("table", false).unwrap();
            hub.0.borrow_mut().sent.clear();
            hub.deliver(if denied_first { step_denied("p9") } else { step_granted(4) });
            let work = live.pump();
            assert!(!work.iter().any(|w| matches!(w, Work::Lock(_))), "the answer to a request given up was told: {work:?}");
            assert!(live.fence().is_none());
            let sent = std::mem::take(&mut hub.0.borrow_mut().sent);
            if denied_first {
                assert!(sent.is_empty(), "{sent:?}");
            } else {
                assert!(matches!(sent.as_slice(), [ClientMsg::Unlock { token: Some(4), .. }]), "not given back under its token: {sent:?}");
            }
            hub.deliver(step_granted(5));
            let work = live.pump();
            assert!(work.iter().any(|w| matches!(w, Work::Lock(LockEvent::Granted { token: Some(5), .. }))), "{work:?}");
            assert_eq!(live.fence().map(|f| f.token), Some(5));
        }
    }

    /// Review INT J-4: a refusal of a step's parts (a staging code) answers no lock request. One
    /// arriving between the unlock and the answer to the request given up uses up nothing: that
    /// grant is still given back, and the next one taken. The answers judged stale are numbered
    /// as [`lock_answer_scope`] counts them.
    #[test]
    fn a_stage_refusal_is_no_lock_answer() {
        let (hub, mut live) = step_room();
        live.lock_step("table", false).unwrap();
        live.unlock(STEP_SCOPE).unwrap();
        live.lock_step("table", false).unwrap();
        hub.0.borrow_mut().sent.clear();
        let stage_refusal = ServerMsg::Error {
            doc: "d".to_owned(),
            detail: "that step's grant has ended".to_owned(),
            local: None,
            code: Some(crate::proto::STAGE_GRANT_ENDED.to_owned()),
            scope: Some(STEP_SCOPE.to_owned()),
            reason: None,
            retry_ms: None,
        };
        assert_eq!(lock_answer_scope(&stage_refusal), None);
        hub.deliver(stage_refusal);
        hub.deliver(step_granted(4));
        hub.deliver(step_granted(5));
        let work = live.pump();
        let sent = std::mem::take(&mut hub.0.borrow_mut().sent);
        assert!(matches!(sent.as_slice(), [ClientMsg::Unlock { token: Some(4), .. }]), "the stale grant was not given back: {sent:?}");
        assert!(!work.iter().any(|w| matches!(w, Work::Lock(LockEvent::Granted { token: Some(4), .. }))), "{work:?}");
        assert_eq!(live.fence().map(|f| f.token), Some(5));
        assert!(live.stale_answer(1) && !live.stale_answer(2), "the answers are numbered from 1, in order");
    }

    /// Review INT M-9: a step denial naming this client itself (its own last step still
    /// ending) records no remote holder.
    #[test]
    fn a_denial_naming_itself_is_no_remote_holder() {
        let (hub, mut live) = step_room();
        live.lock_step("table", false).unwrap();
        hub.deliver(step_denied("p1"));
        live.pump();
        assert!(live.remote_lock(STEP_SCOPE).is_none(), "{:?}", live.remote_lock(STEP_SCOPE));
        live.lock_step("table", false).unwrap();
        hub.deliver(step_denied("p2"));
        live.pump();
        assert_eq!(live.remote_lock(STEP_SCOPE).map(|l| l.holder.as_str()), Some("p2"));
    }

    /// Review INT M-7: a clock set while a lock request waits out a refusal for now moves that
    /// wait onto the new clock (here from a wall clock to a page's), so it still goes.
    #[test]
    fn a_clock_set_during_a_backoff_keeps_the_wait() {
        let (hub, mut live) = step_room();
        let (wall, wall_clock) = hand_clock(1.7e12);
        live.set_clock(wall_clock);
        live.lock_step("table", false).unwrap();
        hub.deliver(step_retry(1_000));
        live.pump();
        *wall.lock().unwrap() += 400.0;
        let (page, page_clock) = hand_clock(10.0);
        live.set_clock(page_clock);
        live.pump();
        assert_eq!(step_asks(&hub), 1, "asked again before the wait");
        *page.lock().unwrap() += 600.0;
        live.pump();
        assert_eq!(step_asks(&hub), 2, "the wait never ended on the new clock");
    }

    /// Review INT M-4: the round trip is measured from the request that was answered (the one
    /// sent again after a refusal for now), not from the first.
    #[test]
    fn the_round_trip_counts_from_the_last_request_sent() {
        let (hub, mut live) = step_room();
        let (now, clock) = hand_clock(0.0);
        live.set_clock(clock);
        live.lock_step("table", false).unwrap();
        hub.deliver(step_retry(1_000));
        live.pump();
        *now.lock().unwrap() = 1_000.0;
        live.pump();
        assert_eq!(step_asks(&hub), 2);
        *now.lock().unwrap() = 1_120.0;
        hub.deliver(step_granted(4));
        live.pump();
        assert_eq!(live.lock_round_trip(STEP_SCOPE), Some(120.0));
    }

    /// Review INT M-4: a staged step whose commit would go with too little of the lease left
    /// is not committed: it is taken back with the grant.
    #[test]
    fn a_staged_step_too_late_to_commit_is_taken_back() {
        let hub = Flaky::default();
        hub.up(true);
        let mut live = Live::new(hub.clone(), "d");
        let (now, clock) = hand_clock(0.0);
        live.set_clock(clock);
        live.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        hub.deliver(ServerMsg::RoomCaps {
            doc: "d".to_owned(),
            step: Some(StepCaps { available: true, lease_ms: 10_000, max_bytes: 64, multipart: true, ..StepCaps::default() }),
        });
        live.pump();
        live.lock_step("table", false).unwrap();
        hub.deliver(step_granted(4));
        live.pump();
        assert_eq!(live.fence().map(|f| f.token), Some(4));
        // The guard is min(1 s, lease / 4) plus the least round trip: 1.25 s before the end.
        *now.lock().unwrap() = 10_000.0 - 1_250.0;
        live.step_edit(|d| Ok(vec![d.insert_text(1, 5, &" more".repeat(40), &Map::new())?])).unwrap();
        let sent = hub.0.borrow().sent.clone();
        assert!(sent.iter().any(|m| matches!(m, ClientMsg::StagePart { .. })), "the step was not staged");
        assert!(!sent.iter().any(|m| matches!(m, ClientMsg::Commit { .. })), "committed too late");
        let work = live.pump();
        assert!(
            work.iter().any(|w| matches!(w, Work::Lock(LockEvent::Failed { code: Some(c), token: Some(4), .. }) if c == crate::proto::STEP_TOO_LATE)),
            "not told as too late: {work:?}"
        );
        live.unlock(STEP_SCOPE).unwrap();
        live.pump();
        assert_eq!(text(&live), "hello", "the step was not taken back");
    }

    // ---- The step send path (`Live::step_edit`) ------------------------------------------------

    /// A replica joined as client 1 in a room whose step terms are `max_bytes` and `multipart`,
    /// holding the step lock under grant 4.
    fn stepping(max_bytes: u64, multipart: bool) -> (Flaky, Live<Flaky>) {
        let hub = Flaky::default();
        hub.up(true);
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        hub.deliver(ServerMsg::RoomCaps {
            doc: "d".to_owned(),
            step: Some(StepCaps { available: true, lease_ms: 10_000, max_bytes, multipart, ..StepCaps::default() }),
        });
        hub.deliver(ServerMsg::LockGranted {
            doc: "d".to_owned(),
            scope: STEP_SCOPE.to_owned(),
            seq: Some(0),
            token: Some(4),
            lease_ms: Some(10_000),
        });
        live.pump();
        assert_eq!(live.fence().map(|f| f.token), Some(4));
        (hub, live)
    }

    /// A step in two transactions: a body edit and an extras write.
    fn two_part_step(d: &mut LiveDoc) -> std::result::Result<Vec<Vec<u8>>, LiveError> {
        d.untracked(|d| {
            let body = d.insert_text(1, 0, "> ", &Map::new())?;
            let extras = d.set_extras(&[("sect", Some("{\"n\":1}"))])?;
            Ok(vec![body, extras])
        })
    }

    /// Every submit sent, with its fence.
    fn sent_submits(hub: &Flaky) -> Vec<(u64, Value, Option<Fence>)> {
        hub.0
            .borrow()
            .sent
            .iter()
            .filter_map(|m| match m {
                ClientMsg::Submit { local, params, fence, .. } => Some((*local, params.clone(), fence.clone())),
                _ => None,
            })
            .collect()
    }

    fn ordered_op(seq: u64, local: u64, params: Value, step: Option<u64>) -> ServerMsg {
        ServerMsg::Op {
            doc: "d".to_owned(),
            seq,
            origin: "p1".to_owned(),
            local: Some(local),
            command: CRDT_TEXT.to_owned(),
            params,
            scope: None,
            step,
        }
    }

    /// A fresh peer that applies `ops` in order.
    fn peer_after(ops: &[Value]) -> LiveDoc {
        let mut b = LiveDoc::seeded(&[block()]).unwrap();
        b.set_client(2).unwrap();
        for params in ops {
            for u in updates_of(params) {
                b.apply(&u).unwrap();
            }
        }
        b
    }

    /// A step made of two transactions leaves as one fenced submit carrying one update.
    #[test]
    fn a_two_transaction_step_leaves_as_one_submit() {
        let (hub, mut live) = stepping(1 << 20, false);
        live.step_edit(two_part_step).unwrap();
        let sent = sent_submits(&hub);
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!(sent[0].2.as_ref().map(|f| (f.scope.as_str(), f.token)), Some((STEP_SCOPE, 4)));
        assert_eq!(updates_of(&sent[0].1).len(), 1, "the step went as several updates");
        let b = peer_after(&[sent[0].1.clone()]);
        assert_eq!(text_of(&b), "> hello");
        assert_eq!(b.extra("sect").as_deref(), Some("{\"n\":1}"));
        // Ordered: the run is done, nothing is owed or sent again.
        hub.deliver(ordered_op(1, sent[0].0, sent[0].1.clone(), Some(4)));
        live.pump();
        std::thread::sleep(Duration::from_millis(300));
        live.pump();
        assert_eq!(sent_submits(&hub).len(), 1);
    }

    /// Plain edits made under a step grant before the step go into the step's one fenced op
    /// (the relay takes the grant's first fenced submit as the step); edits after the step wait
    /// for the release and go free.
    #[test]
    fn drain_edits_go_in_the_step_and_later_ones_wait_for_the_release() {
        let (hub, mut live) = stepping(1 << 20, false);
        live.edit(|d| d.insert_text(1, 5, " a", &Map::new())).unwrap();
        live.edit(|d| d.insert_text(1, 7, " b", &Map::new())).unwrap();
        assert!(sent_submits(&hub).is_empty(), "an edit under the step grant went out before the step");
        live.step_edit(two_part_step).unwrap();
        live.edit(|d| d.insert_text(1, 11, " c", &Map::new())).unwrap();
        let sent = sent_submits(&hub);
        assert_eq!(sent.len(), 1, "{sent:?}");
        let (local, step, fence) = sent[0].clone();
        assert_eq!(fence.map(|f| f.token), Some(4));
        assert_eq!(updates_of(&step).len(), 1);
        // The step alone is whole: a peer shows it, drain typing included, with nothing pending.
        let alone = peer_after(std::slice::from_ref(&step));
        assert_eq!(text_of(&alone), "> hello a b");
        assert!(!alone.needs_resync());
        hub.deliver(ordered_op(1, local, step.clone(), Some(4)));
        live.pump();
        assert_eq!(sent_submits(&hub).len(), 1, "the later edit went out before the release");
        hub.deliver(ServerMsg::LockReleased {
            doc: "d".to_owned(),
            scope: STEP_SCOPE.to_owned(),
            reason: Some(ReleaseReason::Done),
            seq: Some(1),
            token: None,
        });
        live.pump();
        // The app gives the lock back on the step answer (craft-live does it at `Ordered`).
        live.unlock(STEP_SCOPE).unwrap();
        live.pump();
        let sent = sent_submits(&hub);
        assert_eq!(sent.len(), 2, "{sent:?}");
        let (_, edits, fence) = sent[1].clone();
        assert_eq!(fence, None, "the held edit went out fenced");
        let after = peer_after(&[step, edits]);
        assert_eq!(text_of(&after), "> hello a b c");
        assert_eq!(after.extra("sect").as_deref(), Some("{\"n\":1}"));
    }

    /// The step's op carries a copy of free edits still unconfirmed: their bytes count once
    /// toward the buffer's bound, not twice.
    #[test]
    fn a_step_carrying_the_backlog_does_not_count_it_twice() {
        let hub = Flaky::default();
        hub.up(true);
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        hub.deliver(ServerMsg::RoomCaps { doc: "d".to_owned(), step: Some(StepCaps { available: true, max_bytes: 1 << 22, ..StepCaps::default() }) });
        live.pump();
        // A free edit of 600 KiB, refused for now: it waits, unconfirmed.
        let big = "x".repeat(600 * 1024);
        live.edit(|d| d.insert_text(1, 5, &big, &Map::new())).unwrap();
        let free = sent_submits(&hub);
        hub.deliver(refusal(free[0].0, RETRY));
        hub.deliver(ServerMsg::LockGranted {
            doc: "d".to_owned(),
            scope: STEP_SCOPE.to_owned(),
            seq: Some(0),
            token: Some(4),
            lease_ms: Some(10_000),
        });
        live.pump();
        live.step_edit(two_part_step).unwrap();
        // Offline the bound is OFFLINE_MAX_BYTES (1 MiB): 600 KiB counted twice would pass it.
        hub.up(false);
        assert!(!live.buffer_full(), "the backlog the step carries was counted twice");
    }

    /// A free edit waiting to be sent again (refused for now before the grant) does not touch
    /// the step: the step leaves as one submit, the edit goes again on its own, and a peer that
    /// applies everything the room ordered ends with the author's document.
    #[test]
    fn a_step_is_one_submit_while_a_resend_is_pending() {
        let hub = Flaky::default();
        hub.up(true);
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        hub.deliver(ServerMsg::RoomCaps { doc: "d".to_owned(), step: Some(StepCaps { available: true, max_bytes: 1 << 20, ..StepCaps::default() }) });
        live.pump();
        live.edit(|d| d.insert_text(1, 5, "!", &Map::new())).unwrap();
        let free = sent_submits(&hub);
        hub.deliver(refusal(free[0].0, RETRY));
        hub.deliver(ServerMsg::LockGranted {
            doc: "d".to_owned(),
            scope: STEP_SCOPE.to_owned(),
            seq: Some(0),
            token: Some(4),
            lease_ms: Some(10_000),
        });
        live.pump();
        live.step_edit(two_part_step).unwrap();
        let step: Vec<_> = sent_submits(&hub).into_iter().filter(|s| s.2.is_some()).collect();
        assert_eq!(step.len(), 1, "{step:?}");
        assert_eq!(updates_of(&step[0].1).len(), 1);
        // The step op carries the edit still waiting for its resend: a peer applying the op
        // alone shows the step whole, with nothing pending.
        let alone = peer_after(std::slice::from_ref(&step[0].1));
        assert_eq!(text_of(&alone), "> hello!");
        assert!(!alone.needs_resync());
        let mut ordered = vec![step[0].1.clone()];
        hub.deliver(ordered_op(1, step[0].0, step[0].1.clone(), Some(4)));
        live.pump();
        for _ in 0..40 {
            std::thread::sleep(Duration::from_millis(25));
            live.pump();
            if sent_submits(&hub).len() > 2 {
                break;
            }
        }
        let all = sent_submits(&hub);
        assert_eq!(all.len(), 3, "the refused edit was not sent again on its own: {all:?}");
        assert!(all[2].2.is_none(), "the refused free edit went under the fence");
        ordered.push(all[2].1.clone());
        hub.deliver(ordered_op(2, all[2].0, all[2].1.clone(), None));
        live.pump();
        assert_eq!(live.unconfirmed_edits(), 0);
        assert_eq!(text_of(&peer_after(&ordered)), "> hello!");
        assert_eq!(live.doc().map(text_of).as_deref(), Some("> hello!"));
    }

    /// Past `max_bytes` in a room that does not stage, the step never leaves: it is refused
    /// here as the relay would refuse it, with the grant's token, and the run is taken back.
    #[test]
    fn a_step_past_max_bytes_is_refused_here_where_the_room_does_not_stage() {
        let (hub, mut live) = stepping(8, false);
        assert!(live.step_edit(two_part_step).is_err());
        assert!(sent_submits(&hub).is_empty(), "a step past max_bytes was sent");
        let work = live.pump();
        assert!(
            work.iter()
                .any(|w| matches!(w, Work::Lock(LockEvent::Failed { code: Some(c), token: Some(4), .. }) if c == crate::proto::STEP_TOO_LARGE)),
            "{work:?}"
        );
        assert!(!work.iter().any(|w| matches!(w, Work::Lock(LockEvent::Lost { .. }))), "{work:?}");
        assert!(work.iter().any(|w| matches!(w, Work::Reset)), "the step was not taken back: {work:?}");
        assert_eq!(live.doc().map(text_of).as_deref(), Some("hello"));
        assert_eq!(live.doc().and_then(|d| d.extra("sect")), None);
        assert!(live.notices.is_empty(), "{:?}", live.notices);
    }

    /// Past `max_bytes` where the room stages: parts of at most `max_bytes`, in order, then one
    /// commit whose counter the relay's op echoes. The parts make the step's one update.
    #[test]
    fn a_step_past_max_bytes_is_staged_where_the_room_stages() {
        let (hub, mut live) = stepping(16, true);
        live.step_edit(two_part_step).unwrap();
        assert!(sent_submits(&hub).is_empty(), "a staged step was also submitted");
        let sent = hub.0.borrow().sent.clone();
        let mut whole = Vec::new();
        let mut commit = None;
        let mut parts = 0;
        for m in &sent {
            match m {
                ClientMsg::StagePart { grant, n, of, bytes, .. } => {
                    assert_eq!(*grant, 4);
                    parts += 1;
                    assert_eq!(*n, parts);
                    assert!(*n <= *of);
                    let part = update_from_wire(bytes).unwrap();
                    assert!(part.len() <= 16);
                    whole.extend(part);
                }
                ClientMsg::Commit { grant, local, .. } => {
                    assert_eq!(*grant, 4);
                    assert_eq!(commit.replace(local.unwrap()), None, "two commits");
                }
                _ => {}
            }
        }
        assert!(parts > 1, "{sent:?}");
        let local = commit.expect("no commit");
        let params = serde_json::to_value(TextPayload::new(&whole)).unwrap();
        let b = peer_after(std::slice::from_ref(&params));
        assert_eq!(text_of(&b), "> hello");
        assert_eq!(b.extra("sect").as_deref(), Some("{\"n\":1}"));
        hub.deliver(ordered_op(1, local, params, Some(4)));
        let work = live.pump();
        assert!(work.iter().any(|w| matches!(w, Work::Lock(LockEvent::StepOrdered { token: 4, seq: 1 }))), "{work:?}");
        std::thread::sleep(Duration::from_millis(300));
        live.pump();
        assert_eq!(hub.0.borrow().sent.len(), sent.len(), "the step was sent again after its commit was ordered");
    }

    /// A step needs the step lock: refused with nothing changed otherwise.
    #[test]
    fn a_step_needs_the_step_lock() {
        let hub = Flaky::default();
        hub.up(true);
        let mut live = Live::new(hub.clone(), "d");
        live.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        live.pump();
        assert!(live.step_edit(two_part_step).is_err());
        assert_eq!(live.doc().map(text_of).as_deref(), Some("hello"));
        assert!(hub.0.borrow().sent.is_empty());
    }

    /// The last staged step sent: its parts joined into the step's one update, and the counter
    /// of its commit.
    fn last_staged(hub: &Flaky) -> (Vec<u8>, u64) {
        let mut whole = Vec::new();
        let mut commit = None;
        for m in &hub.0.borrow().sent {
            match m {
                ClientMsg::StagePart { n, bytes, .. } => {
                    if *n == 1 {
                        whole.clear();
                    }
                    whole.extend(update_from_wire(bytes).unwrap());
                }
                ClientMsg::Commit { local, .. } => commit = *local,
                _ => {}
            }
        }
        (whole, commit.expect("no commit"))
    }

    fn staging_msgs(hub: &Flaky) -> usize {
        hub.0.borrow().sent.iter().filter(|m| matches!(m, ClientMsg::StagePart { .. } | ClientMsg::Commit { .. })).count()
    }

    /// A join that names the room's step terms.
    fn joined_with_steps(caps: Option<StepCaps>) -> ServerMsg {
        let mut msg = joined(1);
        if let ServerMsg::Joined { step, .. } = &mut msg {
            *step = caps;
        }
        msg
    }

    /// Review J: a staged step goes again (here after a refusal for now) only while the room
    /// still stages. A relay that stopped staging would drop the parts unanswered, so the run is
    /// taken back as the local refusal takes it back: `Failed` with `step_too_large` and the
    /// grant's token, and no part or commit goes out again.
    #[test]
    fn a_staged_step_is_taken_back_when_the_room_stops_staging_before_a_resend() {
        let (hub, mut live) = stepping(16, true);
        live.step_edit(two_part_step).unwrap();
        let (_, commit) = last_staged(&hub);
        let staged = staging_msgs(&hub);
        hub.deliver(refusal(commit, RETRY));
        hub.deliver(ServerMsg::RoomCaps {
            doc: "d".to_owned(),
            step: Some(StepCaps { available: true, lease_ms: 10_000, max_bytes: 16, multipart: false, ..StepCaps::default() }),
        });
        let mut work = live.pump();
        for _ in 0..40 {
            if work.iter().any(|w| matches!(w, Work::Reset)) {
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
            work.extend(live.pump());
        }
        assert!(
            work.iter()
                .any(|w| matches!(w, Work::Lock(LockEvent::Failed { code: Some(c), token: Some(4), .. }) if c == crate::proto::STEP_TOO_LARGE)),
            "{work:?}"
        );
        assert!(!work.iter().any(|w| matches!(w, Work::Lock(LockEvent::Lost { .. }))), "{work:?}");
        assert!(work.iter().any(|w| matches!(w, Work::Reset)), "the step was not taken back: {work:?}");
        assert_eq!(staging_msgs(&hub), staged, "the step was staged again in a room that no longer stages");
        assert_eq!(live.doc().map(text_of).as_deref(), Some("hello"));
        assert!(live.notices.is_empty(), "{:?}", live.notices);
    }

    /// Review J, on a rejoin to a relay without steps: the staged step is taken back, not sent.
    #[test]
    fn a_staged_step_is_taken_back_on_a_rejoin_to_a_room_that_does_not_stage() {
        let (hub, mut live) = stepping(16, true);
        live.step_edit(two_part_step).unwrap();
        let staged = staging_msgs(&hub);
        hub.up(false);
        live.pump();
        hub.up(true);
        hub.deliver(joined_with_steps(None));
        let mut work = live.pump();
        work.extend(live.pump());
        assert!(
            work.iter()
                .any(|w| matches!(w, Work::Lock(LockEvent::Failed { code: Some(c), token: Some(4), .. }) if c == crate::proto::STEP_TOO_LARGE)),
            "{work:?}"
        );
        assert!(work.iter().any(|w| matches!(w, Work::Reset)), "{work:?}");
        assert_eq!(staging_msgs(&hub), staged);
        assert_eq!(live.doc().map(text_of).as_deref(), Some("hello"));
    }

    /// Review L: each resend of a staged step is a new commit with a new counter; the old
    /// commit's counter stops counting as awaiting confirmation, so repeated rejoins leave one.
    #[test]
    fn a_staged_step_sent_again_leaves_one_commit_awaiting_confirmation() {
        let (hub, mut live) = stepping(16, true);
        let caps = live.step_caps().cloned();
        live.step_edit(two_part_step).unwrap();
        assert_eq!(live.wire.inflight(), 1);
        for _ in 0..3 {
            hub.up(false);
            live.pump();
            hub.up(true);
            hub.deliver(joined_with_steps(caps.clone()));
            live.pump();
        }
        let commits = hub.0.borrow().sent.iter().filter(|m| matches!(m, ClientMsg::Commit { .. })).count();
        assert_eq!(commits, 4, "the step was not sent again on each rejoin");
        assert_eq!(live.wire.inflight(), 1, "old commits still count as awaiting confirmation");
        let (whole, commit) = last_staged(&hub);
        let params = serde_json::to_value(TextPayload::new(&whole)).unwrap();
        hub.deliver(ordered_op(1, commit, params, Some(4)));
        live.pump();
        assert_eq!(live.wire.inflight(), 0);
    }

    /// Review K: the relay orders one op per step grant, so typing under the lock after the
    /// step never goes under the fence (it would be refused, and the run taken back with it). It
    /// waits, typed while the step is in flight or after it is ordered, and goes free once the
    /// lock is given back. Nothing of it is taken back.
    #[test]
    fn typing_after_a_step_waits_for_the_release_and_is_not_taken_back() {
        let (hub, mut live) = stepping(1 << 20, false);
        live.step_edit(two_part_step).unwrap();
        live.edit(|d| d.insert_text(1, 7, " a", &Map::new())).unwrap();
        let step = sent_submits(&hub);
        assert_eq!(step.len(), 1, "{step:?}");
        let mut ordered = vec![step[0].1.clone()];
        hub.deliver(ordered_op(1, step[0].0, step[0].1.clone(), Some(4)));
        let mut work = live.pump();
        live.edit(|d| d.insert_text(1, 9, " b", &Map::new())).unwrap();
        work.extend(live.pump());
        assert_eq!(sent_submits(&hub).len(), 1, "typing went out under the step's grant");
        live.unlock(STEP_SCOPE).unwrap();
        work.extend(live.pump());
        let sent = hub.0.borrow().sent.clone();
        let unlock = sent.iter().position(|m| matches!(m, ClientMsg::Unlock { token: Some(4), .. })).expect("no unlock");
        let typed = sent.iter().position(|m| matches!(m, ClientMsg::Submit { fence: None, .. })).expect("the typing was not sent");
        assert!(unlock < typed, "the typing went out before the lock was given back");
        let free = sent_submits(&hub);
        assert!(free[1..].iter().all(|s| s.2.is_none()), "{free:?}");
        let mut seq = 1;
        for (local, params, _) in &free[1..] {
            seq += 1;
            ordered.push(params.clone());
            hub.deliver(ordered_op(seq, *local, params.clone(), None));
        }
        work.extend(live.pump());
        assert!(!work.iter().any(|w| matches!(w, Work::Reset)), "the typing was taken back: {work:?}");
        assert_eq!(live.unconfirmed_edits(), 0);
        assert_eq!(live.doc().map(text_of).as_deref(), Some("> hello a b"));
        assert_eq!(text_of(&peer_after(&ordered)), "> hello a b");
        assert!(live.notices.is_empty(), "{:?}", live.notices);
    }

    fn op_for(seq: u64, local: u64, params: Value) -> ServerMsg {
        ServerMsg::Op {
            doc: "d".to_owned(),
            seq,
            origin: "p1".to_owned(),
            local: Some(local),
            command: CRDT_TEXT.to_owned(),
            params,
            scope: None,
            step: None,
        }
    }

    /// Pump on the real clock until more than `n` submits went out (the backoff ran out).
    fn pump_until_sent(hub: &Flaky, a: &mut Live<Flaky>, n: usize) {
        for _ in 0..80 {
            std::thread::sleep(Duration::from_millis(25));
            a.pump();
            if hub.submits().len() > n {
                return;
            }
        }
        panic!("nothing was sent again");
    }

    /// Review C1: a delete-only edit that sorts before an earlier insert in a resend. B inserts,
    /// H inserts after it, D deletes H's text. The relay refuses B for now and orders H; B goes
    /// again under a new counter; then D and the resent B are both refused for now. The next
    /// resend holds D (lower counter) then B: merged, it would be B's blocks with a delete of H's
    /// clocks past them, and an old peer holding H would wait for good.
    #[test]
    fn a_delete_resent_before_an_earlier_insert_leaves_no_peer_behind() {
        let hub = Flaky::default();
        hub.up(true);
        let mut a = Live::new(hub.clone(), "d");
        a.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        a.pump();
        a.edit(|d| d.insert_text(1, 5, " one", &Map::new())).unwrap();
        a.edit(|d| d.insert_text(1, 9, " two", &Map::new())).unwrap();
        a.edit(|d| d.delete_text(1, 9, 4)).unwrap();
        let sent = hub.submits();
        assert_eq!(sent.len(), 3);
        hub.deliver(refusal(sent[0].0, RETRY));
        hub.deliver(op_for(1, sent[1].0, sent[1].1.clone()));
        a.pump();
        pump_until_sent(&hub, &mut a, 3);
        let resent_b = hub.submits()[3].0;
        hub.deliver(refusal(sent[2].0, RETRY));
        hub.deliver(refusal(resent_b, RETRY));
        a.pump();
        pump_until_sent(&hub, &mut a, 4);
        let mut ordered = vec![sent[1].1.clone()];
        order_the_rest(&hub, 4, 1, &mut ordered);
        a.pump();
        assert_eq!(a.unconfirmed_edits(), 0);
        assert_eq!(a.doc().map(text_of).as_deref(), Some("hello one"));
        assert_a_peer_has(&ordered, &a);
    }

    /// Review M5: a hole, then the resend refused again. U1 and U3 are refused, U2 ordered; the
    /// retry sends U1 and U3 apart; U3 is refused again and U4 is typed and refused too; the
    /// next retry sends U3 and U4, which follow on, merged.
    #[test]
    fn a_hole_then_a_second_refusal_of_the_resend_leaves_no_peer_behind() {
        let hub = Flaky::default();
        hub.up(true);
        let mut a = Live::new(hub.clone(), "d");
        a.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        a.pump();
        a.edit(|d| d.insert_text(1, 5, " one", &Map::new())).unwrap();
        a.edit(|d| d.insert_text(1, 9, " two", &Map::new())).unwrap();
        a.edit(|d| d.insert_text(1, 13, " three", &Map::new())).unwrap();
        let sent = hub.submits();
        hub.deliver(refusal(sent[0].0, RETRY));
        hub.deliver(op_for(1, sent[1].0, sent[1].1.clone()));
        hub.deliver(refusal(sent[2].0, RETRY));
        a.pump();
        pump_until_sent(&hub, &mut a, 4);
        let again = hub.submits();
        assert_eq!(again.len(), 5, "U1 and U3 did not go again apart: {again:?}");
        let mut ordered = vec![sent[1].1.clone()];
        for (_, params) in &again[3..] {
            assert_no_hole(params);
        }
        ordered.push(again[3].1.clone());
        hub.deliver(op_for(2, again[3].0, again[3].1.clone()));
        hub.deliver(refusal(again[4].0, RETRY));
        a.pump();
        a.edit(|d| d.insert_text(1, 19, " four", &Map::new())).unwrap();
        let u4 = hub.submits().last().cloned().unwrap();
        hub.deliver(refusal(u4.0, RETRY));
        a.pump();
        let n = hub.submits().len();
        pump_until_sent(&hub, &mut a, n);
        let last = hub.submits();
        assert_eq!(last.len(), n + 1, "U3 and U4 did not go again merged: {last:?}");
        order_the_rest(&hub, n, 2, &mut ordered);
        a.pump();
        assert_eq!(a.unconfirmed_edits(), 0);
        assert_eq!(a.doc().map(text_of).as_deref(), Some("hello one two three four"));
        assert_a_peer_has(&ordered, &a);
    }

    /// Review C1 and M1 in the grouping: a delete-only head takes no insert; an update that
    /// deletes inside its own new blocks still joins.
    #[test]
    fn a_resend_group_checks_deletes_against_its_blocks_after_each_join() {
        let mut d = LiveDoc::seeded(&[block()]).unwrap();
        d.set_client(1).unwrap();
        let u1 = d.insert_text(1, 5, " one", &Map::new()).unwrap();
        // The hole: sent apart, so not in the list. Only its clocks matter here.
        d.insert_text(1, 9, " two", &Map::new()).unwrap();
        let cut = d.delete_text(1, 9, 4).unwrap();
        let live = Live::new(Hub0::default(), "d");
        assert_eq!(
            live.chunked(vec![cut.clone(), u1.clone()]),
            vec![cut, u1.clone()],
            "a delete-only head took an insert before the clocks it deletes"
        );
        let mut e = LiveDoc::seeded(&[block()]).unwrap();
        e.set_client(1).unwrap();
        let v1 = e.insert_text(1, 5, " one", &Map::new()).unwrap();
        let v2 = e.insert_text(1, 9, " two", &Map::new()).unwrap();
        let trim = e.delete_text(1, 10, 1).unwrap();
        let typed_and_trimmed = yrs::merge_updates_v1([v2.as_slice(), trim.as_slice()]).unwrap();
        assert_eq!(live.chunked(vec![v1, typed_and_trimmed]).len(), 1, "a delete inside the update's own new blocks split the group");
    }

    /// Review M5: an undo in a resend group. Undoing the group's own edit merges; undoing an edit
    /// the room ordered alone (a delete of the hole) does not.
    #[test]
    fn an_undo_in_a_resend_group_never_reaches_into_a_hole() {
        let mut d = LiveDoc::seeded(&[block()]).unwrap();
        d.set_client(1).unwrap();
        let u1 = d.insert_text(1, 5, " one", &Map::new()).unwrap();
        let undo_u1 = d.undo().unwrap();
        let live = Live::new(Hub0::default(), "d");
        let merged = live.chunked(vec![u1.clone(), undo_u1.clone()]);
        assert_eq!(merged.len(), 1);
        let mut b = LiveDoc::seeded(&[block()]).unwrap();
        b.set_client(2).unwrap();
        b.apply(&merged[0]).unwrap();
        assert_eq!(text_of(&b), "hello");
        let mut e = LiveDoc::seeded(&[block()]).unwrap();
        e.set_client(1).unwrap();
        let v1 = e.insert_text(1, 5, " one", &Map::new()).unwrap();
        let v2 = e.insert_text(1, 9, " two", &Map::new()).unwrap();
        let undo_v2 = e.undo().unwrap();
        assert_eq!(live.chunked(vec![v1.clone(), undo_v2.clone()]), vec![v1, undo_v2], "an undo of the hole joined the group");
        let _ = v2;
    }

    /// A writer as client `client` making `n` single-word edits in a row, each at the end.
    fn edits(client: u32, n: usize) -> (LiveDoc, Vec<Vec<u8>>) {
        let mut d = LiveDoc::seeded(&[block()]).unwrap();
        d.set_client(client).unwrap();
        let mut out = Vec::new();
        for i in 0..n {
            let at = text_of(&d).chars().count();
            out.push(d.insert_text(1, at, &format!(" {client}w{i}"), &Map::new()).unwrap());
        }
        (d, out)
    }

    fn merged(parts: &[&Vec<u8>]) -> Vec<u8> {
        yrs::merge_updates_v1(parts.iter().map(|p| p.as_slice())).unwrap()
    }

    /// A receiver given `ops` in order: must end with `want`'s text, nothing held, no resync.
    fn receiver_ends_as(ops: &[Vec<u8>], want: &str) {
        let mut b = LiveDoc::seeded(&[block()]).unwrap();
        b.set_client(9).unwrap();
        for u in ops {
            b.apply(u).unwrap();
        }
        assert!(!b.needs_resync(), "a resync was raised");
        assert_eq!(text_of(&b), want, "the receiver is behind");
    }

    /// Review I2: a hole of 20 edits ordered alone while the first was refused for now, then the
    /// old sender's merge of the first and the 22nd. Each of the 20 waits on the one before.
    #[test]
    fn a_hole_of_twenty_edits_is_closed_by_the_receiver() {
        let (a, u) = edits(1, 22);
        let mut ops: Vec<Vec<u8>> = u[1..21].to_vec();
        ops.push(merged(&[&u[0], &u[21]]));
        receiver_ends_as(&ops, &text_of(&a));
    }

    /// Review M5: a merge with two holes (U1+U3+U5, with U2 and U4 ordered alone), in two orders.
    #[test]
    fn a_merge_with_two_holes_is_closed_by_the_receiver() {
        let (a, u) = edits(1, 5);
        let gapped = merged(&[&u[0], &u[2], &u[4]]);
        receiver_ends_as(&[u[1].clone(), u[3].clone(), gapped.clone()], &text_of(&a));
        receiver_ends_as(&[gapped, u[3].clone(), u[1].clone()], &text_of(&a));
    }

    /// Review M5: two writers with holes, interleaved at one receiver.
    #[test]
    fn two_writers_with_holes_are_closed_by_the_receiver() {
        let (_, a) = edits(1, 3);
        let (_, c) = edits(3, 3);
        let ops = vec![a[1].clone(), c[1].clone(), merged(&[&c[0], &c[2]]), merged(&[&a[0], &a[2]])];
        let mut want = LiveDoc::seeded(&[block()]).unwrap();
        want.set_client(8).unwrap();
        for u in a.iter().chain(&c) {
            want.apply(u).unwrap();
        }
        receiver_ends_as(&ops, &text_of(&want));
    }

    /// Review I1: two waiting updates that hold each other back and reuse a clock with different
    /// content (a buggy or hostile peer). Merging them may panic yrs, and on wasm a panic aborts
    /// the page uncaught (review R2-M3), so the clash is caught before any merge: the set is
    /// dropped with a resync, never left to stall, and yrs never sees it.
    #[test]
    fn waiting_updates_that_reuse_a_clock_never_panic_the_receiver() {
        let (_, u) = edits(1, 3);
        let gapped = merged(&[&u[0], &u[2]]);
        // Another writer under the same client id: its second edit covers the gap's clocks with
        // other content, and needs a clock the gapped merge holds.
        let mut q = LiveDoc::seeded(&[block()]).unwrap();
        q.set_client(1).unwrap();
        q.insert_text(1, 0, "zz", &Map::new()).unwrap();
        let clash = q.insert_text(1, 2, "qqqqqqqqqqqq", &Map::new()).unwrap();
        let mut b = LiveDoc::seeded(&[block()]).unwrap();
        b.set_client(9).unwrap();
        let count = || (crate::replica::MERGE_PANICS.with(std::cell::Cell::get), crate::replica::CLASHES.with(std::cell::Cell::get));
        let (panics, clashes) = count();
        let first = b.apply(&clash);
        let second = b.apply(&gapped);
        assert!(first.is_ok() && second.is_ok(), "{first:?} {second:?}");
        assert_eq!(count().0, panics, "yrs was handed two updates that reuse a clock");
        assert_eq!(count().1, clashes + 1, "the reused clock was not caught before the merge");
        assert!(b.needs_resync(), "the set was not dropped with a resync");
        assert!(!b.damaged());
    }

    /// Review R2-I2: a stuck set looked at again from the right place. An unrelated update
    /// waits first (client 7's second edit, its first never sent). A's edit U2 was ordered
    /// alone and U1 and U3 come merged across it (a hole); the merge also needs U0, still to
    /// come, so the set waits on that. U0 itself waits on P (another writer's text it follows),
    /// and lands only when P does, applied by the release, not as the incoming update. The set
    /// must then be looked at from its own members, not from the first waiting update.
    #[test]
    fn a_stuck_set_waiting_on_an_outside_need_lands_once_it_does() {
        let mut p = LiveDoc::seeded(&[block()]).unwrap();
        p.set_client(5).unwrap();
        let first = p.insert_text(1, 5, " p", &Map::new()).unwrap();
        let mut a = LiveDoc::seeded(&[block()]).unwrap();
        a.set_client(1).unwrap();
        a.apply(&first).unwrap();
        let mut u = Vec::new();
        for i in 0..4 {
            let at = text_of(&a).chars().count();
            u.push(a.insert_text(1, at, &format!(" a{i}"), &Map::new()).unwrap());
        }
        let (_, x) = edits(7, 2);
        let gapped = merged(&[&u[1], &u[3]]);
        let mut b = LiveDoc::seeded(&[block()]).unwrap();
        b.set_client(9).unwrap();
        for update in [&x[1], &u[2], &gapped, &u[0], &first] {
            b.apply(update).unwrap();
        }
        assert!(!b.needs_resync());
        assert_eq!(text_of(&b), text_of(&a), "the set stayed stuck after its outside need landed");
    }

    /// The same, with the outside need arriving as the incoming update while nothing else
    /// moves, behind an unrelated update that waits.
    #[test]
    fn a_stuck_set_behind_an_unrelated_waiting_update_lands() {
        let (a, u) = edits(1, 4);
        let (_, x) = edits(7, 2);
        let gapped = merged(&[&u[1], &u[3]]);
        let mut b = LiveDoc::seeded(&[block()]).unwrap();
        b.set_client(9).unwrap();
        for update in [&x[1], &u[2], &gapped, &u[0]] {
            b.apply(update).unwrap();
        }
        assert!(!b.needs_resync());
        assert_eq!(text_of(&b), text_of(&a));
    }

    /// Review R2-I1, the grouping: by own clock, an edit that only deletes joins a group only
    /// where it was made. Deleting another client's text made after an own edit sent apart (at
    /// 8, past B's end at 4) starts a new chunk, in either order; an offline "delete, then
    /// type" bundle (both at 9) and "type, then delete" (the delete at the insert's end) still
    /// merge.
    #[test]
    fn a_resend_group_follows_own_time() {
        let mut d = LiveDoc::seeded(&[block()]).unwrap();
        d.set_client(1).unwrap();
        let b = d.insert_text(1, 5, " one", &Map::new()).unwrap();
        let h = d.insert_text(1, 9, " two", &Map::new()).unwrap();
        let mut c = LiveDoc::seeded(&[block()]).unwrap();
        c.set_client(3).unwrap();
        c.apply(&b).unwrap();
        c.apply(&h).unwrap();
        let cx = c.insert_text(1, 13, "!!", &Map::new()).unwrap();
        d.apply(&cx).unwrap();
        let cut = d.delete_text(1, 13, 2).unwrap();
        let mut live = Live::new(Hub0::default(), "d");
        live.space = Some(1);
        let chunks = |live: &Live<Hub0>, parts: Vec<Own>| live.chunked_own(parts).into_iter().map(|(u, _)| u).collect::<Vec<_>>();
        // By bytes alone the delete joins: it deletes only client 3's clocks.
        assert_eq!(live.chunked(vec![b.clone(), cut.clone()]).len(), 1, "the bytes-only backstop changed");
        assert_eq!(chunks(&live, vec![(b.clone(), Some(0)), (cut.clone(), Some(8))]), vec![b.clone(), cut.clone()]);
        assert_eq!(chunks(&live, vec![(cut.clone(), Some(8)), (b.clone(), Some(0))]), vec![cut, b.clone()]);
        // Own time in order still merges.
        let mut o = LiveDoc::seeded(&[block()]).unwrap();
        o.set_client(1).unwrap();
        let trim = o.delete_text(1, 0, 2).unwrap();
        let typed = o.insert_text(1, 0, "ab", &Map::new()).unwrap();
        let trim_again = o.delete_text(1, 0, 1).unwrap();
        assert_eq!(chunks(&live, vec![(trim, Some(0)), (typed, Some(0)), (trim_again, Some(2))]).len(), 1);
        assert_eq!(chunks(&live, vec![(b, Some(0)), (h, Some(4))]).len(), 1);
    }

    /// Review R2-I1, end to end. A inserts B, then H after it; the relay refuses B for now and
    /// orders H alone. C types right after H (C holds B and H here, the premise of the
    /// construction), and A deletes C's text (D), refused for now too. An honest C cannot do
    /// this: no peer holds H before B lands, and B lands only with the resend. So C here is a
    /// buggy or hostile peer that was handed B and H by hand, and this tests the defence in
    /// depth, not an honest-peer scenario (hotfix review R3-M3). The retry holds B and D.
    /// By bytes alone D (it deletes only C's clocks) joins B; an old receiver (no `unblock`)
    /// then holds H (waits on B), C's text (waits on H) and the merge (waits on C's text) for
    /// good. By own clock D (made at 8) never joins B (ends at 4), and the old receiver
    /// converges.
    #[test]
    fn a_delete_of_text_typed_after_a_hole_leaves_no_old_receiver_behind() {
        let hub = Flaky::default();
        hub.up(true);
        let mut a = Live::new(hub.clone(), "d");
        a.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        a.pump();
        a.edit(|d| d.insert_text(1, 5, " one", &Map::new())).unwrap();
        a.edit(|d| d.insert_text(1, 9, " two", &Map::new())).unwrap();
        let sent = hub.submits();
        assert_eq!(sent.len(), 2);
        let mut c = LiveDoc::seeded(&[block()]).unwrap();
        c.set_client(3).unwrap();
        for u in updates_of(&sent[0].1).iter().chain(&updates_of(&sent[1].1)) {
            c.apply(u).unwrap();
        }
        let cx = c.insert_text(1, 13, "!!", &Map::new()).unwrap();
        hub.deliver(refusal(sent[0].0, RETRY));
        hub.deliver(op_for(1, sent[1].0, sent[1].1.clone()));
        hub.deliver(op(2, &cx, false));
        a.pump();
        assert_eq!(a.doc().map(text_of).as_deref(), Some("hello one two!!"));
        a.edit(|d| d.delete_text(1, 13, 2)).unwrap();
        let del = hub.submits()[2].0;
        hub.deliver(refusal(del, RETRY));
        a.pump();
        pump_until_sent(&hub, &mut a, 3);
        let again = hub.submits();
        assert_eq!(again.len(), 5, "B and D did not go again apart: {again:?}");
        let mut ordered = vec![sent[1].1.clone(), serde_json::to_value(TextPayload::new(&cx)).unwrap()];
        order_the_rest(&hub, 3, 2, &mut ordered);
        a.pump();
        assert_eq!(a.unconfirmed_edits(), 0);
        assert_eq!(a.doc().map(text_of).as_deref(), Some("hello one two"));
        let old = crate::replica::OldReceiver::on();
        let mut r = LiveDoc::seeded(&[block()]).unwrap();
        r.set_client(2).unwrap();
        for params in &ordered {
            for u in updates_of(params) {
                r.apply(&u).unwrap();
            }
        }
        drop(old);
        assert!(!r.needs_resync());
        assert_eq!(text_of(&r), "hello one two", "an old receiver is behind, silently");
    }

    /// A free edit sent again on each rejoin leaves one counter awaiting confirmation: the old
    /// ones are forgotten ([`Session::forget`]).
    #[test]
    fn a_free_resend_forgets_the_old_counter() {
        let hub = Flaky::default();
        hub.up(true);
        let mut a = Live::new(hub.clone(), "d");
        a.seed(&[block()]).unwrap();
        hub.deliver(joined(1));
        a.pump();
        a.edit(|d| d.insert_text(1, 5, " one", &Map::new())).unwrap();
        assert_eq!(a.wire.inflight(), 1);
        for _ in 0..3 {
            hub.up(false);
            a.pump();
            hub.up(true);
            hub.deliver(joined(1));
            a.pump();
        }
        assert_eq!(hub.submits().len(), 4, "the edit was not sent again on each rejoin");
        assert_eq!(a.wire.inflight(), 1, "old counters still count as awaiting confirmation");
    }

    /// The grouping itself: an edit after a hole (an own edit not in the list), or a delete of
    /// what sits in the hole, starts a new chunk; edits that follow on directly still merge.
    #[test]
    fn a_resend_never_merges_across_a_hole_in_its_own_clocks() {
        let mut d = LiveDoc::seeded(&[block()]).unwrap();
        d.set_client(1).unwrap();
        let u1 = d.insert_text(1, 5, " one", &Map::new()).unwrap();
        let u2 = d.insert_text(1, 9, " two", &Map::new()).unwrap();
        let u3 = d.insert_text(1, 13, " three", &Map::new()).unwrap();
        let u4 = d.insert_text(1, 19, " four", &Map::new()).unwrap();
        let cut = d.delete_text(1, 9, 4).unwrap();
        let live = Live::new(Hub0::default(), "d");
        assert_eq!(live.chunked(vec![u1.clone(), u2.clone(), u3.clone()]).len(), 1, "edits that follow on directly merge");
        assert_eq!(
            live.chunked(vec![u1.clone(), u3.clone(), u4.clone()]),
            vec![u1.clone(), yrs::merge_updates_v1([u3.as_slice(), u4.as_slice()]).unwrap()]
        );
        assert_eq!(live.chunked(vec![u1.clone(), cut.clone()]), vec![u1, cut], "a delete of what sits in the hole");
    }

    /// Hotfix review R3-M1: a waiting update that writes other text at the clocks a stuck set
    /// writes, under the same placement but split at other clocks (a buggy or hostile peer that
    /// reused client 1's clocks). The digest of whole items never compared these; the code units
    /// at the shared clocks do, so the clash is caught before any merge and a resync is raised.
    #[test]
    fn waiting_updates_that_write_other_text_split_differently_are_caught() {
        let (_, u) = edits(1, 3);
        let gapped = merged(&[&u[0], &u[2]]);
        // " 1w0" (0..4) and " 1w1" (4..8) are honest; the other writer types " 1wX " (0..5),
        // where u0 typed " 1w0" and u1 typed its space, then "zz" (5..7) it never sends, then
        // "yy" (7..9). Its update has a hole at 5, which u1 writes.
        let mut h = LiveDoc::seeded(&[block()]).unwrap();
        h.set_client(1).unwrap();
        let h0 = h.insert_text(1, 5, " 1wX ", &Map::new()).unwrap();
        h.insert_text(1, 10, "zz", &Map::new()).unwrap();
        let h2 = h.insert_text(1, 12, "yy", &Map::new()).unwrap();
        let other = merged(&[&h0, &h2]);
        let mut b = LiveDoc::seeded(&[block()]).unwrap();
        b.set_client(9).unwrap();
        let count = || (crate::replica::MERGE_PANICS.with(std::cell::Cell::get), crate::replica::CLASHES.with(std::cell::Cell::get));
        let (panics, clashes) = count();
        for update in [&other, &u[1], &gapped] {
            let applied = b.apply(update);
            assert!(applied.is_ok(), "{applied:?}");
        }
        assert_eq!(count().0, panics, "yrs was handed updates that write a clock differently");
        assert_eq!(count().1, clashes + 1, "other text split at other clocks was not caught");
        assert!(b.needs_resync(), "the set was not dropped with a resync");
        assert!(!b.damaged());
    }

    /// Hotfix review R3-M1, the honest side: the same shape with the same text, split at other
    /// clocks (as yrs squashes an old sender's merge next to an original), is no clash. The set
    /// merges and lands, and the receiver shows the writer's text.
    #[test]
    fn waiting_updates_that_split_the_same_text_differently_still_land() {
        let (a, u) = edits(1, 3);
        let gapped = merged(&[&u[0], &u[2]]);
        // " 1w0 " (0..5) is u0 and u1's space, "1w" (5..7) is never sent, "1 " (7..9) is u1's
        // last unit and u2's space: the same text and places as the honest edits.
        let mut h = LiveDoc::seeded(&[block()]).unwrap();
        h.set_client(1).unwrap();
        let h0 = h.insert_text(1, 5, " 1w0 ", &Map::new()).unwrap();
        h.insert_text(1, 10, "1w", &Map::new()).unwrap();
        let h2 = h.insert_text(1, 12, "1 ", &Map::new()).unwrap();
        let same = merged(&[&h0, &h2]);
        let clashes = crate::replica::CLASHES.with(std::cell::Cell::get);
        let mut b = LiveDoc::seeded(&[block()]).unwrap();
        b.set_client(9).unwrap();
        for update in [&same, &u[1], &gapped] {
            b.apply(update).unwrap();
        }
        assert_eq!(crate::replica::CLASHES.with(std::cell::Cell::get), clashes, "an honest split was taken for a clash");
        assert!(!b.needs_resync(), "a resync was raised");
        assert_eq!(text_of(&b), text_of(&a));
    }

    /// Hotfix review R3-M2: an update that waits only because it starts past the state vector
    /// (the plain out-of-order case), or a merge whose hole nobody holds yet, takes the cheap
    /// path and builds no index. A stuck set still does.
    #[test]
    fn a_plain_out_of_order_arrival_builds_no_index() {
        let (a, u) = edits(1, 4);
        let builds = || crate::replica::INDEX_BUILDS.with(std::cell::Cell::get);
        let before = builds();
        let mut b = LiveDoc::seeded(&[block()]).unwrap();
        b.set_client(9).unwrap();
        for update in [&u[3], &u[2], &u[1], &u[0]] {
            b.apply(update).unwrap();
        }
        assert_eq!(text_of(&b), text_of(&a));
        let mut c = LiveDoc::seeded(&[block()]).unwrap();
        c.set_client(9).unwrap();
        c.apply(&merged(&[&u[0], &u[2]])).unwrap();
        assert_eq!(builds(), before, "an index was built for updates that wait as usual");
        // u1 waits on u0, which only the merge holds, and the merge waits on u1 for its hole:
        // the two hold each other back, a stuck set, which needs the index.
        c.apply(&u[1]).unwrap();
        assert!(builds() > before, "the stuck set was not looked for");
        c.apply(&u[3]).unwrap();
        assert!(!c.needs_resync());
        assert_eq!(text_of(&c), text_of(&a));
    }

    /// Hotfix review R3-M3: [`Live::own_ats`] over the updates of one command, through the walk
    /// itself. `[ins1, del, ins2]`: the delete was made where ins2 starts (ins1's end).
    /// `[del, unreadable, ins]`: the unreadable update has no clock and is skipped, so the delete
    /// takes the clock of the next update that writes blocks (later, if anything: it only splits
    /// more).
    #[test]
    fn own_ats_gives_each_update_of_a_command_its_own_clock() {
        let mut live = Live::new(Hub0::default(), "d");
        live.space = Some(1);
        let mut d = LiveDoc::seeded(&[block()]).unwrap();
        d.set_client(1).unwrap();
        let ins1 = d.insert_text(1, 5, " one", &Map::new()).unwrap();
        let del = d.delete_text(1, 0, 2).unwrap();
        let ins2 = d.insert_text(1, 7, " two", &Map::new()).unwrap();
        assert_eq!(live.own_ats(&[ins1, del.clone(), ins2]), vec![Some(0), Some(4), Some(4)]);
        let unreadable = vec![0xff, 0xff, 0xff];
        let ins3 = d.insert_text(1, 0, "ab", &Map::new()).unwrap();
        assert_eq!(live.own_ats(&[del, unreadable, ins3]), vec![Some(8), None, Some(8)]);
    }

    /// PF review I-2: a waiting update with more gaps than the cheap path looks at goes to the
    /// index at once; one with a few gaps none of which is held does not. Both still land once
    /// their holes are filled.
    #[test]
    fn an_update_with_many_gaps_goes_to_the_index_and_lands() {
        let (a, u) = edits(1, 40);
        let builds = || crate::replica::INDEX_BUILDS.with(std::cell::Cell::get);
        let mut c = LiveDoc::seeded(&[block()]).unwrap();
        c.set_client(9).unwrap();
        let before = builds();
        c.apply(&merged(&[&u[0], &u[2], &u[4]])).unwrap();
        assert_eq!(builds(), before, "two gaps nobody holds built an index");
        let mut b = LiveDoc::seeded(&[block()]).unwrap();
        b.set_client(9).unwrap();
        let evens: Vec<&Vec<u8>> = u.iter().step_by(2).collect();
        let before = builds();
        b.apply(&merged(&evens)).unwrap();
        assert_eq!(builds(), before + 1, "nineteen gaps were looked at one by one");
        for odd in u.iter().skip(1).step_by(2) {
            b.apply(odd).unwrap();
        }
        assert!(!b.needs_resync());
        assert_eq!(text_of(&b), text_of(&a));
    }

    /// PF review I-3, end to end: a block attribute whose value is a map, and a run format whose
    /// value is a map, ordered alone, then sent again by an old sender merged across a hole, so
    /// the original and the merge (which writes the maps' keys in its own order) wait together
    /// in one stuck set. No clash, no resync, and the receiver shows the writer's document.
    #[test]
    fn map_values_written_again_by_an_old_senders_merge_are_no_clash() {
        let picture: Map<String, Value> = serde_json::from_value(serde_json::json!({
            "picture": {"src": "pic.png", "w": 120, "h": 80, "alt": "a cat", "crop": {"l": 1, "t": 2, "r": 3, "b": 4}}
        }))
        .unwrap();
        for _ in 0..8 {
            let mut d = LiveDoc::seeded(&[block()]).unwrap();
            d.set_client(1).unwrap();
            let e0 = d.insert_text(1, 5, " one", &Map::new()).unwrap();
            let e1 = d.set_attrs(1, &picture).unwrap();
            let e2 = d.insert_text(1, 9, " two", &Map::new()).unwrap();
            let e3 = d.format(1, 0, 3, &picture).unwrap();
            let clashes = crate::replica::CLASHES.with(std::cell::Cell::get);
            let mut b = LiveDoc::seeded(&[block()]).unwrap();
            b.set_client(9).unwrap();
            // e1 alone (it waits on e0), e2 alone (it waits on e1), then the old sender's merge of
            // e0, e1 and e3 across the hole at e2.
            for update in [&e1, &e2, &merged(&[&e0, &e1, &e3])] {
                b.apply(update).unwrap();
            }
            assert_eq!(crate::replica::CLASHES.with(std::cell::Cell::get), clashes, "an honest map was taken for a clash");
            assert!(!b.needs_resync(), "a resync was raised");
            assert_eq!(b.block(1), d.block(1));
        }
    }
}
