//! Per-document state: the sequence, the locks and the roster.
//!
//! This is the arbitration the relay exists for. A message broker can fan
//! traffic out, and several are already running in this estate, but none can
//! assign a monotonic order or decide who holds a scope. That decision has to
//! live in one place with one lock around it, which is here.
//!
//! No IO. The socket layer calls these methods and emits whatever comes back,
//! so every rule below is testable without a connection.

use std::collections::{HashMap, HashSet};

use serde::Serialize;

/// Ops retained per document for replaying to a peer that fell behind.
///
/// Past this a resync is answered with a snapshot instead. The bound matters:
/// an unbounded log is a memory leak with a document-shaped trigger.
pub const HISTORY: usize = 2048;

/// Bytes of op parameters one document may retain.
///
/// [`HISTORY`] bounds the op count and says nothing about size. A client can put as much JSON
/// in one `params` as the transport will carry, so counting ops alone let one authenticated
/// editor hold an arbitrary multiple of the intended memory per room.
///
/// # Memory per room, and how it relates to the text cap
///
/// A room holds two pools: this op history, and the retained CRDT text a joiner is replayed
/// ([`TEXT_BYTES`] per scope by default, `COLLABCRAFT_TEXT_BYTES` in a deployment, and
/// [`TOTAL_TEXT_BYTES`] or that cap across scopes). A checkpoint snapshot is one op carrying a
/// whole document, so it may be as large as the text cap, which can exceed this budget: a
/// CRDT op up to the text cap is accepted and the history then evicts down to it. Snapshots
/// are counted apart from edits: a scope keeps edits up to the cap plus at most two
/// snapshots, and a room at most two caps of snapshots. So the worst case for one room is
/// about `max(HISTORY_BYTES, cap) + max(TOTAL_TEXT_BYTES, cap) + 2 * cap`: 64 MiB at the
/// default (and maximum) cap of just under 16 MiB. Ephemeral state is a third pool, bounded
/// apart from both: at most [`EPHEMERAL_PEER_BYTES`] per peer, so [`MAX_PEERS`] times that
/// (16 MiB) per room, which brings the worst case to about 80 MiB.
pub const HISTORY_BYTES: usize = 8 * 1024 * 1024;

/// Peers one document may hold at once.
///
/// The value `craft_crdt::Limits` carries. A room is a fan-out set and a roster broadcast, so
/// an unbounded one is quadratic work per join.
pub const MAX_PEERS: usize = 256;

/// Peers one user (one ticket `uid`) may hold in one document at once.
///
/// A ticket mints a fresh peer id per window, so without this one account could open
/// [`MAX_PEERS`] windows and lock everybody else out of the document.
pub const MAX_PEERS_PER_UID: usize = 16;

/// Bytes of retained CRDT operations per scope.
///
/// These are what a joining peer is replayed, so they are kept apart from the op history and
/// outlive eviction from it. Past this the scope is marked incomplete, and a joiner is told
/// rather than left believing the file plus the replay is the whole text.
pub const TEXT_BYTES: usize = 2 * 1024 * 1024;

/// Scopes one document may retain CRDT operations for.
///
/// [`TEXT_BYTES`] bounds the bytes within one scope and says nothing about how
/// many scopes there are. A client naming a fresh scope on every edit would
/// otherwise grow a room without limit, one bounded log at a time.
///
/// Small on purpose. A join sends every retained scope as its own `text_ops` messages, all
/// queued on the socket at once, and the socket holds a bounded count of them (the relay's
/// `SOCKET_BUFFER`). At 4096 scopes one editor naming a fresh scope per edit could make the
/// catch-up larger than that buffer, and every join was then cut and retried for ever. The
/// live document travels under one scope (`craft_collab::DOC_SCOPE`), so 64 leaves room for
/// other kinds of shared state and keeps the catch-up well inside the buffer.
pub const MAX_SCOPES: usize = 64;

/// The most `text_ops` messages one scope's catch-up can take.
///
/// A scope retains at most its edits up to the text cap plus two snapshots each up to the cap,
/// and every piece but the last is at least half the piece budget (an op larger than what is
/// left starts a new piece, and no op is larger than the budget), so three caps fit in at most
/// seven pieces. One more for rounding.
pub const MAX_PIECES_PER_SCOPE: usize = 8;

/// Bytes of retained CRDT operations a document may hold across every scope.
///
/// [`TEXT_BYTES`] bounds one scope, and [`MAX_SCOPES`] bounds how many scopes
/// exist, but their product is nowhere near a sane room budget: a client that
/// spreads its edits across many near-cap scopes instead of one would
/// otherwise retain gigabytes while every individual check still passes. This
/// is the guard that actually bounds total memory. Set to the same figure as
/// [`HISTORY_BYTES`] on purpose: it is the same per-room budget already
/// accepted for the op history, applied to the other unbounded-by-count pool.
pub const TOTAL_TEXT_BYTES: usize = HISTORY_BYTES;

/// Latest-wins values one peer may hold at once.
///
/// A camera and a selection are two kinds. An unbounded set would let one peer grow the room
/// by inventing kind names.
pub const MAX_EPHEMERAL_KINDS: usize = 16;

/// Bytes one ephemeral value may take. A camera, a selection or a caret is a few hundred
/// bytes; this leaves room for a selection over many ranges.
pub const EPHEMERAL_VALUE_BYTES: usize = 16 * 1024;

/// Bytes of ephemeral values one peer may hold across every kind. Allowed to read-only peers,
/// so it is bounded on its own rather than by the text caps.
pub const EPHEMERAL_PEER_BYTES: usize = 64 * 1024;

/// One ordered edit, as the relay recorded it.
#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct Op {
    pub seq: u64,
    pub origin: String,
    /// The sender's own counter, echoed so it can confirm rather than reapply.
    pub local: Option<u64>,
    pub command: String,
    pub params: serde_json::Value,
    pub scope: Option<String>,
    /// Set on a step's op: the fencing token of the step's grant (`ServerMsg::Op::step`). Kept
    /// in the history, so a joiner's replay carries it too.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub step: Option<u64>,
}

/// A peer in a document.
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct Peer {
    pub peer: String,
    pub display: String,
    /// Whether this peer may submit. A reader joins and watches. Sent in the roster as
    /// `access`, `"edit"` or `"view"` ([`craft_collab::PeerAccess`]), so the others can label a
    /// member who only views; a client from before reads a missing one as edit.
    #[serde(rename = "access", serialize_with = "access_on_the_wire")]
    pub may_edit: bool,
    /// The ticket's user, for [`MAX_PEERS_PER_UID`]. Never sent: the roster names peers.
    #[serde(skip)]
    pub uid: String,
}

/// [`Peer::may_edit`] as the roster sends it.
fn access_on_the_wire<S: serde::Serializer>(may_edit: &bool, s: S) -> Result<S::Ok, S::Error> {
    craft_collab::PeerAccess::from_may_edit(*may_edit).serialize(s)
}

/// One peer's offered edit, before the relay has ordered it.
///
/// Grouped rather than passed as loose arguments, which also stops a caller
/// transposing the two `Option`s or the two strings.
pub struct Submission {
    pub peer_id: String,
    pub may_edit: bool,
    pub command: String,
    pub params: serde_json::Value,
    pub scope: Option<String>,
    pub local: Option<u64>,
}

/// Why a submit, a lock or a join was refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The peer holds read only.
    ReadOnly,
    /// Another peer holds the scope.
    Locked { holder: String },
    /// The document already holds [`MAX_PEERS`].
    Full,
    /// This user already holds [`MAX_PEERS_PER_UID`] connections to the document.
    FullForUser,
    /// The message is larger than a document may retain.
    TooLarge { bytes: usize },
    /// A save report that does not sit right before a retained checkpoint snapshot.
    NotACheckpoint { seq: u64 },
    /// A save report whose checkpoint snapshot was ordered but is larger than the text cap,
    /// so it was never retained for joiners. Permanent for that document size.
    TooLargeToRetain { bytes: usize },
    /// A checkpoint snapshot from a peer that is not the service saver.
    NotTheSaver,
    /// The join named another replica schema than the one the room is pinned to.
    Schema { pinned: String },
    /// The join named another live build of the family the room is pinned to (`deckcraft/4_d1fix4`
    /// in a `deckcraft/4_d1mn1` room), or a build the relay's [`LiveBuilds`] does not list (then
    /// `pinned` names the listed builds of its family): sent with the same `schema` code as
    /// [`Refusal::Schema`], but its text tells the user to reload the page, which is what fixes
    /// an out-of-date tab.
    Build { pinned: String },
    /// An editor that does not take part in steps joined a room that holds step content (round
    /// 2): it would neither see nor keep what steps made. Told with the update text.
    Update,
}

/// The words an older client shows, as they are, when a room that holds step content refuses
/// it (sent with the `schema` code, which every client treats as final for this build).
pub const UPDATE_TEXT: &str = "This file was changed with a newer udinCraft. Update udinCraft to edit it live.";

impl Refusal {
    pub fn detail(&self) -> String {
        match self {
            Refusal::ReadOnly => "read-only access to this file".to_owned(),
            Refusal::Locked { holder } => format!("{holder} is editing that region"),
            Refusal::Full => format!("this document already has {MAX_PEERS} editors"),
            Refusal::FullForUser => format!("you already have this document open in {MAX_PEERS_PER_UID} windows"),
            Refusal::TooLarge { bytes } => format!("that change is {bytes} bytes, more than this relay will carry"),
            Refusal::NotACheckpoint { seq } => {
                format!("a save through {seq} is kept only when a checkpoint snapshot follows it; nothing was dropped")
            }
            Refusal::TooLargeToRetain { bytes } => {
                format!("that checkpoint is {bytes} bytes, too large to retain for joining editors; nothing was dropped")
            }
            Refusal::NotTheSaver => "only the document service may checkpoint; editors send edits".to_owned(),
            Refusal::Schema { pinned } => {
                format!("this file is being edited live by another app or version ({pinned}); reopen it once that session has ended")
            }
            Refusal::Build { pinned } => format!(
                "this page is out of date: live editing of this file runs on another version of this app ({pinned}). Reload the page to get the current version; if this message stays, reopen the file once that session has ended"
            ),
            Refusal::Update => UPDATE_TEXT.to_owned(),
        }
    }
}

/// The live builds this relay admits (`COLLABCRAFT_LIVE_BUILDS`): the full replica schema
/// strings of the web builds and workers deployed now (`deckcraft/4_d1mn1`). A join naming a
/// build that is not listed is refused with [`Refusal::Build`] (the reload text), even into an
/// empty room, so a stale tab of an older build can never open, and pin, a room that no worker
/// of its build will save. A join naming only a bare family (`wordcraft/2`), or no schema, is
/// not judged here (the room's pin rule still applies, see [`Room::check_schema`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LiveBuilds(Vec<String>);

impl LiveBuilds {
    /// The list from the setting's value: comma-separated schema strings, blanks around them
    /// ignored. `Ok(None)` for an empty value (no allowlist); an error names an entry that is
    /// no schema name or names no build.
    pub fn parse(raw: &str) -> Result<Option<LiveBuilds>, String> {
        let mut builds = Vec::new();
        for entry in raw.split(',').map(str::trim).filter(|e| !e.is_empty()) {
            if !craft_collab::is_schema_name(entry) || craft_collab::shadow::family(entry) == entry {
                return Err(format!("COLLABCRAFT_LIVE_BUILDS: {entry:?} is not a schema string with a build (`deckcraft/4_d1mn1`)"));
            }
            builds.push(entry.to_owned());
        }
        Ok((!builds.is_empty()).then_some(LiveBuilds(builds)))
    }

    /// Whether a join naming `schema` may enter this relay at all.
    pub fn check(&self, schema: Option<&str>) -> Result<(), Refusal> {
        use craft_collab::shadow::family;
        match schema {
            Some(asked) if family(asked) != asked && !self.0.iter().any(|b| b == asked) => {
                // Name the live builds of the asker's family, so the text says what to reload to.
                let same: Vec<&str> = self.0.iter().map(String::as_str).filter(|b| family(b) == family(asked)).collect();
                let pinned = if same.is_empty() { format!("no live build of {}", family(asked)) } else { same.join(", ") };
                Err(Refusal::Build { pinned })
            }
            _ => Ok(()),
        }
    }

    /// The listed builds.
    pub fn builds(&self) -> &[String] {
        &self.0
    }
}

/// What [`Room::leave_as`] released.
#[derive(Debug, PartialEq, Eq)]
pub struct Left {
    /// The scopes the peer held, released.
    pub dropped: Vec<String>,
    /// The peer's last connection left, so it is off the roster.
    pub gone: bool,
}

/// Retained CRDT operations for one scope.
#[derive(Default)]
pub struct TextLog {
    /// The operations, oldest first, as the clients sent them.
    ops: Vec<serde_json::Value>,
    /// The ordered sequence each op in [`TextLog::ops`] was assigned, so a save
    /// can drop the ones it has baked into the file. Same length as `ops`.
    seqs: Vec<u64>,
    /// Which ops are checkpoint snapshots (`"snap": true` on their submit). Same length as `ops`.
    snaps: Vec<bool>,
    bytes: usize,
    /// The part of [`TextLog::bytes`] that is checkpoint snapshots. Ordinary edits are
    /// measured against the cap without it, so typing while a checkpoint is on its way to
    /// being saved does not find the scope full of the snapshot itself.
    snap_bytes: usize,
    /// Whether everything since the file was opened is still here.
    complete: bool,
}

impl TextLog {
    /// The operations to replay to a joining peer.
    pub fn ops(&self) -> &[serde_json::Value] {
        &self.ops
    }

    /// Whether the text can be rebuilt from the file plus [`TextLog::ops`].
    pub fn complete(&self) -> bool {
        self.complete
    }

    /// Whether the first retained op is a checkpoint snapshot, so a joiner starts from it rather
    /// than from the file. The payload stays opaque; this is only the submit's own flag.
    pub fn starts_with_snapshot(&self) -> bool {
        self.snaps.first().copied().unwrap_or(false)
    }

    /// Whether this log would tell a joiner nothing: complete, and holding no op. A save
    /// leaves such logs behind for scopes it emptied.
    pub fn is_idle(&self) -> bool {
        self.complete && self.ops.is_empty()
    }

    /// The ops from the newest retained snapshot ordered after `after` on, when there is one.
    /// A joiner can start from that snapshot whatever came before it.
    pub fn ops_from_snapshot_after(&self, after: u64) -> Option<&[serde_json::Value]> {
        let at = self.seqs.iter().zip(&self.snaps).rposition(|(seq, snap)| *snap && *seq > after)?;
        Some(&self.ops[at..])
    }

    /// Whether the op ordered at `seq` is retained here and is a checkpoint snapshot.
    fn snapshot_at(&self, seq: u64) -> bool {
        self.seqs.iter().zip(&self.snaps).any(|(s, snap)| *s == seq && *snap)
    }

    /// Drop the operations a save has baked into the file.
    ///
    /// Everything ordered at or before `seq` is now in the saved file, so
    /// replaying it to a joiner who loads that file would apply it a second
    /// time. Only the operations after the save are kept.
    ///
    /// A log that now starts at a retained snapshot is complete again, whatever was lost
    /// before: a joiner starts from that snapshot, which a save only follows when nothing was
    /// ordered between it being taken and being ordered.
    fn drop_through(&mut self, seq: u64) {
        self.keep(|op_seq, _, _| op_seq > seq);
        if self.starts_with_snapshot() {
            self.complete = true;
        }
    }

    /// Drop the snapshots that are not the first op. Every op they cover is still retained
    /// (the first op, then the edits after it), so only a save could make them useful, and a
    /// newer snapshot replaces them for that. Returns the bytes freed.
    fn drop_later_snapshots(&mut self) -> usize {
        let before = self.bytes;
        self.keep(|_, snap, index| !snap || index == 0);
        before - self.bytes
    }

    /// The bytes [`TextLog::drop_later_snapshots`] would free.
    fn later_snapshot_bytes(&self) -> usize {
        self.ops.iter().zip(&self.snaps).skip(1).filter(|(_, snap)| **snap).map(|(op, _)| value_bytes(op)).sum()
    }

    /// Keep the ops `keep(seq, is_snapshot, index)` says to, recounting the bytes.
    fn keep(&mut self, keep: impl Fn(u64, bool, usize) -> bool) {
        let (mut ops, mut seqs, mut snaps) = (Vec::new(), Vec::new(), Vec::new());
        let (mut bytes, mut snap_bytes) = (0, 0);
        for (index, ((op, op_seq), snap)) in self.ops.drain(..).zip(self.seqs.drain(..)).zip(self.snaps.drain(..)).enumerate() {
            if keep(op_seq, snap, index) {
                let size = value_bytes(&op);
                bytes += size;
                if snap {
                    snap_bytes += size;
                }
                ops.push(op);
                seqs.push(op_seq);
                snaps.push(snap);
            }
        }
        (self.ops, self.seqs, self.snaps, self.bytes, self.snap_bytes) = (ops, seqs, snaps, bytes, snap_bytes);
    }

    fn clear(&mut self) {
        self.ops.clear();
        self.seqs.clear();
        self.snaps.clear();
        self.bytes = 0;
        self.snap_bytes = 0;
    }
}

/// Whether a submit may be ordered: every op in a `crdt.*` payload that carries an `ops` list
/// must be base64 of a yrs update that decodes with sane ids ([`craft_collab::update_is_sound`],
/// under `catch_unwind`). A crafted op would otherwise be ordered, replayed to every joiner and
/// abort each browser replica that decodes it (a yrs panic aborts on wasm32).
///
/// Fails closed: it does not depend on the room's replica schema, because the clients that
/// matter (WordCraft-web, the live worker, GridCraft) join without naming one. That is safe
/// because the only `crdt.*` payload in the code base is [`craft_collab::CRDT_TEXT`], whose
/// `ops` are yrs updates by definition; a `crdt.*` payload without an `ops` list, and every
/// other command, is let through unread.
#[must_use]
pub fn crdt_ops_sound(command: &str, params: &serde_json::Value) -> bool {
    if !is_crdt_command(command) {
        return true;
    }
    // An `ops` that is not a list is refused too: a client cannot read it either, but the
    // relay would order and retain it.
    let Some(ops) = params.get("ops") else {
        return true;
    };
    let Some(ops) = ops.as_array() else {
        return false;
    };
    ops.iter().all(|op| op.as_str().and_then(|t| craft_collab::update_from_wire(t).ok()).is_some_and(|bytes| craft_collab::update_is_sound(&bytes)))
}

/// Whether an op of a `crdt.*` payload writes more blocks than a check takes: past
/// [`craft_collab::MAX_OP_BLOCKS`], or [`craft_collab::MAX_STATE_BLOCKS`] for a checkpoint
/// snapshot (`snap`, ordered only from the document service). Asked before
/// [`crdt_ops_sound`], which decodes, and answered by counting, so a 16 MiB op of two-byte
/// blocks is refused as too large without listing them.
#[must_use]
pub fn crdt_ops_too_large(command: &str, params: &serde_json::Value) -> bool {
    if !is_crdt_command(command) {
        return false;
    }
    let snap = params.get("snap").and_then(serde_json::Value::as_bool).unwrap_or(false);
    let cap = if snap { craft_collab::MAX_STATE_BLOCKS } else { craft_collab::MAX_OP_BLOCKS };
    let Some(ops) = params.get("ops").and_then(serde_json::Value::as_array) else {
        return false;
    };
    ops.iter()
        .filter_map(|op| op.as_str().and_then(|t| craft_collab::update_from_wire(t).ok()))
        .any(|bytes| craft_collab::update_exceeds_blocks(&bytes, cap))
}

/// Commands whose payload is a CRDT operation. They never take a region lock.
#[must_use]
pub fn is_crdt_command(command: &str) -> bool {
    command.starts_with("crdt.")
}

/// One document.
///
/// The sequence is NOT assigned here. It comes from an `INCR` against the
/// shared Valkey, so it survives a relay restart and stays unique across
/// instances. A counter living in this struct would reset to 1 on restart, and
/// every connected client would then read the next op as a replay and silently
/// drop it.
#[derive(Default)]
pub struct Room {
    /// Highest sequence this relay has recorded.
    seq: u64,
    /// Recent ops, oldest first, capped at [`HISTORY`].
    history: Vec<Op>,
    /// Sequence of `history[0]`, so a resync knows how far back it can reach.
    first_in_history: u64,
    /// The sequence the saved file reflects, learned from a client's save.
    ///
    /// A joiner loads the file at this version, so it is the baseline the relay
    /// catches a joiner up from: the file plus every op after this is the
    /// current document. Zero until the first save, which is correct, because
    /// before any save the file a joiner loads is the original.
    saved_seq: u64,
    peers: Vec<Peer>,
    /// peer id -> how many live connections hold it.
    ///
    /// A client that reconnects reuses its token, so the same peer id opens a
    /// second socket before the first is reaped. Keyed on the peer id rather
    /// than the socket, a peer stays in the room while any connection holds it,
    /// and the old socket's disconnect cannot evict the live one. Each connection is named
    /// (the relay uses the socket id), so a leave from a connection the room does not hold
    /// for that peer, a stale one or a repeated one, changes nothing.
    conns: HashMap<String, HashSet<String>>,
    /// Names [`Room::join`] makes up for callers that do not name the connection.
    #[cfg(test)]
    unnamed: u64,
    /// scope -> holder.
    locks: HashMap<String, String>,
    /// Bytes of `params` currently held in [`Room::history`].
    history_bytes: usize,
    /// scope -> the CRDT operations a joining peer needs.
    texts: HashMap<String, TextLog>,
    /// Bytes of `ops` currently held across every [`Room::texts`] entry, kept so
    /// [`Room::retain_text`] can enforce [`TOTAL_TEXT_BYTES`] without summing every
    /// scope on each submit.
    text_bytes: usize,
    /// peer -> kind -> the newest value that peer sent, with its size in bytes.
    ephemeral: HashMap<String, HashMap<String, (serde_json::Value, usize)>>,
    /// The newest `saved` marker from anyone, `(peer, value)`. Kept apart from
    /// [`Room::ephemeral`] because it says which file version is the join baseline, and that
    /// stays true after the peer that saved has left.
    saved: Option<(String, serde_json::Value)>,
    /// Per-scope retained-text cap. `None` means [`TEXT_BYTES`].
    text_cap: Option<usize>,
    /// The newest checkpoint snapshot that was ordered but not retained because it is larger
    /// than the cap, `(seq, bytes)`, so the save report for it is refused as permanent.
    oversized_snapshot: Option<(u64, usize)>,
    /// The part of [`Room::text_bytes`] that is checkpoint snapshots, across every scope.
    snap_bytes: usize,
    /// The sequence the document was already at when this room was made, learned from the bus
    /// on the first [`Room::observe_seq`]. `None` until then.
    ///
    /// Above zero means the history before it lived in a room this process no longer has (a
    /// relay restart, or a room dropped after its grace period): the ops, the snapshot and the
    /// saved marker are gone, and the saved file is not a starting point for this room.
    inherited: Option<u64>,
    /// Bumped each time the room empties, so a timer that would drop it after the grace period
    /// can tell whether it emptied again since (see [`Room::idle_mark`]).
    idle: u64,
    /// The replica schema the first join that named one named (`"wordcraft/1"`), kept while the
    /// room lives. See [`Room::check_schema`].
    schema: Option<String>,
    /// A step's op was ordered in this room while it lived ([`Room::check_step_content`]).
    stepped: bool,
    /// connection -> its peer id and its part in exclusive steps ([`crate::steps::StepMember`]),
    /// from that connection's handshake. Kept per connection, so an older connection of the
    /// same peer is judged too; gone with the connection.
    step_members: HashMap<String, (String, crate::steps::StepMember)>,
    /// connection -> the full replica schema string it named (`"wordcraft/2_x3"`), when it
    /// named one. Steps need every editor and the saver to name the identical string; the join
    /// lets in a bare family beside a build (see [`Room::check_schema`]). Gone with the connection.
    conn_schemas: HashMap<String, String>,
    /// The step grant this room holds, if any: who, under which token, and what it staged.
    /// The bus is the authority on the lease; this is what only this relay knows about it.
    step: Option<crate::steps::StepGrant>,
    /// peer id -> when its first step request in a row was refused (another step ran), and when
    /// it last asked or last saw a step end. The queue of design 12.2: the step goes to the
    /// waiter refused first ([`Room::step_queue_ahead`]), and a grant logs how long it waited.
    step_waits: HashMap<String, (std::time::Instant, std::time::Instant)>,
    /// When the last step grant ended: a waiter's claim window runs from here or from its last
    /// request, whichever is later ([`crate::steps::STEP_CLAIM_WINDOW`]).
    step_released: Option<std::time::Instant>,
}

/// The ephemeral kind that records a save: `{seq, etag}`.
pub const SAVED_KIND: &str = "saved";

/// Largest `saved` payload the relay keeps.
pub const SAVED_MAX_BYTES: usize = 1024;

impl Room {
    /// A room whose retained CRDT text may reach `cap` bytes per scope.
    ///
    /// The room-wide budget is [`TOTAL_TEXT_BYTES`], or `cap` if that is larger, so a cap above
    /// the default is not defeated by the total.
    pub fn with_text_cap(cap: usize) -> Room {
        Room { text_cap: Some(cap), ..Room::default() }
    }

    fn scope_cap(&self) -> usize {
        self.text_cap.unwrap_or(TEXT_BYTES)
    }

    fn total_cap(&self) -> usize {
        TOTAL_TEXT_BYTES.max(self.scope_cap())
    }

    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Raise the recorded sequence to a high-water mark learned from the bus.
    ///
    /// An in-memory room starts at sequence zero. When a relay restarts, or the
    /// last peer left and the room was dropped, the Valkey counter still holds
    /// where the document actually was. Seeding from it on join stops a reopened
    /// document from handing out sequence numbers the clients have already seen,
    /// which is what made a reopen replay or stall edits.
    pub fn observe_seq(&mut self, seq: u64) {
        if self.inherited.is_none() {
            // A submit can reach a new room before the join that reads the bus does; what it
            // recorded is this room's own, so the inherited history ends just before it.
            let before = self.history.first().map_or(seq, |op| op.seq.saturating_sub(1));
            self.inherited = Some(seq.min(before));
        }
        self.seq = self.seq.max(seq);
    }

    /// Raise the room to `seq` after the bus counter was raised by a rejoin (R2), and say
    /// whether that lifted it.
    ///
    /// Every raise past the room's sequence is a lift: whatever the room holds (its own ops, or
    /// only the sequence its members joined at) cannot be replayed across the jump. The room is
    /// then treated as one whose history was lost at `seq`: [`Room::history_lost`] holds until a
    /// save or a snapshot ordered after the lift, and every joiner below `seq` gets the retained
    /// text. A raise that does not pass the room's sequence is an ordinary
    /// [`Room::observe_seq`], and `false`.
    pub fn lift_seq(&mut self, seq: u64) -> bool {
        if seq > self.seq {
            self.inherited = Some(seq);
            self.seq = seq;
            return true;
        }
        self.observe_seq(seq);
        false
    }

    /// The sequence this room's own history starts after. See [`Room::inherited`] field.
    pub fn inherited(&self) -> u64 {
        self.inherited.unwrap_or(0)
    }

    /// Whether this room began past history it does not hold and nothing since has replaced it.
    ///
    /// True when the room inherited a sequence above zero, no save has been accepted since,
    /// and no snapshot has been ordered since: a joiner then has nothing to start from that
    /// agrees with the replicas still running, and the file is behind them with other item
    /// identities. A checkpoint by a replica that held the document before clears it.
    pub fn history_lost(&self) -> bool {
        let inherited = self.inherited();
        inherited > 0 && self.saved_seq < inherited && !self.texts.values().any(|log| log.ops_from_snapshot_after(inherited).is_some())
    }

    /// The catch-up for a joiner whose baseline predates this room's own history: per scope,
    /// the ops from the newest snapshot ordered in this room on. Empty when there is none.
    pub fn texts_from_snapshot(&self) -> Vec<(String, Vec<serde_json::Value>)> {
        let inherited = self.inherited();
        let mut out: Vec<(String, Vec<serde_json::Value>)> =
            self.texts.iter().filter_map(|(scope, log)| log.ops_from_snapshot_after(inherited).map(|ops| (scope.clone(), ops.to_vec()))).collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    /// Note that the room just emptied. Returns the mark a grace timer checks with
    /// [`Room::still_idle`] before it drops the room.
    pub fn idle_mark(&mut self) -> u64 {
        self.idle += 1;
        self.idle
    }

    /// Whether the room is empty and has not emptied again since `mark` was taken.
    pub fn still_idle(&self, mark: u64) -> bool {
        self.is_empty() && self.idle == mark
    }

    pub fn peers(&self) -> &[Peer] {
        &self.peers
    }

    pub fn is_empty(&self) -> bool {
        self.peers.is_empty()
    }

    /// Who holds a scope, as this relay last saw it.
    ///
    /// The authority is the bus, since another instance can grant a lock this
    /// relay never saw. This mirror exists only so [`Room::submit`] can refuse
    /// an edit without a round trip per keystroke.
    pub fn holder_of(&self, scope: &str) -> Option<&str> {
        self.locks.get(scope).map(String::as_str)
    }

    /// Add a peer, or a second connection for one already here.
    ///
    /// A reconnect opens a new socket under the same peer id before the old one
    /// is reaped. That counts as a second connection rather than a replacement,
    /// so the peer survives the old socket's later disconnect. The roster entry
    /// is refreshed to the newest connection's display and edit right.
    #[cfg(test)]
    pub fn join(&mut self, peer: Peer) -> Result<(), Refusal> {
        self.unnamed += 1;
        let conn = format!("#{}", self.unnamed);
        self.join_as(peer, &conn)
    }

    /// Whether a join naming replica schema `schema` may enter: one naming none always may (a
    /// client from before the field, or the production document worker) and pins nothing; one
    /// naming another schema FAMILY than the room is pinned to is refused (see
    /// [`craft_collab::shadow::family`]), so two apps' (or two versions') updates never mix in
    /// one room. Within the family, when both the pinned string and the asked one name a live
    /// build (`deckcraft/4_d1mn1`: the part after the family), the whole strings must match: a
    /// `deckcraft/4_d1fix4` peer in a `d1mn1` room would rewrite comments without their ids and
    /// mentions. A bare family (`wordcraft/2`) on either side still matches by family, so a
    /// client that names no build keeps working until it is rebuilt. Pinning is
    /// [`Room::pin_schema`], once the join went through.
    ///
    /// A join that names none, or the bare family, is admitted in a strict room too (review
    /// C-1, I-2): keeping everyone able to type and the room saved matters more than steps. It
    /// costs steps only: [`Room::step_reason`] turns them off with `old_peer` while such a peer
    /// is in the room (step design 2.5, 14, 15: the absence of the capability marks an old
    /// editor), and never grants one to a peer that is not step-capable on the identical full
    /// schema.
    pub fn check_schema(&self, schema: Option<&str>) -> Result<(), Refusal> {
        use craft_collab::shadow::family;
        // A name longer than its family names a live build (`_d1mn1` in `deckcraft/4_d1mn1`).
        let names_build = |s: &str| family(s) != s;
        match (schema, &self.schema) {
            (Some(asked), Some(pinned)) if family(asked) != family(pinned) => Err(Refusal::Schema { pinned: pinned.clone() }),
            (Some(asked), Some(pinned)) if names_build(asked) && names_build(pinned) && asked != pinned => {
                Err(Refusal::Build { pinned: pinned.clone() })
            }
            _ => Ok(()),
        }
    }

    /// Pin the room to `schema` if it is not pinned yet. A join naming none pins nothing.
    pub fn pin_schema(&mut self, schema: Option<&str>) {
        if let (Some(schema), None) = (schema, &self.schema) {
            self.schema = Some(schema.to_owned());
        }
    }

    /// Record the full schema string connection `conn` named, if it named one.
    pub fn set_conn_schema(&mut self, conn: &str, schema: Option<&str>) {
        match schema {
            Some(s) => self.conn_schemas.insert(conn.to_owned(), s.to_owned()),
            None => self.conn_schemas.remove(conn),
        };
    }

    /// The replica schema the room is pinned to, if any.
    pub fn schema(&self) -> Option<&str> {
        self.schema.as_deref()
    }

    /// [`Room::join`] by the connection named `conn`, which [`Room::leave_as`] names again.
    pub fn join_as(&mut self, peer: Peer, conn: &str) -> Result<(), Refusal> {
        let already = self.peers.iter().any(|p| p.peer == peer.peer);
        if !already && self.peers.len() >= MAX_PEERS {
            return Err(Refusal::Full);
        }
        if !already && self.peers.iter().filter(|p| p.uid == peer.uid).count() >= MAX_PEERS_PER_UID {
            return Err(Refusal::FullForUser);
        }
        self.conns.entry(peer.peer.clone()).or_default().insert(conn.to_owned());
        self.peers.retain(|p| p.peer != peer.peer);
        self.peers.push(peer);
        Ok(())
    }

    /// The CRDT operations a joining peer needs, per scope.
    pub fn texts(&self) -> &HashMap<String, TextLog> {
        &self.texts
    }

    /// Every peer's newest latest-wins values, for a joining peer.
    ///
    /// Flattened to `(peer, kind, value)` so a caller emits one message each without walking
    /// two maps.
    pub fn ephemeral(&self) -> Vec<(String, String, serde_json::Value)> {
        let mut out: Vec<(String, String, serde_json::Value)> = self
            .ephemeral
            .iter()
            .flat_map(|(peer, kinds)| kinds.iter().map(move |(kind, (value, _))| (peer.clone(), kind.clone(), value.clone())))
            .collect();
        if let Some((peer, value)) = &self.saved {
            out.push((peer.clone(), SAVED_KIND.to_owned(), value.clone()));
        }
        // Sorted so a join payload does not depend on hash order, which makes it testable.
        out.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        out
    }

    /// Record a `saved` marker. Returns whether it was accepted.
    ///
    /// The payload must be `{seq: u64, etag: string}` and at most [`SAVED_MAX_BYTES`]. A `seq`
    /// lower than the stored one is ignored, so a late or replayed marker cannot move the
    /// baseline back.
    pub fn remember_saved(&mut self, peer_id: &str, value: serde_json::Value) -> bool {
        let Some(seq) = value.get("seq").and_then(serde_json::Value::as_u64) else { return false };
        if !value.get("etag").is_some_and(serde_json::Value::is_string) || value_bytes(&value) > SAVED_MAX_BYTES {
            return false;
        }
        let stored = self.saved.as_ref().and_then(|(_, v)| v.get("seq")).and_then(serde_json::Value::as_u64);
        if stored.is_some_and(|stored| seq < stored) {
            return false;
        }
        self.saved = Some((peer_id.to_owned(), value));
        true
    }

    /// Record one peer's newest value for one kind.
    ///
    /// Latest wins, so the previous value is simply replaced. A peer past
    /// [`MAX_EPHEMERAL_KINDS`] is refused, because kind names are the peer's own and an
    /// unbounded set is a way to grow the room. So is a value past [`EPHEMERAL_VALUE_BYTES`],
    /// or one that would take the peer past [`EPHEMERAL_PEER_BYTES`] across its kinds: this is
    /// open to read-only peers, so it is bounded on its own.
    pub fn remember_ephemeral(&mut self, peer_id: &str, kind: &str, value: serde_json::Value) -> Result<(), Refusal> {
        let bytes = value_bytes(&value);
        if bytes > EPHEMERAL_VALUE_BYTES {
            return Err(Refusal::TooLarge { bytes });
        }
        if kind == SAVED_KIND {
            self.remember_saved(peer_id, value);
            return Ok(());
        }
        let kinds = self.ephemeral.entry(peer_id.to_owned()).or_default();
        if !kinds.contains_key(kind) && kinds.len() >= MAX_EPHEMERAL_KINDS {
            return Err(Refusal::TooLarge { bytes });
        }
        let others: usize = kinds.iter().filter(|(k, _)| k.as_str() != kind).map(|(_, (_, size))| size).sum();
        if others + bytes > EPHEMERAL_PEER_BYTES {
            return Err(Refusal::TooLarge { bytes });
        }
        kinds.insert(kind.to_owned(), (value, bytes));
        Ok(())
    }

    /// Drop one of a peer's connections, and everything it held once the last
    /// one goes.
    ///
    /// Releasing on disconnect is the whole reason a lock is safe to take. A
    /// lock that outlived its holder would wedge the region until a restart. But
    /// a peer with a live reconnect still holds its scope, so the roster entry,
    /// its ephemeral state and its locks are released only when the last
    /// connection leaves. An old socket's disconnect decrements the count and
    /// returns nothing.
    #[cfg(test)]
    pub fn leave(&mut self, peer_id: &str) -> Vec<String> {
        let conn = self.conns.get(peer_id).and_then(|conns| conns.iter().next().cloned());
        match conn {
            Some(conn) => self.leave_as(peer_id, &conn).map(|left| left.dropped).unwrap_or_default(),
            None => self.release(peer_id),
        }
    }

    /// Drop the connection `conn` of `peer_id`.
    ///
    /// `None` when the room holds no such connection for that peer: a socket that was
    /// replaced and only now timed out, or one that already left. Nothing changes then, and
    /// nobody should be told the peer left. Otherwise what was released, and whether the
    /// peer is gone from the room (its last connection left).
    pub fn leave_as(&mut self, peer_id: &str, conn: &str) -> Option<Left> {
        let conns = self.conns.get_mut(peer_id)?;
        if !conns.remove(conn) {
            return None;
        }
        self.step_members.remove(conn);
        self.conn_schemas.remove(conn);
        if !conns.is_empty() {
            return Some(Left { dropped: Vec::new(), gone: false });
        }
        self.conns.remove(peer_id);
        Some(Left { dropped: self.release(peer_id), gone: true })
    }

    /// Whether `conn` is still one of this peer's connections in the room: false once it left
    /// or was replaced. A lock is recorded only for a connection that passes this, so a peer
    /// that is gone is never left as a holder.
    pub fn has_conn(&self, peer_id: &str, conn: &str) -> bool {
        self.conns.get(peer_id).is_some_and(|conns| conns.contains(conn))
    }

    /// Remove a peer and everything it held. Returns the scopes it held.
    fn release(&mut self, peer_id: &str) -> Vec<String> {
        self.peers.retain(|p| p.peer != peer_id);
        let gone: Vec<String> = self.step_members.iter().filter(|(_, (peer, _))| peer == peer_id).map(|(c, _)| c.clone()).collect();
        for conn in gone {
            self.conn_schemas.remove(&conn);
        }
        self.step_members.retain(|_, (peer, _)| peer != peer_id);
        self.step_waits.remove(peer_id);
        // Their camera and selection go with them. A marker left behind would show somebody
        // looking at a part they are no longer in.
        self.ephemeral.remove(peer_id);
        let dropped: Vec<String> = self.locks.iter().filter(|(_, holder)| holder.as_str() == peer_id).map(|(scope, _)| scope.clone()).collect();
        for scope in &dropped {
            self.locks.remove(scope);
        }
        dropped
    }

    /// Order an edit, or refuse it.
    ///
    /// A scope held by another peer refuses. A scope held by this peer, or held
    /// by nobody, proceeds. The optimistic case is deliberate: requiring a lock
    /// before every edit would make typing wait for a round trip.
    ///
    /// Commands named `crdt.*` never take a lock. Their payload merges, so a
    /// region lock would only serialize what the CRDT is meant to combine. A
    /// scope on those commands is stripped so a buggy client cannot lock a
    /// paragraph by accident.
    /// Whether [`Room::submit`] would take a CRDT op of `bytes` of params from this peer. The
    /// relay asks before it tries the op on its shadow copy, so the copy never keeps an op the
    /// room then refuses (a CRDT op is refused for nothing else: scope locks do not apply).
    pub fn precheck(&self, may_edit: bool, command: &str, bytes: usize) -> Result<(), Refusal> {
        if !may_edit {
            return Err(Refusal::ReadOnly);
        }
        // A CRDT op may be a checkpoint snapshot, which the rooms retain up to the text cap.
        let limit = if is_crdt_command(command) { HISTORY_BYTES.max(self.scope_cap()) } else { HISTORY_BYTES };
        if bytes > limit { Err(Refusal::TooLarge { bytes }) } else { Ok(()) }
    }

    pub fn submit(&mut self, seq: u64, s: Submission) -> Result<Op, Refusal> {
        let bytes = value_bytes(&s.params);
        self.precheck(s.may_edit, &s.command, bytes)?;
        let scope = if is_crdt_command(&s.command) { None } else { s.scope };
        if let Some(scope) = &scope
            && let Some(holder) = self.locks.get(scope)
            && holder != &s.peer_id
        {
            return Err(Refusal::Locked { holder: holder.clone() });
        }

        self.seq = self.seq.max(seq);
        let op = Op { seq, origin: s.peer_id, local: s.local, command: s.command, params: s.params, scope, step: None };

        self.retain_text(&op);

        self.history.push(op.clone());
        self.history_bytes += bytes;
        // Both bounds, because either alone leaves the other unbounded: many tiny ops fill the
        // count, and one large op fills the budget.
        while self.history.len() > HISTORY || (self.history_bytes > HISTORY_BYTES && self.history.len() > 1) {
            let gone = self.history.remove(0);
            self.history_bytes = self.history_bytes.saturating_sub(value_bytes(&gone.params));
        }
        // Read from the log itself. Incrementing a mirror assumed the local history was
        // contiguous, and two submits racing for the room lock push out of sequence order.
        self.first_in_history = self.history.first().map_or(0, |op| op.seq);

        Ok(op)
    }

    /// Keep a CRDT operation for a peer that has not joined yet.
    ///
    /// The op history exists to fill a gap in the sequence and is evicted by age. These are
    /// what a joining peer is replayed, so they are kept per scope and survive that eviction.
    /// A scope past [`TEXT_BYTES`], or a document past [`TOTAL_TEXT_BYTES`] across every scope,
    /// is marked incomplete, which is what lets a joiner be told the text cannot be rebuilt
    /// instead of being handed a partial replay.
    fn retain_text(&mut self, op: &Op) {
        if !is_crdt_command(&op.command) {
            return;
        }
        let Some(scope) = op.params.get("scope").and_then(serde_json::Value::as_str) else {
            return;
        };
        // Flattened, one entry per operation. A payload carries a batch, and keeping the
        // batches nested would hand a joining peer an array of arrays that cannot decode as
        // the operation list it expects.
        let Some(ops) = op.params.get("ops").and_then(serde_json::Value::as_array) else {
            return;
        };
        let bytes: usize = ops.iter().map(value_bytes).sum();
        // A fresh scope past the cap is dropped rather than retained. The edit
        // still orders and broadcasts through the op history; what is refused is
        // only the per-scope replay buffer, so a room cannot be grown without
        // limit by inventing scope names.
        if !self.texts.contains_key(scope) && self.texts.len() >= MAX_SCOPES {
            return;
        }
        let (cap, total) = (self.scope_cap(), self.total_cap());
        // A snapshot submit carries one full state; its flag marks that op, not the batch.
        let snap = op.params.get("snap").and_then(serde_json::Value::as_bool).unwrap_or(false);
        let log = self.texts.entry(scope.to_owned()).or_insert_with(|| TextLog { complete: true, ..TextLog::default() });
        if snap {
            // A scope keeps at most two snapshots: the one it starts from after a save, and the
            // newest, which the next save would start from. The room keeps at most two caps of
            // them, so snapshots in many scopes cannot add up either.
            // The older unsaved ones are dropped only once this one is known to be retained, so
            // a refused snapshot never costs the scope the one a pending save needs.
            if bytes > cap || self.snap_bytes - log.later_snapshot_bytes() + bytes > cap.saturating_mul(2) {
                // Not retained, and nothing else is lost: the snapshot holds only what the ops
                // before it already carry. The save report for it is refused as permanent.
                self.oversized_snapshot = Some((op.seq, bytes));
                return;
            }
            let freed = log.drop_later_snapshots();
            self.text_bytes -= freed;
            self.snap_bytes -= freed;
            log.snap_bytes += bytes;
            self.snap_bytes += bytes;
        } else if (log.bytes - log.snap_bytes) + bytes > cap || (self.text_bytes - self.snap_bytes) + bytes > total {
            // Both bounds on edits, because either alone leaves the other kind of growth
            // unbounded: one scope filled past its own cap, or many scopes each under it but
            // summing past what the room as a whole may hold. Snapshots are not counted here;
            // they have their own bound above.
            //
            // Dropping the oldest would leave a replay that cannot be applied, because later
            // operations anchor on characters the dropped ones created. Saying so is the only
            // honest answer, until a save starts the scope at a snapshot again.
            log.complete = false;
            self.text_bytes -= log.bytes;
            self.snap_bytes -= log.snap_bytes;
            log.clear();
            return;
        }
        log.ops.extend(ops.iter().cloned());
        // Every op in one submit shares that submit's sequence, which is what a
        // save checkpoint later compares against.
        log.seqs.extend(std::iter::repeat_n(op.seq, ops.len()));
        log.snaps.extend((0..ops.len()).map(|i| snap && i == 0));
        log.bytes += bytes;
        self.text_bytes += bytes;
    }

    /// Note that the document has been saved up to `seq`.
    ///
    /// Accepted only when the retained op ordered at `seq + 1` is a checkpoint snapshot. A
    /// joiner then starts from that snapshot, so dropping everything at or below `seq` loses
    /// nothing. Any other report is refused and the log is kept whole: a joiner seeding a file
    /// the room has edited would hold different items from the live replicas and diverge.
    ///
    /// Because the snapshot has to be retained, `seq` is always below [`Room::seq`], and a
    /// report at or below an earlier save finds its snapshot already dropped and is refused,
    /// so `saved_seq` only moves forward.
    pub fn checkpoint(&mut self, seq: u64) -> Result<(), Refusal> {
        let snapshot_next = seq.checked_add(1).is_some_and(|next| self.texts.values().any(|log| log.snapshot_at(next)));
        if !snapshot_next {
            return Err(match self.oversized_snapshot {
                Some((at, bytes)) if seq.checked_add(1) == Some(at) => Refusal::TooLargeToRetain { bytes },
                _ => Refusal::NotACheckpoint { seq },
            });
        }
        self.saved_seq = self.saved_seq.max(seq);
        for log in self.texts.values_mut() {
            log.drop_through(seq);
        }
        // Recomputed rather than tracked through the drop, because `drop_through` already
        // walks every surviving op to rebuild `bytes`; summing here is the same cost repeated
        // once per save, not once per op, and cannot drift from what the scopes actually hold.
        self.text_bytes = self.texts.values().map(|log| log.bytes).sum();
        self.snap_bytes = self.texts.values().map(|log| log.snap_bytes).sum();
        Ok(())
    }

    /// The sequence the saved file reflects. See [`Room::saved_seq`] field.
    ///
    /// The relay joins a peer at this baseline and replays every op after it, so
    /// the peer's file load plus the replay is the current document.
    pub fn saved_seq(&self) -> u64 {
        self.saved_seq
    }

    /// Record a grant the bus already made.
    ///
    /// Arbitration happens in Valkey with `SET NX`, because two relay instances
    /// deciding locally would both say yes to the same scope. This table is the
    /// local mirror, kept so a join payload can list current holders without a
    /// round trip per scope.
    pub fn record_lock(&mut self, peer_id: &str, scope: String) {
        self.locks.insert(scope, peer_id.to_owned());
    }

    /// Note that somebody else holds a scope, learned from a refusal.
    pub fn record_holder(&mut self, scope: String, holder: String) {
        self.locks.insert(scope, holder);
    }

    /// Drop a mirrored holder with no peer to match against.
    ///
    /// For when the bus has already confirmed the scope is actually free: a holder's lease
    /// lapsed in Valkey on its own (a crash with no clean unlock), and nothing told this
    /// mirror. Unlike [`Room::unlock`], there is no releasing peer here, because the one who
    /// held it is already gone; the caller already checked the bus itself before reaching for
    /// this.
    pub fn forget_lock(&mut self, scope: &str) {
        self.locks.remove(scope);
    }

    /// Release a scope, but only if this peer holds it.
    ///
    /// Returns whether anything changed, so the caller only broadcasts a real
    /// release. Silently ignoring somebody else's lock is the safe reading of
    /// an unlock for a scope you do not hold.
    pub fn unlock(&mut self, peer_id: &str, scope: &str) -> bool {
        match self.locks.get(scope) {
            Some(holder) if holder == peer_id => {
                self.locks.remove(scope);
                true
            }
            _ => false,
        }
    }

    /// Record the part in steps of connection `conn` of `peer_id`, from its handshake.
    pub fn set_step_member(&mut self, peer_id: &str, conn: &str, member: crate::steps::StepMember) {
        self.step_members.insert(conn.to_owned(), (peer_id.to_owned(), member));
    }

    /// Why this room takes no steps now, or `None` when it does (see
    /// [`crate::steps::room_reason`]). Every connection of every member counts, so a peer is
    /// judged by its oldest build; in a strict room a member that named no schema counts as an
    /// older editor (a no-schema saver is no saver), and so does everybody when the editors and
    /// the saver do not all name the identical full schema string (`wordcraft/2_x3` against
    /// `wordcraft/2_x4`): a family-only match is admitted but takes no steps (review I-2).
    ///
    /// `old_peer` therefore also names a different-format editor or saver (a worker on `_x4`
    /// beside `_x3` editors): the user text for `old_peer` ("reload") does not fit when the odd
    /// one out is the saver; the WordCraft text table should say so (the wire is unchanged).
    ///
    /// Precedence: switched off, then no saver, then an older or different-format peer
    /// (`old_peer`). So a room whose only saver names no schema reads `no_saver`, and one
    /// with a step-capable saver and a no-schema or other-format editor reads `old_peer`.
    pub fn step_reason(&self, on: bool) -> Option<&'static str> {
        let strict = self.schema.as_deref().is_some_and(crate::steps::is_strict_schema);
        let judged = |m: &crate::steps::StepMember| {
            if strict && !m.schema { crate::steps::StepMember { steps: false, saver: false, ..*m } } else { *m }
        };
        let mut members: Vec<(bool, crate::steps::StepMember)> = Vec::new();
        // The full schema strings of the editors and the saver, from every connection.
        let mut named: Vec<&str> = Vec::new();
        for p in &self.peers {
            let before = members.len();
            for (conn, (peer, m)) in &self.step_members {
                if *peer != p.peer {
                    continue;
                }
                members.push((p.may_edit, judged(m)));
                if ((p.may_edit && !m.service) || m.saver)
                    && let Some(s) = self.conn_schemas.get(conn)
                {
                    named.push(s);
                }
            }
            if members.len() == before {
                members.push((p.may_edit, judged(&crate::steps::StepMember::default())));
            }
        }
        let reason = crate::steps::room_reason(on, members.iter().map(|(may_edit, m)| (*may_edit, m)));
        if reason.is_none() && strict && named.iter().any(|s| *s != named[0]) {
            return Some(craft_collab::proto::REASON_OLD_PEER);
        }
        reason
    }

    /// Editors in the room other than `peer` (who a step by `peer` pauses).
    pub fn other_editors(&self, peer: &str) -> usize {
        let service = |p: &str| self.step_members.values().any(|(who, m)| who == p && m.service);
        self.peers.iter().filter(|p| p.may_edit && p.peer != peer && !service(&p.peer)).count()
    }

    /// The step grant this room holds.
    pub fn step(&self) -> Option<&crate::steps::StepGrant> {
        self.step.as_ref()
    }

    pub fn step_mut(&mut self) -> Option<&mut crate::steps::StepGrant> {
        self.step.as_mut()
    }

    /// Record a new step grant (the bus granted it), and hand back the one it replaces, if any
    /// (its lease ran out on the bus before this relay's timer, or its holder asked again).
    pub fn begin_step(&mut self, grant: crate::steps::StepGrant) -> Option<crate::steps::StepGrant> {
        self.step_waits.remove(&grant.holder);
        self.locks.insert(craft_collab::proto::STEP_SCOPE.to_owned(), grant.holder.clone());
        self.step.replace(grant)
    }

    /// End the step grant under `token` (any, when `None`) held by `peer` (anyone, when `None`):
    /// its staged parts go with it, and the mirror forgets the holder.
    pub fn end_step(&mut self, peer: Option<&str>, token: Option<u64>) -> Option<crate::steps::StepGrant> {
        let ends = self.step.as_ref().is_some_and(|g| peer.is_none_or(|p| g.holder == p) && token.is_none_or(|t| g.token == t));
        if !ends {
            return None;
        }
        let grant = self.step.take()?;
        if self.locks.get(craft_collab::proto::STEP_SCOPE).is_some_and(|h| *h == grant.holder) {
            self.locks.remove(craft_collab::proto::STEP_SCOPE);
        }
        // Every waiter's claim window starts again, now that the step is free.
        self.step_released = Some(std::time::Instant::now());
        Some(grant)
    }

    /// A step request from `peer` was refused because another step runs or another waiter is
    /// ahead: remember when its wait began (the first refusal in a row) and that it asked now.
    pub fn note_step_wait(&mut self, peer: &str, now: std::time::Instant) {
        self.step_waits.entry(peer.to_owned()).or_insert((now, now)).1 = now;
    }

    /// The waiter a step request from `peer` must let go first (design 12.2, in order): the one
    /// refused earliest, when that is not `peer`; and, while no step runs, how long until that
    /// waiter's claim lapses (the asker asks again then).
    ///
    /// While a step runs every waiter keeps its place, however long the step takes (review N-2).
    /// Once none runs, a waiter keeps it for [`crate::steps::STEP_CLAIM_WINDOW`] from the release
    /// or from its own last request, whichever is later, and is forgotten here after that
    /// (review N-1): a waiter that gave up without saying so holds nobody up for long.
    pub fn step_queue_ahead(&mut self, peer: &str, now: std::time::Instant) -> Option<(String, Option<std::time::Duration>)> {
        let running = self.step.as_ref().is_some_and(|g| !g.done);
        let released = self.step_released;
        let closes = |last: std::time::Instant| released.map_or(last, |r| r.max(last)) + crate::steps::STEP_CLAIM_WINDOW;
        if !running {
            self.step_waits.retain(|_, (_, last)| now <= closes(*last));
        }
        let mine = self.step_waits.get(peer).map(|(first, _)| *first);
        self.step_waits
            .iter()
            .filter(|(who, (first, _))| who.as_str() != peer && mine.is_none_or(|mine| *first < mine))
            .min_by_key(|(_, (first, _))| *first)
            .map(|(who, (_, last))| (who.clone(), (!running).then(|| closes(*last).saturating_duration_since(now))))
    }

    /// Forget `peer`'s place in the step queue: it gave up (an `unlock` of the step scope from a
    /// peer that does not hold it).
    pub fn forget_step_wait(&mut self, peer: &str) -> bool {
        self.step_waits.remove(peer).is_some()
    }

    /// How long `peer` has waited for a step grant, and forget it.
    pub fn take_step_wait(&mut self, peer: &str) -> std::time::Duration {
        self.step_waits.remove(peer).map_or(std::time::Duration::ZERO, |(first, _)| first.elapsed())
    }

    /// Mark the op ordered at `seq` as the step under `token`, in the history a joiner replays.
    /// The room now holds step content (a step's op was ordered in it).
    pub fn mark_stepped(&mut self) {
        self.stepped = true;
    }

    /// Round 2 (owner decision: refuse and ask to update): in a GridCraft, DeckCraft 3 or
    /// PdfCraft room that holds step content (`copy_has`: the relay's copy says so; or a step
    /// op was ordered here), an editor that did not name `steps` (or no schema) is refused with
    /// [`Refusal::Update`]. A viewer and the document service are never refused this way, a
    /// room without step content admits as before, and WordCraft is unchanged.
    ///
    /// The family is the room's pin, or before the room is pinned (a room a restarted relay
    /// creates again, with this join first) the joiner's own (`asked`).
    pub fn check_step_content(&self, may_edit: bool, member: &crate::steps::StepMember, copy_has: bool, asked: Option<&str>) -> Result<(), Refusal> {
        let gated = craft_collab::shadow::gates_old_editors(self.schema.as_deref().or(asked));
        if gated && (self.stepped || copy_has) && may_edit && !member.service && !(member.steps && member.schema) {
            return Err(Refusal::Update);
        }
        Ok(())
    }

    pub fn stamp_step(&mut self, seq: u64, token: u64) {
        if let Some(op) = self.history.iter_mut().rev().find(|op| op.seq == seq) {
            op.step = Some(token);
        }
    }

    /// Drop parts staged by connection `conn`, whose link closed (step design 15.1).
    pub fn drop_staging_of(&mut self, conn: &str) -> bool {
        self.step.as_mut().is_some_and(|g| g.drop_staging_of(conn))
    }

    /// Ops after `have`, or `None` when the log no longer reaches that far.
    ///
    /// `None` is the caller's cue to send a snapshot. Replaying from a gap we
    /// cannot fill would leave the peer permanently out of order, which is
    /// worse than making it start again.
    pub fn since(&self, have: u64) -> Option<Vec<Op>> {
        if have >= self.seq {
            return Some(Vec::new());
        }
        if self.first_in_history == 0 || have + 1 < self.first_in_history {
            return None;
        }
        let ops: Vec<Op> = self.history.iter().filter(|op| op.seq > have).cloned().collect();
        // The run has to be contiguous from `have + 1`. A hole means a sequence
        // number was burned: allocated from the bus, then the submit refused
        // when a lock landed in the race window. That number never arrives, so a
        // peer replaying across the hole waits for it forever. Report the gap as
        // unreplayable, which is the caller's cue to send a snapshot instead.
        for (expected, op) in (have + 1..).zip(ops.iter()) {
            if op.seq != expected {
                return None;
            }
        }
        // And it has to reach the room's sequence. A room lifted past its own ops
        // ([`Room::lift_seq`]) holds none between its last op and its sequence, and a replay
        // stopping short of the sequence leaves the same hole.
        if ops.last().map_or(have, |op| op.seq) != self.seq {
            return None;
        }
        Some(ops)
    }
}

/// How many bytes a JSON value costs to hold.
///
/// Measured by encoding it. A structural estimate would be cheaper and would also be the
/// number an attacker optimises against, and a submit already pays one serialisation to reach
/// the socket.
pub(crate) fn value_bytes(value: &serde_json::Value) -> usize {
    serde_json::to_vec(value).map_or(0, |v| v.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// C13: the roster says what each member may do, `"view"` for a reader, and never sends
    /// the ticket's user id.
    #[test]
    fn the_roster_sends_each_members_access() {
        let reader = Peer { peer: "v~1".to_owned(), display: "V".to_owned(), may_edit: false, uid: "v".to_owned() };
        let editor = Peer { may_edit: true, peer: "e~1".to_owned(), ..reader.clone() };
        let json = serde_json::to_value([&editor, &reader]).unwrap();
        assert_eq!(
            json,
            serde_json::json!([{ "peer": "e~1", "display": "V", "access": "edit" }, { "peer": "v~1", "display": "V", "access": "view" }])
        );
        let parsed: Vec<craft_collab::Presence> = serde_json::from_value(json).unwrap();
        assert_eq!(parsed[1].access, craft_collab::PeerAccess::View);
    }

    fn peer(id: &str) -> Peer {
        Peer { peer: id.to_owned(), display: id.to_owned(), may_edit: true, uid: id.to_owned() }
    }

    /// A replaced socket that closes late (a half-open link that only now timed out) leaves
    /// nothing: the peer stays on the roster with its lock, and a leave the room does not hold
    /// is a no-op however often it comes.
    #[test]
    fn a_replaced_connection_leaving_changes_nothing() {
        let mut r = Room::default();
        r.join_as(peer("alice"), "old").expect("joins");
        r.record_holder("B1".to_owned(), "alice".to_owned());
        r.join_as(peer("alice"), "new").expect("rejoins");
        assert_eq!(r.leave_as("alice", "old"), Some(Left { dropped: Vec::new(), gone: false }));
        assert_eq!(r.leave_as("alice", "old"), None, "a second leave of the same socket");
        assert_eq!(r.leave_as("alice", "never"), None, "a socket the room never held");
        assert_eq!(r.leave_as("bob", "x"), None, "a peer the room never held");
        assert!(r.peers().iter().any(|p| p.peer == "alice") && !r.is_empty());
        assert_eq!(r.holder_of("B1"), Some("alice"));
        assert_eq!(r.leave_as("alice", "new"), Some(Left { dropped: vec!["B1".to_owned()], gone: true }));
        assert!(r.is_empty());
    }

    #[test]
    fn an_old_socket_disconnect_keeps_a_live_reconnect() {
        // A client reconnects under the same peer id before its first socket is
        // reaped. The old socket's later disconnect must not evict the live peer
        // or hand its lock to somebody else.
        let mut r = Room::default();
        r.join(peer("alice")).unwrap(); // socket A
        r.join(peer("bob")).unwrap();
        r.join(peer("alice")).unwrap(); // socket B, same id, A not yet reaped
        r.record_lock("alice", "B2".to_owned()); // held by the live connection

        let dropped = r.leave("alice"); // socket A disconnects
        let roster: Vec<&str> = r.peers().iter().map(|p| p.peer.as_str()).collect();
        assert!(roster.contains(&"alice"), "the live reconnect must stay: roster={roster:?}");
        assert_eq!(r.holder_of("B2"), Some("alice"), "its lock must not be handed away");
        assert!(dropped.is_empty(), "an old socket's close releases nothing");

        // The live socket's own disconnect does release everything.
        let dropped = r.leave("alice");
        assert_eq!(dropped, vec!["B2".to_owned()]);
        assert!(!r.peers().iter().any(|p| p.peer == "alice"), "the last connection leaving removes the peer");
    }

    fn wire(bytes: &[u8]) -> String {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(bytes)
    }

    /// A valid yrs update, the way a client makes one.
    fn good_update() -> String {
        let mut d = craft_collab::LiveDoc::seeded(&[craft_collab::SeedBlock {
            id: 1,
            text: "hi".to_owned(),
            attrs: serde_json::Map::new(),
            runs: Vec::new(),
        }])
        .unwrap();
        d.set_client(3).unwrap();
        wire(&d.insert_text(1, 0, "x", &serde_json::Map::new()).unwrap())
    }

    /// The gate lets valid updates through and refuses junk whatever the room's schema, and
    /// leaves other commands and other payload shapes alone.
    #[test]
    fn the_crdt_gate_refuses_junk() {
        let ok = |command, ops: serde_json::Value| crdt_ops_sound(command, &serde_json::json!({ "scope": "doc", "ops": ops }));
        let good = good_update();
        assert!(ok("crdt.text", serde_json::json!([good])), "valid");
        assert!(ok("crdt.text", serde_json::json!([])), "empty batch");
        assert!(!ok("crdt.text", serde_json::json!(["!!not base64!!"])));
        assert!(!ok("crdt.text", serde_json::json!([wire(&[0xff, 0x01, 0x02])])));
        assert!(!ok("crdt.text", serde_json::json!([good, 7])), "a non-string op");
        assert!(
            !ok("crdt.text", serde_json::json!([good, wire(&[1, 1, 1, 0xff, 0xff, 0xff, 0xff, 0x0f, 0x04, 1, 1, b't', 2, b'a', b'b', 0])])),
            "block clock + len overflows"
        );
        assert!(!ok("crdt.text", serde_json::json!([wire(&[0, 1, 1, 1, 0xff, 0xff, 0xff, 0xff, 0x0f, 2])])), "delete range overflows");
        assert!(ok("cell.set", serde_json::json!(["!!"])), "not a crdt command");
        assert!(crdt_ops_sound("crdt.text", &serde_json::json!({ "scope": "doc" })), "no ops list");
        for odd in [serde_json::json!("x"), serde_json::json!({ "a": 1 }), serde_json::json!(7), serde_json::Value::Null] {
            assert!(!crdt_ops_sound("crdt.text", &serde_json::json!({ "scope": "doc", "ops": odd })), "ops that is not a list: {odd}");
        }
        // The three byte patterns whose clocks wrap after a section's first block.
        let item = [0x04, 1, 1, b't', 1, b'a'];
        let mut gc = vec![1, 2, 1, 0, 0x00, 0xf8, 0xff, 0xff, 0xff, 0x0f];
        gc.extend(item);
        gc.push(0);
        let mut skip = gc.clone();
        skip[4] = 0x0a;
        let mut twice = vec![2, 1, 1, 0];
        twice.extend(item);
        twice.extend([1, 1, 0]);
        twice.extend(item);
        twice.push(0);
        for bytes in [gc, skip, twice] {
            assert!(!ok("crdt.text", serde_json::json!([wire(&bytes)])));
        }
        // I7: JSON content and an XmlHook type, which yrs reads differently from the byte walk
        // of round 3 and where yrs then finds a GC block whose clock wraps.
        let mut json = vec![2, 1, 5, 0, 0x02, 1, 1, b't', 0, 1, 0x50, 2, 0x03, 1, 0, 20, 0x00, 0xf8, 0xff, 0xff, 0xff, 0x0f, 0x00];
        json.resize(json.len() + 13, 0);
        json.push(0);
        let hook = [
            2, 1, 5, 0, 0x07, 1, 1, b't', 5, 2, 0x09, 0x00, 1, 1, 3, 0x04, 1, 11, 0xf4, 0x8f, 0xbf, 0xbf, 0x0f, 0x00, 0xf0, 0x90, 0x80, 0x80, 0x0f,
            0, 0,
        ];
        for bytes in [&json[..], &hook[..]] {
            assert!(!ok("crdt.text", serde_json::json!([good, wire(bytes)])));
        }
    }

    fn crdt_sub(peer: &str, scope: &str) -> Submission {
        Submission {
            peer_id: peer.to_owned(),
            may_edit: true,
            command: "crdt.text".to_owned(),
            params: serde_json::json!({ "scope": scope, "ops": [{ "op": "x" }] }),
            scope: None,
            local: None,
        }
    }

    fn snap_sub(peer: &str, scope: &str) -> Submission {
        Submission { params: serde_json::json!({ "scope": scope, "snap": true, "ops": ["c25hcA=="] }), ..crdt_sub(peer, scope) }
    }

    #[test]
    fn a_save_checkpoint_drops_the_operations_its_snapshot_covers() {
        // Two text edits, then a snapshot at 3, then an edit. A save through 2 sits right
        // before the snapshot, so the edits it covers are dropped and the snapshot leads.
        let mut r = Room::default();
        r.join(peer("alice")).unwrap();
        r.submit(1, crdt_sub("alice", "/body/0")).unwrap();
        r.submit(2, crdt_sub("alice", "/body/0")).unwrap();
        r.submit(3, snap_sub("alice", "/body/0")).unwrap();
        r.submit(4, crdt_sub("alice", "/body/0")).unwrap();
        assert_eq!(r.texts().get("/body/0").unwrap().ops().len(), 4);

        r.checkpoint(2).unwrap();
        let log = r.texts().get("/body/0").unwrap();
        assert_eq!(log.ops().len(), 2, "the snapshot and the edit after it survive");
        assert!(log.starts_with_snapshot());
        assert_eq!(r.saved_seq(), 2);
    }

    /// A save that is not right before a snapshot is refused and drops nothing, because a
    /// joiner can start from a snapshot but not from a file the room has edited.
    #[test]
    fn a_save_not_followed_by_a_snapshot_is_refused() {
        let mut r = Room::default();
        r.join(peer("alice")).unwrap();
        r.submit(1, crdt_sub("alice", "/body/0")).unwrap();
        r.submit(2, snap_sub("alice", "/body/0")).unwrap();
        r.submit(3, crdt_sub("alice", "/body/0")).unwrap();
        for seq in [0, 2, 3, u64::MAX] {
            assert_eq!(r.checkpoint(seq), Err(Refusal::NotACheckpoint { seq }), "a save through {seq}");
        }
        assert_eq!(r.texts().get("/body/0").unwrap().ops().len(), 3, "the log is kept whole");
        assert_eq!(r.saved_seq(), 0);

        // The accepted save, then an older report: its snapshot is gone, so it is refused and
        // the baseline does not move back.
        r.checkpoint(1).unwrap();
        assert_eq!(r.checkpoint(0), Err(Refusal::NotACheckpoint { seq: 0 }));
        assert_eq!(r.saved_seq(), 1);
    }

    fn plain_sub(peer: &str) -> Submission {
        Submission {
            peer_id: peer.to_owned(),
            may_edit: true,
            command: "cell.set".to_owned(),
            params: serde_json::json!({}),
            scope: None,
            local: None,
        }
    }

    #[test]
    fn since_reports_a_burned_sequence_hole() {
        // Sequence 3 was burned: allocated, then its submit refused. The history
        // holds 1, 2, 4. A replay from 2 cannot be a clean run, so `since`
        // reports the gap rather than handing back [4] that strands a client
        // waiting for 3.
        let mut r = Room::default();
        r.join(peer("alice")).unwrap();
        r.submit(1, plain_sub("alice")).unwrap();
        r.submit(2, plain_sub("alice")).unwrap();
        r.submit(4, plain_sub("alice")).unwrap();
        assert_eq!(r.since(4), Some(Vec::new()), "nothing after the latest");
        let contiguous = r.since(3).map(|ops| ops.iter().map(|o| o.seq).collect::<Vec<_>>());
        assert_eq!(contiguous, Some(vec![4]), "a run with no hole still replays");
        assert_eq!(r.since(2), None, "a hole at 3 is unreplayable");
    }

    #[test]
    fn the_join_baseline_follows_the_save() {
        // A save moves the baseline the relay catches a joiner up from. Before a
        // save it is zero, so a joiner replays from the top of the history. After
        // a save it is the saved sequence, so only the later ops replay.
        let mut r = Room::default();
        r.join(peer("alice")).unwrap();
        r.submit(1, plain_sub("alice")).unwrap();
        r.submit(2, plain_sub("alice")).unwrap();
        assert_eq!(r.saved_seq(), 0);
        let from_top = r.since(r.saved_seq()).map(|ops| ops.iter().map(|o| o.seq).collect::<Vec<_>>());
        assert_eq!(from_top, Some(vec![1, 2]), "with no save, a joiner replays every op");

        r.submit(3, snap_sub("alice", "doc")).unwrap();
        r.checkpoint(2).unwrap();
        assert_eq!(r.saved_seq(), 2);
        let after_save = r.since(r.saved_seq()).map(|ops| ops.iter().map(|o| o.seq).collect::<Vec<_>>());
        assert_eq!(after_save, Some(vec![3]), "after a save, only the later ops replay");
    }

    #[test]
    fn a_checkpoint_past_the_room_s_own_sequence_is_refused() {
        // A save claiming it covers edits the room never ordered would move the join baseline
        // past live edits and strand a later joiner behind them. No snapshot follows it, so it
        // is refused outright.
        let mut r = Room::default();
        r.join(peer("alice")).unwrap();
        r.submit(1, plain_sub("alice")).unwrap();
        assert!(r.checkpoint(u64::MAX).is_err());
        assert_eq!(r.saved_seq(), 0, "the claimed save moves nothing");
    }

    #[test]
    fn total_retained_text_bytes_are_bounded_across_scopes() {
        // TEXT_BYTES bounds one scope and MAX_SCOPES bounds how many exist, but their product
        // is far larger than a room should ever hold. Many scopes each under the per-scope cap
        // must still be bounded in total, or a client spreading its edits across scopes grows
        // the room without limit one bounded log at a time.
        let mut r = Room::default();
        r.join(peer("alice")).unwrap();
        let blob = "x".repeat(TEXT_BYTES - 64);
        let mut seq = 0u64;
        for i in 0.. {
            seq += 1;
            let sub = Submission {
                peer_id: "alice".to_owned(),
                may_edit: true,
                command: "crdt.text".to_owned(),
                params: serde_json::json!({ "scope": format!("/s/{i}"), "ops": [blob.clone()] }),
                scope: None,
                local: None,
            };
            r.submit(seq, sub).unwrap();
            if i >= 2 * (TOTAL_TEXT_BYTES / TEXT_BYTES) {
                break;
            }
        }
        let retained: usize = r.texts().values().map(|log| log.bytes).sum();
        assert!(
            retained <= TOTAL_TEXT_BYTES,
            "retained {retained} bytes across {} scopes, more than the room-wide budget of {TOTAL_TEXT_BYTES}",
            r.texts().len()
        );
    }

    #[test]
    fn retained_scopes_are_bounded() {
        // One editor naming a fresh scope on every edit cannot grow the room
        // without limit. Past the cap, a new scope's replay buffer is dropped.
        let mut r = Room::default();
        r.join(peer("alice")).unwrap();
        for i in 0..(MAX_SCOPES + 10) {
            let sub = Submission {
                peer_id: "alice".to_owned(),
                may_edit: true,
                command: "crdt.text".to_owned(),
                params: serde_json::json!({ "scope": format!("/s/{i}"), "ops": [{ "op": "x" }] }),
                scope: None,
                local: None,
            };
            r.submit((i + 1) as u64, sub).unwrap();
        }
        assert_eq!(r.texts().len(), MAX_SCOPES, "the scope count is capped");
    }

    #[test]
    fn a_reopened_room_seeds_its_sequence_from_the_bus() {
        // A fresh room starts at zero. On reopen the bus still holds where the
        // document was, and observe_seq raises the room to it so the next op is
        // in order rather than a replay the client silently drops.
        let mut r = Room::default();
        assert_eq!(r.seq(), 0);
        r.observe_seq(42);
        assert_eq!(r.seq(), 42, "the room must not hand out a sequence number already seen");
        r.observe_seq(10);
        assert_eq!(r.seq(), 42, "a stale read never pushes the counter backwards");
    }

    #[test]
    fn a_lift_past_the_rooms_own_ops_is_a_lost_history() {
        // Rebuilt on a wiped counter (inherits 0), then two ops of its own, then a rejoin
        // raises the counter to 900: the ops below the jump cannot be replayed across it.
        let mut r = Room::default();
        r.observe_seq(0);
        r.submit(1, crdt_sub("carol", "/body/0")).unwrap();
        r.submit(2, crdt_sub("carol", "/body/0")).unwrap();
        assert!(!r.history_lost());
        assert!(r.lift_seq(900), "a raise past the room's own ops is a lift");
        assert_eq!(r.seq(), 900);
        assert_eq!(r.inherited(), 900);
        assert!(r.history_lost(), "the lift must read as a lost history until a save or a snapshot");
        assert_eq!(r.since(2), None, "nothing replays across the jump");
    }

    /// The live-build allowlist: a stale tab (an unlisted build) is refused even into an empty
    /// room, so it cannot pin a room no worker of its build saves; a listed build, a bare family
    /// and no schema enter; an unset or blank setting is no allowlist.
    #[test]
    fn the_live_build_allowlist_refuses_an_unlisted_build_even_first_into_an_empty_room() {
        let live = LiveBuilds::parse(" wordcraft/2_x3, gridcraft/1_r4_g1mn1,deckcraft/4_d1mn1 ,pdfcraft/1_p1steps1 ").unwrap().unwrap();
        assert_eq!(live.builds().len(), 4);
        for stale in ["deckcraft/4_d1fix4", "gridcraft/1_r3_g1steps3", "wordcraft/2_x2", "pdfcraft/1_p1steps0", "newcraft/1_n1"] {
            let r = Room::default();
            let refused = live.check(Some(stale)).and_then(|()| r.check_schema(Some(stale)));
            assert!(matches!(refused, Err(Refusal::Build { .. })), "stale tab {stale} entered an empty room: {refused:?}");
            assert!(refused.unwrap_err().detail().contains("Reload the page"));
            assert_eq!(r.schema(), None, "nothing pinned");
        }
        for ok in
            [Some("deckcraft/4_d1mn1"), Some("gridcraft/1_r4_g1mn1"), Some("wordcraft/2_x3"), Some("pdfcraft/1_p1steps1"), Some("deckcraft/4"), None]
        {
            assert_eq!(live.check(ok), Ok(()), "{ok:?}");
        }
        assert_eq!(LiveBuilds::parse(""), Ok(None));
        assert_eq!(LiveBuilds::parse(" , "), Ok(None));
        assert!(LiveBuilds::parse("deckcraft/4").is_err(), "a bare family is no build");
        assert!(LiveBuilds::parse("deck craft/4_x").is_err());
    }

    /// A room pinned to a live build refuses another build of the same family (prod 2026-12-17:
    /// a `deckcraft/4_d1fix4` peer entered a `deckcraft/4_d1mn1` room and rewrote comments
    /// without their ids and mentions). The prod ids of every app, old against new.
    #[test]
    fn a_room_pinned_to_a_build_refuses_another_build_of_the_family() {
        for (pinned, other) in [
            ("deckcraft/4_d1mn1", "deckcraft/4_d1fix4"),
            ("deckcraft/4_d1fix4", "deckcraft/4_d1mn1"),
            ("gridcraft/1_r4_g1mn1", "gridcraft/1_r3_g1steps3"),
            ("gridcraft/1_r3_g1steps3", "gridcraft/1_r4_g1mn1"),
            ("wordcraft/2_x3", "wordcraft/2_x4"),
        ] {
            let mut r = Room::default();
            r.pin_schema(Some(pinned));
            assert_eq!(r.check_schema(Some(other)), Err(Refusal::Build { pinned: pinned.to_owned() }), "{other} entered a {pinned} room");
            assert_eq!(r.check_schema(Some(pinned)), Ok(()), "{pinned} refused in its own room");
            assert_eq!(r.check_schema(None), Ok(()), "no schema in a {pinned} room");
        }
    }

    /// The schema rule (reviews C-1, I-2): a join naming no schema is admitted in any room,
    /// strict or not; one naming the bare family too; another build of the family is refused
    /// with the reload text, and another family with the other-app text.
    #[test]
    fn a_pinned_room_admits_no_schema_and_the_bare_family_and_refuses_another_build_or_family() {
        let mut r = Room::default();
        assert_eq!(r.check_schema(None), Ok(()), "unpinned");
        r.pin_schema(Some("wordcraft/2_x3"));
        assert_eq!(r.check_schema(None), Ok(()), "no schema, strict room");
        assert_eq!(r.check_schema(Some("wordcraft/2_x3")), Ok(()));
        assert_eq!(r.check_schema(Some("wordcraft/2_x4")), Err(Refusal::Build { pinned: "wordcraft/2_x3".to_owned() }), "another build");
        assert!(Refusal::Build { pinned: "wordcraft/2_x3".to_owned() }.detail().contains("Reload the page"));
        assert_eq!(r.check_schema(Some("wordcraft/2")), Ok(()), "same family, bare");
        // A room pinned to the bare family admits any build of it, and is not re-pinned by one.
        let mut r = Room::default();
        r.pin_schema(Some("wordcraft/2"));
        assert_eq!(r.check_schema(Some("wordcraft/2_x3")), Ok(()), "a build in a bare room");
        r.pin_schema(Some("wordcraft/2_x3"));
        assert_eq!(r.check_schema(Some("wordcraft/2_x4")), Ok(()), "the pin stays the bare family");
        let mut r = Room::default();
        r.pin_schema(Some("wordcraft/2_x3"));
        assert_eq!(r.check_schema(Some("wordcraft/1")), Err(Refusal::Schema { pinned: "wordcraft/2_x3".to_owned() }));
        assert!(r.check_schema(Some("wordcraft/20_x1")).is_err(), "wordcraft/20 is not wordcraft/2");
        assert!(r.check_schema(Some("gridcraft/2_x3")).is_err());
        // A name with an empty family part is its own family (review M-3): `_a` does not admit `_b`.
        let mut r = Room::default();
        r.pin_schema(Some("_a"));
        assert!(r.check_schema(Some("_b")).is_err());
        assert_eq!(r.check_schema(Some("_a")), Ok(()));
        assert_eq!(craft_collab::shadow::family("_a"), "_a");
        assert_eq!(craft_collab::shadow::family("wordcraft/2_x3"), "wordcraft/2");
        for open in ["wordcraft/1_x1", "gridcraft/1"] {
            let mut r = Room::default();
            r.pin_schema(Some(open));
            assert_eq!(r.check_schema(None), Ok(()), "{open}");
        }
    }

    /// Steps need every editor and the saver on the identical full schema string; another build
    /// is refused at the join, and a bare-family or no-schema peer is admitted but turns steps
    /// off with `old_peer`. Nothing
    /// in a strict room grants a step beside a peer that is not step-capable on the same string.
    #[test]
    fn steps_need_the_identical_full_schema_and_a_capable_saver() {
        use crate::steps::StepMember;
        let reason_old = Some(craft_collab::proto::REASON_OLD_PEER);
        let able = StepMember { steps: true, schema: true, ..StepMember::default() };
        let svc = StepMember { saver: true, service: true, steps: false, schema: true };
        let mut r = Room::default();
        let join = |r: &mut Room, id: &str, conn: &str, uid: &str, m: StepMember, schema: Option<&str>| {
            r.check_schema(schema).unwrap();
            r.join_as(Peer { uid: uid.to_owned(), ..peer(id) }, conn).unwrap();
            r.pin_schema(schema);
            r.set_step_member(id, conn, m);
            r.set_conn_schema(conn, schema);
        };
        join(&mut r, "svc", "s", "craft_office", svc, Some("wordcraft/2_x3"));
        join(&mut r, "alice", "a", "alice", able, Some("wordcraft/2_x3"));
        assert_eq!(r.step_reason(true), None, "all x3 with a step-capable saver");
        assert!(r.check_schema(Some("wordcraft/2_x4")).is_err(), "an x4 editor is refused in an x3 room");
        join(&mut r, "bob", "b", "bob", able, Some("wordcraft/2"));
        assert_eq!(r.step_reason(true), reason_old, "bare-family editor beside x3");
        r.leave_as("bob", "b").unwrap();
        assert_eq!(r.step_reason(true), None, "the bare-family editor left");
        join(&mut r, "olga", "o", "olga", StepMember { schema: false, steps: false, ..able }, None);
        assert_eq!(r.step_reason(true), reason_old, "a no-schema editor");
        r.leave_as("olga", "o").unwrap();
        assert_eq!(r.step_reason(true), None, "the old peer left");
        // The saver on another format than the editors.
        r.leave_as("svc", "s").unwrap();
        join(&mut r, "svc", "s2", "craft_office", svc, Some("wordcraft/2"));
        assert_eq!(r.step_reason(true), reason_old, "bare-family saver beside x3 editors");
        // A no-schema saver is no saver, even one naming the step capability.
        r.leave_as("svc", "s2").unwrap();
        join(&mut r, "svc", "s3", "craft_office", StepMember { schema: false, ..svc }, None);
        assert_eq!(r.step_reason(true), Some(craft_collab::proto::REASON_NO_SAVER), "no_saver comes before old_peer");
        assert_eq!(r.step_reason(false), Some(craft_collab::proto::REASON_OFF));
    }

    /// GridCraft and DeckCraft rooms are strict too (lane G1 fix C3): an editor or a saver on
    /// another build of the same family (`gridcraft/1_r3_*` beside `_r4_*`) is refused at the join;
    /// one naming only the bare family is admitted and edits, but steps are off (`old_peer`)
    /// while it is there, and a bare-family saver is no saver for steps.
    #[test]
    fn gridcraft_and_deckcraft_rooms_need_one_full_schema_for_steps() {
        use crate::steps::StepMember;
        let reason_old = Some(craft_collab::proto::REASON_OLD_PEER);
        let able = StepMember { steps: true, schema: true, ..StepMember::default() };
        let svc = StepMember { saver: true, service: true, steps: false, schema: true };
        for (new, old, bare) in [
            ("gridcraft/1_r4_g1mn1", "gridcraft/1_r3_g1steps3", "gridcraft/1"),
            ("deckcraft/3_d1steps3", "deckcraft/3_d1steps2", "deckcraft/3"),
            ("deckcraft/4_d1mn1", "deckcraft/4_d1fix4", "deckcraft/4"),
        ] {
            let mut r = Room::default();
            let join = |r: &mut Room, id: &str, conn: &str, uid: &str, m: StepMember, schema: Option<&str>| {
                r.check_schema(schema).unwrap();
                r.join_as(Peer { uid: uid.to_owned(), ..peer(id) }, conn).unwrap();
                r.pin_schema(schema);
                r.set_step_member(id, conn, m);
                r.set_conn_schema(conn, schema);
            };
            join(&mut r, "svc", "s", "craft_office", svc, Some(new));
            join(&mut r, "alice", "a", "alice", able, Some(new));
            assert_eq!(r.step_reason(true), None, "{new}: one build everywhere");
            // Another build is refused, whatever it names.
            assert_eq!(r.check_schema(Some(old)), Err(Refusal::Build { pinned: new.to_owned() }), "{new}: {old} let in");
            // A bare-family editor is let in and costs steps.
            join(&mut r, "bob", "b", "bob", able, Some(bare));
            assert_eq!(r.step_reason(true), reason_old, "{new}: {bare} beside it");
            r.leave_as("bob", "b").unwrap();
            assert_eq!(r.step_reason(true), None, "{new}: the bare-family editor left");
            r.leave_as("svc", "s").unwrap();
            assert!(r.check_schema(Some(old)).is_err(), "{new}: a saver of another build let in");
            join(&mut r, "svc", "s2", "craft_office", svc, Some(bare));
            assert_eq!(r.step_reason(true), reason_old, "{new}: a bare-family saver");
        }
    }

    /// Round 2 (owner: refuse and ask to update): once a GridCraft, DeckCraft 3 or PdfCraft room
    /// holds step content (a step op was ordered, or the relay's copy holds `extras` / the
    /// `doc` base), an editor that does not take part in steps is refused at the join with the
    /// update text. A viewer, the document service (with or without `step`) and editors that
    /// name `steps` still join; a room without step content admits everyone; WordCraft is
    /// unchanged.
    #[test]
    fn a_stepped_room_refuses_an_editor_from_before_steps() {
        use crate::steps::StepMember;
        let able = StepMember { steps: true, schema: true, ..StepMember::default() };
        let old = StepMember { steps: false, schema: true, ..StepMember::default() };
        let svc_old = StepMember { saver: false, service: true, steps: false, schema: true };
        let refused = Err(Refusal::Update);
        for schema in ["gridcraft/1_r3_b", "deckcraft/3_d1steps3", "deckcraft/4_d1fix4", "pdfcraft/1_b"] {
            let mut r = Room::default();
            r.pin_schema(Some(schema));
            assert_eq!(r.check_step_content(true, &old, false, None), Ok(()), "{schema}: no step content yet");
            r.mark_stepped();
            assert_eq!(r.check_step_content(true, &old, false, None), refused, "{schema}: an editor from before steps");
            assert_eq!(r.check_step_content(true, &StepMember { schema: false, ..old }, false, None), refused, "{schema}: no schema at all");
            assert_eq!(r.check_step_content(false, &old, false, None), Ok(()), "{schema}: a viewer");
            assert_eq!(r.check_step_content(true, &svc_old, false, None), Ok(()), "{schema}: the document service");
            assert_eq!(r.check_step_content(true, &able, false, None), Ok(()), "{schema}: a step-capable editor");
            // Content the relay's copy holds counts as much as a step it ordered.
            let mut fresh = Room::default();
            fresh.pin_schema(Some(schema));
            assert_eq!(fresh.check_step_content(true, &old, true, None), refused, "{schema}: content in the copy");
            // Round 3: a room a restarted relay creates again is not pinned yet when an older
            // editor is the first to join; the mark kept in Valkey and its own schema decide.
            let unpinned = Room::default();
            assert_eq!(unpinned.check_step_content(true, &old, true, Some(schema)), refused, "{schema}: first join after a restart");
            assert_eq!(unpinned.check_step_content(true, &old, false, Some(schema)), Ok(()), "{schema}: no mark, no content");
        }
        let mut word = Room::default();
        word.pin_schema(Some("wordcraft/2_x3"));
        word.mark_stepped();
        assert_eq!(word.check_step_content(true, &old, true, None), Ok(()), "WordCraft is unchanged");
        assert_eq!(
            Refusal::Update.detail(),
            "This file was changed with a newer udinCraft. Update udinCraft to edit it live.",
            "the text an older client shows as it is"
        );
    }

    /// A room's step terms follow who is in it: no saver, then an older editor, then open; a
    /// member leaving takes its part with it.
    #[test]
    fn the_room_s_step_terms_follow_its_members() {
        use crate::steps::StepMember;
        let mut r = Room::default();
        let saver = Peer { uid: "craft_office".to_owned(), ..peer("svc") };
        r.join_as(peer("alice"), "a").unwrap();
        r.set_step_member("alice", "a", StepMember { steps: true, schema: true, ..StepMember::default() });
        assert_eq!(r.step_reason(true), Some(craft_collab::proto::REASON_NO_SAVER));
        r.join_as(saver, "s").unwrap();
        r.set_step_member("svc", "s", StepMember { saver: true, service: true, steps: false, schema: true });
        assert_eq!(r.step_reason(true), None);
        assert_eq!(r.step_reason(false), Some(craft_collab::proto::REASON_OFF));
        r.join_as(peer("old"), "o").unwrap();
        assert_eq!(r.step_reason(true), Some(craft_collab::proto::REASON_OLD_PEER), "an editor that named nothing");
        assert_eq!(r.other_editors("alice"), 1, "the service is not counted");
        r.leave_as("old", "o").unwrap();
        assert_eq!(r.step_reason(true), None);
        r.leave_as("svc", "s").unwrap();
        assert_eq!(r.step_reason(true), Some(craft_collab::proto::REASON_NO_SAVER));
    }

    /// Review M-5: every connection of a member is judged, not only its newest; and once the
    /// room is pinned to a strict family, an editor that named no schema (it joined before the
    /// pin) counts as an older editor.
    #[test]
    fn every_connection_counts_and_a_schemaless_editor_is_old_in_a_strict_room() {
        use crate::steps::StepMember;
        let able = StepMember { steps: true, schema: true, ..StepMember::default() };
        let mut r = Room::default();
        r.join_as(Peer { uid: "craft_office".to_owned(), ..peer("svc") }, "s").unwrap();
        r.set_step_member("svc", "s", StepMember { saver: true, service: true, steps: false, schema: true });
        r.join_as(peer("alice"), "a1").unwrap();
        r.set_step_member("alice", "a1", StepMember { steps: false, ..able });
        r.join_as(peer("alice"), "a2").unwrap();
        r.set_step_member("alice", "a2", able);
        assert_eq!(r.step_reason(true), Some(craft_collab::proto::REASON_OLD_PEER), "alice's older connection did not name steps");
        r.leave_as("alice", "a1").unwrap();
        assert_eq!(r.step_reason(true), None);

        r.join_as(peer("bob"), "b").unwrap();
        r.set_step_member("bob", "b", StepMember { schema: false, ..able });
        assert_eq!(r.step_reason(true), None, "the room is not pinned yet");
        r.pin_schema(Some("wordcraft/2_x1"));
        assert_eq!(r.step_reason(true), Some(craft_collab::proto::REASON_OLD_PEER), "bob named no schema in a strict room");
        r.leave_as("bob", "b").unwrap();
        assert_eq!(r.step_reason(true), None);
    }

    /// Review I-4, N-1, N-2: the step goes to the waiter refused first. While a step runs, a
    /// waiter keeps its place however long it runs; once none runs, only for the claim window
    /// from the release or its last request, and the asker is told when that window closes. A
    /// waiter that gives up is forgotten at once.
    #[test]
    fn step_waiters_are_served_in_order_and_keep_their_place_only_while_it_counts() {
        use crate::steps::{STEP_CLAIM_WINDOW, STEP_SLOW_LEASE, StepGrant};
        use std::time::{Duration, Instant};
        let ahead = |r: &mut Room, who: &str, at: Instant| r.step_queue_ahead(who, at).map(|(w, _)| w);
        let mut r = Room::default();
        let t0 = Instant::now();
        assert_eq!(r.step_queue_ahead("alice", t0), None, "nobody waits");
        assert!(r.begin_step(StepGrant::new("dave", "dave", 1, None, STEP_SLOW_LEASE, Duration::ZERO)).is_none());
        r.note_step_wait("bob", t0);
        r.note_step_wait("carol", t0 + Duration::from_millis(10));
        assert_eq!(ahead(&mut r, "alice", t0).as_deref(), Some("bob"), "alice is not waiting: bob is ahead");
        assert_eq!(ahead(&mut r, "carol", t0).as_deref(), Some("bob"));
        assert_eq!(r.step_queue_ahead("bob", t0), None, "bob is first");
        // A slow step runs on: nobody loses a place, however long since it last asked (N-2).
        let deep = t0 + Duration::from_secs(25);
        assert_eq!(r.step_queue_ahead("alice", deep), Some(("bob".to_owned(), None)), "no retry while a step runs");
        // The step ends: bob has the claim window to ask again.
        let released = Instant::now();
        r.end_step(Some("dave"), Some(1)).unwrap();
        let (who, retry) = r.step_queue_ahead("alice", released + Duration::from_millis(500)).unwrap();
        assert_eq!(who, "bob");
        let retry = retry.expect("told when bob's claim lapses");
        assert!(retry <= STEP_CLAIM_WINDOW && retry > Duration::from_millis(1_000), "{retry:?}");
        // Bob never asks again: past the window both stale waiters are gone (N-1).
        assert_eq!(r.step_queue_ahead("alice", released + STEP_CLAIM_WINDOW + Duration::from_millis(50)), None);
        // A waiter that gives up is forgotten at once.
        r.note_step_wait("erin", Instant::now());
        assert!(r.forget_step_wait("erin"));
        assert_eq!(r.step_queue_ahead("alice", Instant::now()), None);
        let waited = {
            r.note_step_wait("bob", t0);
            r.take_step_wait("bob")
        };
        assert!(waited < Duration::from_secs(60));
    }

    /// A step grant: begun, its op stamped in the history, ended only by its own holder and
    /// token, and its staged parts gone with it.
    #[test]
    fn a_step_grant_ends_with_its_parts() {
        use crate::steps::StepGrant;
        let mut r = Room::default();
        r.join_as(peer("alice"), "a").unwrap();
        let mut g = StepGrant::new("alice", "alice", 5, None, crate::steps::STEP_LEASE, std::time::Duration::ZERO);
        g.stage("a", 1, 2, vec![1], 8, 8).unwrap();
        assert!(r.begin_step(g).is_none());
        assert_eq!(r.holder_of(craft_collab::proto::STEP_SCOPE), Some("alice"));
        assert!(r.end_step(Some("bob"), None).is_none(), "not bob's");
        assert!(r.end_step(Some("alice"), Some(4)).is_none(), "an older token");
        assert!(r.drop_staging_of("a"));
        assert!(!r.step().unwrap().has_staged());
        let ended = r.end_step(Some("alice"), Some(5)).unwrap();
        assert_eq!(ended.token, 5);
        assert!(r.step().is_none());
        assert_eq!(r.holder_of(craft_collab::proto::STEP_SCOPE), None);
        r.submit(1, plain_sub("alice")).unwrap();
        r.stamp_step(1, 5);
        assert_eq!(r.since(0).unwrap()[0].step, Some(5), "a replay carries the step's token");
    }

    #[test]
    fn every_raise_past_the_rooms_sequence_is_a_lift() {
        // Members can sit at the old sequence without the room having ordered anything: a
        // fresh loader, a viewer, an earlier rejoiner. A raise past it is a lift all the same.
        let mut r = Room::default();
        r.observe_seq(500);
        assert!(r.lift_seq(900), "inherited, nothing ordered since: still a lift");
        assert_eq!((r.seq(), r.inherited()), (900, 900));
        assert!(r.history_lost());
        assert!(!r.lift_seq(900), "not past the room's sequence: no lift");
        assert!(!r.lift_seq(10));
        assert_eq!(r.seq(), 900);
    }
}
