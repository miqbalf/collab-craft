//! The relay wire protocol.
//!
//! Two enums, one per direction, both tagged so they survive a JSON round trip. The transport
//! carries them as Socket.IO event payloads, and nothing here knows that.
//!
//! The protocol is deliberately app-agnostic. A command is a name plus opaque JSON, which is the
//! shape every Craft app's `CommandSpec` already has, and a lock [`Scope`] is an opaque string
//! that each app reads its own way. GridCraft puts a cell reference there. WordCraft puts a block
//! path. The relay never interprets either.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// A peer, unique for the lifetime of one connection.
pub type PeerId = String;

/// A document, used as the relay room key.
pub type DocId = String;

/// The region a lock covers, as the owning app spells it.
///
/// Opaque on purpose. The relay compares scopes for equality and nothing else, so an app chooses
/// its own granularity: `"B2"` or `"B2:D9"` in GridCraft, `"/body/3"` in WordCraft, a layer id in
/// PhotoCraft. Two scopes that should not collide must not compare equal.
///
/// Commands named `crdt.*` must omit a scope. Their payload is a CRDT operation (a yrs
/// update, a fractional position) and concurrent edits in the same region are meant to merge. The
/// relay strips a scope if a buggy client sends one. GridCraft cells and SolidCraft
/// feature ops keep using a scope.
pub type Scope = String;

/// A command whose payload is a CRDT operation (`crdt.text`, `crdt.pos`, ...).
#[must_use]
pub fn is_crdt_command(command: &str) -> bool {
    command.starts_with("crdt.")
}

/// An edit to the shared document. Payload is [`crate::TextPayload`]: yrs updates, base64.
pub const CRDT_TEXT: &str = "crdt.text";

/// The protocol version a client names in its handshake (`proto`). The relay refuses any
/// other value, so a mismatched client fails loudly instead of misreading the relay.
pub const PROTO: &str = "craft-live/1";

/// [`ServerMsg::Error`] `code`: the token was rejected (bad, or expired). Connect again only
/// with a new one ([`crate::Hub::set_token`]).
pub const REFUSED_AUTH: &str = "auth";

/// [`ServerMsg::Error`] `code`: this client speaks another protocol version than the relay.
pub const REFUSED_PROTO: &str = "proto";

/// [`ServerMsg::Error`] `code`: the document, or this user's share of it, is full. The relay
/// closes the connection; reconnecting at once cannot help.
pub const REFUSED_FULL: &str = "full";

/// [`ServerMsg::Error`] `code`: the room is pinned to another replica schema than the one this
/// client named in its handshake (another app, or another version of the same app, edits the
/// file live), or the name was malformed. Reconnecting with the same build cannot help.
pub const REFUSED_SCHEMA: &str = "schema";

/// [`ServerMsg::Error`] `code`: a transient relay failure (its bus did not answer). Nothing was
/// ordered or decided, so the same thing may be sent again after a backoff. On a submit
/// ([`ServerMsg::Error::local`] set) [`crate::Live`] keeps the edit and resends it; on a
/// connection the relay closes it and the hub reconnects as after any drop. Never a refusal of
/// the connection itself ([`ServerMsg::refuses_connection`]).
pub const RETRY: &str = "retry";

/// [`ServerMsg::Error`] `code` on a refused fenced submit ([`ClientMsg::Submit::fence`]): this
/// peer does not hold the fence's scope under its token now (the lease lapsed, or the scope was
/// granted again since). Nothing was ordered, and the token never becomes current again, so a
/// resend cannot help. [`crate::Live`] drops the run's edits and goes back to the room's state.
pub const FENCED: &str = "fenced";

/// Insert or move a sibling by fractional key. Payload is a position change.
pub const CRDT_POS: &str = "crdt.pos";

// ---- exclusive steps --------------------------------------------------------------------------
//
// A step is a short, room-wide lock for one change that live editing cannot merge yet: the
// holder asks for [`STEP_SCOPE`], the other editors pause, the holder publishes the change as
// one fenced `crdt.text` submit, and the relay releases the lock itself once that op is ordered.
// Every field below is optional on the wire: a client or relay from before steps neither sends
// nor needs any of them, and reads a message that carries them exactly as it did before.

/// The lock scope of a step: one per room.
pub const STEP_SCOPE: &str = "doc/step";

/// The prefix of a part hold's scope (`part/<id>`): one story (a header, a footnote) held by one
/// editor while the rest of the room keeps editing the body. Not a step: nobody pauses.
pub const PART_SCOPE_PREFIX: &str = "part/";

/// The handshake capability a document service names when it can save a room's steps
/// (`caps: ["step"]`). The relay offers steps only in a room that has such a saver.
pub const CAP_STEP: &str = "step";

/// [`ServerMsg::Error`] `code` on a refused step request: the room cannot take steps now (no
/// step-capable saver, an editor on an older build, steps switched off). Carries the request's
/// `scope`. Asking again helps only once [`ServerMsg::RoomCaps`] says steps are available.
pub const STEP_UNAVAILABLE: &str = "step_unavailable";

/// [`ServerMsg::Error`] `code` on a refused step request: this user, or the room, made too many
/// steps lately. Carries the request's `scope`. A later request may pass.
pub const STEP_RATE: &str = "step_rate";

/// [`ServerMsg::Error`] `code` on a refused step submit: the op is larger than a step may be
/// ([`StepCaps::max_bytes`]). Nothing was ordered.
pub const STEP_TOO_LARGE: &str = "step_too_large";

/// The ephemeral kind a paused editor sends once all its own edits are ordered:
/// [`StepReady`] as the payload.
pub const STEP_READY_KIND: &str = "step_ready";

/// The ephemeral kind an editor whose window is hidden sends: [`Standby`] as the payload. A step
/// holder does not wait for an editor on standby.
pub const STANDBY_KIND: &str = "standby";

/// The longest [`ClientMsg::Lock::kind`] that is kept: a short code, never text.
pub const STEP_KIND_MAX: usize = 16;

/// `kind` when it is a step kind a relay passes on (1 to [`STEP_KIND_MAX`] ASCII letters, the
/// code a client maps to its own text), `None` for anything else. The relay drops a kind this
/// refuses, so no peer can put text of its own on other people's screens.
#[must_use]
pub fn step_kind(kind: &str) -> Option<&str> {
    (!kind.is_empty() && kind.len() <= STEP_KIND_MAX && kind.bytes().all(|b| b.is_ascii_alphabetic())).then_some(kind)
}

/// Whether a room can take steps now, and on what terms: [`ServerMsg::Joined::step`] and
/// [`ServerMsg::RoomCaps::step`].
///
/// Every field reads as its default when absent, so a relay that sends only some of them still
/// says something. A relay that sends none of this does not offer steps at all.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepCaps {
    /// A step request would be considered now.
    #[serde(default)]
    pub available: bool,
    /// How long a step's lock lasts, in milliseconds. It is not extended.
    #[serde(default)]
    pub lease_ms: u64,
    /// The largest step op the relay orders, in wire bytes.
    #[serde(default)]
    pub max_bytes: u64,
}

/// Why the relay released a lock: [`ServerMsg::LockReleased::reason`].
///
/// A value this client does not know (a later relay's) reads as [`ReleaseReason::Other`], so a
/// release never fails to parse over it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReleaseReason {
    /// The step's one op was ordered (its sequence is in `seq`).
    Done,
    /// The holder left the room or lost its link.
    Left,
    /// The lease ran out.
    Timeout,
    /// The holder gave the scope back.
    Unlocked,
    // Last: serde's catch-all for an unknown value must be the last variant.
    #[serde(other)]
    Other,
}

/// The payload of a [`STEP_READY_KIND`] ephemeral: a paused editor has every edit of its own
/// ordered, up to `seq`, for the step under `token`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepReady {
    pub token: u64,
    pub seq: u64,
}

/// The payload of a [`STANDBY_KIND`] ephemeral: `on` while this editor's window is hidden.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Standby {
    pub on: bool,
}

/// Read an optional field leniently: a value of the wrong shape reads as absent instead of
/// failing the whole message. For fields added after a message shipped, so a relay that gets
/// one wrong can never cost a client the message it rides on (an op, a join).
fn lenient<'de, D, T>(d: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::de::DeserializeOwned,
{
    let v = Value::deserialize(d)?;
    Ok(serde_json::from_value(v).ok())
}

/// Who is in a document.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Presence {
    pub peer: PeerId,
    /// Shown in the UI. A display name, not an identity.
    pub display: String,
    /// What the member's ticket lets it do. Absent from an older relay's roster, and then read
    /// as [`PeerAccess::Edit`], as every member was shown before.
    #[serde(default)]
    pub access: PeerAccess,
}

/// What a member of a document may do, as the relay knows it from the member's ticket: `"edit"`
/// or `"view"` on the wire. A value this client does not know (a later relay's) reads as
/// [`PeerAccess::Edit`], as a missing one does, so a roster never fails to parse over it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PeerAccess {
    View,
    // Last: serde's catch-all for an unknown value must be the last variant.
    #[default]
    #[serde(other)]
    Edit,
}

impl PeerAccess {
    /// From the relay's own flag for a member.
    #[must_use]
    pub fn from_may_edit(may_edit: bool) -> PeerAccess {
        if may_edit { PeerAccess::Edit } else { PeerAccess::View }
    }
}

/// The lock an ordered edit is made under: the scope, and the fencing token of the grant
/// ([`ServerMsg::LockGranted::token`]). The relay orders a submit carrying one only while the
/// sender holds `scope` under `token`, and refuses it with [`FENCED`] otherwise.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fence {
    pub scope: Scope,
    pub token: u64,
}

/// A held lock, as the relay sees it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LockState {
    pub scope: Scope,
    pub holder: PeerId,
    /// The step kind the holder named ([`ClientMsg::Lock::kind`]). Absent from an older relay
    /// and for a lock taken without one.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
    pub kind: Option<String>,
    /// The grant's fencing token. Absent from an older relay.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
    pub token: Option<u64>,
    /// How long the lease lasts from the grant, in milliseconds. Absent from an older relay.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
    pub lease_ms: Option<u64>,
}

impl LockState {
    /// A held lock with nothing but its scope and holder, as an older relay reports it.
    #[must_use]
    pub fn new(scope: impl Into<Scope>, holder: impl Into<PeerId>) -> LockState {
        LockState { scope: scope.into(), holder: holder.into(), kind: None, token: None, lease_ms: None }
    }
}

/// Client to relay.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum ClientMsg {
    /// Enter a document. The relay answers [`ServerMsg::Joined`].
    Join { doc: DocId, display: String },
    /// Leave it. No answer.
    Leave { doc: DocId },
    /// Offer a local edit for ordering.
    ///
    /// `local` is the client's own counter, echoed back in [`ServerMsg::Op`] so the sender can
    /// recognise its own command and confirm it rather than apply it twice.
    Submit {
        doc: DocId,
        local: u64,
        command: String,
        params: Value,
        /// The region this edit touches, when the app can name one. The relay refuses the edit
        /// when another peer holds that scope. Must be `None` for [`CRDT_TEXT`] and other
        /// `crdt.*` commands; the relay strips it if present.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        scope: Option<Scope>,
        /// Set on an ordered edit: the relay orders it only while this peer holds the fence's
        /// scope under its token, and refuses it with [`FENCED`] otherwise. Unlike `scope`, kept
        /// on `crdt.*` commands. Absent on a free edit.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fence: Option<Fence>,
    },
    /// Ask for a scope. Answered by [`ServerMsg::LockGranted`] or [`ServerMsg::LockDenied`], or,
    /// for a step that the room cannot take, by [`ServerMsg::Error`] naming this `scope`.
    Lock {
        doc: DocId,
        scope: Scope,
        /// What the lock is for, as a short code the other editors map to their own text
        /// (`"layout"`, `"table"`; see [`step_kind`]). Passed on in
        /// [`ServerMsg::PresenceLock::kind`]. Absent on an ordinary lock; an older relay
        /// ignores it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kind: Option<String>,
    },
    /// Give a scope back. With `token` only that grant is released, so a stale unlock cannot
    /// release a newer grant (to another peer, or to this one again).
    Unlock {
        doc: DocId,
        scope: Scope,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token: Option<u64>,
    },
    /// Extend the lease on `scope`, held under `token`, while an ordered run goes on. Answered
    /// only when the lease is no longer this grant's, with [`ServerMsg::LockLost`].
    Refresh { doc: DocId, scope: Scope, token: u64 },
    /// Ask for everything after `have`. The relay answers with ops, or with
    /// [`ServerMsg::Snapshot`] when it can no longer reach that far back.
    Resync { doc: DocId, have: u64 },
    /// Offer an opaque frame for pass-through. See [`ServerMsg::Frame`].
    ///
    /// Requires edit permission, because a frame carries changes the relay cannot inspect.
    Frame { doc: DocId, payload: String },
    /// Offer latest-wins state about this peer. See [`ServerMsg::Ephemeral`].
    ///
    /// Allowed without edit permission: somebody watching a design should still be able to
    /// say where they are looking.
    Ephemeral { doc: DocId, kind: String, payload: Value },
    /// Tell the relay the document was saved, reflecting every ordered edit
    /// through `seq`.
    ///
    /// The saved file now contains those edits, so the relay stops replaying the
    /// CRDT operations at or below `seq` to a late joiner. Without it a joiner
    /// that loads the saved file and then receives those operations applies them
    /// a second time, and a character typed once appears twice. The client sends
    /// this after a save succeeds, with the sequence it had applied.
    Saved { doc: DocId, seq: u64 },
}

/// Relay to client.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum ServerMsg {
    /// Accepted into a document. `seq` is the relay's current sequence, so the client knows where
    /// it is starting from.
    Joined {
        doc: DocId,
        peer: PeerId,
        seq: u64,
        /// The id space this connection may mint CRDT character ids in. Never 0: space 0 is
        /// the file's own, so every replica that loads the same string agrees on it.
        ///
        /// Granted by the relay, because a client that derived its own could collide with
        /// another peer's and the two would then drop each other's characters. `0` means a
        /// relay too old to grant one, and a client treats that as "no space yet".
        #[serde(default)]
        space: u32,
        roster: Vec<Presence>,
        locks: Vec<LockState>,
        /// The last sequence of the ordered catch-up the relay replays right after this
        /// message, or `seq` itself when it replays none. Ops past it are live, even when the
        /// socket delivers one of them before the replay. Absent from an older relay.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        replay_until: Option<u64>,
        /// The catch-up comes as [`ServerMsg::TextOps`] right after this message instead of as
        /// ordered ops: the relay's history no longer reaches the join's baseline. Sent by the
        /// same relays that send `replay_until`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        fallback: bool,
        /// The largest checkpoint snapshot, in wire bytes, the relay retains for joiners.
        /// Absent from an older relay.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        text_cap: Option<u64>,
        /// The relay acknowledges the `alive` heartbeat, so a missing acknowledgement means a
        /// dead link. Absent (false) from an older relay, which has no handler for it.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        heartbeat: bool,
        /// The room began past history the relay no longer holds (it restarted, or the room was
        /// dropped after its grace period) and nobody has checkpointed since. The saved file is
        /// not a starting point then: its items differ from the replicas still running. A
        /// replica that held nothing before this join waits for a checkpoint snapshot
        /// ([`crate::Live::awaiting_snapshot`]); one that held a settled document may
        /// checkpoint at once. Absent (false) from an older relay.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        history_lost: bool,
        /// Whether this room can take steps, and on what terms. Absent from a relay without
        /// steps, which a client reads as "no steps here". Later changes come as
        /// [`ServerMsg::RoomCaps`].
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
        step: Option<StepCaps>,
    },
    /// What the room can do changed since [`ServerMsg::Joined`] (a step-capable saver came or
    /// went, an editor on an older build joined or left). Sent only by a relay with steps, on
    /// an event an older client never listens for.
    RoomCaps {
        doc: DocId,
        /// `None` (or absent) means no steps here.
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
        step: Option<StepCaps>,
    },
    /// CRDT operations a joining peer missed, outside the sequence.
    ///
    /// A joining peer loads the file, which is behind every edit made since it was written.
    /// These are the retained `crdt.*` operations for one scope, replayed so the peer can
    /// reach the text the room is actually editing. They carry no sequence, because the
    /// sequence is already past them and [`Session`](crate::Session) would drop them as
    /// replays.
    ///
    /// `complete` is false when the relay had to drop operations for this scope. The text
    /// cannot be reconstructed then, and the peer has to be told rather than left to believe
    /// it is current.
    ///
    /// `snap` is true when the first of `ops` is a checkpoint snapshot (a full document
    /// state). A joiner then starts from it and ignores the file. Absent from an older relay.
    TextOps {
        doc: DocId,
        scope: Scope,
        ops: Value,
        complete: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        snap: bool,
        /// More pieces of this catch-up follow. The relay splits a scope that would not fit
        /// one WebSocket frame; the catch-up is over only with the piece that has this false.
        /// Absent from an older relay, which sends one piece.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        more: bool,
    },
    /// An opaque frame, passed through unread and unordered.
    ///
    /// For a caller that does its own ordering, signing and encryption. The relay assigns no
    /// sequence, keeps no history and never decodes the payload, so a signed hash chain
    /// survives the trip. Never echoed to the sender.
    Frame {
        doc: DocId,
        origin: PeerId,
        /// Base64 of the caller's bytes. The transport is JSON.
        payload: String,
    },
    /// Latest-wins state about one peer, with no place in the document's history.
    ///
    /// A camera, a selection, a caret. `kind` is the caller's own label and the relay keeps
    /// only the newest value per peer and kind, which is what a joining peer is sent. Never
    /// echoed to the sender, never ordered, never journaled.
    Ephemeral { doc: DocId, origin: PeerId, kind: String, payload: Value },
    /// An ordered edit. Every peer receives every op, including the one that sent it.
    Op {
        doc: DocId,
        /// The relay's order. Strictly increasing by one.
        seq: u64,
        origin: PeerId,
        /// The sender's own counter, echoed. Meaningless to other peers.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        local: Option<u64>,
        command: String,
        params: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        scope: Option<Scope>,
        /// Set when this op is a step's change: the fencing token of the step's grant. A paused
        /// editor resumes once it has applied the op of the step it paused for. Absent on every
        /// other op and from an older relay.
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
        step: Option<u64>,
    },
    LockGranted {
        doc: DocId,
        scope: Scope,
        /// The room's sequence when the lock was granted. Absent from an older relay.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        seq: Option<u64>,
        /// The grant's fencing token, higher than every earlier grant's for this scope. Edits
        /// made under the lock carry it ([`Fence`]). Absent from a relay that does not fence.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token: Option<u64>,
        /// How long the lease lasts without a refresh, in milliseconds. Absent from an older
        /// relay.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lease_ms: Option<u64>,
    },
    /// Refused, with whoever holds it so the UI can say who.
    LockDenied { doc: DocId, scope: Scope, holder: PeerId },
    LockReleased {
        doc: DocId,
        scope: Scope,
        /// Why. Absent from an older relay.
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
        reason: Option<ReleaseReason>,
        /// With [`ReleaseReason::Done`]: the sequence of the step's op.
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
        seq: Option<u64>,
    },
    /// This peer no longer holds `scope` under `token`: a [`ClientMsg::Refresh`] found the
    /// lease lapsed or granted again. Sent to that peer alone.
    LockLost { doc: DocId, scope: Scope, token: u64 },
    /// Somebody else in the room took a scope.
    ///
    /// The relay broadcasts this to the rest of the room when it grants a lock,
    /// so a peer already here learns the region is busy before it edits into it.
    /// Without a receiver, that peer edited optimistically and the relay refused
    /// the edit it could have prevented.
    PresenceLock {
        doc: DocId,
        scope: Scope,
        holder: PeerId,
        /// The step kind the holder named, when the relay kept it ([`step_kind`]). Absent from
        /// an older relay and for a lock taken without one.
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
        kind: Option<String>,
        /// The grant's fencing token: the step op that ends a pause carries it
        /// ([`ServerMsg::Op::step`]). Absent from an older relay.
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
        token: Option<u64>,
        /// How long the lease lasts from the grant, in milliseconds: a paused editor's
        /// watchdog. Absent from an older relay.
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
        lease_ms: Option<u64>,
    },
    /// The roster changed.
    Presence { doc: DocId, roster: Vec<Presence> },
    /// Start again from this document state at this sequence.
    ///
    /// Sent when a resync asks for ops the relay has dropped, which is also the recovery path for
    /// a client that fell too far behind.
    Snapshot { doc: DocId, seq: u64, document: Value },
    /// Something was refused. Advisory, and never fatal on its own.
    Error {
        doc: DocId,
        detail: String,
        /// The `local` counter of the submit this refuses, when it refuses one. Absent from
        /// an older relay and on errors that are not about a submit.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        local: Option<u64>,
        /// Set when the relay refused the connection itself and is closing it:
        /// [`REFUSED_AUTH`], [`REFUSED_PROTO`] or [`REFUSED_FULL`]. Reconnecting with the same
        /// auth cannot help. [`RETRY`] instead marks a transient failure, on a submit or on the
        /// connection, that a later attempt may get past. Absent from an older relay.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<String>,
        /// The scope of the lock request this refuses, when it refuses one (a step the room
        /// cannot take: [`STEP_UNAVAILABLE`], [`STEP_RATE`]). Absent from an older relay and on
        /// errors that are not about a lock request.
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
        scope: Option<Scope>,
    },
    /// The relay took a [`ClientMsg::Saved`] through `seq`: the join baseline is `seq` now,
    /// so the file this save reflects may be written.
    SavedAck { doc: DocId, seq: u64 },
    /// The relay refused a [`ClientMsg::Saved`] through `seq`. Nothing was dropped and the
    /// baseline did not move. `reason` is in the relay's words.
    SavedRefused { doc: DocId, seq: u64, reason: String },
}

impl ServerMsg {
    /// The document every message belongs to.
    pub fn doc(&self) -> &str {
        match self {
            ServerMsg::Joined { doc, .. }
            | ServerMsg::Op { doc, .. }
            | ServerMsg::LockGranted { doc, .. }
            | ServerMsg::LockDenied { doc, .. }
            | ServerMsg::LockReleased { doc, .. }
            | ServerMsg::LockLost { doc, .. }
            | ServerMsg::PresenceLock { doc, .. }
            | ServerMsg::Presence { doc, .. }
            | ServerMsg::Snapshot { doc, .. }
            | ServerMsg::TextOps { doc, .. }
            | ServerMsg::Frame { doc, .. }
            | ServerMsg::Ephemeral { doc, .. }
            | ServerMsg::Error { doc, .. }
            | ServerMsg::SavedAck { doc, .. }
            | ServerMsg::SavedRefused { doc, .. }
            | ServerMsg::RoomCaps { doc, .. } => doc,
        }
    }

    /// The code of a refusal of the connection itself, when this is one. [`RETRY`] never is:
    /// the hub reconnects past it as after any drop. Nor is a refusal of one request: one that
    /// names the refused lock's `scope`, or carries a step code ([`STEP_UNAVAILABLE`],
    /// [`STEP_RATE`], [`STEP_TOO_LARGE`]), which a relay sends only to a client that asked for
    /// a step.
    pub fn refuses_connection(&self) -> Option<&str> {
        match self {
            ServerMsg::Error { code: Some(code), local: None, scope: None, .. } if code != RETRY && !is_step_refusal(code) => Some(code),
            _ => None,
        }
    }

    /// The step refusal code of an error, when it is one: [`STEP_UNAVAILABLE`], [`STEP_RATE`]
    /// or [`STEP_TOO_LARGE`].
    pub fn step_refusal(&self) -> Option<&str> {
        match self {
            ServerMsg::Error { code: Some(code), .. } if is_step_refusal(code) => Some(code),
            _ => None,
        }
    }

    /// Whether this is a transient relay failure that a later attempt may get past ([`RETRY`]).
    pub fn is_retry(&self) -> bool {
        matches!(self, ServerMsg::Error { code: Some(code), .. } if code == RETRY)
    }
}

/// Whether `code` refuses a step request or a step submit, never the connection.
#[must_use]
pub fn is_step_refusal(code: &str) -> bool {
    matches!(code, STEP_UNAVAILABLE | STEP_RATE | STEP_TOO_LARGE)
}
