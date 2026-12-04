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

/// The longest replica schema name a relay takes, in bytes.
pub const MAX_SCHEMA_BYTES: usize = 64;

/// Whether `schema` is a replica schema name a relay takes in a handshake (`"wordcraft/1_x1"`):
/// 1 to [`MAX_SCHEMA_BYTES`] ASCII letters, digits, `.`, `-`, `_` and `/`. The relay's own check
/// (`check_schema` in the relay) is the same rule.
#[must_use]
pub fn is_schema_name(schema: &str) -> bool {
    !schema.is_empty() && schema.len() <= MAX_SCHEMA_BYTES && schema.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | '/'))
}

/// [`ServerMsg::Error`] `code`: a transient relay failure (its bus did not answer). Nothing was
/// ordered or decided, so the same thing may be sent again after a backoff. On a submit
/// ([`ServerMsg::Error::local`] set) [`crate::Live`] keeps the edit and resends it; on a
/// connection the relay closes it and the hub reconnects as after any drop. On a lock request
/// (a step's included, when its bus did not answer: step design row 20) the relay sets the
/// request's `scope` and no `local`, and [`crate::Live`] asks again after `retry_ms` or a
/// backoff. Never a refusal of the connection itself ([`ServerMsg::refuses_connection`]).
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

/// The handshake capability an editor names when it takes part in steps (`caps: ["steps"]`): it
/// pauses for another editor's step, reads every step code below, and listens for `room_caps`.
///
/// **Rule for the relay (R2).** A client from before steps reads any error that carries a code
/// other than [`RETRY`] and no `local` as a refused connection, and stops reconnecting; it also
/// never pauses for a step. So the relay:
///
/// * sends a step code ([`is_step_refusal`]) and [`ServerMsg::RoomCaps`] only to a connection
///   that named this capability ([`names_steps`]); to any other it sends neither (see
///   [`step_error_for`]);
/// * reads an editor in the room that did not name it as an older editor: steps are unavailable
///   there, with [`StepCaps::reason`] [`REASON_OLD_PEER`].
pub const CAP_STEPS: &str = "steps";

/// Whether a handshake's `caps` name [`CAP_STEPS`].
#[must_use]
pub fn names_steps(caps: &[String]) -> bool {
    caps.iter().any(|c| c == CAP_STEPS)
}

/// [`ServerMsg::Error`] `code` on a refused step request: the room cannot take steps now. Carries
/// the request's `scope` and, when the relay knows it, why in `reason` (the
/// [`StepCaps::reason`] codes). Asking again helps only once [`ServerMsg::RoomCaps`] says steps
/// are available.
pub const STEP_UNAVAILABLE: &str = "step_unavailable";

/// [`ServerMsg::Error`] `code` from the guard against a broken client looping (step design
/// section 12: more than about 10 steps a second for 10 s). Not a limit a person can reach by
/// working: section 12 removed the per-user and per-room step limits. Carries the request's
/// `scope`, and in `retry_ms` how long the relay pauses this client. The request is not
/// resent; the app may ask again for a new step after that pause.
pub const STEP_RATE: &str = "step_rate";

/// [`ServerMsg::Error`] `code` on a refused step submit: the op is larger than a step may be
/// ([`StepCaps::max_bytes`]). Nothing was ordered. A larger step goes in parts
/// ([`ClientMsg::StagePart`]) where the room offers them ([`StepCaps::multipart`]). Also on a
/// staged step whose parts together pass [`StepCaps::max_total`] (refused at the part that
/// crosses it, or at the commit). Permanent: sending it again does not help.
pub const STEP_TOO_LARGE: &str = "step_too_large";

/// [`crate::LockEvent::Failed`] `code` this client raises itself, never sent by the relay: a
/// staged step whose commit would reach the relay with too little of its lease left was not
/// committed, and is taken back (its lease ran out, as far as the step is concerned).
pub const STEP_TOO_LATE: &str = "step_too_late";

/// [`ServerMsg::Error`] `code` on a refused step request: this editor's ticket has no step right
/// (step design 5.1). Carries the request's `scope`.
///
/// For step requests only, like every code [`is_step_refusal`] names: a client reads it as a
/// refused [`STEP_SCOPE`] request, and [`step_error_for`] keeps it from a client without
/// [`CAP_STEPS`]. A relay never sends it for anything else (an ordinary refusal has its own code).
pub const STEP_NO_RIGHT: &str = "step_no_right";

/// [`ServerMsg::Error`] `code` on a refused step request: this member may only read the document.
/// Carries the request's `scope`. For step requests only, as [`STEP_NO_RIGHT`].
pub const STEP_READ_ONLY: &str = "step_read_only";

/// [`ServerMsg::Error`] `code` on a refused [`ClientMsg::Commit`]: a part of `1..=of` never
/// arrived. Nothing was ordered and the staged parts are dropped.
pub const STAGE_INCOMPLETE: &str = "stage_incomplete";

/// [`ServerMsg::Error`] `code` on a refused [`ClientMsg::StagePart`]: `n` is not the next part,
/// is past `of`, or `of` changed between parts. The staged parts are dropped.
pub const STAGE_ORDER: &str = "stage_order";

/// [`ServerMsg::Error`] `code` on a refused [`ClientMsg::StagePart`]: its decoded slice is larger
/// than [`StepCaps::max_bytes`]. The parts together may not pass [`StepCaps::max_total`] either
/// (what one op can carry); that is refused [`STEP_TOO_LARGE`]. The staged parts are dropped.
pub const STAGE_TOO_LARGE: &str = "stage_too_large";

/// [`ServerMsg::Error`] `code` on a refused [`ClientMsg::StagePart`] or [`ClientMsg::Commit`]:
/// the grant named is not this peer's current step grant (released, timed out, or another). The
/// staged parts are dropped, as they are whenever a grant ends uncommitted.
pub const STAGE_GRANT_ENDED: &str = "stage_grant_ended";

/// [`StepCaps::reason`]: an editor on a build without steps is in the room (it named no
/// [`CAP_STEPS`]), and would not pause.
pub const REASON_OLD_PEER: &str = "old_peer";

/// [`StepCaps::reason`]: no step-capable document service ([`CAP_STEP`]) is in the room.
pub const REASON_NO_SAVER: &str = "no_saver";

/// [`StepCaps::reason`]: steps are switched off (the `exclusive_steps` kill switch).
pub const REASON_OFF: &str = "off";

/// [`StepCaps::reason`]: this editor has no step right ([`STEP_NO_RIGHT`]).
pub const REASON_NO_RIGHT: &str = "no_right";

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
    /// The largest step op the relay orders, in bytes of the yrs update (decoded, not its base64);
    /// with [`multipart`](Self::multipart), also the largest single [`ClientMsg::StagePart`]
    /// slice, again decoded. [`STAGE_TOO_LARGE`] refuses a part past this; the parts together
    /// are bounded by [`max_total`](Self::max_total).
    #[serde(default)]
    pub max_bytes: u64,
    /// Why steps are not available, as a code the app maps to its own text:
    /// [`REASON_OLD_PEER`], [`REASON_NO_SAVER`], [`REASON_OFF`], [`REASON_NO_RIGHT`], or a later
    /// relay's code the app shows as a general "not available". Absent when available, and
    /// from a relay that does not say.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
    pub reason: Option<String>,
    /// The relay stages a step in parts ([`ClientMsg::StagePart`], [`ClientMsg::Commit`],
    /// step design section 13). A client sends parts only when this is true: a relay without
    /// staging has no handler for those events and would drop them unanswered.
    #[serde(default, skip_serializing_if = "std::ops::Not::not", deserialize_with = "lenient_flag")]
    pub multipart: bool,
    /// With [`multipart`](Self::multipart): the most a staged step's parts may add up to, in
    /// decoded bytes. A commit becomes one op, so this is what one op can carry; a larger step
    /// is refused [`STEP_TOO_LARGE`], and a client should not stage it at all. Absent from a
    /// relay that does not say (read as no bound known), and when steps are off.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
    pub max_total: Option<u64>,
}

/// A large value kept out of the document: the app puts this (as JSON) in an `"extras"` value
/// or a block attribute, and the bytes go to the blob store first (step design section 13). A
/// reader fetches the blob and checks `sha256` before using it; a saver never checkpoints while
/// a reference it holds is unresolved.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobRef {
    /// The blob's SHA-256, lowercase hex: its name in the store and its check.
    pub sha256: String,
    /// Its length in bytes.
    pub len: u64,
    /// Its media type (`image/png`).
    pub mime: String,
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
///
/// A holder counts one only for its own step's token ([`StepReady::for_step`]): ephemerals are
/// latest-wins per peer and a relay replays them to a joiner, so a stale one can arrive. **Rule
/// for the relay (R2):** do not retain `step_ready` for replay; a joiner never needs an earlier
/// step's readiness.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepReady {
    pub token: u64,
    pub seq: u64,
}

impl StepReady {
    /// The payload, when it is a readiness for the step under `token`; `None` for another
    /// step's (stale) or a payload of another shape.
    #[must_use]
    pub fn for_step(payload: &Value, token: u64) -> Option<StepReady> {
        serde_json::from_value::<StepReady>(payload.clone()).ok().filter(|r| r.token == token)
    }
}

/// The payload of a [`STANDBY_KIND`] ephemeral: `on` while this editor's window is hidden.
/// `token` names the step it answers when it was sent during one; then it counts only for that
/// step ([`Standby::for_step`]). Sent without, it holds until the editor sends another.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Standby {
    pub on: bool,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
    pub token: Option<u64>,
}

impl Standby {
    /// Whether the editor is on standby for the step under `token`: `None` when the payload
    /// names another step (stale) or is not a standby.
    #[must_use]
    pub fn for_step(payload: &Value, token: u64) -> Option<bool> {
        serde_json::from_value::<Standby>(payload.clone()).ok().filter(|s| s.token.is_none_or(|t| t == token)).map(|s| s.on)
    }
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

/// [`lenient`] for a flag: anything but `true` reads as false.
fn lenient_flag<'de, D>(d: D) -> Result<bool, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Value::deserialize(d)? == Value::Bool(true))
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
    /// For a step's grant: what was left of its lease when the relay told this joiner, in
    /// milliseconds. A joiner times its pause by it, not by the whole lease. Absent from an
    /// older relay and for any other lock.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
    pub lease_left_ms: Option<u64>,
}

impl LockState {
    /// A held lock with nothing but its scope and holder, as an older relay reports it.
    #[must_use]
    pub fn new(scope: impl Into<Scope>, holder: impl Into<PeerId>) -> LockState {
        LockState { scope: scope.into(), holder: holder.into(), kind: None, token: None, lease_ms: None, lease_left_ms: None }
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
        /// A step for a slow command (a table of contents, fields, an upload under the grant):
        /// the relay grants the long lease (step design 2.5) and says so in
        /// [`ServerMsg::LockGranted::lease_ms`]. Absent (false) otherwise; an older relay
        /// ignores it.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        slow: bool,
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
    /// Part `n` of `of` of a step too large for one op (step design section 13), sent while this
    /// peer holds [`STEP_SCOPE`] under `grant`. **`grant` is the fencing token** of that grant
    /// ([`ServerMsg::LockGranted::token`], the [`Fence::token`] a one-op step carries).
    ///
    /// `bytes` is base64 of the `n`-th slice of the step's yrs update (v1); the slices in order
    /// make the whole update. The relay keeps the parts aside: no peer and no saver sees one.
    /// Nothing answers a part that is taken; a refused one is answered with an error carrying a
    /// staging code ([`STAGE_ORDER`], [`STAGE_TOO_LARGE`], [`STAGE_GRANT_ENDED`]). Parts left
    /// when the grant ends without a [`Commit`](ClientMsg::Commit) are dropped.
    ///
    /// Send only when the room offers it ([`StepCaps::multipart`]).
    StagePart { doc: DocId, grant: u64, n: u32, of: u32, bytes: String },
    /// Order the staged parts under `grant` (the fencing token) as the step's one op: a
    /// [`CRDT_TEXT`] op carrying [`ServerMsg::Op::step`] `= grant`, after which the relay
    /// releases the step as for a one-op step. `local` is echoed in that op, as a submit's is,
    /// so the sender confirms it rather than applies it twice. Refused with
    /// [`STAGE_INCOMPLETE`] or [`STAGE_GRANT_ENDED`], nothing ordered.
    ///
    /// Send only when the room offers it ([`StepCaps::multipart`]).
    Commit {
        doc: DocId,
        grant: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        local: Option<u64>,
    },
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
    ///
    /// For [`STEP_SCOPE`], steps go in order (step design 12.2): while no step runs, `holder` may
    /// name the next waiter rather than a holder, and the step goes to that waiter first. Such a
    /// refusal may also carry `retry_ms`, how long until that waiter's claim on the step lapses
    /// (or, for a step done whose lease the relay still holds, until that lease ends): a client
    /// asks again then, since no [`ServerMsg::LockReleased`] may follow. `holder` naming the
    /// asker itself means a step of its own is still ending: ask again on its release.
    LockDenied {
        doc: DocId,
        scope: Scope,
        holder: PeerId,
        /// When to ask again, in milliseconds, if nothing is heard first. Absent from an older
        /// relay, and while a step runs (its release follows then).
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
        retry_ms: Option<u64>,
    },
    LockReleased {
        doc: DocId,
        scope: Scope,
        /// Why. Absent from an older relay.
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
        reason: Option<ReleaseReason>,
        /// With [`ReleaseReason::Done`]: the sequence of the step's op.
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
        seq: Option<u64>,
        /// For a step: the fencing token of the grant that ended. A late release (a `timeout`
        /// for a step already `done`) names an older grant than the one a client waits on, and
        /// is ignored. Absent from an older relay and for a step's holder leaving.
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
        token: Option<u64>,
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
        /// With [`STEP_UNAVAILABLE`]: why, as a [`StepCaps::reason`] code. Absent otherwise.
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
        reason: Option<String>,
        /// With [`STEP_RATE`]: how long, in milliseconds, the relay pauses this client before it
        /// takes another step request. Absent otherwise.
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient")]
        retry_ms: Option<u64>,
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
    /// names the refused lock's `scope`, or carries a step code ([`is_step_refusal`]).
    ///
    /// A client from before steps does not know either exception, and reads such an error as a
    /// refused connection. That is safe only because a relay sends step codes to no connection
    /// that did not name [`CAP_STEPS`] (see there).
    pub fn refuses_connection(&self) -> Option<&str> {
        match self {
            ServerMsg::Error { code: Some(code), local: None, scope: None, .. } if code != RETRY && !is_step_refusal(code) => Some(code),
            _ => None,
        }
    }

    /// The step refusal code of an error, when it is one ([`is_step_refusal`]).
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

/// Whether `code` refuses a step request, a step submit or a staged step, never the connection.
///
/// Every one of these is final for the request it answers: the client never resends it, and the
/// library raises no notice of its own for it (the relay's `detail` is English and for logs); the
/// app shows its own text for the code. [`STEP_RATE`] included: a new step may be asked for after
/// its `retry_ms`, the refused one is not sent again.
#[must_use]
pub fn is_step_refusal(code: &str) -> bool {
    matches!(
        code,
        STEP_UNAVAILABLE
            | STEP_RATE
            | STEP_TOO_LARGE
            | STEP_NO_RIGHT
            | STEP_READ_ONLY
            | STAGE_INCOMPLETE
            | STAGE_ORDER
            | STAGE_TOO_LARGE
            | STAGE_GRANT_ENDED
    )
}

/// The error a relay sends `peer_caps` (the capabilities its handshake named) for a refused
/// step request, step submit or staged step: the step `code` with `scope`, `reason` and
/// `retry_ms`, to a connection that named [`CAP_STEPS`]; `None` to any other, which never asked
/// for a step and would read the code as a refused connection (see [`CAP_STEPS`]). For R2.
#[must_use]
pub fn step_error_for(peer_caps: &[String], refusal: StepError) -> Option<ServerMsg> {
    names_steps(peer_caps).then_some(ServerMsg::Error {
        doc: refusal.doc,
        detail: refusal.detail,
        local: refusal.local,
        code: Some(refusal.code),
        scope: refusal.scope,
        reason: refusal.reason,
        retry_ms: refusal.retry_ms,
    })
}

/// A step refusal, before [`step_error_for`] decides whether a peer may receive it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StepError {
    pub doc: DocId,
    /// For logs; the app shows its own text for `code`.
    pub detail: String,
    /// One of the codes [`is_step_refusal`] accepts.
    pub code: String,
    pub local: Option<u64>,
    pub scope: Option<Scope>,
    pub reason: Option<String>,
    pub retry_ms: Option<u64>,
}

/// The [`ServerMsg::RoomCaps`] a relay sends `peer_caps`: `Some` only to a connection that named
/// [`CAP_STEPS`]. An older client never listens for the event, so this keeps the rule in one
/// place rather than saving bytes. For R2.
#[must_use]
pub fn room_caps_for(peer_caps: &[String], doc: &str, step: Option<StepCaps>) -> Option<ServerMsg> {
    names_steps(peer_caps).then_some(ServerMsg::RoomCaps { doc: doc.to_owned(), step })
}
