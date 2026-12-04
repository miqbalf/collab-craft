//! The client session: ordering, deduplication and lock bookkeeping.
//!
//! A [`Session`] holds no transport and performs no IO. Feed it [`ServerMsg`] values and it
//! returns [`Effect`] values telling the app what to do. That keeps the hard part, which is
//! ordering, pure and testable, and it means the same logic runs behind a native Socket.IO client
//! and behind the browser's.
//!
//! The ordering rule is the whole design. The relay assigns a strictly increasing `seq` to every
//! edit, and a client applies them in that order and no other. An op that arrives early is held
//! until its predecessors land. An op the client itself sent is confirmed instead of applied,
//! because the app already applied it locally when the user typed.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::Value;

use crate::proto::{ClientMsg, DocId, Fence, LockState, PeerId, Presence, ReleaseReason, Scope, ServerMsg, StepCaps};

/// Ops held past this many waiting for a gap to fill. Beyond it the session asks for a resync,
/// because a gap that wide means something was lost rather than reordered.
///
/// Was 512: generous for normal reordering, but it also meant a connected session sitting
/// behind a genuine hole (a burned sequence number, a dropped message) held every edit silently
/// for as long as it took the room to produce another 512 of them, which in an interactive
/// editor can be minutes. Normal network reordering resolves within a handful of ops, so this
/// is still an order of magnitude past that before the session concludes something was lost.
const MAX_PENDING: usize = 64;

/// What the app should do in response to relay traffic.
#[derive(Clone, Debug, PartialEq)]
pub enum Effect {
    /// Run this command against the document. It came from another peer and is next in order.
    Apply { command: String, params: Value, seq: u64 },
    /// A command this client sent has been ordered. Nothing to apply, the local copy is already
    /// correct, but any optimistic marker on it can be cleared.
    Confirmed { local: u64, seq: u64 },
    /// Replace the whole document, then continue from `seq`.
    Replace { document: Value, seq: u64 },
    /// A lock request succeeded. The app may now edit that scope. `seq` is the room's sequence
    /// when it was granted, when the relay says; `token` the grant's fencing token and
    /// `lease_ms` how long the lease lasts unrefreshed, when the relay fences.
    LockHeld { scope: Scope, seq: Option<u64>, token: Option<u64>, lease_ms: Option<u64> },
    /// This client no longer holds `scope` under `token` (a refresh found the lease gone).
    LockLost { scope: Scope, token: u64 },
    /// A lock request failed. `holder` is who has it; `retry_ms`, when the relay says, when to
    /// ask again ([`ServerMsg::LockDenied`]).
    LockRefused { scope: Scope, holder: PeerId, retry_ms: Option<u64> },
    /// A scope this client held is no longer held. `reason`, `seq` and `token` are the relay's,
    /// when it says ([`ServerMsg::LockReleased`]).
    LockDropped { scope: Scope, reason: Option<ReleaseReason>, seq: Option<u64>, token: Option<u64> },
    /// Somebody else's lock changed. Useful for showing a region as busy.
    RemoteLocks { locks: Vec<LockState> },
    /// Somebody else just took `scope`. Raised with the [`Effect::RemoteLocks`] it belongs to.
    /// `kind`, `token` and `lease_ms` are the relay's, when it says
    /// ([`ServerMsg::PresenceLock`]).
    LockBusy { scope: Scope, holder: PeerId, kind: Option<String>, token: Option<u64>, lease_ms: Option<u64> },
    /// The relay refused this client's request for `scope` with an error naming it (a step the
    /// room cannot take: `code` is [`crate::STEP_UNAVAILABLE`] or [`crate::STEP_RATE`]). The
    /// caller explains it; no [`Effect::Notice`] is raised. `reason` and `retry_ms` are the
    /// relay's ([`ServerMsg::Error`]): why steps are not available, and how long it pauses this
    /// client. A [`crate::RETRY`] code is a refusal for now (the relay's bus did not answer).
    LockFailed { scope: Scope, code: Option<String>, detail: String, reason: Option<String>, retry_ms: Option<u64> },
    /// The op just applied or confirmed at `seq` was a step's change, made under the grant
    /// `token`. Raised right after that op's [`Effect::Apply`] or [`Effect::Confirmed`].
    StepOrdered { token: u64, seq: u64 },
    /// Whether the room can take steps changed: from a join (`None` from a relay without
    /// steps) or a [`ServerMsg::RoomCaps`] that says something else than the last one did.
    RoomCaps { step: Option<StepCaps> },
    /// The roster changed.
    Roster { roster: Vec<Presence> },
    /// Tell the user something was refused.
    Notice { detail: String },
    /// The relay refused this client's submit with counter `local`. Raised next to the
    /// [`Effect::Notice`] for the same error, for a caller tracking that submit; without one
    /// when `code` is [`crate::RETRY`], a transient failure the caller sends again. `reason` and
    /// `retry_ms` are the relay's, as on [`Effect::LockFailed`].
    SubmitRefused { local: u64, detail: String, code: Option<String>, reason: Option<String>, retry_ms: Option<u64> },
    /// The relay took this client's save report through `seq`.
    SavedAck { seq: u64 },
    /// The relay refused this client's save report through `seq`.
    SavedRefused { seq: u64, reason: String },
    /// Send this back to the relay. The session asks for its own resyncs this way.
    Send { msg: ClientMsg },
    /// The relay granted this connection its CRDT id space.
    ///
    /// Nothing may mint a character id before this arrives, so it is an effect rather than a
    /// field a caller has to remember to read.
    Space { space: u32 },
    /// CRDT operations this peer missed before it joined, for one scope.
    ///
    /// Outside the sequence, so no ordering applies. `complete` false means the relay could
    /// not keep them all and the text cannot be rebuilt from the file plus these. `snap` true
    /// means the first op is a checkpoint snapshot.
    TextOps { scope: Scope, ops: Value, complete: bool, snap: bool, more: bool },
    /// An opaque frame from another peer, unread by the relay and by this session.
    Frame { origin: PeerId, payload: String },
    /// Latest-wins state about another peer.
    Ephemeral { origin: PeerId, kind: String, payload: Value },
}

/// One document's shared-editing state.
pub struct Session {
    doc: DocId,
    me: Option<PeerId>,
    /// Highest sequence applied in order.
    applied: u64,
    /// Ops that arrived before their turn, keyed by sequence.
    pending: BTreeMap<u64, ServerMsg>,
    /// This client's own counter for optimistic edits.
    local: u64,
    /// Local counters submitted and not yet confirmed.
    inflight: HashSet<u64>,
    /// Scopes this client holds.
    held: HashSet<Scope>,
    /// The fencing token of each held scope's grant, when the relay fences.
    held_tokens: HashMap<Scope, u64>,
    /// Scopes other peers hold, as the relay described each.
    remote_locks: HashMap<Scope, LockState>,
    roster: Vec<Presence>,
    /// The CRDT id space the relay granted, once it has.
    space: Option<u32>,
    /// Whether the room can take steps, as the relay said last.
    step_caps: Option<StepCaps>,
}

impl Session {
    /// This session's own peer, once the relay has said who it is.
    ///
    /// A roster arrives with everybody in it, including the reader. A
    /// control showing who else is here has to drop itself from that list,
    /// and it cannot do so without knowing which one it is.
    pub fn me(&self) -> Option<&PeerId> {
        self.me.as_ref()
    }
    pub fn new(doc: impl Into<DocId>) -> Session {
        Session {
            doc: doc.into(),
            me: None,
            applied: 0,
            pending: BTreeMap::new(),
            local: 0,
            inflight: HashSet::new(),
            held: HashSet::new(),
            held_tokens: HashMap::new(),
            remote_locks: HashMap::new(),
            roster: Vec::new(),
            space: None,
            step_caps: None,
        }
    }

    /// The CRDT id space the relay granted this connection.
    ///
    /// `None` until the join payload arrives. Minting a character id before then would reuse
    /// another peer's identities.
    pub fn space(&self) -> Option<u32> {
        self.space
    }

    pub fn doc(&self) -> &str {
        &self.doc
    }

    /// This client's peer id, once the relay has assigned one.
    pub fn peer(&self) -> Option<&str> {
        self.me.as_deref()
    }

    /// Highest sequence applied in order.
    pub fn applied(&self) -> u64 {
        self.applied
    }

    pub fn roster(&self) -> &[Presence] {
        &self.roster
    }

    /// Whether this client holds `scope`.
    pub fn holds(&self, scope: &str) -> bool {
        self.held.contains(scope)
    }

    /// Who holds `scope`, when somebody else does.
    pub fn blocked_by(&self, scope: &str) -> Option<&str> {
        self.remote_locks.get(scope).map(|l| l.holder.as_str())
    }

    /// The lock somebody else holds on `scope`, with whatever the relay said of it (a step's
    /// kind, token and lease).
    pub fn remote_lock(&self, scope: &str) -> Option<&LockState> {
        self.remote_locks.get(scope)
    }

    /// Whether the room can take steps, as the relay said last: `None` before a join, and
    /// from a relay without steps.
    pub fn step_caps(&self) -> Option<&StepCaps> {
        self.step_caps.as_ref()
    }

    /// Whether this client may edit `scope` right now.
    ///
    /// An unlocked scope is editable. The optimistic case matters: a scope nobody has claimed is
    /// fair game, and the relay is the arbiter if two peers claim it at once.
    pub fn may_edit(&self, scope: &str) -> bool {
        !self.remote_locks.contains_key(scope)
    }

    /// The message to send when entering the document.
    pub fn join(&self, display: impl Into<String>) -> ClientMsg {
        ClientMsg::Join { doc: self.doc.clone(), display: display.into() }
    }

    /// Ask for a scope.
    pub fn request_lock(&self, scope: impl Into<Scope>) -> ClientMsg {
        ClientMsg::Lock { doc: self.doc.clone(), scope: scope.into(), kind: None, slow: false }
    }

    /// Ask for a scope, saying what it is for: `kind` is a short code the other editors map to
    /// their own text ([`crate::proto::step_kind`]; a kind it refuses is left out, as the relay
    /// would drop it). For a step, `scope` is [`crate::STEP_SCOPE`].
    pub fn request_lock_for(&self, scope: impl Into<Scope>, kind: &str) -> ClientMsg {
        self.request_step_lock(scope, kind, false)
    }

    /// [`request_lock_for`](Self::request_lock_for), saying whether the step is for a slow
    /// command: the relay then grants the long lease.
    pub fn request_step_lock(&self, scope: impl Into<Scope>, kind: &str, slow: bool) -> ClientMsg {
        ClientMsg::Lock { doc: self.doc.clone(), scope: scope.into(), kind: crate::proto::step_kind(kind).map(str::to_owned), slow }
    }

    /// The message reporting that the saved file is covered through `seq`.
    ///
    /// Crate-private on purpose. The relay accepts a save only when the op right after `seq`
    /// is a checkpoint snapshot, because a joiner can start from a snapshot but not from a file
    /// the room has edited. So an app saves through [`crate::Live::checkpoint`], which sends
    /// the snapshot first and reports the save once it is ordered cleanly.
    pub(crate) fn saved_through(&self, seq: u64) -> ClientMsg {
        ClientMsg::Saved { doc: self.doc.clone(), seq }
    }

    /// Give a scope back. Dropping it locally is immediate, because a release cannot be refused.
    pub fn release_lock(&mut self, scope: impl Into<Scope>) -> ClientMsg {
        self.release_grant(scope, None)
    }

    /// Give back the grant of `scope` with fencing token `token` (any grant of this peer's when
    /// `None`). The relay releases nothing for a token that is not the current grant's.
    pub fn release_grant(&mut self, scope: impl Into<Scope>, token: Option<u64>) -> ClientMsg {
        let scope = scope.into();
        self.held.remove(&scope);
        self.held_tokens.remove(&scope);
        ClientMsg::Unlock { doc: self.doc.clone(), scope, token }
    }

    /// Extend the lease on `scope`, held under `token`.
    pub fn refresh_lock(&self, scope: impl Into<Scope>, token: u64) -> ClientMsg {
        ClientMsg::Refresh { doc: self.doc.clone(), scope: scope.into(), token }
    }

    /// Offer a local edit for ordering.
    ///
    /// The app applies the command locally first and calls this to broadcast it, which is what
    /// makes typing feel immediate. The returned message carries a local counter that comes back
    /// as [`Effect::Confirmed`].
    pub fn submit(&mut self, command: impl Into<String>, params: Value, scope: Option<Scope>) -> ClientMsg {
        self.local += 1;
        self.inflight.insert(self.local);
        ClientMsg::Submit { doc: self.doc.clone(), local: self.local, command: command.into(), params, scope, fence: None }
    }

    /// Offer an ordered edit: ordered only while this client holds `fence.scope` under
    /// `fence.token`, refused with [`crate::FENCED`] otherwise. Lock-free in the sense of
    /// [`Session::submit_crdt`] (no `scope`); the fence is what guards it.
    pub fn submit_fenced(&mut self, command: impl Into<String>, params: Value, fence: Option<Fence>) -> ClientMsg {
        let mut msg = self.submit(command, params, None);
        if let ClientMsg::Submit { fence: f, .. } = &mut msg {
            *f = fence;
        }
        msg
    }

    /// Order a step staged in parts under `grant` (the fencing token): a [`ClientMsg::Commit`]
    /// with a fresh `local`, tracked as a submit is, so the op it echoes is confirmed and not
    /// applied twice.
    pub fn commit(&mut self, grant: u64) -> (u64, ClientMsg) {
        self.local += 1;
        self.inflight.insert(self.local);
        (self.local, ClientMsg::Commit { doc: self.doc.clone(), grant, local: Some(self.local) })
    }

    /// Stop awaiting confirmation of `local`: its submit or commit went again under a new
    /// counter, which is the one awaited now. An order of the old one that still arrives is
    /// confirmed all the same ([`Effect::Confirmed`]), so nothing is lost by forgetting it.
    pub fn forget(&mut self, local: u64) {
        self.inflight.remove(&local);
    }

    /// Offer a CRDT operation. Always lock-free: `scope` is omitted even if the
    /// caller would have named a region. Use this for [`crate::CRDT_TEXT`] and
    /// other `crdt.*` commands.
    pub fn submit_crdt(&mut self, command: impl Into<String>, params: Value) -> ClientMsg {
        self.submit(command, params, None)
    }

    /// Offer an opaque frame for pass-through.
    ///
    /// Carries no sequence and no local counter. The relay never decodes it and never stores
    /// it, so a caller that signs and orders its own frames keeps both properties.
    pub fn frame(&self, payload: impl Into<String>) -> ClientMsg {
        ClientMsg::Frame { doc: self.doc.clone(), payload: payload.into() }
    }

    /// Offer latest-wins state about this peer, such as a camera or a selection.
    pub fn ephemeral(&self, kind: impl Into<String>, payload: Value) -> ClientMsg {
        ClientMsg::Ephemeral { doc: self.doc.clone(), kind: kind.into(), payload }
    }

    /// How many local edits are awaiting confirmation.
    pub fn inflight(&self) -> usize {
        self.inflight.len()
    }

    /// Feed one relay message in, get the app's work out.
    ///
    /// A message for another document is ignored, so one handler can serve several sessions.
    pub fn handle(&mut self, msg: ServerMsg) -> Vec<Effect> {
        if msg.doc() != self.doc {
            log::debug!("session {} ignoring a message for {}", self.doc, msg.doc());
            return Vec::new();
        }
        match msg {
            ServerMsg::Joined { peer, seq, space, roster, locks, step, .. } => {
                self.me = Some(peer);
                self.applied = seq;
                self.space = (space > 0).then_some(space);
                // Ops that reached the socket before this message are kept when they are past
                // the join's sequence: the relay may broadcast a live op to a socket that has
                // not been told it joined yet, and that op is in neither the replay nor any
                // later message. Those at or below `seq` are the replay's to deliver.
                self.pending.retain(|&held, _| held > seq);
                self.roster = roster.clone();
                self.remote_locks.clear();
                self.held.clear();
                self.held_tokens.clear();
                let me = self.me.clone().unwrap_or_default();
                for l in &locks {
                    if l.holder == me {
                        self.held.insert(l.scope.clone());
                        if let Some(token) = l.token {
                            self.held_tokens.insert(l.scope.clone(), token);
                        }
                    } else {
                        self.remote_locks.insert(l.scope.clone(), l.clone());
                    }
                }
                let mut out = vec![Effect::Roster { roster }, Effect::RemoteLocks { locks }];
                // Every join says it, so a rejoin to a relay without steps turns them off.
                if step != self.step_caps {
                    self.step_caps.clone_from(&step);
                    out.push(Effect::RoomCaps { step });
                }
                if let Some(space) = self.space {
                    out.push(Effect::Space { space });
                } else {
                    log::warn!("doc {}: the relay granted no id space, so shared typing stays off", self.doc);
                }
                while let Some(next) = self.pending.remove(&(self.applied + 1)) {
                    self.consume(next, &mut out);
                }
                self.drop_seen();
                out
            }

            op @ ServerMsg::Op { .. } => self.take_op(op),

            ServerMsg::Snapshot { document, seq, .. } => {
                self.applied = seq;
                self.pending.clear();
                // Local edits cannot be reconciled against a document we did not derive, so they
                // are dropped. The snapshot already reflects whatever the relay accepted.
                self.inflight.clear();
                vec![Effect::Replace { document, seq }]
            }

            ServerMsg::LockGranted { scope, seq, token, lease_ms, .. } => {
                self.remote_locks.remove(&scope);
                self.held.insert(scope.clone());
                match token {
                    Some(token) => self.held_tokens.insert(scope.clone(), token),
                    None => self.held_tokens.remove(&scope),
                };
                vec![Effect::LockHeld { scope, seq, token, lease_ms }]
            }

            ServerMsg::LockLost { scope, token, .. } => {
                self.held.remove(&scope);
                self.held_tokens.remove(&scope);
                vec![Effect::LockLost { scope, token }]
            }

            ServerMsg::LockDenied { scope, holder, retry_ms, .. } => {
                self.held.remove(&scope);
                self.held_tokens.remove(&scope);
                // A denial names the holder only; what a presence message said of that grant
                // is kept when it is the same holder's. One naming this client itself (its own
                // last step is still ending) is no remote holder.
                match self.remote_locks.get_mut(&scope) {
                    Some(known) if known.holder == holder => {}
                    _ if self.me.as_ref() == Some(&holder) => {}
                    _ => {
                        self.remote_locks.insert(scope.clone(), LockState::new(scope.clone(), holder.clone()));
                    }
                }
                vec![Effect::LockRefused { scope, holder, retry_ms }]
            }

            ServerMsg::LockReleased { scope, reason, seq, token, .. } => {
                // A release naming a grant this client does not know as the scope's now (a late
                // `timeout` for a step already done, while a newer one is held) ends nothing
                // here; it is still told, so a caller that waits on that grant can tell.
                if token.is_none_or(|t| self.held_tokens.get(&scope).is_none_or(|h| *h == t)) {
                    self.held.remove(&scope);
                    self.held_tokens.remove(&scope);
                }
                if token.is_none_or(|t| self.remote_locks.get(&scope).and_then(|l| l.token).is_none_or(|r| r == t)) {
                    self.remote_locks.remove(&scope);
                }
                vec![Effect::LockDropped { scope, reason, seq, token }]
            }

            ServerMsg::PresenceLock { scope, holder, kind, token, lease_ms, .. } => {
                // Somebody else took the scope. Record it so an edit into that
                // region is held back here rather than refused by the relay, and
                // tell the app so it can show the region as busy.
                if self.me.as_deref() == Some(holder.as_str()) {
                    return Vec::new();
                }
                self.held.remove(&scope);
                self.held_tokens.remove(&scope);
                let state = LockState { scope: scope.clone(), holder: holder.clone(), kind: kind.clone(), token, lease_ms, lease_left_ms: None };
                self.remote_locks.insert(scope.clone(), state);
                let mut locks: Vec<LockState> = self.remote_locks.values().cloned().collect();
                locks.sort_by(|a, b| a.scope.cmp(&b.scope));
                vec![Effect::RemoteLocks { locks }, Effect::LockBusy { scope, holder, kind, token, lease_ms }]
            }

            ServerMsg::RoomCaps { step, .. } if step != self.step_caps => {
                self.step_caps.clone_from(&step);
                vec![Effect::RoomCaps { step }]
            }
            ServerMsg::RoomCaps { .. } => Vec::new(),

            ServerMsg::Presence { roster, .. } => {
                self.roster = roster.clone();
                vec![Effect::Roster { roster }]
            }

            ServerMsg::TextOps { scope, ops, complete, snap, more, .. } => vec![Effect::TextOps { scope, ops, complete, snap, more }],

            ServerMsg::Frame { origin, payload, .. } => vec![Effect::Frame { origin, payload }],

            ServerMsg::Ephemeral { origin, kind, payload, .. } => vec![Effect::Ephemeral { origin, kind, payload }],

            // A refused lock request, named by its scope: the caller explains it.
            ServerMsg::Error { detail, local: None, code, scope: Some(scope), reason, retry_ms, .. } => {
                vec![Effect::LockFailed { scope, code, detail, reason, retry_ms }]
            }

            // A step code without a scope still refuses a step, never the connection, and the
            // app has its own text for it: no notice in the relay's words.
            ServerMsg::Error { detail, local: None, code: Some(code), reason, retry_ms, .. } if crate::proto::is_step_refusal(&code) => {
                vec![Effect::LockFailed { scope: crate::proto::STEP_SCOPE.to_owned(), code: Some(code), detail, reason, retry_ms }]
            }

            ServerMsg::Error { detail, local, code, reason, retry_ms, .. } => match local {
                // A transient failure is not news for the user: the edit is sent again.
                // Nor is a fenced refusal: the caller says what it means for the run. Nor is a
                // step refusal, which the app explains in its own words.
                Some(local)
                    if code.as_deref() == Some(crate::proto::RETRY)
                        || code.as_deref() == Some(crate::proto::FENCED)
                        || code.as_deref().is_some_and(crate::proto::is_step_refusal) =>
                {
                    self.inflight.remove(&local);
                    vec![Effect::SubmitRefused { local, detail, code, reason, retry_ms }]
                }
                Some(local) => {
                    self.inflight.remove(&local);
                    vec![Effect::Notice { detail: detail.clone() }, Effect::SubmitRefused { local, detail, code, reason, retry_ms }]
                }
                None => vec![Effect::Notice { detail }],
            },

            ServerMsg::SavedAck { seq, .. } => vec![Effect::SavedAck { seq }],

            ServerMsg::SavedRefused { seq, reason, .. } => vec![Effect::SavedRefused { seq, reason }],
        }
    }

    /// Order one op, draining anything it unblocks.
    fn take_op(&mut self, op: ServerMsg) -> Vec<Effect> {
        let Some(seq) = op_seq(&op) else { return Vec::new() };

        // Already seen. The relay re-sends after a reconnect, so this is normal.
        if seq <= self.applied {
            return Vec::new();
        }

        // Before the first join nothing is known about where the replay starts, so every op is
        // held for the join to sort out.
        if seq > self.applied + 1 || self.me.is_none() {
            // Out of order. Hold it and wait.
            self.pending.insert(seq, op);
            if self.pending.len() > MAX_PENDING {
                log::warn!("doc {}: {} ops held, asking for a resync", self.doc, self.pending.len());
                self.pending.clear();
                return vec![Effect::Send { msg: ClientMsg::Resync { doc: self.doc.clone(), have: self.applied } }];
            }
            return Vec::new();
        }

        let mut out = Vec::new();
        self.consume(op, &mut out);
        // Drain the run that is now contiguous.
        while let Some(next) = self.pending.remove(&(self.applied + 1)) {
            self.consume(next, &mut out);
        }
        self.drop_seen();
        out
    }

    /// Forget held ops at or below what has been applied. They can never be consumed, and left
    /// in place they would count towards the resync threshold for nothing.
    fn drop_seen(&mut self) {
        let applied = self.applied;
        self.pending.retain(|&held, _| held > applied);
    }

    /// Apply or confirm one in-order op.
    fn consume(&mut self, op: ServerMsg, out: &mut Vec<Effect>) {
        let ServerMsg::Op { seq, origin, local, command, params, step, .. } = op else { return };
        self.applied = seq;

        let mine = self.me.as_deref() == Some(origin.as_str());
        match (mine, local) {
            // Our own edit, coming back ordered. The document already has it.
            (true, Some(local)) => {
                self.inflight.remove(&local);
                out.push(Effect::Confirmed { local, seq });
            }
            // Ours but with no counter, which should not happen. Applying it would duplicate the
            // edit, so it is dropped with a note in the log.
            (true, None) => log::warn!("doc {}: own op at seq {seq} carried no local counter", self.doc),
            (false, _) => out.push(Effect::Apply { command, params, seq }),
        }
        if let Some(token) = step {
            out.push(Effect::StepOrdered { token, seq });
        }
    }
}

fn op_seq(op: &ServerMsg) -> Option<u64> {
    match op {
        ServerMsg::Op { seq, .. } => Some(*seq),
        _ => None,
    }
}
