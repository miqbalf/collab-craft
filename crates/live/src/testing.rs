//! An in-memory relay for host tests (feature `test-util`): the interface's tests join a real
//! [`LiveEditing`](crate::LiveEditing) through it, with no socket and no server.
//!
//! It does what a host test needs and no more: numbers every submit and broadcasts it to the
//! room (sender included), refuses edits from a read-only connection with the relay's wording,
//! grants each join a fresh client space, holds one holder per lock scope (grant at the room's
//! sequence, denial naming the holder, release on unlock or a dropped link), fences ordered edits
//! as the relay does (a fencing token per grant, a fenced submit or a refresh refused once the
//! grant is gone, a stale unlock ignored; [`MemRelay::lapse`] lets a lease run out), replays the ops so far to a joiner, keeps the newest
//! ephemeral (caret) per peer and kind, and can drop and restore a connection. It does not save:
//! the crate's own pump tests cover the saver. Not for production use.
//!
//! # Steps
//!
//! [`MemRelay::with_steps`] makes a relay that keeps the step rules of the relay (step design
//! 2.5, 12-15), so an app's tests can run exclusive steps in memory:
//!
//! - **Who may step.** The room takes steps while a document service that named the `step`
//!   capability is in it and every other editor named `steps` ([`MemRelay::connect_with_caps`]);
//!   otherwise `Joined.step` and `room_caps` say `available: false` with the reason
//!   (`no_saver`, `old_peer`; `off` after [`MemRelay::steps_off`]). Step codes and `room_caps`
//!   go only to connections that named `steps`.
//! - **The grant.** One holder at a time, a fencing token per grant, a lease of
//!   [`STEP_LEASE_MS`] ([`STEP_SLOW_LEASE_MS`] when the request said `slow`) that is never extended (a refresh is ignored); `presence_lock` and
//!   `Joined.locks` carry the kind, the token and the lease. A request is refused with
//!   `step_read_only` (a read ticket), `step_unavailable` (with the reason) or a code set with
//!   [`MemRelay::refuse_next_step_request`].
//! - **One op per grant.** The first fenced submit under the grant is ordered with `Op.step`,
//!   then the lock is released (`done`, with the op's sequence). Any later submit under that
//!   token is refused `fenced`. A submit past `max_bytes` is refused `step_too_large`.
//! - **Staging** (when [`MemRelay::set_step_terms`] turns `multipart` on). Parts are kept aside
//!   and never broadcast, replayed to a joiner or counted in the sequence before their commit.
//!   They are discarded at every end of the grant (unlock, the lease, the holder's link), and a
//!   commit under a grant that ended is refused `stage_grant_ended` (step design 15).
//! - **Ends.** [`MemRelay::expire_step`] runs the lease out (`timeout`); a dropped link releases
//!   (`left`); an unlock releases (`unlocked`).
//! - `step_ready` is not retained for joiners.

use std::cell::RefCell;
use std::collections::{HashSet, VecDeque};
use std::rc::Rc;

use craft_collab::{ClientMsg, Hub, LockState, Presence, ReleaseReason, STEP_SCOPE, ServerMsg, StepCaps};
use serde_json::Value;

/// The room every connection of a [`MemRelay`] is in.
pub const ROOM: &str = "test:room:1";

/// The lease a [`MemRelay`] grant names, as the relay's own default.
pub const LEASE_MS: u64 = 60_000;

/// The lease of a step grant in a [`MemRelay::with_steps`] relay.
pub const STEP_LEASE_MS: u64 = 10_000;

/// The lease of a slow step's grant (the lock request said `slow`).
pub const STEP_SLOW_LEASE_MS: u64 = 30_000;

/// The largest step op a [`MemRelay::with_steps`] relay orders by default (step design 12).
pub const STEP_MAX_BYTES: u64 = 4 * 1024 * 1024;

struct Conn {
    pid: String,
    display: String,
    may_edit: bool,
    connected: bool,
    inbox: VecDeque<ServerMsg>,
    /// The tickets the host handed this connection with [`Hub::set_token`], oldest first.
    tokens: Vec<String>,
    /// Sends from this connection fail, as a link that broke under the sender.
    send_fails: bool,
    /// The id space its replica keeps, named on every rejoin ([`Hub::set_space`]).
    space: u32,
    /// The link dropped after the hub read its inbox: what was already read is still handed
    /// over once, as a native hub's reader does with messages it took before the drop.
    read_ahead: bool,
    /// The link drops once [`Hub::connected`] has answered this many more times.
    drops_after: Option<usize>,
    /// The capabilities its handshake named (`steps` for an editor, `step` for a saver).
    caps: Vec<String>,
    /// The link drops after the relay has handled this many more of its messages.
    drops_after_sends: Option<usize>,
    /// The step terms this connection was told last (`Joined.step` or `room_caps`).
    told_caps: Option<StepCaps>,
}

/// The step rules of a [`MemRelay::with_steps`] relay.
#[derive(Default)]
struct StepRules {
    max_bytes: u64,
    multipart: bool,
    /// Switched off (the kill switch): steps are unavailable with reason `off`.
    off: bool,
    /// The next step request is refused with this `(code, reason, retry_ms)`.
    refuse_request: Option<(String, Option<String>, Option<u64>)>,
    /// The next step submit (or commit) is refused with this code, nothing ordered.
    refuse_op: Option<String>,
    /// The next step submit (or commit) gets no answer at all and is never ordered.
    swallow_op: bool,
    /// Grants whose one op was ordered.
    used: HashSet<u64>,
    /// The kind and lease of the step grant held now.
    kind: Option<String>,
    lease_ms: u64,
    /// Parts staged under the grant held now: `(holder, token, of, parts)`.
    staged: Option<(usize, u64, u32, Vec<Vec<u8>>)>,
    /// Parts staged so far, and parts discarded uncommitted.
    parts_staged: usize,
    parts_discarded: usize,
}

#[derive(Default)]
struct Relay {
    seq: u64,
    log: Vec<ServerMsg>,
    conns: Vec<Conn>,
    next_space: u32,
    /// The space each connection was granted at its last join.
    granted: std::collections::HashMap<usize, u32>,
    ephemeral: Vec<(String, String, Value)>,
    /// The holder (connection index) of each locked scope, and its grant's fencing token.
    locks: Vec<(String, usize, u64)>,
    /// The last fencing token handed out for each scope, as the real relay counts them.
    fences: std::collections::HashMap<String, u64>,
    /// Lease refreshes heard, `(scope, token)`, oldest first.
    refreshes: Vec<(String, u64)>,
    /// How many of the next submits the relay refuses for now (the retry code).
    refuse_submits: usize,
    /// How many of the next lock requests the relay refuses for now (the retry code, with the
    /// scope and no `local`: its bus did not answer).
    refuse_locks: usize,
    /// The step rules, when this relay keeps them ([`MemRelay::with_steps`]).
    steps: Option<StepRules>,
}

/// The relay, shared by its hubs.
#[derive(Clone, Default)]
pub struct MemRelay(Rc<RefCell<Relay>>);

/// One connection to a [`MemRelay`].
#[derive(Clone)]
pub struct MemHub {
    relay: MemRelay,
    at: usize,
}

impl MemRelay {
    pub fn new() -> MemRelay {
        MemRelay::default()
    }

    /// Connect `uid` (shown as `display`); `may_edit` false is a read ticket. The relay joins
    /// it at once.
    pub fn connect(&self, uid: &str, display: &str, may_edit: bool) -> MemHub {
        self.connect_with_caps(uid, display, may_edit, &[])
    }

    /// [`MemRelay::connect`] with the handshake's capabilities: `["steps"]` for an editor that
    /// takes part in steps, `["step"]` for a document service that saves them.
    pub fn connect_with_caps(&self, uid: &str, display: &str, may_edit: bool, caps: &[&str]) -> MemHub {
        let mut r = self.0.borrow_mut();
        let at = r.conns.len();
        r.conns.push(Conn {
            pid: format!("{uid}~{at:08x}"),
            display: display.to_owned(),
            may_edit,
            connected: true,
            inbox: VecDeque::new(),
            tokens: Vec::new(),
            send_fails: false,
            space: 0,
            read_ahead: false,
            drops_after: None,
            caps: caps.iter().map(|c| (*c).to_owned()).collect(),
            drops_after_sends: None,
            told_caps: None,
        });
        r.join(at);
        r.announce_caps();
        MemHub { relay: self.clone(), at }
    }

    /// The link of `hub` drops, as a network outage: nothing reaches it or comes from it.
    pub fn drop_link(&self, hub: &MemHub) {
        let mut r = self.0.borrow_mut();
        if let Some(c) = r.conns.get_mut(hub.at) {
            c.connected = false;
            c.inbox.clear();
        }
        r.release_locks_of(hub.at);
        let presence = ServerMsg::Presence { doc: ROOM.into(), roster: r.roster() };
        r.broadcast(&presence, None);
        r.announce_caps();
    }

    /// The link of `hub` drops after the hub already read what was waiting for it: the next
    /// poll still hands that over, while [`Hub::connected`] already says false.
    pub fn drop_link_after_read(&self, hub: &MemHub) {
        let kept = self.0.borrow_mut().conns.get_mut(hub.at).map(|c| std::mem::take(&mut c.inbox)).unwrap_or_default();
        self.drop_link(hub);
        if let Some(c) = self.0.borrow_mut().conns.get_mut(hub.at) {
            c.inbox = kept;
            c.read_ahead = true;
        }
    }

    /// The link of `hub` drops after [`Hub::connected`] has answered `checks` more times, so in
    /// the middle of whatever the client is doing (a native hub's flag flips on another thread).
    pub fn drop_link_after_checks(&self, hub: &MemHub, checks: usize) {
        if let Some(c) = self.0.borrow_mut().conns.get_mut(hub.at) {
            c.drops_after = Some(checks);
        }
    }

    /// The next `count` submits are refused for now (the relay's bus did not answer): the client
    /// sends them again later.
    pub fn refuse_next_submits(&self, count: usize) {
        self.0.borrow_mut().refuse_submits = count;
    }

    /// The next `count` lock requests are refused for now (the relay's bus did not answer): the
    /// client asks again later.
    pub fn refuse_next_locks(&self, count: usize) {
        self.0.borrow_mut().refuse_locks = count;
    }

    /// While `fail`, every send from `hub` returns an error and reaches nobody.
    pub fn fail_sends(&self, hub: &MemHub, fail: bool) {
        if let Some(c) = self.0.borrow_mut().conns.get_mut(hub.at) {
            c.send_fails = fail;
        }
    }

    /// The lease on `scope` runs out without a word to anyone, as a holder paused past its TTL
    /// sees it: its grant is no longer current, and the scope is free to grant again.
    pub fn lapse(&self, scope: &str) {
        self.0.borrow_mut().locks.retain(|(s, _, _)| s != scope);
    }

    /// The lease refreshes heard so far, `(scope, token)`, oldest first.
    pub fn refreshes(&self) -> Vec<(String, u64)> {
        self.0.borrow().refreshes.clone()
    }

    /// Who holds `scope` (a peer id) and under which token.
    pub fn holder(&self, scope: &str) -> Option<(String, u64)> {
        let r = self.0.borrow();
        r.locks.iter().find(|(s, _, _)| s == scope).and_then(|(_, h, t)| Some((r.conns.get(*h)?.pid.clone(), *t)))
    }

    /// `hub`'s relay peer id.
    pub fn peer_id(&self, hub: &MemHub) -> String {
        self.0.borrow().conns.get(hub.at).map(|c| c.pid.clone()).unwrap_or_default()
    }

    /// Put `msg` in `hub`'s inbox as if the relay had sent it (for a message the relay would not
    /// send on its own, such as a lock event naming the receiver).
    pub fn inject(&self, hub: &MemHub, msg: ServerMsg) {
        if let Some(c) = self.0.borrow_mut().conns.get_mut(hub.at) {
            c.inbox.push_back(msg);
        }
    }

    /// The link of `hub` comes back and rejoins, as the hub's own reconnect does.
    pub fn restore_link(&self, hub: &MemHub) {
        let mut r = self.0.borrow_mut();
        if let Some(c) = r.conns.get_mut(hub.at) {
            c.connected = true;
        }
        r.join(hub.at);
        r.announce_caps();
    }

    /// The relay refuses the connection of `hub` itself (`code` as `auth` for an expired
    /// ticket), with `detail` in its words. The link stays up until [`MemRelay::drop_link`].
    pub fn refuse(&self, hub: &MemHub, code: &str, detail: &str) {
        if let Some(c) = self.0.borrow_mut().conns.get_mut(hub.at) {
            c.inbox.push_back(ServerMsg::Error {
                doc: ROOM.into(),
                detail: detail.into(),
                local: None,
                code: Some(code.into()),
                scope: None,
                reason: None,
                retry_ms: None,
            });
        }
    }

    /// The space counter goes back to 0, as a relay restart together with a Valkey flush loses
    /// it while the room's history stays: later joins are granted 1, 2, … again, unless a rejoin
    /// names a higher floor. (A running relay also floors the counter at the highest space it
    /// granted, so a flush alone does not do this.)
    pub fn forget_spaces(&self) {
        self.0.borrow_mut().next_space = 0;
    }

    /// The id space `hub`'s connection was granted at its last join.
    pub fn granted_space(&self, hub: &MemHub) -> Option<u32> {
        self.0.borrow().granted.get(&hub.at).copied()
    }

    /// The id space `hub`'s connection names on every rejoin ([`Hub::set_space`]).
    pub fn named_space(&self, hub: &MemHub) -> u32 {
        self.0.borrow().conns.get(hub.at).map_or(0, |c| c.space)
    }

    /// The relay's sequence: the last op it ordered.
    pub fn seq(&self) -> u64 {
        self.0.borrow().seq
    }

    /// The relay gives up catching `hub` up and sends the room's snapshot instead (a client
    /// that fell too far behind), which breaks a window's link.
    pub fn fall_behind(&self, hub: &MemHub) {
        let mut r = self.0.borrow_mut();
        let seq = r.seq;
        if let Some(c) = r.conns.get_mut(hub.at) {
            c.inbox.push_back(ServerMsg::Snapshot { doc: ROOM.into(), seq, document: Value::Null });
        }
    }

    /// The ordered replay `hub`'s join is waiting for never arrives: its ops are taken out of
    /// the inbox, as a catch-up cut short.
    pub fn cut_replay(&self, hub: &MemHub) {
        if let Some(c) = self.0.borrow_mut().conns.get_mut(hub.at) {
            c.inbox.retain(|m| !matches!(m, ServerMsg::Op { .. }));
        }
    }

    /// The tickets the host handed `hub` with [`Hub::set_token`], oldest first.
    pub fn tokens(&self, hub: &MemHub) -> Vec<String> {
        self.0.borrow().conns.get(hub.at).map(|c| c.tokens.clone()).unwrap_or_default()
    }

    /// A relay that keeps the step rules (see the [module documentation](self)), with the
    /// default terms: [`STEP_MAX_BYTES`], no staging.
    pub fn with_steps() -> MemRelay {
        let relay = MemRelay::new();
        relay.0.borrow_mut().steps = Some(StepRules { max_bytes: STEP_MAX_BYTES, ..StepRules::default() });
        relay
    }

    /// The step terms: the largest op (and part) in bytes, and whether a step may come in parts.
    pub fn set_step_terms(&self, max_bytes: u64, multipart: bool) {
        let mut r = self.0.borrow_mut();
        if let Some(st) = r.steps.as_mut() {
            st.max_bytes = max_bytes;
            st.multipart = multipart;
        }
        r.announce_caps();
    }

    /// Steps are switched off (`on` false) or on again: unavailable with reason `off`.
    pub fn steps_off(&self, off: bool) {
        let mut r = self.0.borrow_mut();
        if let Some(st) = r.steps.as_mut() {
            st.off = off;
        }
        r.announce_caps();
    }

    /// The next step request is refused with `code` (and `reason`, `retry_ms`), as the relay
    /// refuses a looping client (`step_rate`) or one without the right (`step_no_right`).
    pub fn refuse_next_step_request(&self, code: &str, reason: Option<&str>, retry_ms: Option<u64>) {
        if let Some(st) = self.0.borrow_mut().steps.as_mut() {
            st.refuse_request = Some((code.to_owned(), reason.map(str::to_owned), retry_ms));
        }
    }

    /// The next step op (a submit, or a commit) is refused with `code`; nothing is ordered.
    pub fn refuse_next_step_op(&self, code: &str) {
        if let Some(st) = self.0.borrow_mut().steps.as_mut() {
            st.refuse_op = Some(code.to_owned());
        }
    }

    /// The next step op is lost: never ordered and never answered.
    pub fn swallow_next_step_op(&self) {
        if let Some(st) = self.0.borrow_mut().steps.as_mut() {
            st.swallow_op = true;
        }
    }

    /// The step lease runs out now (the relay's timer fires): the lock is released with reason
    /// `timeout` and its staged parts are discarded. A later op under that grant is refused.
    pub fn expire_step(&self) {
        let mut r = self.0.borrow_mut();
        if r.locks.iter().any(|(s, _, _)| s == STEP_SCOPE) {
            r.end_step(ReleaseReason::Timeout);
        }
    }

    /// The link of `hub` drops after the relay has handled `sends` more of its messages (a link
    /// that fails in the middle of a step's parts).
    pub fn drop_link_after_sends(&self, hub: &MemHub, sends: usize) {
        if let Some(c) = self.0.borrow_mut().conns.get_mut(hub.at) {
            c.drops_after_sends = Some(sends);
        }
    }

    /// Parts staged so far, and parts discarded without a commit.
    pub fn staged_parts(&self) -> (usize, usize) {
        self.0.borrow().steps.as_ref().map_or((0, 0), |st| (st.parts_staged, st.parts_discarded))
    }

    /// Parts kept aside now, waiting for their commit.
    pub fn parts_waiting(&self) -> usize {
        self.0.borrow().steps.as_ref().and_then(|st| st.staged.as_ref()).map_or(0, |(_, _, _, p)| p.len())
    }

    /// Every op the relay ordered, in order: what a saver's catch-up or a joiner's replay holds.
    pub fn ops(&self) -> Vec<ServerMsg> {
        self.0.borrow().log.clone()
    }

    /// Nothing is waiting for any connected peer.
    pub fn quiet(&self) -> bool {
        self.0.borrow().conns.iter().all(|c| c.inbox.is_empty() || !c.connected)
    }
}

impl Hub for MemHub {
    fn send(&mut self, msg: ClientMsg) -> craft_collab::Result<()> {
        if self.relay.0.borrow().conns.get(self.at).is_some_and(|c| c.send_fails) {
            return Err(craft_collab::Error::Refused("the link failed".into()));
        }
        self.relay.0.borrow_mut().handle(self.at, msg);
        let due = {
            let mut r = self.relay.0.borrow_mut();
            match r.conns.get_mut(self.at).and_then(|c| c.drops_after_sends.as_mut()) {
                Some(0) => true,
                Some(n) => {
                    *n -= 1;
                    *n == 0
                }
                None => false,
            }
        };
        if due {
            if let Some(c) = self.relay.0.borrow_mut().conns.get_mut(self.at) {
                c.drops_after_sends = None;
            }
            self.relay.drop_link(self);
        }
        Ok(())
    }

    fn poll(&mut self) -> Vec<ServerMsg> {
        let mut r = self.relay.0.borrow_mut();
        let Some(c) = r.conns.get_mut(self.at) else { return Vec::new() };
        if c.connected || std::mem::take(&mut c.read_ahead) { c.inbox.drain(..).collect() } else { Vec::new() }
    }

    fn connected(&self) -> bool {
        let due = {
            let mut r = self.relay.0.borrow_mut();
            let Some(c) = r.conns.get_mut(self.at) else { return false };
            match c.drops_after {
                Some(0) => {
                    c.drops_after = None;
                    true
                }
                Some(n) => {
                    c.drops_after = Some(n - 1);
                    false
                }
                None => false,
            }
        };
        if due {
            self.relay.drop_link_after_read(self);
        }
        self.relay.0.borrow().conns.get(self.at).is_some_and(|c| c.connected)
    }

    fn set_token(&mut self, token: String) {
        if let Some(c) = self.relay.0.borrow_mut().conns.get_mut(self.at) {
            c.tokens.push(token);
        }
    }

    fn set_space(&mut self, space: u32) {
        if let Some(c) = self.relay.0.borrow_mut().conns.get_mut(self.at) {
            c.space = space;
        }
    }

    /// The connection leaves for good, as a closed socket: the room is told.
    fn close(&mut self) {
        self.relay.drop_link(self);
    }
}

impl Relay {
    fn roster(&self) -> Vec<Presence> {
        self.conns
            .iter()
            .filter(|c| c.connected)
            .map(|c| Presence { peer: c.pid.clone(), display: c.display.clone(), access: craft_collab::PeerAccess::from_may_edit(c.may_edit) })
            .collect()
    }

    fn join(&mut self, at: usize) {
        // As the relay does: the counter is first raised to the space a rejoining replica keeps.
        let floor = self.conns.get(at).map_or(0, |c| c.space);
        self.next_space = self.next_space.max(floor) + 1;
        let space = self.next_space;
        self.granted.insert(at, space);
        let roster = self.roster();
        let step_kind = self.steps.as_ref().and_then(|st| st.kind.clone());
        let step_lease = self.steps.as_ref().map_or(STEP_LEASE_MS, |st| st.lease_ms);
        let stepping = self.steps.is_some();
        let locks: Vec<LockState> = self
            .locks
            .iter()
            .filter(|(_, h, _)| *h != at)
            .filter_map(|(scope, h, token)| {
                let mut state = LockState::new(scope.clone(), self.conns.get(*h)?.pid.clone());
                if stepping && scope == STEP_SCOPE {
                    state.kind.clone_from(&step_kind);
                    state.token = Some(*token);
                    state.lease_ms = Some(step_lease);
                }
                Some(state)
            })
            .collect();
        let step = self.caps_for(at);
        if let Some(c) = self.conns.get_mut(at) {
            c.told_caps.clone_from(&step);
        }
        let Some(pid) = self.conns.get(at).map(|c| c.pid.clone()) else { return };
        let joined = ServerMsg::Joined {
            doc: ROOM.into(),
            peer: pid.clone(),
            seq: 0,
            space,
            roster: roster.clone(),
            locks,
            replay_until: Some(self.seq),
            fallback: false,
            text_cap: None,
            heartbeat: false,
            history_lost: false,
            step,
        };
        let replay = self.log.clone();
        let others: Vec<ServerMsg> = self
            .ephemeral
            .iter()
            .filter(|(o, _, _)| *o != pid)
            .map(|(origin, kind, payload)| ServerMsg::Ephemeral {
                doc: ROOM.into(),
                origin: origin.clone(),
                kind: kind.clone(),
                payload: payload.clone(),
            })
            .collect();
        if let Some(conn) = self.conns.get_mut(at) {
            conn.inbox.push_back(joined);
            conn.inbox.extend(replay);
            conn.inbox.extend(others);
        }
        let presence = ServerMsg::Presence { doc: ROOM.into(), roster };
        self.broadcast(&presence, Some(at));
    }

    /// A connection's locks end with its link (or its unlock): everyone is told.
    fn release_locks_of(&mut self, at: usize) {
        if self.steps.is_some() && self.locks.iter().any(|(s, h, _)| s == STEP_SCOPE && *h == at) {
            self.end_step(ReleaseReason::Left);
        }
        let held: Vec<String> = self.locks.iter().filter(|(_, h, _)| *h == at).map(|(s, _, _)| s.clone()).collect();
        self.locks.retain(|(_, h, _)| *h != at);
        for scope in held {
            self.broadcast(&ServerMsg::LockReleased { doc: ROOM.into(), scope, reason: None, seq: None }, Some(at));
        }
    }

    /// The step terms connection `at` is told: `None` when this relay has no steps or the
    /// connection did not name `steps`.
    fn caps_for(&self, at: usize) -> Option<StepCaps> {
        let st = self.steps.as_ref()?;
        let conn = self.conns.get(at)?;
        if !craft_collab::names_steps(&conn.caps) {
            return None;
        }
        let live = || self.conns.iter().filter(|c| c.connected);
        let saver = live().any(|c| c.caps.iter().any(|x| x == craft_collab::CAP_STEP));
        let old = live().any(|c| c.may_edit && !c.caps.iter().any(|x| x == craft_collab::CAP_STEP) && !craft_collab::names_steps(&c.caps));
        let reason = if st.off {
            Some(craft_collab::REASON_OFF)
        } else if !saver {
            Some(craft_collab::REASON_NO_SAVER)
        } else if old {
            Some(craft_collab::REASON_OLD_PEER)
        } else {
            None
        };
        Some(StepCaps {
            available: reason.is_none(),
            lease_ms: STEP_LEASE_MS,
            max_bytes: st.max_bytes,
            reason: reason.map(str::to_owned),
            multipart: st.multipart,
            max_total: None,
        })
    }

    /// Tell every connection that named `steps` the room's step terms, when they changed.
    fn announce_caps(&mut self) {
        let terms: Vec<Option<StepCaps>> = (0..self.conns.len()).map(|at| self.caps_for(at)).collect();
        for (conn, caps) in self.conns.iter_mut().zip(terms) {
            if conn.connected && caps.is_some() && caps != conn.told_caps {
                conn.told_caps.clone_from(&caps);
                conn.inbox.push_back(ServerMsg::RoomCaps { doc: ROOM.into(), step: caps });
            }
        }
    }

    /// A step error to connection `at`, only when it named `steps` (an older client would read
    /// it as a refused connection).
    fn step_error(&mut self, at: usize, code: &str, local: Option<u64>, scope: Option<String>, reason: Option<String>, retry_ms: Option<u64>) {
        let Some(conn) = self.conns.get_mut(at) else { return };
        if !craft_collab::names_steps(&conn.caps) {
            return;
        }
        conn.inbox.push_back(ServerMsg::Error {
            doc: ROOM.into(),
            detail: format!("step refused: {code}"),
            local,
            code: Some(code.to_owned()),
            scope,
            reason,
            retry_ms,
        });
    }

    /// The step grant ends for `reason`: the lock goes, its staged parts are discarded, and the
    /// room is told (the releaser too).
    fn end_step(&mut self, reason: ReleaseReason) {
        let seq = (reason == ReleaseReason::Done).then_some(self.seq);
        self.locks.retain(|(s, _, _)| s != STEP_SCOPE);
        if let Some(st) = self.steps.as_mut() {
            st.kind = None;
            if let Some((_, _, _, parts)) = st.staged.take() {
                st.parts_discarded += parts.len();
            }
        }
        // A holder whose link went is not told (it is gone); everyone else is.
        self.broadcast(&ServerMsg::LockReleased { doc: ROOM.into(), scope: STEP_SCOPE.into(), reason: Some(reason), seq }, None);
    }

    /// The step grant `token` held by `at`, if it is current and has not ordered its op.
    fn holds_step(&self, at: usize, token: u64) -> bool {
        self.locks.iter().any(|(s, h, t)| s == STEP_SCOPE && *h == at && *t == token)
            && self.steps.as_ref().is_some_and(|st| !st.used.contains(&token))
    }

    /// Order `update` as the step op of grant `token` from `at`, then release the lock (`done`).
    fn order_step(&mut self, at: usize, token: u64, local: Option<u64>, update: &[u8]) {
        let Some(origin) = self.conns.get(at).map(|c| c.pid.clone()) else { return };
        let Ok(params) = serde_json::to_value(craft_collab::TextPayload::new(update)) else { return };
        self.seq += 1;
        let op = ServerMsg::Op {
            doc: ROOM.into(),
            seq: self.seq,
            origin,
            local,
            command: craft_collab::CRDT_TEXT.into(),
            params,
            scope: None,
            step: Some(token),
        };
        self.log.push(op.clone());
        self.broadcast(&op, None);
        if let Some(st) = self.steps.as_mut() {
            st.used.insert(token);
        }
        self.end_step(ReleaseReason::Done);
    }

    /// A step's fenced submit or commit: refused, lost or ordered as the knobs and the rules say.
    /// `Ok(())` when the caller goes on to order it.
    fn step_op_allowed(&mut self, at: usize, local: Option<u64>, size: u64) -> bool {
        let Some(st) = self.steps.as_mut() else { return false };
        if std::mem::take(&mut st.swallow_op) {
            return false;
        }
        let refused = st.refuse_op.take();
        let too_large = size > st.max_bytes;
        if let Some(code) = refused {
            self.step_error(at, &code, local, None, None, None);
            return false;
        }
        if too_large {
            self.step_error(at, craft_collab::STEP_TOO_LARGE, local, None, None, None);
            return false;
        }
        true
    }

    /// A step request from `at` (relay with steps): refused, denied or granted.
    fn lock_step(&mut self, at: usize, kind: Option<String>, slow: bool) {
        let lease = if slow { STEP_SLOW_LEASE_MS } else { STEP_LEASE_MS };
        let scope = STEP_SCOPE.to_owned();
        let Some((names_steps, may_edit, me)) = self.conns.get(at).map(|c| (craft_collab::names_steps(&c.caps), c.may_edit, c.pid.clone())) else {
            return;
        };
        if !names_steps {
            // An older client never asks; one that does is not answered with a code it would
            // read as a refused connection.
            return;
        }
        if self.refuse_locks > 0 {
            self.refuse_locks -= 1;
            if let Some(c) = self.conns.get_mut(at) {
                c.inbox.push_back(ServerMsg::Error {
                    doc: ROOM.into(),
                    detail: "the relay's bus did not answer".into(),
                    local: None,
                    code: Some(craft_collab::RETRY.into()),
                    scope: Some(scope),
                    reason: None,
                    retry_ms: Some(0),
                });
            }
            return;
        }
        if !may_edit {
            self.step_error(at, craft_collab::STEP_READ_ONLY, None, Some(scope), None, None);
            return;
        }
        if let Some((code, reason, retry_ms)) = self.steps.as_mut().and_then(|st| st.refuse_request.take()) {
            self.step_error(at, &code, None, Some(scope), reason, retry_ms);
            return;
        }
        if let Some(caps) = self.caps_for(at).filter(|c| !c.available) {
            self.step_error(at, craft_collab::STEP_UNAVAILABLE, None, Some(scope), caps.reason, None);
            return;
        }
        if let Some(h) = self.locks.iter().find(|(s, _, _)| *s == scope).map(|(_, h, _)| *h) {
            let holder = self.conns.get(h).map(|c| c.pid.clone()).unwrap_or_default();
            if let Some(c) = self.conns.get_mut(at) {
                c.inbox.push_back(ServerMsg::LockDenied { doc: ROOM.into(), scope, holder });
            }
            return;
        }
        let token = {
            let last = self.fences.entry(scope.clone()).or_default();
            *last += 1;
            *last
        };
        if let Some(st) = self.steps.as_mut() {
            st.kind.clone_from(&kind);
            st.lease_ms = lease;
        }
        self.broadcast(
            &ServerMsg::PresenceLock { doc: ROOM.into(), scope: scope.clone(), holder: me, kind, token: Some(token), lease_ms: Some(lease) },
            Some(at),
        );
        self.locks.push((scope.clone(), at, token));
        let seq = self.seq;
        if let Some(c) = self.conns.get_mut(at) {
            c.inbox.push_back(ServerMsg::LockGranted { doc: ROOM.into(), scope, seq: Some(seq), token: Some(token), lease_ms: Some(lease) });
        }
    }

    /// A staged part of grant `grant` from `at`.
    fn stage_part(&mut self, at: usize, grant: u64, n: u32, of: u32, bytes: &str) {
        let scope = Some(STEP_SCOPE.to_owned());
        let multipart = self.steps.as_ref().is_some_and(|st| st.multipart);
        if !multipart {
            return;
        }
        if !self.holds_step(at, grant) {
            self.discard_staged();
            self.step_error(at, craft_collab::STAGE_GRANT_ENDED, None, scope, None, None);
            return;
        }
        let Ok(part) = craft_collab::update_from_wire(bytes) else {
            self.discard_staged();
            self.step_error(at, craft_collab::STAGE_ORDER, None, scope, None, None);
            return;
        };
        let Some(st) = self.steps.as_ref() else { return };
        let ours = st.staged.as_ref().filter(|(h, t, o, _)| *h == at && *t == grant && *o == of);
        let have = ours.map_or(0, |(_, _, _, p)| p.len());
        let in_order = n >= 1 && n <= of && n as usize == have + 1 && (n == 1 || ours.is_some());
        let too_large = part.len() as u64 > st.max_bytes;
        if !in_order {
            self.discard_staged();
            self.step_error(at, craft_collab::STAGE_ORDER, None, scope, None, None);
            return;
        }
        if too_large {
            self.discard_staged();
            self.step_error(at, craft_collab::STAGE_TOO_LARGE, None, scope, None, None);
            return;
        }
        let Some(st) = self.steps.as_mut() else { return };
        if n == 1 {
            if let Some((_, _, _, old)) = st.staged.take() {
                st.parts_discarded += old.len();
            }
            st.staged = Some((at, grant, of, Vec::new()));
        }
        if let Some((_, _, _, parts)) = st.staged.as_mut() {
            parts.push(part);
            st.parts_staged += 1;
        }
    }

    fn discard_staged(&mut self) {
        if let Some(st) = self.steps.as_mut()
            && let Some((_, _, _, parts)) = st.staged.take()
        {
            st.parts_discarded += parts.len();
        }
    }

    /// The commit of grant `grant` from `at`: its parts ordered as the step's one op.
    fn commit(&mut self, at: usize, grant: u64, local: Option<u64>) {
        if !self.steps.as_ref().is_some_and(|st| st.multipart) {
            return;
        }
        if !self.holds_step(at, grant) {
            self.discard_staged();
            self.step_error(at, craft_collab::STAGE_GRANT_ENDED, local, Some(STEP_SCOPE.to_owned()), None, None);
            return;
        }
        let whole = match self.steps.as_ref().and_then(|st| st.staged.as_ref()) {
            Some((h, t, of, parts)) if *h == at && *t == grant && parts.len() == *of as usize => parts.concat(),
            _ => {
                self.discard_staged();
                self.step_error(at, craft_collab::STAGE_INCOMPLETE, local, Some(STEP_SCOPE.to_owned()), None, None);
                return;
            }
        };
        if !self.step_op_allowed(at, local, 0) {
            self.discard_staged();
            return;
        }
        if let Some(st) = self.steps.as_mut() {
            st.staged = None;
        }
        self.order_step(at, grant, local, &whole);
    }

    fn broadcast(&mut self, msg: &ServerMsg, except: Option<usize>) {
        for (j, c) in self.conns.iter_mut().enumerate() {
            if Some(j) != except && c.connected {
                c.inbox.push_back(msg.clone());
            }
        }
    }

    fn handle(&mut self, at: usize, msg: ClientMsg) {
        let Some(conn) = self.conns.get_mut(at).filter(|c| c.connected) else { return };
        match msg {
            ClientMsg::Submit { local, command, params, fence, .. } => {
                if !conn.may_edit {
                    conn.inbox.push_back(ServerMsg::Error {
                        doc: ROOM.into(),
                        detail: "read-only access to this file".into(),
                        local: Some(local),
                        code: None,
                        scope: None,
                        reason: None,
                        retry_ms: None,
                    });
                    return;
                }
                if self.refuse_submits > 0 {
                    self.refuse_submits -= 1;
                    conn.inbox.push_back(ServerMsg::Error {
                        doc: ROOM.into(),
                        detail: "the relay's bus did not answer".into(),
                        local: Some(local),
                        code: Some(craft_collab::RETRY.into()),
                        scope: None,
                        reason: None,
                        retry_ms: None,
                    });
                    return;
                }
                if let Some(fence) = fence.as_ref().filter(|f| self.steps.is_some() && f.scope == STEP_SCOPE) {
                    let token = fence.token;
                    if !self.holds_step(at, token) {
                        if let Some(c) = self.conns.get_mut(at) {
                            c.inbox.push_back(ServerMsg::Error {
                                doc: ROOM.into(),
                                detail: format!("you no longer hold {STEP_SCOPE}; that change was not shared"),
                                local: Some(local),
                                code: Some(craft_collab::FENCED.into()),
                                scope: None,
                                reason: None,
                                retry_ms: None,
                            });
                        }
                        return;
                    }
                    let Ok(payload) = serde_json::from_value::<craft_collab::TextPayload>(params.clone()) else { return };
                    let mut update = Vec::new();
                    for op in &payload.ops {
                        match craft_collab::update_from_wire(op) {
                            Ok(u) => update.push(u),
                            Err(_) => return,
                        }
                    }
                    let size = update.iter().map(Vec::len).sum::<usize>() as u64;
                    if !self.step_op_allowed(at, Some(local), size) {
                        return;
                    }
                    let whole = match update.as_slice() {
                        [one] => one.clone(),
                        many => match craft_collab::yrs::merge_updates_v1(many.iter().map(Vec::as_slice)) {
                            Ok(m) => m,
                            Err(_) => return,
                        },
                    };
                    self.order_step(at, token, Some(local), &whole);
                    return;
                }
                if let Some(fence) = fence
                    && !self.locks.iter().any(|(s, h, t)| *s == fence.scope && *h == at && *t == fence.token)
                {
                    if let Some(c) = self.conns.get_mut(at) {
                        c.inbox.push_back(ServerMsg::Error {
                            doc: ROOM.into(),
                            detail: format!("you no longer hold {}; that change was not shared", fence.scope),
                            local: Some(local),
                            code: Some(craft_collab::FENCED.into()),
                            scope: None,
                            reason: None,
                            retry_ms: None,
                        });
                    }
                    return;
                }
                let Some(conn) = self.conns.get_mut(at) else { return };
                let origin = conn.pid.clone();
                self.seq += 1;
                let op = ServerMsg::Op { doc: ROOM.into(), seq: self.seq, origin, local: Some(local), command, params, scope: None, step: None };
                self.log.push(op.clone());
                self.broadcast(&op, None);
            }
            ClientMsg::Ephemeral { kind, payload, .. } => {
                let origin = conn.pid.clone();
                self.ephemeral.retain(|(o, k, _)| !(*o == origin && *k == kind));
                // A joiner never needs an earlier step's readiness (relay rule R1 §7.5).
                if kind != craft_collab::STEP_READY_KIND {
                    self.ephemeral.push((origin.clone(), kind.clone(), payload.clone()));
                }
                self.broadcast(&ServerMsg::Ephemeral { doc: ROOM.into(), origin, kind, payload }, Some(at));
            }
            ClientMsg::Lock { scope, kind, slow, .. } if self.steps.is_some() && scope == STEP_SCOPE => self.lock_step(at, kind, slow),
            ClientMsg::Lock { scope, .. } => {
                if !conn.may_edit {
                    conn.inbox.push_back(ServerMsg::Error {
                        doc: ROOM.into(),
                        detail: "read-only access to this file".into(),
                        local: None,
                        code: None,
                        scope: None,
                        reason: None,
                        retry_ms: None,
                    });
                    return;
                }
                if self.refuse_locks > 0 {
                    self.refuse_locks -= 1;
                    conn.inbox.push_back(ServerMsg::Error {
                        doc: ROOM.into(),
                        detail: "the relay's bus did not answer".into(),
                        local: None,
                        code: Some(craft_collab::RETRY.into()),
                        scope: Some(scope),
                        reason: None,
                        retry_ms: None,
                    });
                    return;
                }
                let me = conn.pid.clone();
                let holder = self.locks.iter().find(|(s, _, _)| *s == scope).map(|(_, h, _)| *h);
                match holder {
                    Some(h) if h != at => {
                        let holder = self.conns.get(h).map(|c| c.pid.clone()).unwrap_or_default();
                        if let Some(c) = self.conns.get_mut(at) {
                            c.inbox.push_back(ServerMsg::LockDenied { doc: ROOM.into(), scope, holder });
                        }
                    }
                    _ => {
                        // Every grant, a re-grant to the holder too, takes a new token.
                        let token = {
                            let last = self.fences.entry(scope.clone()).or_default();
                            *last += 1;
                            *last
                        };
                        if holder.is_none() {
                            self.broadcast(
                                &ServerMsg::PresenceLock {
                                    doc: ROOM.into(),
                                    scope: scope.clone(),
                                    holder: me,
                                    kind: None,
                                    token: None,
                                    lease_ms: None,
                                },
                                Some(at),
                            );
                        }
                        self.locks.retain(|(s, _, _)| *s != scope);
                        self.locks.push((scope.clone(), at, token));
                        let seq = self.seq;
                        if let Some(c) = self.conns.get_mut(at) {
                            c.inbox.push_back(ServerMsg::LockGranted {
                                doc: ROOM.into(),
                                scope,
                                seq: Some(seq),
                                token: Some(token),
                                lease_ms: Some(LEASE_MS),
                            });
                        }
                    }
                }
            }
            // The real relay answers a save report to the reporter alone.
            ClientMsg::Saved { doc, seq } => {
                conn.inbox.push_back(ServerMsg::SavedAck { doc, seq });
            }
            // The whole room hears the release, the releaser too, as the real relay does. A peer
            // that does not hold the scope, or holds it under another grant than the token
            // names, releases nothing.
            ClientMsg::Unlock { scope, token, .. }
                if self.steps.is_some()
                    && scope == STEP_SCOPE
                    && self.locks.iter().any(|(s, h, t)| *s == scope && *h == at && token.is_none_or(|token| token == *t)) =>
            {
                self.end_step(ReleaseReason::Unlocked);
            }
            ClientMsg::Unlock { scope, token, .. }
                if self.locks.iter().any(|(s, h, t)| *s == scope && *h == at && token.is_none_or(|token| token == *t)) =>
            {
                self.locks.retain(|(s, _, _)| *s != scope);
                self.broadcast(&ServerMsg::LockReleased { doc: ROOM.into(), scope, reason: None, seq: None }, None);
            }
            // A step's lease is never extended: a refresh of a step held is not answered.
            ClientMsg::Refresh { scope, token, .. }
                if self.steps.is_some() && scope == STEP_SCOPE && self.locks.iter().any(|(s, h, t)| s == STEP_SCOPE && *h == at && *t == token) =>
            {
                self.refreshes.push((scope, token));
            }
            ClientMsg::StagePart { grant, n, of, bytes, .. } => self.stage_part(at, grant, n, of, &bytes),
            ClientMsg::Commit { grant, local, .. } => self.commit(at, grant, local),
            ClientMsg::Refresh { scope, token, .. } => {
                self.refreshes.push((scope.clone(), token));
                if !self.locks.iter().any(|(s, h, t)| *s == scope && *h == at && *t == token)
                    && let Some(c) = self.conns.get_mut(at)
                {
                    c.inbox.push_back(ServerMsg::LockLost { doc: ROOM.into(), scope, token });
                }
            }
            _ => {}
        }
    }
}
