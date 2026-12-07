//! Exclusive steps on the relay (step design 2.5, 3, 5, 12-15).
//!
//! A step is a short, room-wide lock (`doc/step`) for one change live editing cannot merge yet.
//! The relay grants it on the bus like any scope, with a short lease that nothing extends, orders
//! exactly one fenced op under it (marked with the grant's token), then releases it by itself.
//! A step too large for one op is staged in parts aside from the room and ordered as one op at
//! its commit (section 13). This module holds the rules that need no IO; the socket handlers in
//! `main.rs` call them under the rooms lock.
//!
//! Who hears what (R1's rules, `craft_collab::proto::CAP_STEPS`): a step code, `room_caps` and
//! `Joined.step` go only to a connection that named `steps` in its handshake. An editor in the
//! room that did not is an older editor, and steps are unavailable while it is there.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use craft_collab::proto::{
    CAP_STEP, REASON_NO_RIGHT, REASON_NO_SAVER, REASON_OFF, REASON_OLD_PEER, STAGE_GRANT_ENDED, STAGE_INCOMPLETE, STAGE_ORDER, STAGE_TOO_LARGE,
    STEP_TOO_LARGE, StepCaps,
};

/// How long a step's grant lasts (design 2.5). Not extended by anything: neither a refresh nor
/// the step's own submit.
pub const STEP_LEASE: Duration = Duration::from_secs(10);

/// The long lease, for a step that asked for it (`slow: true` on the lock request): a
/// layout-heavy command, or one that uploads a blob under the lock (design 3 row 14, 13).
pub const STEP_SLOW_LEASE: Duration = Duration::from_secs(30);

/// The largest step op, in bytes of the decoded yrs update; also the largest staged part
/// (design 2.5, `StepCaps::max_bytes`).
pub const STEP_MAX_BYTES: usize = 4 * 1024 * 1024;

/// Parts one staged step may have. Only a guard against a client counting wrong: the parts
/// together are bounded by what one op can carry, and at [`STEP_MAX_BYTES`] a part that is
/// thousands of parts.
pub const MAX_STAGE_PARTS: u32 = 4096;

/// Capabilities a handshake may name, and how long each may be. Anything past is ignored.
pub const MAX_CAPS: usize = 16;
pub const MAX_CAP_BYTES: usize = 32;

/// The looping-client guard (design 12.2): more than this many step requests from one connection
/// within [`LOOP_WINDOW`] (ten a second for ten seconds) pauses that connection's step requests
/// for [`LOOP_PAUSE`]. Not a limit a person can reach by working: an honest client asks once per
/// command, and again only when the step before it is released.
pub const LOOP_MAX: usize = 100;
pub const LOOP_WINDOW: Duration = Duration::from_secs(10);
pub const LOOP_PAUSE: Duration = Duration::from_secs(5);

/// A refused part or commit is logged (`step_refused`) the first time on a connection, then once
/// in this many: part streams are not under the looping guard, and a client looping on bad parts
/// must not flood the log.
pub const REFUSAL_LOG_EVERY: u64 = 100;

/// How long a refused step request keeps its place in the room's queue once no step runs
/// (design 12.2: others queue, in order): from the step's release, or from the waiter's last
/// request, whichever is later. An honest waiter asks again on the release within a round trip;
/// one that gave up without saying so holds nobody up for longer than this. While a step runs a
/// waiter keeps its place however long the step takes (review N-1, N-2).
pub const STEP_CLAIM_WINDOW: Duration = Duration::from_secs(2);

/// What a step op whose lease is about to lapse needs left of it to be ordered: the lesser of
/// one second and a quarter of its lease. An op checked with less could be ordered after the
/// lease lapsed on the bus and somebody else was granted the step.
pub fn fence_margin(lease: Duration) -> Duration {
    (lease / 4).min(Duration::from_secs(1))
}

/// The replica schema families whose rooms judge a member that names no schema an older editor
/// (design 2.5): `wordcraft/2` and later. Such a room holds `extras`, which a client from
/// before steps would neither keep nor save. The join itself is admitted (review C-1): such a
/// member only turns steps off (`old_peer`), and a no-schema service is no saver.
///
/// GridCraft (`gridcraft/1`, whose live revision 3 builds hold `extras`) and DeckCraft from 3 are
/// strict too (lane G1 fix C3): an older build of the same family is admitted and edits, but
/// steps are off while it is in the room.
const STRICT_FAMILIES: &[(&str, u32)] = &[("wordcraft", 2), ("gridcraft", 1), ("deckcraft", 3)];

/// The relay's step settings.
#[derive(Clone, Debug)]
pub struct StepConfig {
    /// `COLLABCRAFT_STEPS` (on unless `off`, `0` or `false`): the relay's kill switch (design
    /// 6.3). Off, every step request is refused with `step_unavailable` / `off`.
    pub on: bool,
    pub lease: Duration,
    pub slow_lease: Duration,
    pub max_bytes: usize,
}

impl Default for StepConfig {
    fn default() -> Self {
        StepConfig { on: true, lease: STEP_LEASE, slow_lease: STEP_SLOW_LEASE, max_bytes: STEP_MAX_BYTES }
    }
}

impl StepConfig {
    /// The settings `COLLABCRAFT_STEPS` names.
    pub fn from_env_value(raw: &str) -> StepConfig {
        StepConfig { on: parse_steps(raw), ..StepConfig::default() }
    }

    /// The lease for a request: the long one when it asked for it.
    pub fn lease_for(&self, slow: bool) -> Duration {
        if slow { self.slow_lease } else { self.lease }
    }
}

/// Parse `COLLABCRAFT_STEPS`: on unless it is `off`, `0` or `false` (any case).
pub fn parse_steps(raw: &str) -> bool {
    !matches!(raw.trim().to_ascii_lowercase().as_str(), "0" | "false" | "off")
}

/// The capabilities a handshake named (`caps: ["steps"]`), read leniently: anything that is not
/// a list of short strings reads as none, so a malformed field never refuses a connection.
pub fn caps_from(value: Option<&serde_json::Value>) -> Vec<String> {
    let Some(list) = value.and_then(serde_json::Value::as_array) else { return Vec::new() };
    list.iter()
        .filter_map(serde_json::Value::as_str)
        .filter(|c| !c.is_empty() && c.len() <= MAX_CAP_BYTES)
        .take(MAX_CAPS)
        .map(str::to_owned)
        .collect()
}

/// What a connection said about itself in its handshake, kept on the socket.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PeerCaps(pub Vec<String>);

impl PeerCaps {
    /// The connection takes part in steps (`steps`): it may be told step codes and `room_caps`.
    pub fn steps(&self) -> bool {
        craft_collab::proto::names_steps(&self.0)
    }

    /// The connection is a document service that saves steps (`step`).
    pub fn saves_steps(&self) -> bool {
        self.0.iter().any(|c| c == CAP_STEP)
    }
}

/// Whether a room pinned to `pinned` is strict: its family is on the strict list at or past its
/// version (`wordcraft/2`, `wordcraft/2_x1`, `wordcraft/3`). In a strict room a member naming no
/// schema, or another full schema string than the others, is not step-capable (it is admitted).
pub fn is_strict_schema(pinned: &str) -> bool {
    let Some((family, rest)) = pinned.split_once('/') else { return false };
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    let Ok(version) = digits.parse::<u32>() else { return false };
    STRICT_FAMILIES.iter().any(|(f, from)| *f == family && version >= *from)
}

/// One member's part in steps, as the room keeps it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StepMember {
    /// The member named `steps`: it pauses for a step.
    pub steps: bool,
    /// The member is the document service (the relay's service user) and named `step`: it
    /// saves a room's steps.
    pub saver: bool,
    /// The member is the document service, with or without `step`. A service is never an
    /// "older editor": it does not edit what a step pauses.
    pub service: bool,
    /// The member named a replica schema. One that named none in a room pinned to a strict
    /// family (it joined before the room was pinned) counts as an older editor (design 2.5).
    pub schema: bool,
}

/// Why a room takes no steps now, or `None` when it does: [`REASON_OFF`] when switched off,
/// [`REASON_NO_SAVER`] with no step-saving service in the room, [`REASON_OLD_PEER`] with an
/// editor in it that did not name `steps`. `members` is each member's edit right and its part.
pub fn room_reason<'a>(on: bool, members: impl IntoIterator<Item = (bool, &'a StepMember)>) -> Option<&'static str> {
    if !on {
        return Some(REASON_OFF);
    }
    let mut saver = false;
    let mut old = false;
    for (may_edit, member) in members {
        saver |= member.saver;
        old |= may_edit && !member.service && !member.steps;
    }
    if !saver {
        Some(REASON_NO_SAVER)
    } else if old {
        Some(REASON_OLD_PEER)
    } else {
        None
    }
}

/// The step terms one member is told: the room's, unless it may not step itself
/// ([`REASON_NO_RIGHT`]). The room's own reason wins over the member's: switched off is
/// switched off for everybody.
///
/// `max_total` is the most a staged step's parts may add up to (what one op can carry), told
/// with `multipart` so a client refuses a larger step before it stages any of it.
pub fn caps_for(config: &StepConfig, room: Option<&'static str>, may_step: bool, max_total: u64) -> StepCaps {
    let reason = match room {
        Some(REASON_OFF) => Some(REASON_OFF),
        _ if !may_step => Some(REASON_NO_RIGHT),
        other => other,
    };
    StepCaps {
        available: reason.is_none(),
        lease_ms: u64::try_from(config.lease.as_millis()).unwrap_or(u64::MAX),
        max_bytes: config.max_bytes as u64,
        reason: reason.map(str::to_owned),
        multipart: config.on,
        max_total: config.on.then_some(max_total),
    }
}

/// A step's grant, as the room holding it keeps it.
#[derive(Debug)]
pub struct StepGrant {
    /// The holder's peer id, and its ticket's user (for the log).
    pub holder: String,
    pub uid: String,
    /// The fencing token. The step op carries it (`Op.step`).
    pub token: u64,
    pub kind: Option<String>,
    pub lease: Duration,
    pub granted: Instant,
    /// How long the holder waited for the grant, from its first refused request.
    pub wait: Duration,
    /// The one op of this grant was ordered: no other is, and the release is the relay's.
    pub done: bool,
    /// Parts of a step too large for one op, kept aside until the commit (section 13).
    staging: Option<Staging>,
}

/// The parts staged under a grant so far.
#[derive(Debug)]
struct Staging {
    /// The connection that sent them. Its link closing discards them (section 15.1), even when
    /// the peer stays in the room on another connection.
    conn: String,
    of: u32,
    parts: Vec<Vec<u8>>,
    bytes: usize,
}

/// Why a staged part or a commit was refused. Every refusal discards what was staged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StageError {
    /// Not this peer's current grant: released, timed out, granted again, or already ordered.
    GrantEnded,
    /// `n` is not the next part, `n` or `of` is out of range, `of` changed, or the part came
    /// from another connection than the parts before it.
    Order,
    /// One part is past [`StepConfig::max_bytes`] decoded.
    PartTooLarge,
    /// The parts together are past what one op can carry.
    TooLarge,
    /// A part is not base64.
    Invalid,
    /// The commit came before every part.
    Incomplete,
}

impl StageError {
    /// The error code a `steps` client is sent.
    pub fn code(self) -> &'static str {
        match self {
            StageError::GrantEnded => STAGE_GRANT_ENDED,
            StageError::Order => STAGE_ORDER,
            StageError::PartTooLarge => STAGE_TOO_LARGE,
            StageError::TooLarge => STEP_TOO_LARGE,
            StageError::Invalid => crate::CODE_INVALID,
            StageError::Incomplete => STAGE_INCOMPLETE,
        }
    }

    pub fn detail(self) -> &'static str {
        match self {
            StageError::GrantEnded => "that step's grant has ended; nothing was staged or ordered",
            StageError::Order => "that part is out of order; the staged parts were dropped",
            StageError::PartTooLarge => "that part is larger than a step part may be; the staged parts were dropped",
            StageError::TooLarge => "the staged step is larger than one op can carry; the staged parts were dropped",
            StageError::Invalid => "that part is not base64; the staged parts were dropped",
            StageError::Incomplete => "not every part arrived; the staged parts were dropped",
        }
    }
}

impl StepGrant {
    /// What is left of the lease at `now`: when its timer ends the grant.
    pub fn lease_left(&self, now: Instant) -> Duration {
        (self.granted + self.lease).saturating_duration_since(now)
    }

    pub fn new(holder: &str, uid: &str, token: u64, kind: Option<String>, lease: Duration, wait: Duration) -> StepGrant {
        StepGrant { holder: holder.to_owned(), uid: uid.to_owned(), token, kind, lease, granted: Instant::now(), wait, done: false, staging: None }
    }

    /// Whether `peer` may stage or commit under `token`: this is its grant, and its op is not
    /// ordered yet.
    pub fn is_open_for(&self, peer: &str, token: u64) -> bool {
        self.holder == peer && self.token == token && !self.done
    }

    /// The bytes staged so far (for a test of what is kept aside).
    #[cfg(test)]
    pub fn staged_bytes(&self) -> usize {
        self.staging.as_ref().map_or(0, |s| s.bytes)
    }

    /// Whether anything is staged.
    #[cfg(test)]
    pub fn has_staged(&self) -> bool {
        self.staging.is_some()
    }

    /// Drop the parts staged by connection `conn` (its link closed).
    pub fn drop_staging_of(&mut self, conn: &str) -> bool {
        if self.staging.as_ref().is_some_and(|s| s.conn == conn) {
            self.staging = None;
            return true;
        }
        false
    }

    /// Keep part `n` of `of` (decoded `bytes`) from connection `conn`. Part 1 starts the step's
    /// parts again (a holder sending them again after a refusal for now). A refusal drops
    /// whatever was staged. `max_part` is the largest part, `max_total` what one op may carry.
    pub fn stage(&mut self, conn: &str, n: u32, of: u32, bytes: Vec<u8>, max_part: usize, max_total: usize) -> Result<(), StageError> {
        let refused = |grant: &mut StepGrant, e| {
            grant.staging = None;
            Err(e)
        };
        if of == 0 || of > MAX_STAGE_PARTS || n == 0 || n > of {
            return refused(self, StageError::Order);
        }
        if bytes.len() > max_part {
            return refused(self, StageError::PartTooLarge);
        }
        if n == 1 {
            self.staging = Some(Staging { conn: conn.to_owned(), of, parts: Vec::new(), bytes: 0 });
        }
        let next = match &self.staging {
            Some(s) if s.conn == conn && s.of == of => s.parts.len() as u32 + 1,
            _ => return refused(self, StageError::Order),
        };
        if n != next {
            return refused(self, StageError::Order);
        }
        let Some(staging) = self.staging.as_mut() else { return refused(self, StageError::Order) };
        if staging.bytes + bytes.len() > max_total {
            return refused(self, StageError::TooLarge);
        }
        staging.bytes += bytes.len();
        staging.parts.push(bytes);
        Ok(())
    }

    /// Every staged part, in order, as one update, for the commit from `conn`. The parts stay
    /// staged until the op is ordered (the grant then ends with them) or refused for good
    /// ([`StepGrant::drop_staging`]): a commit refused for now (`retry`) is sent again as it was,
    /// with no parts. A commit before every part arrived drops them.
    pub fn staged_update(&mut self, conn: &str) -> Result<Vec<u8>, StageError> {
        match &self.staging {
            Some(s) if s.conn == conn && s.parts.len() as u32 == s.of => Ok(s.parts.concat()),
            _ => {
                self.staging = None;
                Err(StageError::Incomplete)
            }
        }
    }

    /// Drop whatever is staged (its commit was refused for good).
    pub fn drop_staging(&mut self) {
        self.staging = None;
    }
}

/// The looping-client guard (design 12.2), per connection, and the count of each connection's
/// refused parts and commits (for [`LoopGuard::log_refusal`]).
#[derive(Default)]
pub struct LoopGuard {
    seen: HashMap<String, (VecDeque<Instant>, Option<Instant>)>,
    refusals: HashMap<String, u64>,
}

impl LoopGuard {
    /// Count a step request from connection `conn` at `now`. `Err` with how long it is paused
    /// when it is (or now becomes) paused.
    pub fn check(&mut self, conn: &str, now: Instant) -> Result<(), Duration> {
        // Bounded by who asked lately: forget connections with nothing recent.
        self.seen.retain(|_, (at, until)| until.is_some_and(|u| now < u) || at.back().is_some_and(|t| now.duration_since(*t) <= LOOP_WINDOW));
        let (at, until) = self.seen.entry(conn.to_owned()).or_default();
        if let Some(u) = *until {
            if now < u {
                return Err(u - now);
            }
            *until = None;
        }
        while at.front().is_some_and(|t| now.duration_since(*t) > LOOP_WINDOW) {
            at.pop_front();
        }
        at.push_back(now);
        if at.len() > LOOP_MAX {
            at.clear();
            *until = Some(now + LOOP_PAUSE);
            return Err(LOOP_PAUSE);
        }
        Ok(())
    }

    /// Count a refused part or commit of connection `conn`; whether to log it: the first, then
    /// one in [`REFUSAL_LOG_EVERY`].
    pub fn log_refusal(&mut self, conn: &str) -> bool {
        let n = self.refusals.entry(conn.to_owned()).or_default();
        *n += 1;
        (*n - 1).is_multiple_of(REFUSAL_LOG_EVERY)
    }

    /// Forget a connection (it closed).
    pub fn forget(&mut self, conn: &str) {
        self.seen.remove(conn);
        self.refusals.remove(conn);
    }
}

/// Milliseconds, for a log line.
pub fn ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// The structured log lines of design 5.4. One `info` line per event, fields only: no ticket,
/// no document content. The message is the event's name.
pub mod log {
    use super::{StepGrant, ms};

    pub fn granted(room: &str, grant: &StepGrant, seq: u64, peers: usize) {
        tracing::info!(
            target: "collabcraft_relay::steps",
            event = "step_granted",
            room,
            uid = %grant.uid,
            peer = %grant.holder,
            kind = grant.kind.as_deref().unwrap_or(""),
            token = grant.token,
            seq,
            peers,
            lease_ms = ms(grant.lease),
            "step_granted"
        );
    }

    pub fn done(room: &str, grant: &StepGrant, seq: u64, bytes: usize) {
        tracing::info!(
            target: "collabcraft_relay::steps",
            event = "step_done",
            room,
            uid = %grant.uid,
            token = grant.token,
            seq,
            bytes,
            wait_ms = ms(grant.wait),
            hold_ms = ms(grant.granted.elapsed()),
            "step_done"
        );
    }

    /// `reason`: `left`, `timeout` or `unlocked`.
    pub fn released(room: &str, grant: &StepGrant, reason: &str) {
        tracing::info!(
            target: "collabcraft_relay::steps",
            event = "step_released",
            room,
            uid = %grant.uid,
            token = grant.token,
            reason,
            hold_ms = ms(grant.granted.elapsed()),
            "step_released"
        );
    }

    /// `code`: `read_only`, `no_right`, `step_unavailable`, `step_rate`, `step_too_large`,
    /// `fenced`, or a staging code.
    pub fn refused(room: &str, uid: &str, code: &str) {
        tracing::info!(target: "collabcraft_relay::steps", event = "step_refused", room, uid, code, "step_refused");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_kill_switch_reads_off_only_when_said() {
        for off in ["off", "OFF", "0", "false", " off "] {
            assert!(!parse_steps(off), "{off:?}");
        }
        for on in ["", "on", "1", "true", "yes"] {
            assert!(parse_steps(on), "{on:?}");
        }
        assert!(!StepConfig::from_env_value("off").on);
    }

    #[test]
    fn caps_are_read_leniently_and_bounded() {
        use serde_json::json;
        assert_eq!(caps_from(Some(&json!(["steps", 3, "", "step"]))), vec!["steps", "step"]);
        assert!(caps_from(Some(&json!("steps"))).is_empty(), "not a list");
        assert!(caps_from(None).is_empty());
        let many: Vec<String> = (0..40).map(|i| format!("c{i}")).collect();
        assert_eq!(caps_from(Some(&json!(many))).len(), MAX_CAPS);
        assert!(caps_from(Some(&json!(["x".repeat(MAX_CAP_BYTES + 1)]))).is_empty());
        assert!(PeerCaps(vec!["steps".into()]).steps() && !PeerCaps(vec!["steps".into()]).saves_steps());
        assert!(PeerCaps(vec!["step".into()]).saves_steps() && !PeerCaps(vec!["step".into()]).steps());
    }

    #[test]
    fn wordcraft_2_and_later_are_strict() {
        for strict in ["wordcraft/2", "wordcraft/2_x1", "wordcraft/2_x12", "wordcraft/3", "wordcraft/10"] {
            assert!(is_strict_schema(strict), "{strict}");
        }
        for open in ["wordcraft/1", "wordcraft/1_x9", "deckcraft/1", "wordcraft", "wordcraft/x2", "wordcraft2/2"] {
            assert!(!is_strict_schema(open), "{open}");
        }
    }

    /// GridCraft (every `gridcraft/1` build from live revision 3 on holds `extras`) and DeckCraft 3
    /// are strict like WordCraft 2: a member on another full schema string turns steps off.
    #[test]
    fn gridcraft_and_deckcraft_3_are_strict() {
        for strict in ["gridcraft/1", "gridcraft/1_r3_abc", "gridcraft/1_r2_abc", "gridcraft/2", "deckcraft/3", "deckcraft/3_x9", "deckcraft/4"] {
            assert!(is_strict_schema(strict), "{strict}");
        }
        for open in ["deckcraft/1", "deckcraft/2", "deckcraft/2_x", "gridcraft", "gridcraft/x", "pdfcraft/1"] {
            assert!(!is_strict_schema(open), "{open}");
        }
    }

    fn member(steps: bool, saver: bool, service: bool) -> StepMember {
        StepMember { steps, saver, service, schema: true }
    }

    /// `Room::step_available` for each cause (design 7.2).
    #[test]
    fn each_cause_of_no_steps_has_its_reason() {
        let editor = member(true, false, false);
        let saver = member(false, true, true);
        let old = member(false, false, false);
        let old_saver = member(false, false, true);
        assert_eq!(room_reason(true, [(true, &editor), (true, &saver)]), None);
        assert_eq!(room_reason(false, [(true, &editor), (true, &saver)]), Some(REASON_OFF));
        assert_eq!(room_reason(true, [(true, &editor)]), Some(REASON_NO_SAVER));
        assert_eq!(room_reason(true, [(true, &editor), (true, &old_saver)]), Some(REASON_NO_SAVER), "a saver without the cap");
        assert_eq!(room_reason(true, [(true, &editor), (true, &saver), (true, &old)]), Some(REASON_OLD_PEER));
        assert_eq!(room_reason(true, [(true, &editor), (true, &saver), (false, &old)]), None, "an old reader pauses nothing");
        assert_eq!(room_reason(true, [(true, &old), (true, &editor)]), Some(REASON_NO_SAVER), "no saver is said first");
        let config = StepConfig::default();
        let open = caps_for(&config, None, true, 9_000);
        assert!(open.available && open.reason.is_none() && open.multipart);
        assert_eq!(open.max_total, Some(9_000), "the commit total is told with multipart");
        assert_eq!(caps_for(&StepConfig::from_env_value("off"), None, true, 9_000).max_total, None);
        assert_eq!(open.lease_ms, 10_000);
        assert_eq!(open.max_bytes, STEP_MAX_BYTES as u64);
        assert_eq!(caps_for(&config, None, false, 1).reason.as_deref(), Some(REASON_NO_RIGHT));
        assert_eq!(caps_for(&config, Some(REASON_OLD_PEER), false, 1).reason.as_deref(), Some(REASON_NO_RIGHT));
        assert_eq!(caps_for(&config, Some(REASON_OFF), false, 1).reason.as_deref(), Some(REASON_OFF));
        assert_eq!(caps_for(&config, Some(REASON_NO_SAVER), true, 1).reason.as_deref(), Some(REASON_NO_SAVER));
        assert!(!caps_for(&config, Some(REASON_NO_SAVER), true, 1).available);
    }

    fn grant() -> StepGrant {
        StepGrant::new("alice", "alice", 7, Some("layout".into()), STEP_LEASE, Duration::ZERO)
    }

    #[test]
    fn parts_are_kept_in_order_and_taken_whole() {
        let mut g = grant();
        g.stage("s1", 1, 3, vec![1, 2], 4, 100).unwrap();
        g.stage("s1", 2, 3, vec![3], 4, 100).unwrap();
        assert_eq!(g.staged_update("s1"), Err(StageError::Incomplete), "a commit before the last part");
        assert!(!g.has_staged(), "an incomplete commit drops the parts");
        g.stage("s1", 1, 3, vec![1, 2], 4, 100).unwrap();
        g.stage("s1", 2, 3, vec![3], 4, 100).unwrap();
        g.stage("s1", 3, 3, vec![4, 5, 6], 4, 100).unwrap();
        assert_eq!(g.staged_bytes(), 6);
        assert_eq!(g.staged_update("s1"), Ok(vec![1, 2, 3, 4, 5, 6]));
        assert!(g.has_staged(), "the parts stay until the op is ordered or refused for good");
        assert_eq!(g.staged_update("s1"), Ok(vec![1, 2, 3, 4, 5, 6]), "a commit sent again after a retry");
        g.drop_staging();
        assert_eq!(g.staged_update("s1"), Err(StageError::Incomplete), "nothing is left once dropped");
    }

    #[test]
    fn a_refused_part_drops_what_was_staged() {
        let cases: [(&str, u32, u32, usize, StageError); 7] = [
            ("s1", 3, 3, 1, StageError::Order),
            ("s1", 2, 4, 1, StageError::Order),
            ("s2", 2, 3, 1, StageError::Order),
            ("s1", 2, 3, 5, StageError::PartTooLarge),
            ("s1", 0, 3, 1, StageError::Order),
            ("s1", 4, 3, 1, StageError::Order),
            ("s1", 2, 3, 4, StageError::TooLarge),
        ];
        for (conn, n, of, len, want) in cases {
            let mut g = grant();
            g.stage("s1", 1, 3, vec![0; 4], 4, 7).unwrap();
            assert_eq!(g.stage(conn, n, of, vec![0; len], 4, 7), Err(want), "{conn} {n}/{of} of {len}");
            assert!(!g.has_staged(), "{want:?} kept the parts");
        }
        let mut g = grant();
        assert_eq!(g.stage("s1", 1, MAX_STAGE_PARTS + 1, vec![0], 4, 7), Err(StageError::Order));
        assert_eq!(g.stage("s1", 2, 3, vec![0], 4, 7), Err(StageError::Order), "a part 2 with no part 1");
    }

    #[test]
    fn part_one_starts_again_and_another_connection_s_parts_are_its_own() {
        let mut g = grant();
        g.stage("s1", 1, 2, vec![1], 4, 100).unwrap();
        g.stage("s1", 1, 2, vec![9], 4, 100).unwrap();
        g.stage("s1", 2, 2, vec![8], 4, 100).unwrap();
        assert_eq!(g.staged_update("s1"), Ok(vec![9, 8]), "part 1 started the parts again");
        g.stage("s1", 1, 2, vec![1], 4, 100).unwrap();
        assert!(!g.drop_staging_of("s2"), "another connection's link closing");
        assert!(g.has_staged());
        assert!(g.drop_staging_of("s1"));
        assert!(!g.has_staged());
        g.stage("s1", 1, 1, vec![1], 4, 100).unwrap();
        assert_eq!(g.staged_update("s2"), Err(StageError::Incomplete), "a commit from another connection");
    }

    #[test]
    fn refused_parts_are_logged_first_then_one_in_a_hundred() {
        let mut guard = LoopGuard::default();
        let logged: Vec<u32> = (1..=250).filter(|_| guard.log_refusal("s1")).collect();
        assert_eq!(logged, vec![1, 101, 201], "the 1st, 101st and 201st of 250");
        assert!(guard.log_refusal("s2"), "another connection's first");
        guard.forget("s1");
        assert!(guard.log_refusal("s1"), "counted again once the connection is forgotten");
    }

    #[test]
    fn the_fence_margin_is_a_second_or_a_quarter_of_a_short_lease() {
        assert_eq!(fence_margin(STEP_LEASE), Duration::from_secs(1));
        assert_eq!(fence_margin(STEP_SLOW_LEASE), Duration::from_secs(1));
        assert_eq!(fence_margin(Duration::from_millis(1_200)), Duration::from_millis(300));
    }

    #[test]
    fn the_grant_is_open_only_to_its_holder_under_its_token_until_done() {
        let mut g = grant();
        assert!(g.is_open_for("alice", 7));
        assert!(!g.is_open_for("alice", 6) && !g.is_open_for("bob", 7));
        g.done = true;
        assert!(!g.is_open_for("alice", 7));
    }

    /// A writer the test reads back.
    #[derive(Clone, Default)]
    struct Captured(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Design 5.4: one `info` line per grant, done step, release and refusal, with its fields,
    /// and no ticket or document content (none is passed in).
    #[test]
    fn each_step_event_writes_one_line_with_its_fields() {
        let out = Captured::default();
        let writer = out.clone();
        let subscriber = tracing_subscriber::fmt().with_writer(move || writer.clone()).with_ansi(false).finish();
        tracing::subscriber::with_default(subscriber, || {
            let g = grant();
            log::granted("room-1", &g, 41, 2);
            log::done("room-1", &g, 42, 1234);
            log::released("room-1", &g, "timeout");
            log::refused("room-1", "bob", "step_unavailable");
        });
        let text = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 4, "{text}");
        let want: [(&str, &[&str]); 4] = [
            ("step_granted", &["room=\"room-1\"", "uid=alice", "peer=alice", "kind=\"layout\"", "token=7", "seq=41", "peers=2", "lease_ms=10000"]),
            ("step_done", &["uid=alice", "token=7", "seq=42", "bytes=1234", "wait_ms=0", "hold_ms="]),
            ("step_released", &["token=7", "reason=\"timeout\"", "hold_ms="]),
            ("step_refused", &["uid=\"bob\"", "code=\"step_unavailable\""]),
        ];
        for (line, (event, fields)) in lines.iter().zip(want) {
            assert!(line.contains(" INFO ") && line.contains(&format!("event=\"{event}\"")), "{line}");
            for field in fields {
                assert!(line.contains(field), "{event}: {field} missing in {line}");
            }
        }
    }

    #[test]
    fn a_looping_client_is_paused_and_an_honest_one_never_is() {
        let mut guard = LoopGuard::default();
        let t0 = Instant::now();
        // One request a second, for ten minutes: never paused.
        for i in 0..600 {
            assert!(guard.check("honest", t0 + Duration::from_secs(i)).is_ok());
        }
        // A hundred in one second are taken; the next pauses the connection.
        for i in 0..LOOP_MAX {
            assert!(guard.check("loop", t0 + Duration::from_millis(i as u64)).is_ok(), "request {i}");
        }
        let paused = guard.check("loop", t0 + Duration::from_millis(200));
        assert_eq!(paused, Err(LOOP_PAUSE));
        assert_eq!(guard.check("loop", t0 + Duration::from_millis(1_200)), Err(LOOP_PAUSE - Duration::from_secs(1)));
        assert!(guard.check("loop", t0 + Duration::from_millis(200) + LOOP_PAUSE).is_ok(), "the pause ends");
        assert!(guard.check("other", t0 + Duration::from_millis(300)).is_ok(), "other connections go on");
        guard.forget("loop");
        assert!(!guard.seen.contains_key("loop"));
    }
}
