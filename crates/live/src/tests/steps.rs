//! Exclusive steps (step design 2.7, 3, 4.2, 15) end to end through the in-memory relay with its
//! step rules: the holder's machine, the peers' pause, standby, staging, and the room converging
//! through faults (a holder dropping, a refused op, a lease running out, two holders, an older
//! editor in the room).

use std::sync::{Arc, Mutex};

use craft_collab::{ClientMsg, Fence, Hub, ServerMsg, TextPayload};

use super::{Engine, Window, seed};
use crate::step::{DRAIN_MS, FENCE_MARGIN_MS, GIVE_UP_MS, HolderPhase, MIN_ROUND_TRIP_MS, ORDER_SLACK_MS, WATCHDOG_EXTRA_MS};
use crate::testing::{MemHub, STEP_CLAIM_WINDOW_MS, STEP_SLOW_LEASE_MS};
use crate::testing::{MemRelay, ROOM, STEP_LEASE_MS};
use crate::{Access, LiveEditing, LiveStatus, LockAnswer, Release, Resume, SERVICE_UID, SendError, StepEvent, StepFailure, StepSent, StepUndo};

/// The clock every window of a test reads, in milliseconds.
#[derive(Clone, Default)]
struct Clock(Arc<Mutex<f64>>);

impl Clock {
    fn advance(&self, ms: f64) {
        *self.0.lock().unwrap() += ms;
    }
    fn now(&self) -> f64 {
        *self.0.lock().unwrap()
    }
    fn boxed(&self) -> Box<dyn FnMut() -> f64 + Send> {
        let at = self.0.clone();
        Box::new(move || *at.lock().unwrap())
    }
}

/// A window whose handshake named `caps`, on the shared clock.
fn join_caps(relay: &MemRelay, clock: &Clock, uid: &str, access: Access, caps: &[&str]) -> Window {
    join_with_hub(relay, clock, uid, access, caps).0
}

/// [`join_caps`], with a handle on the window's link (to put a message in it).
fn join_with_hub(relay: &MemRelay, clock: &Clock, uid: &str, access: Access, caps: &[&str]) -> (Window, MemHub) {
    let hub = relay.connect_with_caps(uid, &format!("{uid} name"), access == Access::Edit, caps);
    let mut le = LiveEditing::start(hub.clone(), ROOM, seed().as_slice(), access).unwrap();
    le.set_clock(clock.boxed());
    let engine = Engine { doc: seed().into_iter().map(|b| (b.id, b.text)).collect(), ..Engine::default() };
    (Window { engine, le }, hub)
}

/// An editor that takes part in steps.
fn editor(relay: &MemRelay, clock: &Clock, uid: &str) -> Window {
    join_caps(relay, clock, uid, Access::Edit, &[craft_collab::CAP_STEPS])
}

/// The document service that saves the room's steps.
fn saver(relay: &MemRelay, clock: &Clock) -> Window {
    join_caps(relay, clock, SERVICE_UID, Access::Edit, &[craft_collab::CAP_STEP])
}

fn pump_all(ws: &mut [&mut Window]) {
    for _ in 0..4 {
        for w in ws.iter_mut() {
            w.pump();
        }
    }
}

/// Every answer and event of `w` so far.
fn answers(w: &mut Window) -> Vec<LockAnswer> {
    std::iter::from_fn(|| w.le.step_poll()).collect()
}

fn failures(events: &[StepEvent]) -> Vec<StepFailure> {
    events
        .iter()
        .filter_map(|e| match e {
            StepEvent::Failed { why, .. } => Some(*why),
            _ => None,
        })
        .collect()
}

fn resumes(events: &[StepEvent]) -> Vec<Resume> {
    events
        .iter()
        .filter_map(|e| match e {
            StepEvent::Resumed { why, .. } => Some(*why),
            _ => None,
        })
        .collect()
}

/// The holder runs its command: line `id` becomes `text`, sent as the step.
fn run_step(w: &mut Window, id: u64, text: &str) -> Result<(), SendError> {
    let before = w.engine.doc.clone();
    if let Some((_, t)) = w.engine.doc.iter_mut().find(|(i, _)| *i == id) {
        text.clone_into(t);
    }
    w.le.queue().push((before, w.engine.doc.clone()));
    w.le.step_flush(&mut w.engine, StepUndo::Edit).map(|_| ())
}

/// Pump until `w` answers `Drained`; its token.
fn until_drained(w: &mut Window, others: &mut [&mut Window]) -> u64 {
    for _ in 0..20 {
        w.pump();
        for o in others.iter_mut() {
            o.pump();
        }
        while let Some(a) = w.le.step_poll() {
            if let LockAnswer::Drained { token } = a {
                return token;
            }
            assert!(!matches!(a, LockAnswer::Failed(_)), "the step failed: {a:?}");
        }
    }
    panic!("never drained: {:?}", w.le.holding());
}

fn lines(w: &Window) -> Vec<(u64, String)> {
    w.engine.doc.clone()
}

fn same(ws: &[&Window]) {
    let first = lines(ws[0]);
    for w in &ws[1..] {
        assert_eq!(lines(w), first, "the windows differ");
    }
}

/// A room with steps: a saver and editors `alice`, `bob` (and `carol` when `three`).
struct Room {
    relay: MemRelay,
    clock: Clock,
    saver: Window,
}

impl Room {
    fn new() -> Room {
        let relay = MemRelay::with_steps();
        let clock = Clock::default();
        let read = clock.clone();
        relay.set_clock(move || read.now());
        let saver = saver(&relay, &clock);
        Room { relay, clock, saver }
    }
}

// ---- holder machine ----------------------------------------------------------------------------

/// Ask, granted, drained (the peer paused and sent `step_ready`), run, one fenced op marked with
/// the token, ordered, the lock released by the relay; the peer applied it and resumed.
#[test]
fn a_step_runs_once_as_one_op_and_the_room_releases_it() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    assert!(a.le.steps_available(), "{:?}", a.le.live().step_caps());
    let seq = room.relay.seq();

    a.le.step_request("layout", false);
    assert_eq!(a.le.holding().map(|h| h.phase), Some(HolderPhase::Asking));
    let token = until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    assert_eq!(
        b.le.paused().map(|p| (p.token, p.holder.clone(), p.kind.clone(), p.lease_ms)),
        Some((token, "alice name".to_owned(), "layout".to_owned(), STEP_LEASE_MS))
    );
    assert_eq!(a.le.holding().map(|h| h.phase), Some(HolderPhase::Running));

    run_step(&mut a, 1, "stepped").unwrap();
    assert_eq!(a.le.holding().map(|h| h.phase), Some(HolderPhase::Sent));
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);

    let ops = room.relay.ops();
    assert_eq!(ops.len() as u64, seq + 1, "one op for the step");
    assert!(matches!(ops.last(), Some(ServerMsg::Op { step: Some(t), .. }) if *t == token));
    assert!(room.relay.holder(craft_collab::STEP_SCOPE).is_none(), "the relay released the step");
    assert!(answers(&mut a).contains(&LockAnswer::Ordered { token }));
    assert!(a.le.holding().is_none());
    let ev = a.le.take_step_events();
    assert!(ev.iter().any(|e| matches!(e, StepEvent::Done { changed: true, .. })), "{ev:?}");
    assert!(failures(&ev).is_empty());

    let ev = b.le.take_step_events();
    let kinds: Vec<&str> = ev
        .iter()
        .map(|e| match e {
            StepEvent::Paused { .. } => "paused",
            StepEvent::Applied { .. } => "applied",
            StepEvent::Resumed { .. } => "resumed",
            _ => "other",
        })
        .collect();
    assert_eq!(kinds, ["paused", "applied", "resumed"]);
    assert_eq!(resumes(&ev), [Resume::Landed]);
    assert!(b.le.paused().is_none());
    assert_eq!(b.line(1), "stepped");
    same(&[&a, &b, &room.saver]);
}

/// The drain waits for each editor's `step_ready`, and at most `DRAIN_MS` for a silent one.
#[test]
fn the_drain_waits_for_ready_and_at_most_its_bound() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);

    a.le.step_request("table", false);
    for _ in 0..5 {
        a.pump();
    }
    // Bob never pumps, so he never says he is ready.
    assert_eq!(a.le.holding().map(|h| h.phase), Some(HolderPhase::Draining));
    room.clock.advance(DRAIN_MS - 1.0);
    a.pump();
    assert_eq!(a.le.holding().map(|h| h.phase), Some(HolderPhase::Draining), "ran before the bound");
    room.clock.advance(1.0);
    a.pump();
    assert_eq!(a.le.holding().map(|h| h.phase), Some(HolderPhase::Running), "the silent peer held the step past the bound");
    run_step(&mut a, 2, "late").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    same(&[&a, &b, &room.saver]);
    assert_eq!(b.line(2), "late");
}

/// A window on standby (hidden) is not waited for; a read-only one pauses but is not waited for.
#[test]
fn standby_and_read_only_windows_are_not_waited_for() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    let mut r = join_caps(&room.relay, &room.clock, "rita", Access::Read, &[craft_collab::CAP_STEPS]);
    pump_all(&mut [&mut room.saver, &mut a, &mut b, &mut r]);
    b.le.set_standby(true);
    pump_all(&mut [&mut b]);

    a.le.step_request("styles", false);
    a.pump();
    r.pump();
    a.pump();
    a.pump();
    // Neither Bob (hidden) nor Rita (read-only) sent a ready Alice waited for.
    assert_eq!(a.le.holding().map(|h| h.phase), Some(HolderPhase::Running));
    assert!(r.le.paused().is_some(), "a read-only window shows the pause too");
    run_step(&mut a, 1, "styled").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut r, &mut room.saver]);
    same(&[&a, &b, &r, &room.saver]);
    b.le.set_standby(false);
    pump_all(&mut [&mut b]);
}

/// A command that changed nothing gives the lock back at once; so does a release before the run.
#[test]
fn nothing_changed_or_released_gives_the_lock_back() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    let seq = room.relay.seq();

    a.le.step_request("layout", false);
    until_drained(&mut a, &mut [&mut b]);
    assert_eq!(a.le.step_flush(&mut a.engine, StepUndo::Edit), Ok(StepSent::Unchanged));
    assert!(a.le.holding().is_none());
    assert!(room.relay.holder(craft_collab::STEP_SCOPE).is_none());
    assert!(a.le.take_step_events().iter().any(|e| matches!(e, StepEvent::Done { changed: false, .. })));
    pump_all(&mut [&mut a, &mut b]);
    assert_eq!(resumes(&b.le.take_step_events()), [Resume::Released(Release::Unlocked)]);

    a.le.step_request("layout", false);
    a.pump();
    a.le.step_release(None);
    pump_all(&mut [&mut a, &mut b]);
    assert!(room.relay.holder(craft_collab::STEP_SCOPE).is_none(), "the released request still holds");
    assert_eq!(room.relay.seq(), seq, "something was ordered");
    // A send with no step open never reaches the room, and the edit is put back.
    assert_eq!(run_step(&mut a, 1, "stray"), Err(SendError::NotSent(StepFailure::LockLost)));
    assert_eq!(a.line(1), "one");
}

/// A second request while one is open is the same request.
#[test]
fn a_request_while_one_is_open_is_the_same_request() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    pump_all(&mut [&mut room.saver, &mut a]);
    a.le.step_request("layout", false);
    a.le.step_request("table", true);
    let h = a.le.holding().unwrap();
    assert_eq!((h.kind.as_str(), h.slow), ("layout", false));
    let asked = a.le.take_step_events().iter().filter(|e| matches!(e, StepEvent::Asked { .. })).count();
    assert_eq!(asked, 1);
}

/// Two holders ask in the same pump: one runs, the other waits ("Waiting for {name}'s change"),
/// then runs on the new state. Both land, in one order, everywhere.
#[test]
fn two_holders_racing_both_land_in_one_order() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    let mut c = editor(&room.relay, &room.clock, "carol");
    pump_all(&mut [&mut room.saver, &mut a, &mut b, &mut c]);

    a.le.step_request("layout", false);
    b.le.step_request("table", false);
    let ta = until_drained(&mut a, &mut [&mut b, &mut c, &mut room.saver]);
    assert!(answers(&mut b).contains(&LockAnswer::Busy { holder: "alice name".to_owned() }) || b.le.holding().is_some());
    assert_eq!(b.le.holding().map(|h| h.phase), Some(HolderPhase::Denied { holder: "alice name".to_owned() }));
    run_step(&mut a, 1, "A").unwrap();
    let tb = until_drained(&mut b, &mut [&mut a, &mut c, &mut room.saver]);
    assert!(tb > ta);
    run_step(&mut b, 2, "B").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut c, &mut room.saver]);
    same(&[&a, &b, &c, &room.saver]);
    assert_eq!((c.line(1), c.line(2)), ("A", "B"));
    let steps: Vec<u64> = room.relay.ops().iter().filter_map(|m| if let ServerMsg::Op { step, .. } = m { *step } else { None }).collect();
    assert_eq!(steps, [ta, tb]);
    assert!(failures(&a.le.take_step_events()).is_empty() && failures(&b.le.take_step_events()).is_empty());
    // Carol paused twice and resumed on each landing.
    assert_eq!(resumes(&c.le.take_step_events()), [Resume::Landed, Resume::Landed]);
}

/// A request that never gets the lock gives up after ten seconds.
#[test]
fn a_request_gives_up_after_ten_seconds() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("layout", false);
    until_drained(&mut a, &mut [&mut b]);
    b.le.step_request("table", false);
    pump_all(&mut [&mut b]);
    assert!(answers(&mut b).iter().any(|x| matches!(x, LockAnswer::Busy { .. })));
    room.clock.advance(crate::step::GIVE_UP_MS + 1.0);
    b.pump();
    assert_eq!(answers(&mut b), [LockAnswer::Failed(StepFailure::GaveUp)]);
    assert_eq!(failures(&b.le.take_step_events()), [StepFailure::GaveUp]);
    assert!(b.le.holding().is_none());
}

/// The lease runs out before the step is sent: the holder fails with `Timeout`, peers resume.
#[test]
fn a_lease_running_out_before_the_send_fails_the_step() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("layout", false);
    until_drained(&mut a, &mut [&mut b]);
    room.relay.expire_step();
    pump_all(&mut [&mut a, &mut b]);
    assert_eq!(answers(&mut a), [LockAnswer::Failed(StepFailure::Timeout)]);
    assert_eq!(failures(&a.le.take_step_events()), [StepFailure::Timeout]);
    assert_eq!(resumes(&b.le.take_step_events()), [Resume::Released(Release::Timeout)]);
    // The holder's own lease clock ends a step the relay's word never reached.
    a.le.step_request("layout", false);
    until_drained(&mut a, &mut [&mut b]);
    room.clock.advance(STEP_LEASE_MS as f64);
    a.pump();
    assert_eq!(answers(&mut a), [LockAnswer::Failed(StepFailure::Timeout)]);
}

/// The lease runs out after the run, before the op reaches the relay: the op is refused
/// (`fenced`), the run is taken back, the holder is told once, and the room never had it.
#[test]
fn a_lease_expiry_takes_a_late_step_back_and_the_room_converges() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    let mut c = editor(&room.relay, &room.clock, "carol");
    pump_all(&mut [&mut room.saver, &mut a, &mut b, &mut c]);
    a.le.step_request("layout", false);
    until_drained(&mut a, &mut [&mut b, &mut c, &mut room.saver]);
    room.relay.expire_step();
    // The command ran before the release was read.
    run_step(&mut a, 1, "too late").unwrap();
    b.set(2, "typing goes on");
    pump_all(&mut [&mut a, &mut b, &mut c, &mut room.saver]);
    let ev = a.le.take_step_events();
    assert_eq!(failures(&ev), [StepFailure::Timeout], "{ev:?}");
    assert_eq!(answers(&mut a).iter().filter(|x| matches!(x, LockAnswer::Failed(_))).count(), 1);
    assert!(a.engine.seen.contains(&super::Noted::Reset), "the run was not taken back");
    assert_eq!(a.line(1), "one");
    same(&[&a, &b, &c, &room.saver]);
    assert_eq!(c.line(2), "typing goes on");
}

/// The relay refuses the step's op: taken back, told once (event and answer), peers resume when
/// the holder gives the lock back, and every replica is the room's.
#[test]
fn a_refused_step_is_taken_back_once_and_the_room_converges() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    let mut c = editor(&room.relay, &room.clock, "carol");
    pump_all(&mut [&mut room.saver, &mut a, &mut b, &mut c]);
    let seq = room.relay.seq();
    a.le.step_request("table", false);
    until_drained(&mut a, &mut [&mut b, &mut c, &mut room.saver]);
    room.relay.refuse_next_step_op(craft_collab::STEP_TOO_LARGE);
    run_step(&mut a, 1, "refused").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut c, &mut room.saver]);
    assert_eq!(room.relay.seq(), seq);
    assert_eq!(answers(&mut a).last(), Some(&LockAnswer::Failed(StepFailure::TooLarge)));
    assert_eq!(failures(&a.le.take_step_events()), [StepFailure::TooLarge]);
    assert!(room.relay.holder(craft_collab::STEP_SCOPE).is_none());
    assert_eq!(resumes(&b.le.take_step_events()), [Resume::Released(Release::Unlocked)]);
    same(&[&a, &b, &c, &room.saver]);
    assert_eq!(a.line(1), "one");
    // The room takes the next step.
    a.le.step_request("table", false);
    until_drained(&mut a, &mut [&mut b, &mut c, &mut room.saver]);
    run_step(&mut a, 1, "second try").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut c, &mut room.saver]);
    same(&[&a, &b, &c, &room.saver]);
    assert_eq!(c.line(1), "second try");
}

/// A step larger than a room that does not stage takes is refused here: the send says
/// `Refused(TooLarge)`, no `Failed` answer follows, one `Failed` event, nothing reached the room.
#[test]
fn a_step_too_large_for_the_room_is_refused_here_and_told_once() {
    let mut room = Room::new();
    room.relay.set_step_terms(8, false);
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    let seq = room.relay.seq();
    a.le.step_request("table", false);
    until_drained(&mut a, &mut [&mut b]);
    assert_eq!(run_step(&mut a, 1, "a change far larger than eight bytes"), Err(SendError::Refused(StepFailure::TooLarge)));
    pump_all(&mut [&mut a, &mut b]);
    assert!(!answers(&mut a).iter().any(|x| matches!(x, LockAnswer::Failed(_))), "told twice");
    assert_eq!(failures(&a.le.take_step_events()), [StepFailure::TooLarge]);
    assert_eq!(room.relay.seq(), seq);
    assert_eq!(a.line(1), "one", "not taken back");
    same(&[&a, &b]);
}

/// Where the room stages, a large step goes in parts and lands as one op; nobody sees a part.
#[test]
fn a_staged_step_lands_as_one_op() {
    let mut room = Room::new();
    room.relay.set_step_terms(16, true);
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    let seq = room.relay.seq();
    assert!(a.le.step_multipart());
    a.le.step_request("table", false);
    let token = until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    run_step(&mut a, 1, "a step in several parts of at most sixteen bytes").unwrap();
    let (staged, discarded) = room.relay.staged_parts();
    assert!(staged > 1 && discarded == 0, "{staged} {discarded}");
    assert_eq!(room.relay.seq(), seq + 1, "parts or more than one op were ordered");
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert!(answers(&mut a).contains(&LockAnswer::Ordered { token }));
    same(&[&a, &b, &room.saver]);
}

/// Section 15.1 and 15.3: the holder's link drops between parts. The relay discards what was
/// staged, orders nothing, and refuses the parts and commit sent again on the rejoin under the
/// ended grant; the run is taken back and the room converges.
#[test]
fn staged_parts_are_discarded_when_the_link_drops_and_the_old_commit_is_refused() {
    let mut room = Room::new();
    room.relay.set_step_terms(16, true);
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    let seq = room.relay.seq();
    a.le.step_request("table", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    room.relay.drop_link_after_sends(a.le.hub(), 2);
    let sent = run_step(&mut a, 1, "a step in several parts of at most sixteen bytes");
    assert!(matches!(sent, Ok(()) | Err(SendError::Unknown { .. })), "{sent:?}");
    let (staged, discarded) = room.relay.staged_parts();
    assert_eq!((staged, discarded), (2, 2), "the parts were not discarded with the grant");
    assert_eq!(room.relay.seq(), seq);
    pump_all(&mut [&mut b, &mut room.saver]);
    assert_eq!(resumes(&b.le.take_step_events()), [Resume::Released(Release::Left)]);
    a.pump();
    room.relay.restore_link(a.le.hub());
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(room.relay.seq(), seq, "a part or the old commit was ordered");
    let ev = a.le.take_step_events();
    assert_eq!(failures(&ev).len(), 1, "{ev:?}");
    same(&[&a, &b, &room.saver]);
    assert_eq!(b.line(1), "one");
}

/// Section 15.2 and 15.3 at the relay: parts are never broadcast or replayed before their
/// commit, and a commit under a grant that ended is refused.
#[test]
fn the_relay_keeps_parts_aside_and_refuses_a_commit_after_the_grant() {
    let relay = MemRelay::with_steps();
    relay.set_step_terms(64, true);
    let _saver = relay.connect_with_caps(SERVICE_UID, "service", true, &[craft_collab::CAP_STEP]);
    let mut holder = relay.connect_with_caps("alice", "Alice", true, &[craft_collab::CAP_STEPS]);
    let mut peer = relay.connect_with_caps("bob", "Bob", true, &[craft_collab::CAP_STEPS]);
    holder.poll();
    peer.poll();
    holder.send(ClientMsg::Lock { doc: ROOM.into(), scope: craft_collab::STEP_SCOPE.into(), kind: Some("table".into()), slow: false }).unwrap();
    let token = holder.poll().iter().find_map(|m| if let ServerMsg::LockGranted { token, .. } = m { *token } else { None }).unwrap();
    let part = craft_collab::update_to_wire(b"abc");
    holder.send(ClientMsg::StagePart { doc: ROOM.into(), grant: token, n: 1, of: 2, bytes: part.clone() }).unwrap();
    assert!(!peer.poll().iter().any(|m| matches!(m, ServerMsg::Op { .. })), "a part was broadcast");
    let mut joiner = relay.connect_with_caps("carol", "Carol", true, &[craft_collab::CAP_STEPS]);
    assert!(!joiner.poll().iter().any(|m| matches!(m, ServerMsg::Op { .. })), "a part was replayed");
    assert_eq!(relay.parts_waiting(), 1);
    relay.expire_step();
    assert_eq!(relay.parts_waiting(), 0, "the parts outlived the grant");
    holder.send(ClientMsg::StagePart { doc: ROOM.into(), grant: token, n: 2, of: 2, bytes: part }).unwrap();
    holder.send(ClientMsg::Commit { doc: ROOM.into(), grant: token, local: Some(99) }).unwrap();
    let codes: Vec<Option<String>> =
        holder.poll().into_iter().filter_map(|m| if let ServerMsg::Error { code, .. } = m { Some(code) } else { None }).collect();
    assert!(codes.contains(&Some(craft_collab::STAGE_GRANT_ENDED.to_owned())), "{codes:?}");
    assert_eq!(relay.seq(), 0);
}

/// One op per grant: a second fenced submit under the same token is refused `fenced`.
#[test]
fn the_relay_orders_one_op_per_grant() {
    let relay = MemRelay::with_steps();
    let _saver = relay.connect_with_caps(SERVICE_UID, "service", true, &[craft_collab::CAP_STEP]);
    let mut holder = relay.connect_with_caps("alice", "Alice", true, &[craft_collab::CAP_STEPS]);
    holder.poll();
    holder.send(ClientMsg::Lock { doc: ROOM.into(), scope: craft_collab::STEP_SCOPE.into(), kind: Some("layout".into()), slow: false }).unwrap();
    let token = holder.poll().iter().find_map(|m| if let ServerMsg::LockGranted { token, .. } = m { *token } else { None }).unwrap();
    let mut doc = craft_collab::LiveDoc::seeded(&seed()).unwrap();
    doc.set_client(7).unwrap();
    let update = doc.insert_text(1, 0, "x", &serde_json::Map::new()).unwrap();
    let submit = |local| ClientMsg::Submit {
        doc: ROOM.into(),
        local,
        command: craft_collab::CRDT_TEXT.into(),
        params: serde_json::to_value(TextPayload::new(&update)).unwrap(),
        scope: None,
        fence: Some(Fence { scope: craft_collab::STEP_SCOPE.into(), token }),
    };
    holder.send(submit(1)).unwrap();
    holder.send(submit(2)).unwrap();
    let got = holder.poll();
    assert!(got.iter().any(|m| matches!(m, ServerMsg::Op { step: Some(t), local: Some(1), .. } if *t == token)));
    assert!(got.iter().any(|m| matches!(m, ServerMsg::LockReleased { reason: Some(craft_collab::ReleaseReason::Done), seq: Some(1), .. })));
    assert!(got.iter().any(|m| matches!(m, ServerMsg::Error { local: Some(2), code: Some(c), .. } if c == craft_collab::FENCED)), "{got:?}");
    assert_eq!(relay.seq(), 1);
}

/// The relay's refusal codes reach the holder as their failures, without a notice.
#[test]
fn refusal_codes_end_a_request_with_their_failure() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    pump_all(&mut [&mut room.saver, &mut a]);
    for (code, why) in [(craft_collab::STEP_RATE, StepFailure::Rate), (craft_collab::STEP_NO_RIGHT, StepFailure::NoRight)] {
        room.relay.refuse_next_step_request(code, None, Some(500));
        a.le.step_request("layout", false);
        pump_all(&mut [&mut a]);
        assert_eq!(answers(&mut a), [LockAnswer::Failed(why)], "{code}");
        assert_eq!(failures(&a.le.take_step_events()), [why]);
        assert!(a.le.holding().is_none());
    }
    assert!(a.le.take_notices().is_empty(), "the library raised a notice");
    // A read-only ticket never asks.
    let mut r = join_caps(&room.relay, &room.clock, "rita", Access::Read, &[craft_collab::CAP_STEPS]);
    pump_all(&mut [&mut r]);
    r.le.step_request("layout", false);
    assert_eq!(answers(&mut r), [LockAnswer::Failed(StepFailure::ReadOnly)]);
    // A relay that does not answer for now is asked again (R1's retry caps), then grants.
    room.relay.refuse_next_locks(1);
    a.le.step_request("layout", false);
    for _ in 0..40 {
        a.pump();
        std::thread::sleep(std::time::Duration::from_millis(10));
        if a.le.holding().is_some_and(|h| h.token.is_some()) {
            break;
        }
    }
    assert!(a.le.holding().and_then(|h| h.token).is_some(), "the step was not asked again");
}

// ---- unknown outcomes ----------------------------------------------------------------------------

/// The op was ordered but its echo was lost with the link: the rejoin's catch-up settles it as
/// ordered, nothing is sent twice, and the room converges.
#[test]
fn an_ordered_step_whose_echo_was_lost_settles_on_the_rejoin() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    let seq = room.relay.seq();
    a.le.step_request("layout", false);
    let token = until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    room.relay.drop_link_after_sends(a.le.hub(), 1);
    run_step(&mut a, 1, "in").unwrap();
    a.pump();
    room.relay.restore_link(a.le.hub());
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(room.relay.seq(), seq + 1);
    assert!(answers(&mut a).contains(&LockAnswer::Ordered { token }));
    assert!(failures(&a.le.take_step_events()).is_empty());
    same(&[&a, &b, &room.saver]);
    assert_eq!(b.line(1), "in");
}

/// The send failed under the holder (outcome unknown, here never delivered): the step is kept,
/// sent again on the rejoin under the ended grant, refused, taken back, told once.
#[test]
fn an_unknown_send_is_settled_by_the_room_never_silently() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    let seq = room.relay.seq();
    a.le.step_request("layout", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    room.relay.fail_sends(a.le.hub(), true);
    assert_eq!(run_step(&mut a, 1, "lost"), Err(SendError::Unknown { why: StepFailure::LinkLost, undo_steps: 2 }));
    assert_eq!(a.le.holding().map(|h| h.phase), Some(HolderPhase::Sent));
    room.relay.drop_link(a.le.hub());
    room.relay.fail_sends(a.le.hub(), false);
    a.pump();
    room.clock.advance(STEP_LEASE_MS as f64 + ORDER_SLACK_MS + 1.0);
    a.pump();
    assert_eq!(a.le.holding().map(|h| h.phase), Some(HolderPhase::Sent), "settled while the link was down");
    room.relay.restore_link(a.le.hub());
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(room.relay.seq(), seq);
    let ev = a.le.take_step_events();
    assert_eq!(failures(&ev).len(), 1, "{ev:?}");
    assert!(a.le.holding().is_none());
    assert!(matches!(a.le.status(), LiveStatus::Live { .. }), "{:?}", a.le.status());
    same(&[&a, &b, &room.saver]);
    assert_eq!(a.line(1), "one");
}

/// CD-1: the hub delivered the step, then reported an error. The counter is kept, so the room's
/// echo is the holder's own order: the step is ordered once (no resend under a new counter),
/// the holder gets its ordered event, its next Undo is sent, and the peers converge.
#[test]
fn a_step_delivered_before_the_send_errs_is_ordered_once_and_undone() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    let seq = room.relay.seq();
    a.le.step_request("layout", false);
    let token = until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    room.relay.lose_answer(a.le.hub(), true);
    let sent = run_step(&mut a, 1, "in");
    room.relay.lose_answer(a.le.hub(), false);
    let Err(SendError::Unknown { undo_steps, .. }) = sent else { panic!("{sent:?}") };
    assert!(undo_steps > 0);
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    // Let any retry backoff run out: nothing may go out a second time.
    room.clock.advance(60_000.0);
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(room.relay.seq(), seq + 1, "the step was ordered more than once");
    assert!(answers(&mut a).contains(&LockAnswer::Ordered { token }), "the holder never saw its step ordered");
    assert!(failures(&a.le.take_step_events()).is_empty());
    assert_eq!(b.line(1), "in");
    same(&[&a, &b, &room.saver]);
    // The holder's next Undo goes out.
    a.le.step_request("layout", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    let undone = a.le.step_undo(&mut a.engine, false, |_| Ok(Vec::new()));
    assert!(matches!(undone, Ok(StepSent::Sent { .. })), "{undone:?}");
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(room.relay.seq(), seq + 2, "the Undo was not sent");
    assert_eq!(b.line(1), "one");
    same(&[&a, &b, &room.saver]);
}

/// A holder with an open step, `terms` the room's (max bytes, staging) when given.
fn holder_in_room(terms: Option<u64>) -> (Room, Window, Window, u64, u64) {
    let mut room = Room::new();
    if let Some(part) = terms {
        room.relay.set_step_terms(part, true);
    }
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    let seq = room.relay.seq();
    a.le.step_request("layout", false);
    let token = until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    (room, a, b, token, seq)
}

/// Let the retry backoff run, in steps well inside the 10 s lease, pumping everyone.
fn wait_out_backoff(clock: &Clock, ws: &mut [&mut Window]) {
    for _ in 0..12 {
        clock.advance(400.0);
        pump_all(ws);
    }
}

fn ordered_count(answers: &[LockAnswer], token: u64) -> usize {
    answers.iter().filter(|a| **a == LockAnswer::Ordered { token }).count()
}

/// I-1a: the first send never left; the resend is delivered and then errs. Its counter is the
/// only one the room orders, so the echo counts only if the errored resend kept it: the room
/// has one op, and the holder sees Ordered exactly once.
#[test]
fn a_resend_that_errs_after_delivery_is_ordered_once() {
    let (mut room, mut a, mut b, token, seq) = holder_in_room(None);
    room.relay.fail_sends(a.le.hub(), true);
    assert!(matches!(run_step(&mut a, 1, "in"), Err(SendError::Unknown { .. })));
    room.relay.fail_sends(a.le.hub(), false);
    room.relay.lose_answer(a.le.hub(), true);
    // Only the holder runs, so the echo is not read before the backoff has to be waited out.
    room.clock.advance(400.0);
    a.pump();
    room.relay.lose_answer(a.le.hub(), false);
    wait_out_backoff(&room.clock.clone(), &mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(room.relay.seq(), seq + 1, "more than one op");
    let got = answers(&mut a);
    assert_eq!(ordered_count(&got, token), 1, "{got:?}");
    assert!(failures(&a.le.take_step_events()).is_empty());
    assert_eq!(b.line(1), "in");
    same(&[&a, &b, &room.saver]);
}

/// I-1b: a staged step whose commit errs after delivery (the parts went fine) is ordered once.
#[test]
fn a_staged_commit_that_errs_after_delivery_is_ordered_once_and_undone() {
    let (mut room, mut a, mut b, token, seq) = holder_in_room(Some(16));
    room.relay.lose_answer(a.le.hub(), true);
    let sent = run_step(&mut a, 1, "a step in several parts of at most sixteen bytes");
    room.relay.lose_answer(a.le.hub(), false);
    assert!(matches!(sent, Err(SendError::Unknown { .. })), "{sent:?}");
    wait_out_backoff(&room.clock.clone(), &mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(room.relay.seq(), seq + 1, "more than one op");
    let got = answers(&mut a);
    assert_eq!(ordered_count(&got, token), 1, "{got:?}");
    assert!(failures(&a.le.take_step_events()).is_empty());
    same(&[&a, &b, &room.saver]);
    a.le.step_request("layout", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    assert!(matches!(a.le.step_undo(&mut a.engine, false, |_| Ok(Vec::new())), Ok(StepSent::Sent { .. })));
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(room.relay.seq(), seq + 2, "the Undo was not sent");
    same(&[&a, &b, &room.saver]);
}

/// I-1c: a staged step whose first part never left (no counter yet), then a delivered resend:
/// ordered once, and no counter of the failed first send is taken for it.
#[test]
fn a_failure_before_any_counter_then_a_delivered_step_is_ordered_once() {
    let (mut room, mut a, mut b, token, seq) = holder_in_room(Some(16));
    room.relay.fail_sends(a.le.hub(), true);
    let sent = run_step(&mut a, 1, "a step in several parts of at most sixteen bytes");
    assert!(matches!(sent, Err(SendError::Unknown { .. })), "{sent:?}");
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(room.relay.seq(), seq);
    assert_eq!(ordered_count(&answers(&mut a), token), 0);
    room.relay.fail_sends(a.le.hub(), false);
    wait_out_backoff(&room.clock.clone(), &mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(room.relay.seq(), seq + 1);
    let got = answers(&mut a);
    assert_eq!(ordered_count(&got, token), 1, "{got:?} {:?}", a.le.take_step_events());
    assert!(failures(&a.le.take_step_events()).is_empty());
    same(&[&a, &b, &room.saver]);
}

/// I-2: an error before delivery (`fail_sends`) is no order: no Ordered without a real echo, the
/// room holds nothing; once the link works the resend is ordered exactly once.
#[test]
fn an_error_before_delivery_gives_no_ordered_until_a_real_echo() {
    let (mut room, mut a, mut b, token, seq) = holder_in_room(None);
    room.relay.fail_sends(a.le.hub(), true);
    assert!(matches!(run_step(&mut a, 1, "in"), Err(SendError::Unknown { .. })));
    for _ in 0..6 {
        room.clock.advance(400.0);
        pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    }
    assert_eq!(room.relay.seq(), seq, "something was delivered");
    assert_eq!(ordered_count(&answers(&mut a), token), 0, "Ordered with no echo");
    room.relay.fail_sends(a.le.hub(), false);
    wait_out_backoff(&room.clock.clone(), &mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(room.relay.seq(), seq + 1);
    let got = answers(&mut a);
    assert_eq!(ordered_count(&got, token), 1, "{got:?} {:?}", a.le.take_step_events());
    assert_eq!(b.line(1), "in");
    same(&[&a, &b, &room.saver]);
}

/// M-5a: an unfenced edit still in its backoff (refused for now) is not sent early when a fenced
/// edit's Confirmed arrives: that Confirmed clears only a backoff nothing is waiting on.
#[test]
fn a_fenced_confirmed_does_not_send_an_unfenced_edit_early() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    room.relay.refuse_next_submits(2);
    a.set(2, "twounfenced");
    a.pump();
    assert!(a.le.live().backlog_bytes() > 0, "the edit was not refused");
    a.le.lock("grid/struct").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    a.set(1, "fenced");
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_ne!(b.line(1), "one", "the fenced edit was not ordered");
    assert_eq!(b.line(2), "two", "the unfenced edit went before its backoff was over");
    room.clock.advance(300.0);
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_ne!(b.line(2), "two", "the unfenced edit never went");
    same(&[&a, &b, &room.saver]);
}

/// M-5b: a step is confirmed after a send that errored after delivery (its backoff was armed),
/// then a refusal for now arrives much later: its backoff starts fresh from then, not from the
/// stale deadline of the first.
#[test]
fn a_backoff_armed_by_a_confirmed_step_does_not_shorten_the_next() {
    let (mut room, mut a, mut b, _token, _seq) = holder_in_room(None);
    room.relay.lose_answer(a.le.hub(), true);
    assert!(matches!(run_step(&mut a, 1, "in"), Err(SendError::Unknown { .. })));
    room.relay.lose_answer(a.le.hub(), false);
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(b.line(1), "in");
    // Much later, a free edit is refused for now.
    room.clock.advance(5_000.0);
    room.relay.refuse_next_submits(2);
    a.set(2, "twolater");
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(b.line(2), "two", "the refused edit went at once, on the first backoff's old deadline");
    room.clock.advance(300.0);
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_ne!(b.line(2), "two", "the refused edit never went");
    same(&[&a, &b, &room.saver]);
}

/// CD-2: an extras-only step (n == 0) clears Redo as a plain edit does.
#[test]
fn an_extras_only_step_clears_redo() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    // A body step, then Undo as a step: Redo now holds it.
    a.le.step_request("table", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    let before = a.engine.doc.clone();
    a.engine.doc[0].1 = "made".to_owned();
    a.le.queue().push((before, a.engine.doc.clone()));
    assert!(matches!(a.le.step_flush(&mut a.engine, StepUndo::Edit), Ok(StepSent::Sent { .. })));
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    a.le.step_request("table", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    assert!(matches!(a.le.step_undo(&mut a.engine, false, |_| Ok(Vec::new())), Ok(StepSent::Sent { .. })));
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    // An extras-only step.
    a.le.step_request("refs", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    let extras = a.le.step_with(&mut a.engine, StepUndo::Edit, |r| Ok(vec![r.untracked(|r| r.set_extras(&[("refs/1", Some("\"x\""))]))?]));
    assert_eq!(extras, Ok(StepSent::Sent { undo_steps: 0 }));
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    let mut history = a.le.queue().history_hook();
    assert!(!history(true), "Redo found the undone step after an extras-only step");
    same(&[&a, &b, &room.saver]);
}

/// Section 15 merge condition: a sent step whose answer never comes on a live link is not
/// released silently at the lease: the replica is given up for a resync from the room.
#[test]
fn a_sent_step_with_no_answer_marks_the_replica_for_a_resync() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("layout", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    room.relay.swallow_next_step_op();
    run_step(&mut a, 1, "lost").unwrap();
    pump_all(&mut [&mut a]);
    room.clock.advance(STEP_LEASE_MS as f64);
    a.pump();
    assert_eq!(a.le.holding().map(|h| h.phase), Some(HolderPhase::Sent), "given up before the slack");
    room.clock.advance(ORDER_SLACK_MS);
    a.pump();
    assert_eq!(answers(&mut a).last(), Some(&LockAnswer::Failed(StepFailure::Unsettled)));
    assert_eq!(failures(&a.le.take_step_events()), [StepFailure::Unsettled]);
    assert!(matches!(a.le.status(), LiveStatus::Broken(_)), "{:?}", a.le.status());
    assert!(a.engine.seen.iter().any(|n| matches!(n, super::Noted::Unmerged(..))), "the unconfirmed state was not handed over");
}

// ---- holder dropping -----------------------------------------------------------------------------

/// The holder drops mid-step, before its op: the room is unchanged, peers resume at once, the
/// holder is told after its rejoin, and everyone converges (peers' typing included).
#[test]
fn a_holder_dropping_mid_step_leaves_the_room_unchanged() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    let mut c = editor(&room.relay, &room.clock, "carol");
    pump_all(&mut [&mut room.saver, &mut a, &mut b, &mut c]);
    let seq = room.relay.seq();
    a.le.step_request("layout", false);
    until_drained(&mut a, &mut [&mut b, &mut c, &mut room.saver]);
    room.relay.drop_link(a.le.hub());
    a.pump();
    b.set(2, "bob after");
    pump_all(&mut [&mut b, &mut c, &mut room.saver]);
    assert_eq!(resumes(&c.le.take_step_events()), [Resume::Released(Release::Left)]);
    assert!(room.relay.ops().iter().skip(seq as usize).all(|m| matches!(m, ServerMsg::Op { step: None, .. })), "a step op was ordered");
    room.relay.restore_link(a.le.hub());
    pump_all(&mut [&mut a, &mut b, &mut c, &mut room.saver]);
    let ev = a.le.take_step_events();
    assert!(failures(&ev) == [StepFailure::LinkLost] || failures(&ev) == [StepFailure::Offline], "{ev:?}");
    // The command was never run: a send now is refused here.
    assert_eq!(run_step(&mut a, 1, "never"), Err(SendError::NotSent(StepFailure::LockLost)));
    same(&[&a, &b, &c, &room.saver]);
    assert_eq!(a.line(2), "bob after");
}

/// The holder drops right after its op was ordered: the step is in for everyone.
#[test]
fn a_holder_dropping_after_its_op_leaves_the_step_in() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("layout", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    run_step(&mut a, 1, "in for good").unwrap();
    room.relay.drop_link(a.le.hub());
    pump_all(&mut [&mut b, &mut room.saver]);
    assert_eq!(b.line(1), "in for good");
    room.relay.restore_link(a.le.hub());
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    same(&[&a, &b, &room.saver]);
    assert!(failures(&a.le.take_step_events()).is_empty());
}

// ---- who may step ----------------------------------------------------------------------------------

/// An editor on a build without steps in the room: steps are unavailable with `old_peer`, a
/// request is refused at once, a raw request is refused by the relay with the reason; once the
/// old editor leaves, the room takes steps again.
#[test]
fn an_old_peer_in_the_room_refuses_steps_with_old_peer() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut old = Window::join(&room.relay, "olga", Access::Edit);
    pump_all(&mut [&mut room.saver, &mut a, &mut old]);
    assert!(!a.le.steps_available());
    assert_eq!(a.le.steps_off_reason(), Some(craft_collab::REASON_OLD_PEER));
    a.le.step_request("layout", false);
    assert_eq!(answers(&mut a), [LockAnswer::Failed(StepFailure::Unavailable)]);

    let mut raw = room.relay.connect_with_caps("raw", "Raw", true, &[craft_collab::CAP_STEPS]);
    raw.poll();
    raw.send(ClientMsg::Lock { doc: ROOM.into(), scope: craft_collab::STEP_SCOPE.into(), kind: None, slow: false }).unwrap();
    let refusal = raw.poll().into_iter().find_map(|m| match m {
        ServerMsg::Error { code: Some(code), reason, scope: Some(_), .. } => Some((code, reason)),
        _ => None,
    });
    assert_eq!(refusal, Some((craft_collab::STEP_UNAVAILABLE.to_owned(), Some(craft_collab::REASON_OLD_PEER.to_owned()))));
    raw.close();

    // The old editor never pauses and is never sent a step code.
    room.relay.drop_link(old.le.hub());
    pump_all(&mut [&mut a]);
    assert!(a.le.steps_available(), "{:?}", a.le.live().step_caps());
    a.le.step_request("layout", false);
    let mut nobody: [&mut Window; 0] = [];
    until_drained(&mut a, &mut nobody);
}

/// No saver: `no_saver`; switched off: `off`.
#[test]
fn steps_need_a_saver_and_can_be_switched_off() {
    let relay = MemRelay::with_steps();
    let clock = Clock::default();
    let mut a = editor(&relay, &clock, "alice");
    pump_all(&mut [&mut a]);
    assert_eq!(a.le.steps_off_reason(), Some(craft_collab::REASON_NO_SAVER));
    let mut s = saver(&relay, &clock);
    pump_all(&mut [&mut a, &mut s]);
    assert!(a.le.steps_available());
    relay.steps_off(true);
    pump_all(&mut [&mut a]);
    assert_eq!(a.le.steps_off_reason(), Some(craft_collab::REASON_OFF));
}

// ---- peer machine ---------------------------------------------------------------------------------

/// The paused-input contract the window's queue relies on: edits that reach the pump while
/// paused are still shared, `step_ready` waits for them, `Applied` comes before `Resumed`, and
/// at `Resumed` the engine already shows the step.
#[test]
fn the_pause_keeps_the_input_contract() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("layout", false);
    a.pump();
    // Bob typed just as the pause began: his edit goes out, then he says he is ready.
    b.set(2, "typed before the pause");
    b.pump();
    assert!(b.le.paused().is_some());
    let token = until_drained(&mut a, &mut [&mut b]);
    assert_eq!(a.line(2), "typed before the pause", "the holder ran before the peer's edit was in");
    run_step(&mut a, 1, "step").unwrap();
    b.pump();
    let ev = b.le.take_step_events();
    let at_applied = ev.iter().position(|e| matches!(e, StepEvent::Applied { token: t, .. } if *t == token));
    let at_resumed = ev.iter().position(|e| matches!(e, StepEvent::Resumed { why: Resume::Landed, .. }));
    assert!(at_applied.is_some() && at_applied < at_resumed, "{ev:?}");
    assert_eq!(b.line(1), "step", "resumed before the step was in the engine");
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    same(&[&a, &b, &room.saver]);
}

/// A pause whose end is never heard ends by itself at the lease plus `WATCHDOG_EXTRA_MS`.
#[test]
fn the_watchdog_ends_a_pause_nobody_ends() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("layout", false);
    a.pump();
    b.pump();
    assert!(b.le.paused().is_some());
    room.clock.advance(STEP_LEASE_MS as f64 + WATCHDOG_EXTRA_MS - 1.0);
    b.pump();
    assert!(b.le.paused().is_some(), "resumed before the watchdog");
    room.clock.advance(1.0);
    b.pump();
    assert!(b.le.paused().is_none());
    assert_eq!(resumes(&b.le.take_step_events()), [Resume::Watchdog]);
}

/// The link drops while paused: resumed at once. A rejoin that finds the step still held
/// pauses again; a joiner during a step pauses from its join and resumes when it lands.
#[test]
fn a_dropped_link_ends_the_pause_and_a_join_finds_the_step() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("layout", false);
    a.pump();
    b.pump();
    assert!(b.le.paused().is_some());
    room.relay.drop_link(b.le.hub());
    b.pump();
    assert!(b.le.paused().is_none());
    assert_eq!(resumes(&b.le.take_step_events()), [Resume::LinkDropped]);
    room.relay.restore_link(b.le.hub());
    b.pump();
    assert!(b.le.paused().is_some(), "the rejoin did not find the step");
    let mut c = editor(&room.relay, &room.clock, "carol");
    c.pump();
    assert_eq!(c.le.paused().map(|p| p.holder.clone()), Some("alice name".to_owned()));
    let token = until_drained(&mut a, &mut [&mut b, &mut c, &mut room.saver]);
    run_step(&mut a, 1, "seen by the joiner").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut c, &mut room.saver]);
    assert!(c.le.take_step_events().iter().any(|e| matches!(e, StepEvent::Applied { token: t, .. } if *t == token)));
    assert!(c.le.paused().is_none() && b.le.paused().is_none());
    same(&[&a, &b, &c, &room.saver]);
}

/// The page closing ends a pause at once, and no new pause starts.
#[test]
fn closing_ends_the_pause() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("layout", false);
    a.pump();
    b.pump();
    b.le.closing();
    assert!(b.le.paused().is_none());
    assert_eq!(resumes(&b.le.take_step_events()), [Resume::Closing]);
    b.pump();
    assert!(b.le.paused().is_none(), "paused again while closing");
}

/// The saver and windows that are not editors are never waited for, and a peer that leaves
/// during the drain is not either.
#[test]
fn a_peer_leaving_during_the_drain_is_not_waited_for() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("layout", false);
    a.pump();
    a.pump();
    assert_eq!(a.le.holding().map(|h| h.phase), Some(HolderPhase::Draining));
    room.relay.drop_link(b.le.hub());
    a.pump();
    a.pump();
    assert_eq!(a.le.holding().map(|h| h.phase), Some(HolderPhase::Running));
}

// ---- review round 1 ----------------------------------------------------------------------------

/// I-1: a slow step asks for the long lease, the relay grants it, and the holder and the peers
/// time the step by the granted lease: a run of 20 s lands, nobody is watchdogged.
#[test]
fn a_slow_step_runs_under_the_granted_long_lease() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("refs", true);
    let token = until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    assert_eq!(b.le.paused().map(|p| p.lease_ms), Some(STEP_SLOW_LEASE_MS));
    // The command takes 20 s (a table of contents over a long document).
    for _ in 0..20 {
        room.clock.advance(1_000.0);
        pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    }
    assert!(b.le.paused().is_some(), "the peer was watchdogged under a slow step");
    assert_eq!(a.le.holding().map(|h| h.phase), Some(HolderPhase::Running), "the holder timed out by its own guess");
    run_step(&mut a, 1, "contents").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert!(answers(&mut a).contains(&LockAnswer::Ordered { token }));
    let ev = b.le.take_step_events();
    assert_eq!(resumes(&ev), [Resume::Landed]);
    assert!(failures(&a.le.take_step_events()).is_empty());
    same(&[&a, &b, &room.saver]);
}

/// I-1: a normal step is timed by its granted lease too, not the slow one.
#[test]
fn a_normal_step_is_timed_by_its_granted_lease() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("layout", false);
    until_drained(&mut a, &mut [&mut b]);
    assert_eq!(b.le.paused().map(|p| p.lease_ms), Some(STEP_LEASE_MS));
    room.clock.advance(STEP_LEASE_MS as f64);
    a.pump();
    assert_eq!(answers(&mut a).last(), Some(&LockAnswer::Failed(StepFailure::Timeout)));
}

/// I-2: a step with untracked extras counts only its tracked undo steps, and one Undo takes
/// back exactly the step: the user's earlier edit and the extras stay.
#[test]
fn a_step_with_untracked_extras_undoes_exactly_the_step() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.set(2, "typed first");
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    a.le.step_request("refs", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    let sent = a.le.step_with(&mut a.engine, StepUndo::Edit, |r| {
        let mut out = vec![r.insert_text(1, 0, "S", &serde_json::Map::new())?];
        out.push(r.untracked(|r| r.set_extras(&[("refs/1", Some("\"x\""))]))?);
        out.push(r.untracked(|r| r.set_extras(&[("refs/2", Some("\"y\""))]))?);
        Ok(out)
    });
    assert_eq!(sent, Ok(StepSent::Sent { undo_steps: 1 }), "the untracked extras were counted");
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(b.line(1), "Sone");
    let mut undo = a.le.queue().history_hook();
    assert!(undo(false));
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(a.line(1), "one", "the step was not undone");
    assert_eq!(a.line(2), "typed first", "the undo took the user's earlier edit too");
    assert_eq!(a.le.live().doc().and_then(|d| d.extra("refs/1")).as_deref(), Some("\"x\""), "the undo took the extras");
    same(&[&a, &b, &room.saver]);
}

/// I-2: Undo and Redo run as steps move the step between the histories, so the next Undo and
/// Redo find it where it belongs.
#[test]
fn undo_and_redo_run_as_steps_keep_both_histories() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("table", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    let before = a.engine.doc.clone();
    a.engine.doc[0].1 = "made".to_owned();
    a.le.queue().push((before, a.engine.doc.clone()));
    let made = a.le.step_flush(&mut a.engine, StepUndo::Edit);
    assert_eq!(made, Ok(StepSent::Sent { undo_steps: 2 }));
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    // Undo as a step.
    a.le.step_request("table", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    let undone = a.le.step_with(&mut a.engine, StepUndo::Undo, |r| Ok(std::iter::from_fn(|| r.undo()).take(2).collect()));
    assert_eq!(undone, Ok(StepSent::Sent { undo_steps: 2 }));
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!((a.line(1), b.line(1)), ("one", "one"));
    // Redo as a step.
    a.le.step_request("table", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    let redone = a.le.step_with(&mut a.engine, StepUndo::Redo, |r| Ok(std::iter::from_fn(|| r.redo()).take(2).collect()));
    assert_eq!(redone, Ok(StepSent::Sent { undo_steps: 2 }));
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(b.line(1), "made");
    // The engine's own Undo now finds the redone step on top, and nothing on redo.
    let mut history = a.le.queue().history_hook();
    assert!(!history(true), "the redo history kept the redone step");
    assert!(history(false));
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!((a.line(1), b.line(1)), ("one", "one"));
    same(&[&a, &b, &room.saver]);
}

/// m-1: a step the app refuses raises no English notice; the failure is the only word.
#[test]
fn a_refused_step_raises_no_notice() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    pump_all(&mut [&mut room.saver, &mut a]);
    a.le.step_request("layout", false);
    until_drained(&mut a, &mut []);
    // Lines refuses a change in the number of lines.
    let before = a.engine.doc.clone();
    a.engine.doc.push((3, "three".to_owned()));
    a.le.queue().push((before, a.engine.doc.clone()));
    assert_eq!(a.le.step_flush(&mut a.engine, StepUndo::Edit), Err(SendError::NotSent(StepFailure::NotShared)));
    assert!(a.le.take_notices().is_empty(), "an English notice was raised");
    assert_eq!(failures(&a.le.take_step_events()), [StepFailure::NotShared]);
}

/// m-5: the release `done` reaches a peer before the op itself (a gap): the pause lasts until
/// the op is applied, so the window never runs ahead of the step.
#[test]
fn a_peer_resumes_only_once_the_released_step_is_applied() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("layout", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    assert!(b.le.paused().is_some());
    let seq = room.relay.seq() + 1;
    // The release overtakes the op on the way to Bob.
    room.relay.inject(
        b.le.hub(),
        craft_collab::ServerMsg::LockReleased {
            doc: ROOM.into(),
            scope: craft_collab::STEP_SCOPE.into(),
            reason: Some(craft_collab::ReleaseReason::Done),
            seq: Some(seq),
            token: None,
        },
    );
    b.pump();
    assert!(b.le.paused().is_some(), "resumed before the step was in");
    run_step(&mut a, 1, "in").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert!(b.le.paused().is_none());
    assert_eq!(b.line(1), "in");
    let ev = b.le.take_step_events();
    assert_eq!(resumes(&ev).len(), 1, "{ev:?}");
}

/// m-4 and m-7: the holder rejoins after its send while a peer says it is ready: the slack
/// waits for the catch-up and a whole lease, the resend settles the step, no break.
#[test]
fn a_rejoin_after_the_send_waits_a_lease_for_the_resend() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("layout", false);
    let token = until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    room.relay.fail_sends(a.le.hub(), true);
    assert_eq!(run_step(&mut a, 1, "late"), Err(SendError::Unknown { why: StepFailure::LinkLost, undo_steps: 2 }));
    room.relay.drop_link(a.le.hub());
    room.relay.fail_sends(a.le.hub(), false);
    a.pump();
    // Bob is still paused and says he is ready while Alice is away.
    pump_all(&mut [&mut b, &mut room.saver]);
    room.clock.advance(STEP_LEASE_MS as f64 + ORDER_SLACK_MS);
    room.relay.restore_link(a.le.hub());
    a.pump();
    room.clock.advance(ORDER_SLACK_MS + 1.0);
    a.pump();
    assert!(!matches!(a.le.status(), LiveStatus::Broken(_)), "broke {} ms after the rejoin", ORDER_SLACK_MS);
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    // The op never reached the relay and its grant ended with the link: the resend under the
    // ended grant is refused, the run is taken back, and the holder is told once.
    let ev = a.le.take_step_events();
    let settled = answers(&mut a);
    assert!(!settled.contains(&LockAnswer::Ordered { token }), "{settled:?}");
    assert_eq!(failures(&ev), [StepFailure::LockLost], "{ev:?}");
    assert_eq!(settled.iter().filter(|x| matches!(x, LockAnswer::Failed(_))).collect::<Vec<_>>(), [&LockAnswer::Failed(StepFailure::LockLost)]);
    assert!(a.le.holding().is_none());
    assert_eq!(a.line(1), "one", "the run was not taken back");
    assert!(b.le.paused().is_none());
    same(&[&a, &b, &room.saver]);
}

/// n-4: after a rejoin whose catch-up never ends, the sent step is not held for ever: the slack
/// starts a lease after the rejoin, and the step settles as before (given up for a resync).
#[test]
fn a_catch_up_that_never_ends_does_not_hold_a_sent_step() {
    use crate::step::{Ctx, Feed, Out, Steps};
    let caps =
        craft_collab::StepCaps { available: true, lease_ms: STEP_LEASE_MS, max_bytes: 1 << 20, reason: None, multipart: false, max_total: None };
    let ctx = |now: f64, caught_up: bool| Ctx {
        now,
        applied: 0,
        connected: true,
        settled: true,
        edit: true,
        me: Some("me"),
        service_uid: SERVICE_UID,
        roster: Vec::new(),
        caps: Some(&caps),
        caught_up,
        backlog_bytes: 0,
        lock_round_trip: None,
    };
    let mut s = Steps::new();
    s.tick(vec![Feed::Joined { step_lock: None }], &ctx(0.0, true));
    s.request("layout", false, &ctx(0.0, true));
    let granted = craft_collab::LockEvent::Granted { scope: craft_collab::STEP_SCOPE.into(), seq: Some(0), token: Some(1), lease_ms: None };
    s.tick(vec![Feed::Lock(granted)], &ctx(0.0, true));
    s.tick(Vec::new(), &ctx(0.0, true));
    assert!(std::iter::from_fn(|| s.poll_answer()).any(|a| a == LockAnswer::Drained { token: 1 }));
    s.ran(1.0);
    s.sent(Err(SendError::Unknown { why: StepFailure::LinkLost, undo_steps: 1 }), 1.0);
    // The link comes back at 100 ms; its catch-up never ends.
    s.tick(vec![Feed::Joined { step_lock: None }], &ctx(100.0, false));
    let lease = STEP_LEASE_MS as f64;
    s.tick(Vec::new(), &ctx(100.0 + lease - 1.0, false));
    s.tick(Vec::new(), &ctx(100.0 + lease, false));
    // The slack started at the bound; a whole lease plus the slack later it settles.
    s.tick(Vec::new(), &ctx(100.0 + 2.0 * lease + ORDER_SLACK_MS - 1.0, false));
    assert!(s.take_out().iter().all(|o| *o != Out::Break), "settled before the bound and the slack");
    s.tick(Vec::new(), &ctx(100.0 + 2.0 * lease + ORDER_SLACK_MS, false));
    assert!(s.take_out().contains(&Out::Break), "the step was held by the catch-up");
    assert_eq!(failures(&s.take_events()), [StepFailure::Unsettled]);
}

/// n-3: `step_undo` undoes and redoes exactly the history's top entry, with the app's extra
/// inverse beside it, and moves the entry between the histories.
#[test]
fn step_undo_takes_exactly_the_top_entry() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.set(2, "typed first");
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    a.le.step_request("table", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    run_step(&mut a, 1, "made").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    a.le.step_request("table", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    let undone = a.le.step_undo(&mut a.engine, false, |r| Ok(vec![r.untracked(|r| r.set_extras(&[("refs/1", None)]))?]));
    assert_eq!(undone, Ok(StepSent::Sent { undo_steps: 2 }));
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!((b.line(1), b.line(2)), ("one", "typed first"), "more or less than the step was undone");
    a.le.step_request("table", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    assert_eq!(a.le.step_undo(&mut a.engine, true, |_| Ok(Vec::new())), Ok(StepSent::Sent { undo_steps: 2 }));
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(b.line(1), "made");
    same(&[&a, &b, &room.saver]);
}

/// R2 ruling: the relay takes the first fenced submit under a step grant as the step. Typing
/// during the drain goes in the step's one fenced op, so a peer shows it all on `Landed` with
/// nothing pending; typing after the run waits and lands, unfenced, after the release.
#[test]
fn typing_during_a_step_leaves_one_fenced_op_and_the_step_whole() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    let seq = room.relay.seq();
    a.le.step_request("layout", false);
    a.pump();
    assert!(a.le.holding().is_some_and(|h| h.token.is_some()), "not granted yet");
    // During the drain (Bob has not said he is ready).
    a.set(2, "typed in the drain");
    a.pump();
    let token = until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    run_step(&mut a, 1, "stepped").unwrap();
    // Typing after the run, before the release.
    a.set(2, "typed after the run");
    // Bob takes the step alone (Alice has not pumped since): all of it shows on `Landed`.
    b.pump();
    b.pump();
    assert_eq!((b.line(1), b.line(2)), ("stepped", "typed in the drain"), "the step was not whole");
    assert!(b.le.take_step_events().iter().any(|e| matches!(e, StepEvent::Resumed { why: Resume::Landed, .. })));
    assert!(!b.le.live().doc().is_some_and(craft_collab::Replica::needs_resync));
    let ops: Vec<ServerMsg> = room.relay.ops().into_iter().skip(seq as usize).collect();
    assert_eq!(ops.len(), 1, "{ops:?}");
    assert!(matches!(&ops[0], ServerMsg::Op { step: Some(t), .. } if *t == token));
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    let ops: Vec<ServerMsg> = room.relay.ops().into_iter().skip(seq as usize).collect();
    let steps: Vec<u64> = ops.iter().filter_map(|m| if let ServerMsg::Op { step, .. } = m { *step } else { None }).collect();
    assert_eq!(steps, [token], "{ops:?}");
    assert_eq!(ops.len(), 2, "the later typing did not go out once, after the step: {ops:?}");
    assert!(answers(&mut a).contains(&LockAnswer::Ordered { token }));
    assert!(failures(&a.le.take_step_events()).is_empty());
    assert!(a.le.take_notices().is_empty());
    assert_eq!(b.line(2), "typed after the run");
    same(&[&a, &b, &room.saver]);
}

/// A step grant that ends before any step (the lease ran out in the drain) sends the typing
/// held back behind it free: nothing typed is lost.
#[test]
fn typing_held_behind_a_grant_that_ends_before_the_step_goes_free() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("layout", false);
    a.pump();
    a.set(2, "typed in the drain");
    a.pump();
    room.relay.expire_step();
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(answers(&mut a).last(), Some(&LockAnswer::Failed(StepFailure::Timeout)));
    assert_eq!(b.line(2), "typed in the drain");
    same(&[&a, &b, &room.saver]);
}

/// R-2: `extra` failing in `step_undo` changes nothing: the replica's undo has not run, the
/// history keeps its entry, and the window stays live.
#[test]
fn a_failing_extra_in_step_undo_changes_nothing() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("table", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    run_step(&mut a, 1, "made").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    a.le.step_request("table", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    let failed = a.le.step_undo(&mut a.engine, false, |_| Err(craft_collab::LiveError::BadExtra));
    assert_eq!(failed, Err(SendError::NotSent(StepFailure::NotShared)));
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert!(matches!(a.le.status(), LiveStatus::Live { .. }), "{:?}", a.le.status());
    assert_eq!(a.line(1), "made", "the undo ran though the step failed");
    same(&[&a, &b, &room.saver]);
    // The history still holds the step: an undo takes it back.
    let mut undo = a.le.queue().history_hook();
    assert!(undo(false));
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(b.line(1), "one");
}

/// R-2: a step that changed the replica and then failed never leaves those ops in a live
/// replica: the replica is given up and its state handed over.
#[test]
fn a_step_that_fails_after_changing_the_replica_gives_it_up() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("table", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    let failed = a.le.step_with(&mut a.engine, StepUndo::Edit, |r| {
        r.insert_text(1, 0, "half", &serde_json::Map::new())?;
        Err(craft_collab::LiveError::BadExtra)
    });
    assert_eq!(failed, Err(SendError::NotSent(StepFailure::ReplicaBroken)));
    a.pump();
    assert!(matches!(a.le.status(), LiveStatus::Broken(_)), "{:?}", a.le.status());
    assert!(a.engine.seen.iter().any(|n| matches!(n, super::Noted::Unmerged(..))), "the state was not handed over");
}

/// R-4: drain typing goes in the step's op; when the link fails as the op goes out, the outcome
/// is unknown (the room settles it), not a broken replica.
#[test]
fn drain_typing_and_a_link_failing_mid_send_is_unknown_not_broken() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("layout", false);
    a.pump();
    a.set(2, "typed in the drain");
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    room.relay.fail_sends(a.le.hub(), true);
    let sent = run_step(&mut a, 1, "stepped");
    assert!(matches!(sent, Err(SendError::Unknown { why: StepFailure::LinkLost, .. })), "{sent:?}");
    assert!(!matches!(a.le.status(), LiveStatus::Broken(_)), "{:?}", a.le.status());
    room.relay.drop_link(a.le.hub());
    room.relay.fail_sends(a.le.hub(), false);
    a.pump();
    room.relay.restore_link(a.le.hub());
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(failures(&a.le.take_step_events()).len(), 1, "the room did not settle it once");
    assert!(!matches!(a.le.status(), LiveStatus::Broken(_)), "{:?}", a.le.status());
    same(&[&a, &b, &room.saver]);
}

/// R-3: the step was ordered but its echo was lost with the link; the typing held behind it is
/// sent free on the rejoin, not taken back.
#[test]
fn typing_behind_an_ordered_step_whose_echo_was_lost_goes_free() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("layout", false);
    let token = until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    run_step(&mut a, 1, "in").unwrap();
    // Typed while the link is still up, then the link drops before the echo is read.
    a.set(2, "typed after the run");
    room.relay.drop_link(a.le.hub());
    a.pump();
    room.relay.restore_link(a.le.hub());
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert!(answers(&mut a).contains(&LockAnswer::Ordered { token }));
    assert!(!a.engine.seen.iter().any(|n| matches!(n, super::Noted::Reset | super::Noted::Unmerged(..))), "{:?}", a.engine.seen);
    assert_eq!((b.line(1), b.line(2)), ("in", "typed after the run"));
    same(&[&a, &b, &room.saver]);
}

/// S-1: a step that only deletes, then fails, is seen as having changed the replica.
#[test]
fn a_step_that_only_deletes_then_fails_gives_the_replica_up() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("table", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    let failed = a.le.step_with(&mut a.engine, StepUndo::Edit, |r| {
        r.delete_text(1, 0, 1)?;
        Err(craft_collab::LiveError::BadExtra)
    });
    assert_eq!(failed, Err(SendError::NotSent(StepFailure::ReplicaBroken)));
    a.pump();
    assert!(matches!(a.le.status(), LiveStatus::Broken(_)), "{:?}", a.le.status());
}

/// S-2: own edits still waiting for the room (refused for now) would push a small step past a
/// room's `max_bytes`: the drain waits for them to be confirmed, then the step goes whole.
#[test]
fn the_drain_waits_for_the_own_backlog_before_the_step() {
    let mut room = Room::new();
    room.relay.set_step_terms(300, false);
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    room.relay.refuse_next_submits(1);
    a.set(2, &"x".repeat(250));
    a.le.step_request("layout", false);
    for _ in 0..4 {
        a.pump();
        b.pump();
    }
    assert!(a.le.live().backlog_bytes() > 0, "the free edit was confirmed at once");
    assert_eq!(a.le.holding().map(|h| h.phase), Some(HolderPhase::Draining), "ran on a backlog that does not fit");
    // The refused edit goes again after its backoff on the windows' clock, well within the
    // drain's bound: the drain ends once it is confirmed, not at the bound.
    let mut token = None;
    for _ in 0..80 {
        room.clock.advance(10.0);
        assert!(room.clock.now() < DRAIN_MS, "the drain ran to its bound");
        a.pump();
        b.pump();
        if let Some(LockAnswer::Drained { token: t }) = std::iter::from_fn(|| a.le.step_poll()).find(|x| matches!(x, LockAnswer::Drained { .. })) {
            token = Some(t);
            break;
        }
    }
    let token = token.expect("never drained");
    assert_eq!(a.le.live().backlog_bytes(), 0);
    run_step(&mut a, 1, "stepped").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert!(answers(&mut a).contains(&LockAnswer::Ordered { token }));
    assert!(failures(&a.le.take_step_events()).is_empty());
    same(&[&a, &b, &room.saver]);
}

// ---- the relay's step wire (R2), on the holder's and the peers' side ---------------------------

/// Pump until `w` answers `Drained`, letting the clock run (an editor that never readies is
/// waited for at most `DRAIN_MS`); its token.
fn until_drained_in_time(clock: &Clock, w: &mut Window, others: &mut [&mut Window]) -> u64 {
    for _ in 0..40 {
        w.pump();
        for o in others.iter_mut() {
            o.pump();
        }
        while let Some(a) = w.le.step_poll() {
            if let LockAnswer::Drained { token } = a {
                return token;
            }
            assert!(!matches!(a, LockAnswer::Failed(_)), "the step failed: {a:?}");
        }
        clock.advance(100.0);
    }
    panic!("never drained: {:?}", w.le.holding());
}

fn denials(events: &[StepEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|e| match e {
            StepEvent::Denied { holder, .. } => Some(holder.clone()),
            _ => None,
        })
        .collect()
}

/// Duty (a), with (e): a step request denied naming the asker itself (the relay's bus kept its
/// last step past its op) waits for that step to end: no "waiting for" its own name, no
/// `Busy`, no `Denied` event. The kept step's `timeout` (the same token as its `done`) is the
/// release it waits for; then it asks again and runs.
#[test]
fn a_denial_naming_itself_waits_for_its_own_step_to_end() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    room.relay.keep_next_done();
    a.le.step_request("layout", false);
    let t1 = until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    run_step(&mut a, 1, "A").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert!(answers(&mut a).contains(&LockAnswer::Ordered { token: t1 }));
    assert_eq!(room.relay.holder(craft_collab::STEP_SCOPE).map(|(_, t)| t), Some(t1), "the bus did not keep the step");
    assert_eq!(resumes(&b.le.take_step_events()), [Resume::Landed]);
    a.le.take_step_events();

    room.clock.advance(1_000.0);
    a.le.step_request("table", false);
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert!(!answers(&mut a).iter().any(|x| matches!(x, LockAnswer::Busy { .. })), "told to wait for itself");
    assert_eq!(a.le.holding().map(|h| h.phase), Some(HolderPhase::Asking));
    assert!(denials(&a.le.take_step_events()).is_empty(), "a Denied event named itself");

    // The kept step's lease ends: `timeout` with its token. Alice asks again and runs.
    room.relay.expire_step();
    let t2 = until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    assert!(t2 > t1);
    run_step(&mut a, 2, "B").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert!(answers(&mut a).contains(&LockAnswer::Ordered { token: t2 }));
    assert!(failures(&a.le.take_step_events()).is_empty());
    // Bob, resumed on the first `done`, ignored its late `timeout`, paused once more and resumed.
    assert_eq!(resumes(&b.le.take_step_events()), [Resume::Landed]);
    same(&[&a, &b, &room.saver]);
}

/// Duty (b): a holder that gives up waiting for a grant says so with `unlock`, and the relay
/// drops its place in the queue: the next asker after the release is granted at once instead of
/// being told to wait for the one that gave up.
#[test]
fn giving_up_on_a_step_leaves_the_queue_so_nobody_waits_behind_it() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    let mut c = editor(&room.relay, &room.clock, "carol");
    pump_all(&mut [&mut room.saver, &mut a, &mut b, &mut c]);
    // A slow step, so it outlasts bob's ten seconds.
    a.le.step_request("refs", true);
    let ta = until_drained(&mut a, &mut [&mut b, &mut c, &mut room.saver]);
    b.le.step_request("table", false);
    pump_all(&mut [&mut b]);
    assert_eq!(answers(&mut b), [LockAnswer::Busy { holder: "alice name".to_owned() }]);
    assert_eq!(room.relay.step_waiters().len(), 1);

    room.clock.advance(GIVE_UP_MS + 1.0);
    b.pump();
    assert_eq!(answers(&mut b), [LockAnswer::Failed(StepFailure::GaveUp)]);
    assert!(room.relay.step_waiters().is_empty(), "bob gave up and still holds a place");

    run_step(&mut a, 1, "A").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut c, &mut room.saver]);
    assert!(answers(&mut a).contains(&LockAnswer::Ordered { token: ta }));
    c.le.take_step_events();
    c.le.step_request("table", false);
    let tc = until_drained(&mut c, &mut [&mut a, &mut b, &mut room.saver]);
    assert!(tc > ta);
    assert!(denials(&c.le.take_step_events()).is_empty(), "carol was told to wait for bob, who had given up");
}

/// Duty (c): a denial with `retry_ms` (the step goes to a waiter that never claims it, so no
/// release follows) is asked again after that time, well before the give-up.
#[test]
fn a_denial_with_retry_ms_is_asked_again_after_it() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut c = editor(&room.relay, &room.clock, "carol");
    // Bob asks once, by hand, and never again (a tab that stopped asking).
    let mut bob = room.relay.connect_with_caps("bob", "bob name", true, &[craft_collab::CAP_STEPS]);
    pump_all(&mut [&mut room.saver, &mut a, &mut c]);
    a.le.step_request("layout", false);
    let ta = until_drained_in_time(&room.clock, &mut a, &mut [&mut c, &mut room.saver]);
    bob.poll();
    bob.send(ClientMsg::Lock { doc: ROOM.into(), scope: craft_collab::STEP_SCOPE.into(), kind: Some("table".into()), slow: false }).unwrap();
    assert!(bob.poll().iter().any(|m| matches!(m, ServerMsg::LockDenied { retry_ms: None, .. })), "bob was not queued");
    run_step(&mut a, 1, "A").unwrap();
    pump_all(&mut [&mut a, &mut c, &mut room.saver]);
    assert!(answers(&mut a).contains(&LockAnswer::Ordered { token: ta }));
    let released = room.relay.step_released_at().expect("released");

    room.clock.advance(500.0);
    c.le.take_step_events();
    c.le.step_request("table", false);
    pump_all(&mut [&mut c, &mut a, &mut room.saver]);
    assert_eq!(answers(&mut c), [LockAnswer::Busy { holder: "bob name".to_owned() }]);
    assert_eq!(c.le.holding().map(|h| h.phase), Some(HolderPhase::Denied { holder: "bob name".to_owned() }));

    // No release comes. Bob's claim lapses at the release plus the claim window; carol asks
    // again then, by herself, and is granted.
    room.clock.advance(STEP_CLAIM_WINDOW_MS - 500.0 - 1.0);
    pump_all(&mut [&mut c, &mut a, &mut room.saver]);
    assert!(matches!(c.le.holding().map(|h| h.phase), Some(HolderPhase::Denied { .. })), "asked again too early");
    room.clock.advance(2.0);
    let tc = until_drained_in_time(&room.clock, &mut c, &mut [&mut a, &mut room.saver]);
    assert!(tc > ta);
    assert!(room.clock.now() - released < GIVE_UP_MS / 2.0, "carol waited for her give-up");
    assert!(room.relay.step_waiters().is_empty(), "bob's lapsed claim is still queued");
}

/// Duty (d): a window that joins while a step runs times its pause from the lease left
/// (`Joined.locks[].lease_left_ms`), not from the whole lease.
#[test]
fn a_joiner_times_its_pause_from_the_lease_left() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    pump_all(&mut [&mut room.saver, &mut a]);
    a.le.step_request("layout", false);
    until_drained(&mut a, &mut [&mut room.saver]);
    room.clock.advance(6_000.0);
    let mut c = editor(&room.relay, &room.clock, "carol");
    for _ in 0..3 {
        c.pump();
    }
    assert_eq!(c.le.paused().map(|p| p.lease_ms), Some(STEP_LEASE_MS - 6_000));
    room.clock.advance(4_000.0 + WATCHDOG_EXTRA_MS - 1.0);
    c.pump();
    assert!(c.le.paused().is_some(), "resumed before the lease left was out");
    room.clock.advance(1.0);
    c.pump();
    assert_eq!(resumes(&c.le.take_step_events()), [Resume::Watchdog]);
}

/// Duty (e): a `lock_released` naming a step already over (an older token) is ignored by a
/// paused peer and by the holder of the step running now.
#[test]
fn a_late_release_of_a_step_already_over_is_ignored() {
    let mut room = Room::new();
    let (mut a, _) = join_with_hub(&room.relay, &room.clock, "alice", Access::Edit, &[craft_collab::CAP_STEPS]);
    let (mut b, b_hub) = join_with_hub(&room.relay, &room.clock, "bob", Access::Edit, &[craft_collab::CAP_STEPS]);
    let (mut c, c_hub) = join_with_hub(&room.relay, &room.clock, "carol", Access::Edit, &[craft_collab::CAP_STEPS]);
    pump_all(&mut [&mut room.saver, &mut a, &mut b, &mut c]);
    a.le.step_request("layout", false);
    let t1 = until_drained(&mut a, &mut [&mut b, &mut c, &mut room.saver]);
    run_step(&mut a, 1, "A").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut c, &mut room.saver]);
    c.le.step_request("table", false);
    let t2 = until_drained(&mut c, &mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(b.le.paused().map(|p| p.token), Some(t2));

    // The relay's late word on alice's step, done long ago.
    let late = || ServerMsg::LockReleased {
        doc: ROOM.into(),
        scope: craft_collab::STEP_SCOPE.into(),
        reason: Some(craft_collab::ReleaseReason::Timeout),
        seq: None,
        token: Some(t1),
    };
    room.relay.inject(&b_hub, late());
    room.relay.inject(&c_hub, late());
    pump_all(&mut [&mut b, &mut c]);
    assert_eq!(b.le.paused().map(|p| p.token), Some(t2), "bob resumed on a late release");
    assert_eq!(c.le.holding().map(|h| h.phase), Some(HolderPhase::Running), "carol's step ended on a late release");

    run_step(&mut c, 2, "C").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut c, &mut room.saver]);
    assert!(answers(&mut c).contains(&LockAnswer::Ordered { token: t2 }));
    assert!(failures(&c.le.take_step_events()).is_empty());
    assert_eq!(resumes(&b.le.take_step_events()), [Resume::Landed, Resume::Landed]);
    same(&[&a, &b, &c, &room.saver]);
}

/// Duty (f): a step whose command ran so long that less than the relay's fence margin
/// (min(1 s, lease / 4)) plus a round trip is left is never sent: the lock goes back, the
/// failure is `Timeout`, the engine's edit is put back. With that much left it goes.
#[test]
fn a_step_too_close_to_its_lease_end_is_given_back_unsent() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    let seq = room.relay.seq();
    a.le.step_request("layout", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    a.le.take_step_events();
    room.clock.advance(STEP_LEASE_MS as f64 - FENCE_MARGIN_MS);
    assert_eq!(run_step(&mut a, 1, "late"), Err(SendError::NotSent(StepFailure::Timeout)));
    assert_eq!(a.line(1), "one", "the engine's edit was not put back");
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(room.relay.seq(), seq, "the late op was sent");
    assert!(room.relay.holder(craft_collab::STEP_SCOPE).is_none(), "the lock was not given back");
    assert!(!answers(&mut a).iter().any(|x| matches!(x, LockAnswer::Failed(_))), "told twice");
    assert_eq!(failures(&a.le.take_step_events()), [StepFailure::Timeout]);
    assert_eq!(resumes(&b.le.take_step_events()), [Resume::Released(Release::Unlocked)]);
    same(&[&a, &b, &room.saver]);

    // With the margin and a round trip left, the step goes and lands.
    a.le.step_request("layout", false);
    let token = until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    room.clock.advance(STEP_LEASE_MS as f64 - FENCE_MARGIN_MS - MIN_ROUND_TRIP_MS - 100.0);
    run_step(&mut a, 1, "in time").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert!(answers(&mut a).contains(&LockAnswer::Ordered { token }));
    assert_eq!(b.line(1), "in time");
}

/// Duty (g): a room that stages names the most its parts may add up to (`max_total`); a step
/// past it is refused here, `TooLarge`, before any part goes out.
#[test]
fn a_step_past_the_room_s_total_is_refused_before_any_part() {
    let mut room = Room::new();
    room.relay.set_step_terms(300, true);
    room.relay.set_step_max_total(Some(600));
    let mut a = editor(&room.relay, &room.clock, "alice");
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    assert_eq!(a.le.live().step_caps().and_then(|c| c.max_total), Some(600));
    let seq = room.relay.seq();
    a.le.step_request("table", false);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    assert_eq!(run_step(&mut a, 1, &"y".repeat(1_000)), Err(SendError::Refused(StepFailure::TooLarge)));
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert_eq!(room.relay.staged_parts(), (0, 0), "parts went out");
    assert_eq!(room.relay.seq(), seq);
    assert!(!answers(&mut a).iter().any(|x| matches!(x, LockAnswer::Failed(_))), "told twice");
    assert_eq!(failures(&a.le.take_step_events()), [StepFailure::TooLarge]);
    assert_eq!(a.line(1), "one", "not taken back");
    same(&[&a, &b, &room.saver]);

    // Within the total, a step in parts still lands.
    a.le.step_request("table", false);
    let token = until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    run_step(&mut a, 1, &"z".repeat(400)).unwrap();
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert!(answers(&mut a).contains(&LockAnswer::Ordered { token }));
    assert!(room.relay.staged_parts().0 >= 2, "not staged");
    same(&[&a, &b, &room.saver]);
}

/// Review INT I-1: bob gives up while the grant for his request is still on its way, and asks
/// again at once. The late grant was already given back by his give-up: it is given back again
/// under its own token, never taken, and his new request is answered on its own. Returns the
/// room, alice, bob (asking again) and the late grant's token. With `busy`, alice holds the step
/// when bob asks again.
fn give_up_with_a_grant_in_flight(busy: bool) -> (Room, Window, Window, MemHub, u64) {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let (mut b, bhub) = join_with_hub(&room.relay, &room.clock, "bob", Access::Edit, &[craft_collab::CAP_STEPS]);
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("refs", true);
    let ta = until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    b.le.step_request("table", false);
    pump_all(&mut [&mut b]);
    assert_eq!(answers(&mut b), [LockAnswer::Busy { holder: "alice name".to_owned() }]);

    // Alice's step lands; bob asks again on its release, and the relay grants him. The grant
    // is held on the way.
    run_step(&mut a, 1, "A").unwrap();
    a.pump();
    room.saver.pump();
    b.pump();
    let mut held = room.relay.take_lock_msgs(&bhub);
    let late = held
        .iter()
        .find_map(|m| match m {
            ServerMsg::LockGranted { token, .. } => *token,
            _ => None,
        })
        .expect("bob was not granted");
    assert!(late > ta);

    // Bob gives up first: his unlock releases the grant at the relay.
    room.clock.advance(GIVE_UP_MS + 1.0);
    b.pump();
    assert_eq!(answers(&mut b), [LockAnswer::Failed(StepFailure::GaveUp)]);
    assert_eq!(room.relay.holder(craft_collab::STEP_SCOPE), None, "the give-up released the grant on its way");
    held.extend(room.relay.take_lock_msgs(&bhub));
    if busy {
        a.le.take_step_events();
        a.le.step_request("table", false);
        a.pump();
        assert!(room.relay.holder(craft_collab::STEP_SCOPE).is_some_and(|(_, t)| t > late));
    }
    b.le.take_step_events();

    // The grant arrives now, and bob asks again in the same pump.
    for m in held {
        room.relay.inject(&bhub, m);
    }
    b.le.step_request("table", false);
    (room, a, b, bhub, late)
}

/// Review INT I-1, the new request granted: the step lands under the new grant, with no
/// failure and no resync.
#[test]
fn a_grant_given_up_on_the_way_is_given_back_and_the_new_request_runs() {
    let (mut room, mut a, mut b, _hub, late) = give_up_with_a_grant_in_flight(false);
    let tb = until_drained(&mut b, &mut [&mut a, &mut room.saver]);
    assert!(tb > late, "bob runs under the grant he gave up ({late})");
    run_step(&mut b, 2, "B").unwrap();
    pump_all(&mut [&mut b, &mut a, &mut room.saver]);
    assert!(answers(&mut b).contains(&LockAnswer::Ordered { token: tb }));
    assert!(failures(&b.le.take_step_events()).is_empty());
    assert!(matches!(b.le.status(), LiveStatus::Live { .. }), "bob was given up: {:?}", b.le.status());
    same(&[&a, &b, &room.saver]);
}

/// Review INT I-1, the new request denied: bob waits for alice, then runs under a grant of his
/// own, with no failure and no resync.
#[test]
fn a_grant_given_up_on_the_way_is_not_taken_while_the_new_request_waits() {
    let (mut room, mut a, mut b, _hub, late) = give_up_with_a_grant_in_flight(true);
    pump_all(&mut [&mut b]);
    assert_eq!(answers(&mut b), [LockAnswer::Busy { holder: "alice name".to_owned() }], "bob took the grant he gave up");
    let ta = until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    run_step(&mut a, 1, "A2").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert!(answers(&mut a).contains(&LockAnswer::Ordered { token: ta }));
    let tb = until_drained(&mut b, &mut [&mut a, &mut room.saver]);
    assert!(tb > ta && tb > late);
    run_step(&mut b, 2, "B").unwrap();
    pump_all(&mut [&mut b, &mut a, &mut room.saver]);
    assert!(answers(&mut b).contains(&LockAnswer::Ordered { token: tb }));
    assert!(failures(&b.le.take_step_events()).is_empty());
    assert!(matches!(b.le.status(), LiveStatus::Live { .. }), "bob was given up: {:?}", b.le.status());
    same(&[&a, &b, &room.saver]);
}

/// The machine alone, on a hand-fed clock, as `me` in a room of one.
fn bare_ctx(caps: &craft_collab::StepCaps, now: f64) -> crate::step::Ctx<'_> {
    crate::step::Ctx {
        now,
        applied: 0,
        connected: true,
        settled: true,
        edit: true,
        me: Some("me"),
        service_uid: SERVICE_UID,
        roster: Vec::new(),
        caps: Some(caps),
        caught_up: true,
        backlog_bytes: 0,
        lock_round_trip: None,
    }
}

fn bare_caps() -> craft_collab::StepCaps {
    craft_collab::StepCaps { available: true, lease_ms: STEP_LEASE_MS, max_bytes: 1 << 20, reason: None, multipart: false, max_total: None }
}

fn step_event(event: craft_collab::LockEvent) -> crate::step::Feed {
    crate::step::Feed::Lock(event)
}

fn granted(token: u64) -> craft_collab::LockEvent {
    craft_collab::LockEvent::Granted { scope: craft_collab::STEP_SCOPE.into(), seq: Some(0), token: Some(token), lease_ms: None }
}

/// Review INT M-1: the grant is lost before the step ran under it (a refresh found its lease
/// gone). `Ordered` gives it back and asks again; the next grant is the one the step takes.
#[test]
fn a_grant_lost_before_the_run_is_replaced_by_the_next() {
    use crate::step::{Feed, Out, Steps};
    let caps = bare_caps();
    let mut s = Steps::new();
    s.tick(vec![Feed::Joined { step_lock: None }], &bare_ctx(&caps, 0.0));
    s.request("layout", false, &bare_ctx(&caps, 0.0));
    s.take_out();
    // Granted at seq 5, which the replica has not applied: it waits, not yet running.
    let early = craft_collab::LockEvent::Granted { scope: craft_collab::STEP_SCOPE.into(), seq: Some(5), token: Some(1), lease_ms: None };
    s.tick(vec![step_event(early)], &bare_ctx(&caps, 10.0));
    let lost = craft_collab::LockEvent::Lost { scope: craft_collab::STEP_SCOPE.into(), token: 1 };
    s.tick(vec![step_event(lost)], &bare_ctx(&caps, 20.0));
    assert!(s.take_out().iter().any(|o| matches!(o, Out::Lock { .. })), "the lost grant was not asked for again");
    s.tick(vec![step_event(granted(2))], &bare_ctx(&caps, 30.0));
    s.tick(Vec::new(), &bare_ctx(&caps, 30.0));
    let answers: Vec<LockAnswer> = std::iter::from_fn(|| s.poll_answer()).collect();
    assert!(answers.contains(&LockAnswer::Drained { token: 2 }), "{answers:?}");
    assert!(failures(&s.take_events()).is_empty());
}

/// Review INT M-3: a denial's `retry_ms` falling due with the give-up sends no request just
/// before the give-up's unlock.
#[test]
fn a_retry_due_with_the_give_up_asks_nothing() {
    use crate::step::{Feed, Out, Steps};
    let caps = bare_caps();
    let mut s = Steps::new();
    s.tick(vec![Feed::Joined { step_lock: None }], &bare_ctx(&caps, 0.0));
    s.request("layout", false, &bare_ctx(&caps, 0.0));
    s.take_out();
    let denied =
        craft_collab::LockEvent::Denied { scope: craft_collab::STEP_SCOPE.into(), holder: "other".into(), retry_ms: Some(GIVE_UP_MS as u64 + 1) };
    s.tick(vec![step_event(denied)], &bare_ctx(&caps, 0.0));
    s.take_out();
    s.tick(Vec::new(), &bare_ctx(&caps, GIVE_UP_MS + 1.0));
    assert_eq!(s.take_out(), [Out::Unlock], "asked again at the give-up");
    assert_eq!(failures(&s.take_events()), [StepFailure::GaveUp]);
}

/// Review INT M-5: after the bus lost its count (tokens start lower, the relay stayed up), the
/// release of the step a peer waits on is known by its token, though older than one seen.
#[test]
fn a_release_of_the_step_waited_on_counts_though_its_token_is_lower() {
    use crate::step::{Feed, Steps};
    let caps = bare_caps();
    let mut s = Steps::new();
    s.tick(vec![Feed::Joined { step_lock: None }], &bare_ctx(&caps, 0.0));
    let held = |token: u64| craft_collab::LockEvent::HeldByOther {
        scope: craft_collab::STEP_SCOPE.into(),
        holder: "other".into(),
        kind: Some("table".into()),
        token: Some(token),
        lease_ms: None,
    };
    let released = |token: u64| craft_collab::LockEvent::Released {
        scope: craft_collab::STEP_SCOPE.into(),
        reason: Some(craft_collab::ReleaseReason::Timeout),
        seq: None,
        token: Some(token),
    };
    s.tick(vec![step_event(held(10)), step_event(released(10))], &bare_ctx(&caps, 0.0));
    // The count started over: the next step is 2. A late word on an older step (9) is not it.
    s.tick(vec![step_event(held(2)), step_event(released(9))], &bare_ctx(&caps, 10.0));
    assert_eq!(resumes(&s.take_events()), [Resume::Released(Release::Timeout)], "a release of another step ended the pause");
    s.tick(vec![step_event(released(2))], &bare_ctx(&caps, 20.0));
    assert_eq!(resumes(&s.take_events()), [Resume::Released(Release::Timeout)], "the release of the step waited on was ignored");
}

/// Review INT J-2: a denial of a request given up (held on the way until bob asked again) is
/// dropped for the step machine too: bob is told only the new request's answer.
#[test]
fn a_denial_of_a_request_given_up_is_not_told() {
    let mut room = Room::new();
    let mut a = editor(&room.relay, &room.clock, "alice");
    let (mut b, bhub) = join_with_hub(&room.relay, &room.clock, "bob", Access::Edit, &[craft_collab::CAP_STEPS]);
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("refs", true);
    until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    b.le.take_step_events();
    // Bob asks; the denial is held on the way, and he gives up before it comes.
    b.le.step_request("table", false);
    let held = room.relay.take_lock_msgs(&bhub);
    assert!(matches!(held.as_slice(), [ServerMsg::LockDenied { .. }]), "{held:?}");
    room.clock.advance(GIVE_UP_MS + 1.0);
    b.pump();
    assert_eq!(answers(&mut b), [LockAnswer::Failed(StepFailure::GaveUp)]);
    b.le.take_step_events();
    // The stale denial (made to name somebody else, to tell it apart) comes, then bob's new
    // request is denied naming alice.
    room.relay.inject(
        &bhub,
        ServerMsg::LockDenied { doc: ROOM.into(), scope: craft_collab::STEP_SCOPE.into(), holder: "carol~stale".into(), retry_ms: None },
    );
    b.le.step_request("table", false);
    b.pump();
    assert_eq!(answers(&mut b), [LockAnswer::Busy { holder: "alice name".to_owned() }], "the stale denial was told");
    assert_eq!(denials(&b.le.take_step_events()), ["alice name"]);
    assert!(!b.le.take_lock_events().iter().any(|e| matches!(e, craft_collab::LockEvent::Denied { holder, .. } if holder == "carol~stale")));
}

/// Review INT K-1: a refusal of a step's parts that comes late (the step was taken back, and
/// alice asked again at once) answers no request: it does not fail the new one.
#[test]
fn a_late_stage_refusal_does_not_fail_the_next_request() {
    let mut room = Room::new();
    let (mut a, ahub) = join_with_hub(&room.relay, &room.clock, "alice", Access::Edit, &[craft_collab::CAP_STEPS]);
    let mut b = editor(&room.relay, &room.clock, "bob");
    pump_all(&mut [&mut room.saver, &mut a, &mut b]);
    a.le.step_request("table", false);
    let held = room.relay.take_lock_msgs(&ahub);
    room.relay.inject(
        &ahub,
        ServerMsg::Error {
            doc: ROOM.into(),
            detail: "that step's grant has ended; nothing was staged or ordered".into(),
            local: None,
            code: Some(craft_collab::STAGE_GRANT_ENDED.into()),
            scope: Some(craft_collab::STEP_SCOPE.into()),
            reason: None,
            retry_ms: None,
        },
    );
    for m in held {
        room.relay.inject(&ahub, m);
    }
    let token = until_drained(&mut a, &mut [&mut b, &mut room.saver]);
    run_step(&mut a, 1, "A").unwrap();
    pump_all(&mut [&mut a, &mut b, &mut room.saver]);
    assert!(answers(&mut a).contains(&LockAnswer::Ordered { token }));
    assert!(failures(&a.le.take_step_events()).is_empty());
}
