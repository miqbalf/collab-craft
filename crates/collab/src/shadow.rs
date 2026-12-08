//! A relay-side copy of a room's document, to try each op on before it is ordered.
//!
//! The gate ([`update_is_sound`](crate::update_is_sound)) reads an op alone. Whether yrs can
//! integrate it, and read and encode the result, depends on the document it lands in, so the
//! relay keeps one: a [`YReplica`] (native, where a panic unwinds) that takes every accepted op
//! in order. An op is refused when the replica refuses it (it does not fit, see the `fits`
//! module), when yrs panics applying it, or when encoding the result panics (yrs #720 panics at
//! the next encode, not at the apply). After a panic the copy is rebuilt from its last
//! compacted state and the ops accepted since, because yrs leaves its store undefined (#764).
//!
//! What it cannot judge: an op that waits for something the copy lacks. The relay never sees the
//! file a room was seeded from (client 0), so until the room's first checkpoint snapshot every op
//! that names a seeded item waits here, and is accepted unjudged; the browser replicas still run
//! the same checks before yrs sees it. A snapshot brings the seed in, and from then on the copy
//! judges every op.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use yrs::{DeepObservable, ReadTxn, StateVector, Transact};

use crate::replica::YReplica;

/// Accepted bytes after which the copy compacts its log into one state.
const COMPACT_BYTES: usize = 4 * 1024 * 1024;

/// Why [`Shadow::admit`] refused an op.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ShadowRefusal {
    /// The replica refused it: it does not read, or does not fit the document.
    #[error("the update does not fit the document")]
    Invalid,
    /// yrs panicked applying it or encoding the result.
    #[error("the update makes the document library panic")]
    Panicked,
    /// It has more items than one check takes (see the `fits` module); not judged.
    #[error("the update is too large to check")]
    TooLarge,
    /// It writes the `extras` root of a document whose family takes `extras` only from a step's
    /// op ([`Shadow::admit_op`]), and it is not one.
    #[error("the update writes extras outside a step")]
    OutsideStep,
}

/// One room's copy of its document. See the [module docs](self).
pub struct Shadow {
    y: YReplica,
    /// The replica schema whose roots the copy types (`"wordcraft/1"`), if the room named one.
    schema: Option<String>,
    /// The last compacted state, and the ops accepted since.
    base: Vec<u8>,
    log: Vec<Vec<u8>>,
    log_bytes: usize,
    rebuilds: u64,
    /// Rebuilds whose base the copy could not take (see [`empty_rebuilds`](Self::empty_rebuilds)).
    empty_rebuilds: u64,
    /// Set by the copy's `extras` observer (families in [`step_only_extras`]).
    touched: Arc<AtomicBool>,
}

/// The families whose `extras` root only a step's op may write (lane G1 fix I6): GridCraft writes
/// it under the step lock and nowhere else. WordCraft and DeckCraft 3 are not judged here (their
/// lanes decide whether every `extras` write of theirs is a step's; DeckCraft 3 only has the
/// root typed).
#[must_use]
pub fn step_only_extras(schema: Option<&str>) -> bool {
    matches!(schema.map(family), Some("gridcraft/1"))
}

/// The families whose rooms, once they hold step content, refuse an editor that does not take
/// part in steps (round 2, owner: refuse and ask to update): GridCraft, DeckCraft 3 and 4,
/// PdfCraft.
#[must_use]
pub fn gates_old_editors(schema: Option<&str>) -> bool {
    matches!(schema.map(family), Some("gridcraft/1" | "deckcraft/3" | "deckcraft/4" | "pdfcraft/1"))
}

/// The key the copy's `extras` observer is registered under.
const EXTRAS_OBSERVER: &str = "collab-shadow/extras";

/// Where a [`Shadow`] stood, for [`Shadow::rollback`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Mark {
    log: usize,
    log_bytes: usize,
}

/// The roots a replica schema types, as (name, is a map). A root the schema does not name stays
/// untyped in the copy, and the `fits` check then lets anything under it through.
///
/// Matched on the schema's family and version: the whole string, or the part before its first
/// `_`. So `"gridcraft/1"` and `"gridcraft/1_<build>"` (GridCraft ruling R1; DeckCraft names
/// `"deckcraft/1_<build>"` the same way) type the same roots, and the relay still pins a room to
/// the full string, so it never mixes builds. Never a bare prefix: `"gridcraft/10"` and
/// `"gridcraft/10_x"` are version 10, not 1. The rule is the same for every family; an unknown
/// family or version stays untyped, as before.
fn roots(schema: Option<&str>) -> &'static [(&'static str, bool)] {
    match schema.map(family) {
        Some("wordcraft/1") => &[("body", false), ("blocks", true)],
        // Version 2 adds the `extras` root (state outside the blocks, written under a step).
        // A version 1 room leaves it untyped, as before: its replicas never read it.
        Some("wordcraft/2") => &[("body", false), ("blocks", true), (crate::ydoc::EXTRAS, true)],
        // GridCraft live revision 3 adds `extras` (written by exclusive steps); the earlier
        // revisions never wrote that root, so typing it changes nothing for them.
        Some("gridcraft/1") => &[("meta", true), ("sheets", false), ("sheet", true), ("styles", true), ("ops", false), (crate::ydoc::EXTRAS, true)],
        // DeckCraft 4 (deckcraft SCHEMA_REV 4) only changes how the seed numbers shapes: its
        // replica holds the same roots as 3.
        Some("deckcraft/3" | "deckcraft/4") => &[("meta", true), ("slides", true), ("shapes", true), (crate::ydoc::EXTRAS, true)],
        _ => &[],
    }
}

/// A replica schema's family and version: the name up to its first `_`, or all of it. `"gridcraft/1"`
/// for `"gridcraft/1_abc"` and for `"gridcraft/1"` itself; `"gridcraft/10"` for
/// `"gridcraft/10_x"`. A name that starts with `_` has no family part, so it is its own family.
pub fn family(schema: &str) -> &str {
    match schema.split_once('_') {
        Some((family, _)) if !family.is_empty() => family,
        _ => schema,
    }
}

fn fresh(schema: Option<&str>, touched: &Arc<AtomicBool>) -> YReplica {
    let doc = YReplica::seed_doc();
    if step_only_extras(schema) {
        let flag = Arc::clone(touched);
        doc.get_or_insert_map(crate::ydoc::EXTRAS).observe_deep(EXTRAS_OBSERVER, move |_, _| flag.store(true, Ordering::Relaxed));
    }
    for &(name, map) in roots(schema) {
        if map {
            doc.get_or_insert_map(name);
        } else {
            doc.get_or_insert_array(name);
        }
    }
    YReplica::assemble(doc, None, |_, _| {})
}

impl Shadow {
    /// An empty copy of a document of replica schema `schema` (`"wordcraft/1"`). Its roots
    /// are typed as that schema types them, so an op that puts content where the schema's
    /// replicas cannot read it back is refused; with no schema, or an unknown one, they are not.
    #[must_use]
    pub fn new(schema: Option<&str>) -> Shadow {
        let touched = Arc::new(AtomicBool::new(false));
        Shadow {
            y: fresh(schema, &touched),
            touched,
            schema: schema.map(str::to_owned),
            base: Vec::new(),
            log: Vec::new(),
            log_bytes: 0,
            rebuilds: 0,
            empty_rebuilds: 0,
        }
    }

    /// The schema the copy was made for.
    #[must_use]
    pub fn schema(&self) -> Option<&str> {
        self.schema.as_deref()
    }

    /// Try `update` (one yrs v1 update, or a checkpoint's full state) on the copy and keep it
    /// when it lands or waits. Refused updates leave the copy as it was.
    pub fn admit(&mut self, update: &[u8]) -> Result<(), ShadowRefusal> {
        self.admit_all(std::slice::from_ref(&update))
    }

    /// [`admit`](Self::admit) for one submitted op, `step` when it is a step's fenced op. In a
    /// family whose `extras` only a step writes ([`step_only_extras`]), an op that is not a
    /// step's and changes `extras` is refused ([`ShadowRefusal::OutsideStep`]) and taken back.
    /// An op that waits in the copy (it needs something the copy lacks) is not judged.
    pub fn admit_op(&mut self, update: &[u8], step: bool) -> Result<(), ShadowRefusal> {
        if step || !step_only_extras(self.schema.as_deref()) {
            return self.admit(update);
        }
        let mark = self.mark();
        // Ops waiting in the copy (a step op that needs an earlier op of its author) may land
        // with this one: what changed `extras` then cannot be told apart, and the op is let
        // through rather than wrongly refused (review N1).
        let waiting = self.y.is_waiting();
        self.touched.store(false, Ordering::Relaxed);
        self.admit(update)?;
        if self.touched.swap(false, Ordering::Relaxed) && !waiting {
            self.rollback(mark);
            return Err(ShadowRefusal::OutsideStep);
        }
        Ok(())
    }

    /// Whether the document holds content only a step writes: GridCraft's and DeckCraft 3/4's
    /// `extras` entries, PdfCraft's `doc` base. Read only: nothing is created.
    #[must_use]
    pub fn holds_step_content(&self) -> bool {
        use yrs::Map;
        let txn = self.y.doc().transact();
        match self.schema.as_deref().map(family) {
            Some("gridcraft/1" | "deckcraft/3" | "deckcraft/4") => txn.get_map(crate::ydoc::EXTRAS).is_some_and(|m| m.len(&txn) > 0),
            Some("pdfcraft/1") => txn.get_map("doc").is_some_and(|m| m.contains_key(&txn, "base")),
            _ => false,
        }
    }

    /// [`admit`](Self::admit) for a checkpoint snapshot from the document service: checked
    /// under the higher state item cap (see [`YReplica::apply_state`]).
    pub fn admit_state(&mut self, state: &[u8]) -> Result<(), ShadowRefusal> {
        self.admit_one(state, true)
    }

    /// Try one submit's updates and keep them all or none, because the relay refuses the whole
    /// submit. They are tried one at a time, in order, each under `catch_unwind`, as every
    /// replica applies them: a merged update is not the same thing (yrs's merge writes a
    /// block that overlaps an earlier one with an offset, and so without its parent and key).
    /// When a later one is refused after earlier ones landed, the copy is rolled back, which
    /// is a rebuild; [`rebuilds`](Self::rebuilds) says when that happened.
    pub fn admit_all<U: AsRef<[u8]>>(&mut self, updates: &[U]) -> Result<(), ShadowRefusal> {
        let mark = self.mark();
        for update in updates {
            if let Err(refusal) = self.admit_one(update.as_ref(), false) {
                self.rollback(mark);
                return Err(refusal);
            }
        }
        Ok(())
    }

    /// Where the copy stands now, to [`rollback`](Self::rollback) to when the relay refuses an
    /// op after the copy took it (it is never ordered, so no peer sees it).
    #[must_use]
    pub fn mark(&self) -> Mark {
        Mark { log: self.log.len(), log_bytes: self.log_bytes }
    }

    /// Take out what was admitted since `mark`. A rebuild, so only for the rare refusal after
    /// the copy (the relay could not number the op); call [`settle`](Self::settle) only once
    /// the op is ordered.
    pub fn rollback(&mut self, mark: Mark) {
        if self.log.len() > mark.log {
            self.log.truncate(mark.log);
            self.log_bytes = mark.log_bytes;
            self.rebuild();
        }
    }

    /// Fold the log into one state once it is past [`COMPACT_BYTES`]. For after an op is
    /// ordered: a [`Mark`] from before does not survive it.
    pub fn settle(&mut self) {
        if self.log_bytes > COMPACT_BYTES {
            self.compact();
        }
    }

    /// Fold the log into one state now, to shrink a copy past its byte cap (see
    /// [`bytes`](Self::bytes)). A [`Mark`] from before does not survive it.
    pub fn compact_now(&mut self) {
        self.compact();
    }

    /// About how many bytes the copy holds: its document (at most its base and log again), its
    /// base, its log and its index.
    #[must_use]
    pub fn bytes(&self) -> usize {
        2 * (self.base.len() + self.log_bytes) + self.y.index_runs() * 96
    }

    /// How many times the copy was rebuilt (after a panic, or a rollback).
    #[must_use]
    pub fn rebuilds(&self) -> u64 {
        self.rebuilds
    }

    /// How many rebuilds left the copy without its document because the copy could not take
    /// its own compacted base: a state past the state item cap (2^22 blocks, an honest document
    /// of roughly 28 MiB of dense text; nothing caps a document's size). The copy then fails
    /// open: later ops wait and go through unjudged. Each one is logged.
    #[must_use]
    pub fn empty_rebuilds(&self) -> u64 {
        self.empty_rebuilds
    }

    /// Type the roots by `schema` from now on, if the copy was made without one.
    pub fn set_schema(&mut self, schema: Option<&str>) {
        if self.schema.is_none() && schema.is_some() {
            self.schema = schema.map(str::to_owned);
            self.rebuild();
        }
    }

    fn admit_one(&mut self, update: &[u8], state: bool) -> Result<(), ShadowRefusal> {
        let before: StateVector = self.y.doc().transact().state_vector();
        let applied =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| if state { self.y.apply_state(update) } else { self.y.apply(update) }));
        match applied {
            Ok(_) if self.y.damaged() => {
                self.rebuild();
                return Err(ShadowRefusal::Panicked);
            }
            Err(_) => {
                self.rebuild();
                return Err(ShadowRefusal::Panicked);
            }
            Ok(Err(crate::LiveError::TooLarge)) => return Err(ShadowRefusal::TooLarge),
            Ok(Err(_)) => {
                // Refused before yrs saw it, as a rule; if yrs took part of it, start again.
                if self.y.doc().transact().state_vector() != before {
                    self.rebuild();
                }
                return Err(ShadowRefusal::Invalid);
            }
            Ok(Ok(())) => {}
        }
        // What changed, encoded as a replica would send or checkpoint it.
        let encoded = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            drop(self.y.doc().transact().encode_diff_v1(&before));
        }));
        if encoded.is_err() {
            self.rebuild();
            return Err(ShadowRefusal::Panicked);
        }
        self.log.push(update.to_vec());
        self.log_bytes += update.len();
        Ok(())
    }

    /// Whether ops wait in the copy for something it lacks (the seed, before a checkpoint).
    #[must_use]
    pub fn is_waiting(&self) -> bool {
        self.y.is_waiting()
    }

    /// Fold the log into one state. Ops that wait are not in the state, so a later rebuild
    /// loses them (they were accepted unjudged; the copy then judges what needs them less,
    /// never wrongly). Folding anyway keeps the log bounded by [`COMPACT_BYTES`].
    fn compact(&mut self) {
        if let Ok(state) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.y.state())) {
            self.base = state;
            self.log.clear();
            self.log_bytes = 0;
        }
    }

    /// Start again from the last compacted state and the ops accepted since.
    fn rebuild(&mut self) {
        self.rebuilds += 1;
        let rebuilt = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut y = fresh(self.schema.as_deref(), &self.touched);
            if !self.base.is_empty()
                && let Err(e) = y.apply_state(&self.base)
            {
                log::warn!(
                    "collab: a shadow copy could not take its own base ({} bytes) on a rebuild: {e}; it starts empty and lets ops through unjudged",
                    self.base.len()
                );
                self.empty_rebuilds += 1;
            }
            for op in &self.log {
                // Each was admitted already, a snapshot under the state cap.
                let _ = y.apply_state(op);
            }
            y
        }));
        // Every op in the log was accepted on a copy built the same way, so this does not
        // panic; if it ever did, an empty copy judges less but never wrongly refuses.
        self.y = rebuilt.unwrap_or_else(|_| fresh(self.schema.as_deref(), &self.touched));
    }

    /// The copy's full state (a test, or a measurement).
    #[must_use]
    pub fn state(&self) -> Vec<u8> {
        self.y.state()
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use std::time::{Duration, Instant};

    use super::*;
    use crate::ydoc::{Attributes, LiveDoc, SeedBlock};

    /// A WordCraft document of about `target` bytes of state, built by three peers, and the
    /// typing ops of a fourth that follow it.
    fn big_doc(target: usize) -> (Vec<u8>, Vec<Vec<u8>>) {
        let text: String = "Lorem ipsum dolor sit amet, consectetur adipiscing \u{e9}lit. ".repeat(8);
        let blocks: Vec<SeedBlock> = (0..)
            .take_while(|i| i * text.len() < target * 7 / 10)
            .map(|i| SeedBlock { id: i as u64 + 1, text: text.clone(), attrs: Attributes::new(), runs: vec![] })
            .collect();
        let n = blocks.len();
        let mut peers: Vec<LiveDoc> = (1..=3_u32)
            .map(|c| {
                let mut d = LiveDoc::seeded(&blocks).unwrap();
                d.set_client(c).unwrap();
                d
            })
            .collect();
        let mut rng = crate::fuzz::Rng(5);
        let mut all = Vec::new();
        let bold: Attributes = [("b".to_owned(), serde_json::Value::Bool(true))].into_iter().collect();
        while peers[0].state().len() < target {
            for _ in 0..200 {
                let p = rng.below(3);
                let id = rng.below(n) as u64 + 1;
                let at = rng.below(300);
                let u = match rng.below(3) {
                    0 => peers[p].insert_text(id, at, "typed ", &Attributes::new()),
                    1 => peers[p].delete_text(id, at, 3),
                    _ => peers[p].format(id, at, 5, &bold),
                };
                if let Ok(u) = u {
                    all.push(u);
                }
            }
            for p in &mut peers {
                for u in &all {
                    p.apply(u).unwrap();
                }
            }
        }
        let state = peers[0].state();
        let mut typist = LiveDoc::from_state(&state).unwrap();
        typist.set_client(9).unwrap();
        let ops = (0..300).map(|i| typist.insert_text(1 + (i % n) as u64, 10, "k", &Attributes::new()).unwrap()).collect();
        (state, ops)
    }

    fn stats(mut d: Vec<Duration>) -> String {
        d.sort();
        let mean = d.iter().sum::<Duration>() / u32::try_from(d.len()).unwrap();
        format!("mean {:?} p99 {:?} max {:?}", mean, d[d.len() * 99 / 100], d[d.len() - 1])
    }

    /// The gate and the shadow on a 1 MiB document. Prints COST lines; asserts only that
    /// nothing is refused. Run in release for the numbers that matter.
    #[test]
    #[ignore = "measurement; run with --release --ignored --nocapture"]
    fn costs_on_a_one_mib_document() {
        let (state, ops) = big_doc(1024 * 1024);
        println!("COST state {} bytes, {} ops", state.len(), ops.len());
        let t = Instant::now();
        assert!(crate::update_is_sound(&state));
        println!("COST gate on the full state: {:?}", t.elapsed());
        let gate: Vec<Duration> = ops
            .iter()
            .map(|op| {
                let t = Instant::now();
                assert!(crate::update_is_sound(op));
                t.elapsed()
            })
            .collect();
        println!("COST gate per typing op: {}", stats(gate));

        let mut shadow = Shadow::new(Some("wordcraft/1"));
        let t = Instant::now();
        shadow.admit(&state).unwrap();
        println!("COST shadow takes the full state: {:?}", t.elapsed());
        let per: Vec<Duration> = ops
            .iter()
            .map(|op| {
                let t = Instant::now();
                shadow.admit(op).unwrap();
                t.elapsed()
            })
            .collect();
        println!("COST shadow per typing op: {}", stats(per));
        let t = Instant::now();
        let full = shadow.state();
        println!("COST full encode of the copy ({} bytes): {:?}", full.len(), t.elapsed());
        let t = Instant::now();
        shadow.rebuild();
        println!("COST rebuild after a panic: {:?}", t.elapsed());
        assert!(!shadow.is_waiting());
    }

    /// R3-M4: a rebuild whose base is past the state item cap leaves an empty copy (which
    /// fails open), and says so: it is counted and logged, not silent.
    #[test]
    fn a_rebuild_that_cannot_take_its_base_is_counted() {
        const BLOCKS: u32 = (1 << 22) + 1;
        let mut base = vec![1];
        let mut n = BLOCKS;
        while n >= 0x80 {
            base.push((n as u8 & 0x7f) | 0x80);
            n >>= 7;
        }
        base.push(n as u8);
        base.extend([0x7f, 0]);
        for _ in 0..BLOCKS {
            base.extend([0, 1]);
        }
        base.push(0);
        let mut shadow = Shadow::new(Some("wordcraft/1"));
        shadow.rebuild();
        assert_eq!(shadow.empty_rebuilds(), 0, "an empty base is not a lost one");
        shadow.base = base;
        shadow.rebuild();
        assert_eq!(shadow.empty_rebuilds(), 1);
        assert_eq!(shadow.rebuilds(), 2);
    }

    /// The shadow refuses an op its replica refuses, keeps going, and stays level with a replica
    /// that took the same accepted ops.
    /// Re-review N4: a submit is judged as replicas apply it, one update at a time. Merged,
    /// `[one letter at the end of a text, the same id two long with the text as parent, key
    /// `k`, "ab"]` loses the second update's parent and key (yrs writes the overlap with an
    /// offset) and reads as an unkeyed string beside the letter, which fits; replicas apply the
    /// second as a keyed string in a text and refuse it. The copy refuses the submit and keeps
    /// none of it.
    #[test]
    fn a_submit_is_judged_one_update_at_a_time() {
        use crate::ydoc::tests::{doc, resent_keyed, text_id_and_letter};
        let d = doc();
        let (text, letter) = text_id_and_letter(&d);
        let keyed_string = resent_keyed(text, 0x04, &[2, b'a', b'b']);
        let fresh = || {
            let mut s = Shadow::new(Some("wordcraft/1"));
            s.admit(&d.state()).unwrap();
            s
        };
        let merged = yrs::merge_updates_v1([letter.as_slice(), keyed_string.as_slice()]).unwrap();
        assert!(fresh().admit(&merged).is_ok(), "the merged form is refused too, so this test shows nothing");
        let mut shadow = fresh();
        let before = shadow.state();
        assert_eq!(shadow.admit_all(&[letter.clone(), keyed_string]), Err(ShadowRefusal::Invalid));
        assert_eq!(shadow.state(), before, "part of the submit was kept");
        shadow.admit(&letter).unwrap();
    }

    /// An honest checkpoint of a block split, more than the nesting cap times, by as many
    /// sessions in turn, is judged in full by a fresh copy (it used to wait for ever: the cap
    /// was on origin-chain length, and the body's chain crosses between the sessions' runs).
    #[test]
    fn a_checkpoint_of_a_block_split_many_times_is_judged() {
        let mut state = LiveDoc::seeded(&[SeedBlock { id: 1, text: "x".repeat(100), ..SeedBlock::default() }]).unwrap().state();
        for n in 0..70_u64 {
            let mut peer = LiveDoc::from_state(&state).unwrap();
            peer.set_client(100 + n as u32).unwrap();
            peer.split(1 + n, 1, 2 + n).unwrap();
            state = peer.state();
        }
        let mut shadow = Shadow::new(Some("wordcraft/1"));
        shadow.admit(&state).unwrap();
        assert!(!shadow.is_waiting(), "the checkpoint waits");
        let back = LiveDoc::from_state(&shadow.state()).unwrap();
        assert_eq!(back.block(71).unwrap().text, "x".repeat(30));
    }

    /// C14: the roots are typed by the schema's family and version (before the first `_`), so
    /// every build of GridCraft 1 gets the typed copy; another version or an unknown family
    /// stays untyped; WordCraft and DeckCraft are typed as before.
    #[test]
    fn the_roots_follow_the_schema_family_and_version() {
        let grid = roots(Some("gridcraft/1"));
        assert!(!grid.is_empty());
        assert_eq!(roots(Some("gridcraft/1_abc")), grid, "a GridCraft build string");
        assert_eq!(roots(Some("gridcraft/1_")), grid);
        for untyped in [
            Some("gridcraft/2_x"),
            Some("gridcraft/2"),
            Some("gridcraft/10"),
            Some("gridcraft/10_x"),
            Some("gridcraft/1x"),
            Some("gridcraft/1.1"),
            Some("unknown/1"),
            Some("unknown/1_x"),
            Some("gridcraft"),
            Some(""),
            None,
        ] {
            assert!(roots(untyped).is_empty(), "{untyped:?} took a typed copy");
        }
        let word = roots(Some("wordcraft/1"));
        assert_eq!(word, &[("body", false), ("blocks", true)]);
        assert_eq!(roots(Some("wordcraft/1_abc")), word, "the same rule for WordCraft");
        assert!(roots(Some("wordcraft/10")).is_empty() && roots(Some("wordcraft/10_x")).is_empty());
        let word2 = roots(Some("wordcraft/2"));
        assert_eq!(word2, &[("body", false), ("blocks", true), ("extras", true)]);
        assert_eq!(roots(Some("wordcraft/2_x3")), word2, "a WordCraft 2 extras format");
        assert!(roots(Some("wordcraft/20_x")).is_empty());
        for deck in ["deckcraft/1", "deckcraft/1_0.1.0", "deckcraft/10_x", "deckcraft/40_x", "deckcraft/5_x"] {
            assert!(roots(Some(deck)).is_empty(), "DeckCraft names no typed roots, as before: {deck}");
        }
        let deck3 = roots(Some("deckcraft/3_d1steps3"));
        assert_eq!(deck3, &[("meta", true), ("slides", true), ("shapes", true), ("extras", true)]);
        assert_eq!(roots(Some("deckcraft/4_d1fix4")), deck3, "DeckCraft 4 types the roots of 3");
        assert_eq!(roots(Some("deckcraft/4")), deck3);
    }

    /// C14: a GridCraft build's copy judges by the schema. A string straight in the `sheets`
    /// array (which yrs cannot read back) is refused under `"gridcraft/1_abc"` as under
    /// `"gridcraft/1"`, and taken by an untyped copy (`"gridcraft/2_x"`, `"unknown/1"`).
    #[test]
    fn a_gridcraft_build_gets_the_typed_copy() {
        let string_in_sheets = [1, 1, 50, 0, 0x04, 1, 6, b's', b'h', b'e', b'e', b't', b's', 2, 0xc3, 0xa9, 0];
        assert!(crate::update_is_sound(&string_in_sheets), "the gate alone takes it");
        for typed in ["gridcraft/1", "gridcraft/1_abc"] {
            assert_eq!(Shadow::new(Some(typed)).admit(&string_in_sheets), Err(ShadowRefusal::Invalid), "{typed}");
        }
        for untyped in ["gridcraft/2_x", "gridcraft/10", "gridcraft/10_x", "unknown/1"] {
            assert!(Shadow::new(Some(untyped)).admit(&string_in_sheets).is_ok(), "{untyped}");
        }
    }

    /// Steps lane R1: a WordCraft 2 copy types the `extras` map, so it admits a step's extras
    /// write and refuses text straight in that map (which a LiveDoc refuses too). A WordCraft 1
    /// copy is unchanged: `extras` is untyped there and admitted as before, and junk in the
    /// typed roots is still refused.
    #[test]
    fn a_wordcraft_2_copy_types_the_extras_root() {
        let seed = [SeedBlock { id: 1, text: "hello".to_owned(), ..SeedBlock::default() }];
        let mut doc = LiveDoc::seeded(&seed).unwrap();
        let state = doc.state();
        doc.set_client(5).unwrap();
        let write = doc.set_extras(&[("sect", Some(r#"{"w":1}"#)), ("style/Normal", Some("{}"))]).unwrap();
        let overwrite = doc.set_extras(&[("sect", Some(r#"{"w":2}"#)), ("style/Normal", None)]).unwrap();
        let text_in_extras = {
            let raw = yrs::Doc::with_options(yrs::Options {
                offset_kind: yrs::OffsetKind::Bytes,
                ..yrs::Options::with_client_id(yrs::block::ClientID::new(78))
            });
            let t = raw.get_or_insert_text(crate::ydoc::EXTRAS);
            yrs::Text::insert(&t, &mut yrs::Transact::transact_mut(&raw), 0, "junk");
            raw.transact().encode_state_as_update_v1(&StateVector::default())
        };
        let string_in_body = [1, 1, 50, 0, 0x04, 1, 4, b'b', b'o', b'd', b'y', 2, 0xc3, 0xa9, 0];
        for schema in ["wordcraft/2", "wordcraft/2_x1"] {
            let mut shadow = Shadow::new(Some(schema));
            shadow.admit(&state).unwrap();
            shadow.admit(&write).unwrap();
            shadow.admit(&overwrite).unwrap();
            assert_eq!(shadow.admit(&text_in_extras), Err(ShadowRefusal::Invalid), "{schema}");
            assert_eq!(shadow.admit(&string_in_body), Err(ShadowRefusal::Invalid), "{schema}");
            assert_eq!(LiveDoc::from_state(&shadow.state()).unwrap().extras(), doc.extras(), "{schema}");
        }
        let mut old = Shadow::new(Some("wordcraft/1"));
        old.admit(&state).unwrap();
        old.admit(&write).unwrap();
        old.admit(&overwrite).unwrap();
        assert!(old.admit(&text_in_extras).is_ok(), "a WordCraft 1 copy changed what it takes under extras");
        assert_eq!(old.admit(&string_in_body), Err(ShadowRefusal::Invalid), "a WordCraft 1 copy stopped refusing junk");
    }

    /// A raw yrs update from client `client`: `f` makes it on an empty document (it gets the
    /// document; roots are taken before the transaction opens, as yrs requires).
    fn raw_update(client: u64, f: impl FnOnce(&yrs::Doc)) -> Vec<u8> {
        let raw = yrs::Doc::with_options(yrs::Options {
            offset_kind: yrs::OffsetKind::Bytes,
            ..yrs::Options::with_client_id(yrs::block::ClientID::new(client))
        });
        f(&raw);
        raw.transact().encode_state_as_update_v1(&StateVector::default())
    }

    /// Lane G1 fix C3/I6: a GridCraft copy (`gridcraft/1`) and a DeckCraft 3 copy
    /// (`deckcraft/3_d1steps3`: meta, slides, shapes, extras, all maps) type the `extras` map
    /// (text there is refused). The GridCraft copy refuses an `extras` write that is not a step's
    /// op; the same write as a step's op lands, and an ordinary write outside a step lands as
    /// before. WordCraft and DeckCraft are not judged by who writes `extras`.
    #[test]
    fn gridcraft_and_deckcraft_copies_type_extras_and_take_it_only_from_a_step() {
        use yrs::Map;
        let text_in_extras = raw_update(81, |d| {
            let t = d.get_or_insert_text(crate::ydoc::EXTRAS);
            yrs::Text::insert(&t, &mut yrs::Transact::transact_mut(d), 0, "junk");
        });
        let value_in_extras = raw_update(82, |d| {
            let m = d.get_or_insert_map(crate::ydoc::EXTRAS);
            m.insert(&mut yrs::Transact::transact_mut(d), "wb/names", yrs::Any::from("{}"));
        });
        let meta_write = raw_update(83, |d| {
            let m = d.get_or_insert_map("meta");
            m.insert(&mut yrs::Transact::transact_mut(d), "rw/bob", yrs::Any::from("x"));
        });
        for schema in ["gridcraft/1_r3_b", "deckcraft/3_d1steps3", "deckcraft/4_d1fix4"] {
            assert_eq!(Shadow::new(Some(schema)).admit_op(&text_in_extras, true), Err(ShadowRefusal::Invalid), "{schema}: text in extras");
        }
        for deck in ["deckcraft/3_d1steps3", "deckcraft/4_d1fix4"] {
            assert_eq!(Shadow::new(Some(deck)).admit_op(&value_in_extras, false), Ok(()), "{deck}: DeckCraft is not judged by who writes");
        }
        let schema = "gridcraft/1_r3_b";
        let mut copy = Shadow::new(Some(schema));
        assert_eq!(copy.admit_op(&value_in_extras, false), Err(ShadowRefusal::OutsideStep), "{schema}: extras outside a step");
        assert!(copy.state().len() <= Shadow::new(Some(schema)).state().len(), "{schema}: the refused write was taken back");
        assert_eq!(copy.admit_op(&meta_write, false), Ok(()), "{schema}: an ordinary write outside a step");
        assert_eq!(copy.admit_op(&value_in_extras, true), Ok(()), "{schema}: the same write as a step's op");
        // WordCraft keeps what it had: extras typed, but not judged by who wrote it.
        assert_eq!(Shadow::new(Some("wordcraft/2_x3")).admit_op(&value_in_extras, false), Ok(()));
        // Older GridCraft and DeckCraft families stay as they were.
        assert_eq!(Shadow::new(Some("deckcraft/2_b")).admit_op(&value_in_extras, false), Ok(()));
    }

    /// Round 2: the copy says when the room holds content only a step writes: GridCraft and
    /// DeckCraft 3 `extras`, PdfCraft's `doc` base. WordCraft and an empty copy hold none.
    #[test]
    fn the_copy_says_when_the_room_holds_step_content() {
        use yrs::Map;
        let extras = raw_update(84, |d| {
            let m = d.get_or_insert_map(crate::ydoc::EXTRAS);
            m.insert(&mut yrs::Transact::transact_mut(d), "wb/names", yrs::Any::from("{}"));
        });
        let base = raw_update(85, |d| {
            let m = d.get_or_insert_map("doc");
            m.insert(&mut yrs::Transact::transact_mut(d), "base", yrs::MapPrelim::default());
        });
        for schema in ["gridcraft/1_r3_b", "deckcraft/3_d1steps3", "deckcraft/4_d1fix4"] {
            let mut copy = Shadow::new(Some(schema));
            assert!(!copy.holds_step_content(), "{schema}: empty");
            copy.admit_op(&extras, true).unwrap();
            assert!(copy.holds_step_content(), "{schema}: extras");
        }
        let mut pdf = Shadow::new(Some("pdfcraft/1_b"));
        assert!(!pdf.holds_step_content());
        pdf.admit_op(&base, true).unwrap();
        assert!(pdf.holds_step_content(), "pdfcraft: a base swapped by a step");
        let mut word = Shadow::new(Some("wordcraft/2_x3"));
        word.admit_op(&extras, true).unwrap();
        assert!(!word.holds_step_content(), "WordCraft unchanged");
    }

    /// Review N1: a step op that waits in the copy (it needs an earlier op of its author) and
    /// lands when that op arrives must not get the earlier, ordinary op refused as writing
    /// `extras` outside a step. A step update resent as an ordinary op is still refused.
    #[test]
    fn a_waiting_step_op_does_not_get_a_later_ordinary_op_refused() {
        use yrs::{Map, ReadTxn};
        let raw = yrs::Doc::with_options(yrs::Options {
            offset_kind: yrs::OffsetKind::Bytes,
            ..yrs::Options::with_client_id(yrs::block::ClientID::new(86))
        });
        let (meta, extras) = (raw.get_or_insert_map("meta"), raw.get_or_insert_map(crate::ydoc::EXTRAS));
        meta.insert(&mut yrs::Transact::transact_mut(&raw), "rw/alice", yrs::Any::from("x"));
        let after_first = yrs::Transact::transact(&raw).state_vector();
        let first = yrs::Transact::transact(&raw).encode_state_as_update_v1(&StateVector::default());
        extras.insert(&mut yrs::Transact::transact_mut(&raw), "wb/names", yrs::Any::from("{}"));
        let step = yrs::Transact::transact(&raw).encode_state_as_update_v1(&after_first);
        let mut copy = Shadow::new(Some("gridcraft/1_r3_b"));
        assert_eq!(copy.admit_op(&step, true), Ok(()), "the step op waits for its author's first op");
        assert_eq!(copy.admit_op(&first, false), Ok(()), "the ordinary op that lets it land is not refused");
        assert!(copy.holds_step_content());
        let mut again = Shadow::new(Some("gridcraft/1_r3_b"));
        again.admit_op(&first, false).unwrap();
        assert_eq!(again.admit_op(&step, false), Err(ShadowRefusal::OutsideStep), "a step update resent as an ordinary op");
    }

    #[test]
    fn the_shadow_refuses_what_does_not_fit_and_keeps_going() {
        let (state, ops) = big_doc(16 * 1024);
        let mut shadow = Shadow::new(Some("wordcraft/1"));
        shadow.admit(&state).unwrap();
        // A string item whose right origin is (0, 0), the seed's first id in the body array:
        // a string in an array, which yrs cannot read back.
        let bad = vec![1, 1, 77, 0, 0x44, 0, 0, 2, 0xc3, 0xa9, 0];
        assert!(crate::update_is_sound(&bad), "the gate alone takes it");
        assert_eq!(shadow.admit(&bad), Err(ShadowRefusal::Invalid));
        for op in &ops[..20] {
            shadow.admit(op).unwrap();
        }
        let mut replica = LiveDoc::from_state(&state).unwrap();
        for op in &ops[..20] {
            replica.apply(op).unwrap();
        }
        assert_eq!(LiveDoc::from_state(&shadow.state()).unwrap().order(), replica.order());
    }
}
