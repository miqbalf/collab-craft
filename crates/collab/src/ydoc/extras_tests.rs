//! The `"extras"` root: seeding unchanged, writes, reads, the apply report, convergence, undo,
//! and what overwriting costs a replica (yrs garbage collection).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::*;

/// Block 1 `"hello"`, client `space`.
fn replica(space: u32) -> LiveDoc {
    let mut d = LiveDoc::seeded(&[SeedBlock { id: 1, text: "hello".to_owned(), ..SeedBlock::default() }]).unwrap();
    d.set_client(space).unwrap();
    d
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The seed's bytes, taken from `main` at 7d26fcd before the root existed: a formatted heading
/// and a plain paragraph with a two-byte character. The seed must not write `"extras"`, or two
/// builds seeding one file would mint different items and never converge.
#[test]
fn seeding_is_byte_for_byte_what_it_was_before_the_root() {
    let mut a = Attributes::new();
    a.insert("s".to_owned(), Value::from("Heading1"));
    let mut r = Attributes::new();
    r.insert("b".to_owned(), Value::Bool(true));
    let d = LiveDoc::seeded(&[
        SeedBlock { id: 1, text: "Title".to_owned(), attrs: a, runs: vec![(5, r)] },
        SeedBlock { id: 7, text: "h\u{e9}llo world".to_owned(), ..SeedBlock::default() },
    ])
    .unwrap();
    const BEFORE: &str = "010d0000080104626f6479017d01270106626c6f636b730131012700000101740204000002055469746c65270000010161012800000801730177084865\
                          6164696e6731460003016204747275658600070162046e756c6c880000017d07270106626c6f636b730137012700000d0174020400000e0c68c3a96c6c6f20\
                          776f726c642700000d01610100";
    assert_eq!(hex(&d.state()), BEFORE.split_whitespace().collect::<String>());
    // Typing the root on a restore adds nothing either.
    assert_eq!(LiveDoc::from_state(&d.state()).unwrap().state(), d.state());
    assert!(d.extras_keys().is_empty());
}

#[test]
fn writes_read_back_and_a_removed_key_reads_as_never_written() {
    let mut d = replica(1);
    d.set_extras(&[("sect", Some(r#"{"w":12240}"#)), ("style/Normal", Some(r#"{"font":"Calibri"}"#))]).unwrap();
    assert_eq!(d.extra("sect").as_deref(), Some(r#"{"w":12240}"#));
    assert_eq!(d.extras_keys(), ["sect", "style/Normal"]);
    d.set_extras(&[("sect", None), ("num/3", Some("null"))]).unwrap();
    assert_eq!(d.extra("sect"), None);
    assert_eq!(d.extras_keys(), ["num/3", "style/Normal"]);
    assert_eq!(d.extras().get("num/3").map(String::as_str), Some("null"));
    // Read back from a full state, as a joiner or the saver would.
    let joiner = LiveDoc::from_state(&d.state()).unwrap();
    assert_eq!(joiner.extras(), d.extras());
}

#[test]
fn a_bad_write_is_refused_before_anything_changes() {
    let mut d = replica(1);
    let long = "k".repeat(MAX_EXTRA_KEY_BYTES + 1);
    for writes in [vec![("", Some("1"))], vec![(long.as_str(), Some("1"))], vec![("ok", Some("1")), ("bad", Some("{not json"))]] {
        let before = d.state();
        assert_eq!(d.set_extras(&writes), Err(LiveError::BadExtra), "{writes:?}");
        assert_eq!(d.state(), before, "{writes:?} changed the document");
    }
    let edge = "k".repeat(MAX_EXTRA_KEY_BYTES);
    d.set_extras(&[(edge.as_str(), Some("1"))]).unwrap();
    // Like every local edit: no client id yet, no write.
    let mut seed = LiveDoc::seeded(&[]).unwrap();
    assert_eq!(seed.set_extras(&[("k", Some("1"))]), Err(LiveError::NoClient));
}

/// A write that changes nothing leaves nothing behind: no item, no undo step, no report.
#[test]
fn a_write_that_changes_nothing_adds_nothing() {
    let mut a = replica(1);
    a.set_extras(&[("k", Some("1"))]).unwrap();
    let before = a.state();
    let update = a.set_extras(&[("k", Some("1")), ("gone", None)]).unwrap();
    assert_eq!(a.state(), before);
    let mut b = LiveDoc::from_state(&before).unwrap();
    assert!(b.apply(&update).unwrap().is_empty());
    // One undo step only: the first write.
    assert!(a.undo().is_some());
    assert_eq!(a.extra("k"), None);
    assert!(a.undo().is_none());
}

/// Writes are made in key order and a key named twice takes its last value, so the same call
/// mints the same items in any order.
#[test]
fn the_order_of_writes_in_one_call_does_not_matter() {
    let mut a = replica(1);
    let mut b = replica(1);
    a.set_extras(&[("b", Some("2")), ("a", Some("0")), ("a", Some("1"))]).unwrap();
    b.set_extras(&[("a", Some("1")), ("b", Some("2"))]).unwrap();
    assert_eq!(a.state(), b.state());
}

#[test]
fn a_remote_write_is_reported_per_key_after_the_block_changes() {
    let mut a = replica(1);
    let mut b = LiveDoc::from_state(&a.state()).unwrap();
    b.set_client(2).unwrap();
    let typed = a.insert_text(1, 5, "!", &Map::new()).unwrap();
    let written = a.set_extras(&[("z", Some("1")), ("a", Some("2"))]).unwrap();
    // One update holding both, as a step's op does.
    let both = yrs::merge_updates_v1([typed.as_slice(), written.as_slice()]).unwrap();
    assert_eq!(
        b.apply(&both).unwrap(),
        vec![BlockChange::Text { id: 1 }, BlockChange::Extra { key: "a".to_owned() }, BlockChange::Extra { key: "z".to_owned() }]
    );
    let removed = a.set_extras(&[("a", None)]).unwrap();
    assert_eq!(b.apply(&removed).unwrap(), vec![BlockChange::Extra { key: "a".to_owned() }]);
    assert_eq!(b.extras(), a.extras());
    // A replay changes nothing and reports nothing.
    assert!(b.apply(&both).unwrap().is_empty());
    // Own writes are never reported back.
    a.set_extras(&[("own", Some("1"))]).unwrap();
    assert!(a.apply(&[0, 0]).unwrap().is_empty());
}

/// Two editors write one key at once: both end with the same value, whatever the delivery order.
#[test]
fn concurrent_writes_of_one_key_converge_on_one_value() {
    for order in [false, true] {
        let mut a = replica(1);
        let mut b = LiveDoc::from_state(&a.state()).unwrap();
        b.set_client(2).unwrap();
        let ua = a.set_extras(&[("style/Normal", Some(r#"{"size":11}"#)), ("only/a", Some("1"))]).unwrap();
        let ub = b.set_extras(&[("style/Normal", Some(r#"{"size":12}"#))]).unwrap();
        if order {
            b.apply(&ua).unwrap();
            a.apply(&ub).unwrap();
        } else {
            a.apply(&ub).unwrap();
            b.apply(&ua).unwrap();
        }
        assert_eq!(a.extras(), b.extras(), "order {order}");
        assert_eq!(a.extras().len(), 2);
        assert_eq!(a.state().len(), b.state().len());
    }
}

/// A crafted update can put a value of another kind under a key, or text straight into the root.
/// The first reads as absent; the second does not fit a typed map and is refused.
#[test]
fn a_crafted_extras_entry_is_read_as_absent_or_refused() {
    let mut d = replica(1);
    let raw = Doc::with_options(yrs::Options { offset_kind: yrs::OffsetKind::Bytes, ..yrs::Options::with_client_id(yrs::block::ClientID::new(77)) });
    let base = d.state();
    {
        use yrs::updates::decoder::Decode;
        raw.transact_mut().apply_update(yrs::Update::decode_v1(&base).unwrap()).unwrap();
    }
    let before = raw.transact().state_vector();
    {
        let extras = raw.get_or_insert_map(EXTRAS);
        let mut txn = raw.transact_mut();
        extras.insert(&mut txn, "n", Any::Number(Number::Float(7.0)));
        extras.insert(&mut txn, "s", Any::from("\"ok\""));
    }
    let update = raw.transact().encode_diff_v1(&before);
    assert_eq!(d.apply(&update).unwrap(), vec![BlockChange::Extra { key: "n".to_owned() }, BlockChange::Extra { key: "s".to_owned() }]);
    assert_eq!(d.extra("n"), None);
    assert_eq!(d.extras_keys(), ["s"]);

    // Text straight into the root: a string item whose parent is `extras`.
    let text_root =
        Doc::with_options(yrs::Options { offset_kind: yrs::OffsetKind::Bytes, ..yrs::Options::with_client_id(yrs::block::ClientID::new(78)) });
    let t = text_root.get_or_insert_text(EXTRAS);
    t.insert(&mut text_root.transact_mut(), 0, "junk");
    let junk = text_root.transact().encode_state_as_update_v1(&yrs::StateVector::default());
    assert!(d.apply(&junk).is_err(), "text in the extras map was taken");
    assert!(LiveDoc::from_state(&junk).is_err(), "a restore took text in the extras map");
    assert_eq!(d.extras_keys(), ["s"]);
}

#[test]
fn a_write_is_one_undo_step_and_redo_puts_it_back() {
    let mut a = replica(1);
    let mut b = LiveDoc::from_state(&a.state()).unwrap();
    b.set_client(2).unwrap();
    b.apply(&a.set_extras(&[("k", Some("1"))]).unwrap()).unwrap();
    b.apply(&a.set_extras(&[("k", Some("2")), ("j", Some("3"))]).unwrap()).unwrap();
    let undo = a.undo().unwrap();
    assert_eq!((a.extra("k").as_deref(), a.extra("j")), (Some("1"), None));
    assert_eq!(b.apply(&undo).unwrap(), vec![BlockChange::Extra { key: "j".to_owned() }, BlockChange::Extra { key: "k".to_owned() }]);
    assert_eq!(b.extras(), a.extras());
    let redo = a.redo().unwrap();
    assert_eq!((a.extra("k").as_deref(), a.extra("j").as_deref()), (Some("2"), Some("3")));
    b.apply(&redo).unwrap();
    assert_eq!(b.extras(), a.extras());
    // Undo and redo leave nothing for the next apply to report.
    assert!(a.apply(&[0, 0]).unwrap().is_empty());
}

/// Edits the app makes on the user's behalf stay out of the undo history.
#[test]
fn an_untracked_write_is_not_undone() {
    let mut a = replica(1);
    a.untracked(|d| d.set_extras(&[("k", Some("1"))])).unwrap();
    assert!(a.undo().is_none());
    assert_eq!(a.extra("k").as_deref(), Some("1"));
}

/// The undo check: a key somebody else wrote (or removed) after this replica's step is named,
/// one nobody touched since is not, and asking changes nothing.
#[test]
fn an_undo_that_would_overwrite_someone_elses_value_is_named() {
    let mut a = replica(1);
    let mut b = LiveDoc::from_state(&a.state()).unwrap();
    b.set_client(2).unwrap();
    b.apply(&a.set_extras(&[("style/Normal", Some("1")), ("sect", Some("1"))]).unwrap()).unwrap();
    assert!(a.undo_overwrites_others_extras(1).is_empty());
    a.apply(&b.set_extras(&[("style/Normal", Some("2"))]).unwrap()).unwrap();
    let state = a.state();
    assert_eq!(a.undo_overwrites_others_extras(1), ["style/Normal"]);
    assert_eq!(a.state(), state, "asking changed the document");
    // A removal by somebody else counts too.
    a.apply(&b.set_extras(&[("sect", None)]).unwrap()).unwrap();
    assert_eq!(a.undo_overwrites_others_extras(1), ["sect", "style/Normal"]);
    // A later own write on top is what the newest undo takes back: nothing of theirs.
    a.set_extras(&[("style/Normal", Some("3"))]).unwrap();
    assert!(a.undo_overwrites_others_extras(1).is_empty());
    // Both steps together reach back past their write.
    assert_eq!(a.undo_overwrites_others_extras(2), ["sect", "style/Normal"]);
    // A body edit has no extras to check; neither has an empty history.
    let mut c = replica(3);
    c.insert_text(1, 0, "x", &Map::new()).unwrap();
    assert!(c.undo_overwrites_others_extras(5).is_empty());
    assert!(replica(4).undo_overwrites_others_extras(1).is_empty());
}

/// What yrs itself does when that undo runs anyway: it does not take somebody else's newer value
/// away (the overwritten value is not restored over it), so the guard is about the user's
/// intent (half a step undone), not about losing another editor's work. Recorded so a yrs
/// upgrade that changes it is noticed.
#[test]
fn an_undo_run_anyway_keeps_the_newer_value_of_someone_else() {
    let mut a = replica(1);
    let mut b = LiveDoc::from_state(&a.state()).unwrap();
    b.set_client(2).unwrap();
    b.apply(&a.set_extras(&[("k", Some(r#""mine-before""#))]).unwrap()).unwrap();
    b.apply(&a.set_extras(&[("k", Some(r#""mine""#))]).unwrap()).unwrap();
    a.apply(&b.set_extras(&[("k", Some(r#""theirs""#))]).unwrap()).unwrap();
    if let Some(u) = a.undo() {
        b.apply(&u).unwrap();
    }
    assert_eq!(a.extra("k").as_deref(), Some(r#""theirs""#));
    assert_eq!(b.extras(), a.extras());
}

#[test]
fn a_redo_that_would_overwrite_someone_elses_value_is_named() {
    let mut a = replica(1);
    let mut b = LiveDoc::from_state(&a.state()).unwrap();
    b.set_client(2).unwrap();
    b.apply(&a.set_extras(&[("k", Some("1"))]).unwrap()).unwrap();
    b.apply(&a.undo().unwrap()).unwrap();
    assert!(a.redo_overwrites_others_extras(1).is_empty());
    a.apply(&b.set_extras(&[("k", Some(r#""theirs""#))]).unwrap()).unwrap();
    assert_eq!(a.redo_overwrites_others_extras(1), ["k"]);
}

/// A client change rebuilds the replica: the entries come along, and the undo history (with the
/// checks) starts again, as it does for text.
#[test]
fn a_client_change_keeps_the_entries() {
    let mut d = LiveDoc::seeded(&[]).unwrap();
    d.set_client(1).unwrap();
    d.set_extras(&[("k", Some("1"))]).unwrap();
    d.set_client(9).unwrap();
    assert_eq!(d.extra("k").as_deref(), Some("1"));
    assert!(d.undo().is_none());
    d.set_extras(&[("k", Some("2"))]).unwrap();
    assert_eq!(d.extra("k").as_deref(), Some("2"));
}

/// Section 11 of the step design asks whether yrs garbage collection is on in `LiveDoc`, and what
/// overwriting one `"extras"` key over and over costs. Measured here, and bounded:
///
/// * collection is on (yrs's default, `skip_gc: false`, which `build_doc` keeps);
/// * a replica that receives the overwrites (every peer, the saver, a checkpoint) keeps a small
///   fixed cost per overwrite, not the overwritten value;
/// * the writer keeps every overwritten value while its own undo history holds the write (yrs
///   keeps what an undo could restore), and drops it once the state is restored or rebuilt.
///
/// Run with `--nocapture` to see the numbers.
#[test]
fn overwriting_an_extras_key_keeps_little_once_collected() {
    const N: usize = 200;
    let value = format!("\"{}\"", "x".repeat(10 * 1024));
    let mut writer = replica(1);
    assert!(!writer.y.doc().skip_gc(), "garbage collection is off");
    let mut peer = LiveDoc::from_state(&writer.state()).unwrap();
    peer.set_client(2).unwrap();
    let mut untracked = replica(3);

    let base = writer.state().len();
    let mut first = 0;
    for i in 0..N {
        // A different value each time (the index up front), as a real overwrite is.
        let v = format!("\"{i:05}{}", &value[6..]);
        let update = writer.set_extras(&[("style/Normal", Some(&v))]).unwrap();
        peer.apply(&update).unwrap();
        untracked.untracked(|d| d.set_extras(&[("style/Normal", Some(&v))])).unwrap();
        if i == 0 {
            first = peer.state().len();
        }
    }
    let per = |len: usize| (len.saturating_sub(first)) as f64 / (N - 1) as f64;
    let restored = LiveDoc::from_state(&writer.state()).unwrap().state().len();
    println!(
        "GC on: base {base} B; one {} B value written: {first} B; after {N} overwrites: \
         receiver {} B ({:.1} B per overwrite), writer {} B ({:.1}), writer untracked {} B ({:.1}), \
         writer's state restored {} B ({:.1})",
        value.len(),
        peer.state().len(),
        per(peer.state().len()),
        writer.state().len(),
        per(writer.state().len()),
        untracked.state().len(),
        per(untracked.state().len()),
        restored,
        per(restored),
    );
    // Collected: a few bytes of item header per overwrite, never the 10 KiB value.
    assert!(per(peer.state().len()) < 32.0, "a receiver keeps overwritten values");
    assert!(per(untracked.state().len()) < 32.0, "an untracked writer keeps overwritten values");
    assert!(per(restored) < 32.0, "a restore keeps overwritten values");
    // The writer's undo history keeps what an undo could put back.
    assert!(writer.state().len() > N * 10 * 1024, "the writer no longer keeps undoable values: the note above is stale");
    assert_eq!(peer.extras(), writer.extras());
}
