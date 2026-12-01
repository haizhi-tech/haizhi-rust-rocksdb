mod util;

use haizhi_rocksdb as rocksdb;
use rocksdb::{BlockBasedOptions, Options, ReadOptions, WriteBatch, DB};
use util::DBPath;

fn dynamic_options(capacity: usize, lower: &[u8], upper: &[u8]) -> ReadOptions {
    let mut options = ReadOptions::default();
    options.set_total_order_seek(true);
    options
        .set_dynamic_iterate_bounds(capacity, lower, upper)
        .unwrap();
    options
}

#[test]
fn dynamic_bounds_match_snapshot_model_across_storage_and_directions() {
    // Memtable, one large block, many small blocks/files, mixed SST/memtable,
    // async_io enabled (which may fall back to synchronous IO), and compaction.
    for layout in 0..6 {
        let path = DBPath::new("dynamic_bounds_model");
        let mut options = Options::default();
        options.create_if_missing(true);
        options.create_missing_column_families(true);
        options.set_disable_auto_compactions(true);
        let mut table = BlockBasedOptions::default();
        table.set_block_size(if layout == 1 { 64 * 1024 } else { 128 });
        options.set_block_based_table_factory(&table);
        let db = DB::open_cf(&options, &path, ["history"]).unwrap();
        let cf = db.cf_handle("history").unwrap();
        let keys: Vec<Vec<u8>> = ["", "a", "aa", "ab", "b", "ba", "bb", "c", "ca", "d", "z"]
            .iter()
            .map(|s| s.as_bytes().to_vec())
            .collect();
        for (i, key) in keys.iter().enumerate() {
            db.put_cf(&cf, key, vec![i as u8; 100]).unwrap();
            if layout >= 2 && i % 3 == 2 {
                db.flush_cf(&cf).unwrap();
            }
        }
        db.delete_range_cf(&cf, b"ba".as_slice(), b"c".as_slice())
            .unwrap();
        if layout == 1 || layout == 2 {
            db.flush_cf(&cf).unwrap();
        }
        if layout == 5 {
            db.flush_cf(&cf).unwrap();
            db.compact_range_cf(&cf, None::<&[u8]>, None::<&[u8]>);
        }
        let snapshot = db.snapshot();
        let mut read = dynamic_options(32, b"", b"zz");
        read.set_snapshot(&snapshot);
        read.set_async_io(layout == 4);
        let mut iter = db.raw_iterator_cf_opt(&cf, read);
        // Later inserts, overwrites and deletes must never change the old view.
        db.put_cf(&cf, b"ac", b"new").unwrap();
        db.put_cf(&cf, b"a", b"new-value").unwrap();
        db.delete_cf(&cf, b"c").unwrap();
        if layout == 2 {
            db.flush_cf(&cf).unwrap();
        }
        let ranges: &[(&[u8], &[u8])] = &[
            (b"", b"zz"),
            (b"a", b"b"),
            (b"aa", b"ab"),
            (b"c", b"d"),
            (b"x", b"y"),
            (b"", b"a"),
            (b"a", b"aaaaaaaaaaaaaaaaaaaaaaaa"),
            (b"b", b"z"),
        ];
        for round in 0..320 {
            let (lower, upper) = ranges[round % ranges.len()];
            let expected: Vec<_> = keys
                .iter()
                .enumerate()
                .filter(|(_, key)| key.as_slice() >= lower && key.as_slice() < upper)
                .filter(|(_, key)| !(key.as_slice() >= b"ba" && key.as_slice() < b"c"))
                .map(|(i, key)| (key.clone(), vec![i as u8; 100]))
                .collect();
            let mut reference_options = ReadOptions::default();
            reference_options.set_snapshot(&snapshot);
            reference_options.set_total_order_seek(true);
            reference_options.set_iterate_lower_bound(lower.to_vec());
            reference_options.set_iterate_upper_bound(upper.to_vec());
            let mut reference = db.raw_iterator_cf_opt(&cf, reference_options);
            reference.seek(lower);
            let mut reference_rows = vec![];
            while reference.valid() {
                reference_rows.push((
                    reference.key().unwrap().to_vec(),
                    reference.value().unwrap().to_vec(),
                ));
                reference.next();
            }
            reference.status().unwrap();
            assert_eq!(reference_rows, expected);

            iter.seek_with_bounds(lower, lower, upper).unwrap();
            let mut forward = vec![];
            while iter.valid() {
                forward.push((iter.key().unwrap().to_vec(), iter.value().unwrap().to_vec()));
                iter.next();
            }
            iter.status().unwrap();
            assert_eq!(forward, expected, "layout={layout} round={round}");

            // Exercise Next/Prev direction switches while the iterator is valid,
            // not just reseeks after exhaustion (including range tombstones).
            if expected.len() >= 2 {
                iter.seek_with_bounds(lower, lower, upper).unwrap();
                iter.next();
                assert_eq!(iter.key(), Some(expected[1].0.as_slice()));
                iter.prev();
                assert_eq!(iter.key(), Some(expected[0].0.as_slice()));
                iter.next();
                assert_eq!(iter.key(), Some(expected[1].0.as_slice()));
            }

            let target = expected.last().map_or(lower, |(key, _)| key.as_slice());
            iter.seek_for_prev_with_bounds(target, lower, upper)
                .unwrap();
            let mut backward = vec![];
            while iter.valid() {
                backward.push((iter.key().unwrap().to_vec(), iter.value().unwrap().to_vec()));
                iter.prev();
            }
            iter.status().unwrap();
            backward.reverse();
            assert_eq!(backward, expected);
            // Ordinary seeks retain the most recently installed bounds.
            iter.seek(lower);
            assert_eq!(iter.key(), expected.first().map(|(key, _)| key.as_slice()));
            iter.seek_for_prev(target);
            assert_eq!(iter.key(), expected.last().map(|(key, _)| key.as_slice()));
        }
    }
}

#[test]
fn dynamic_bounds_validation_preserves_position_and_range() {
    let path = DBPath::new("dynamic_bounds_errors");
    let db = DB::open_default(&path).unwrap();
    for key in [b"a", b"b", b"c", b"d"] {
        db.put(key, key).unwrap();
    }
    let mut iter = db.raw_iterator_opt(dynamic_options(2, b"a", b"d"));
    iter.seek_with_bounds(b"b", b"b", b"d").unwrap();
    for (lower, upper) in [(b"aaa".as_slice(), b"z".as_slice()), (b"a", b"zzz")] {
        assert!(iter.seek_with_bounds(b"a", lower, upper).is_err());
        assert_eq!(iter.key(), Some(b"b".as_slice()));
        assert!(iter.seek_for_prev_with_bounds(b"c", lower, upper).is_err());
        assert_eq!(iter.key(), Some(b"b".as_slice()));
        iter.seek_to_first();
        assert_eq!(iter.key(), Some(b"b".as_slice()));
        iter.next();
        assert_eq!(iter.key(), Some(b"c".as_slice()));
        iter.next();
        assert!(!iter.valid());
        iter.seek(b"b");
    }
    let mut plain = db.raw_iterator();
    plain.seek(b"a");
    assert!(plain.seek_with_bounds(b"b", b"b", b"c").is_err());
    assert_eq!(plain.key(), Some(b"a".as_slice()));
    plain.seek(b"d");
    assert!(plain.valid());

    for setter in 0..3 {
        let mut read = dynamic_options(2, b"a", b"d");
        match setter {
            0 => read.set_iterate_lower_bound(b"b".to_vec()),
            1 => read.set_iterate_upper_bound(b"c".to_vec()),
            _ => read.set_iterate_range(..),
        }
        let mut iter = db.raw_iterator_opt(read);
        assert!(iter.seek_with_bounds(b"b", b"b", b"c").is_err());
        iter.seek(b"b");
        assert!(iter.valid());
    }
    let mut read = dynamic_options(2, b"a", b"d");
    read.set_tailing(true);
    let mut tailing = db.raw_iterator_opt(read);
    assert!(tailing.seek_with_bounds(b"b", b"b", b"c").is_err());
    let mut read = ReadOptions::default();
    read.set_tailing(true);
    assert!(read.set_dynamic_iterate_bounds(2, b"a", b"z").is_err());
}

#[test]
fn dynamic_bounds_keep_implicit_snapshot() {
    let path = DBPath::new("dynamic_bounds_implicit_snapshot");
    let db = DB::open_default(&path).unwrap();
    db.put(b"a", b"old").unwrap();
    db.put(b"z", b"anchor").unwrap();
    let mut iter = db.raw_iterator_opt(dynamic_options(4, b"a", b"zz"));
    db.put(b"b", b"later").unwrap();
    db.put(b"a", b"overwritten").unwrap();
    iter.seek_with_bounds(b"b", b"b", b"c").unwrap();
    assert!(!iter.valid());
    iter.seek_with_bounds(b"a", b"a", b"b").unwrap();
    assert_eq!(iter.value(), Some(b"old".as_slice()));
    iter.next();
    assert!(!iter.valid());
    iter.seek_for_prev_with_bounds(b"b", b"b", b"c").unwrap();
    assert!(!iter.valid());
}

#[test]
fn dynamic_upper_bound_stops_forward_snapshot_invisible_search() {
    use rocksdb::perf::{set_perf_stats, PerfContext, PerfMetric, PerfStatsLevel};
    struct ResetPerf;
    impl Drop for ResetPerf {
        fn drop(&mut self) {
            set_perf_stats(PerfStatsLevel::Disable);
        }
    }
    let path = DBPath::new("dynamic_bounds_forward_cost");
    let db = DB::open_default(&path).unwrap();
    db.put(b"a", b"old").unwrap();
    db.put(b"z", b"anchor").unwrap();
    let snapshot = db.snapshot();
    let mut plain_options = ReadOptions::default();
    plain_options.set_snapshot(&snapshot);
    let mut plain = db.raw_iterator_opt(plain_options);
    let mut read = dynamic_options(8, b"a", b"zz");
    read.set_snapshot(&snapshot);
    let mut bounded = db.raw_iterator_opt(read);
    let mut batch = WriteBatch::default();
    for i in 0..1000 {
        batch.put(format!("c{i:04}"), b"new");
    }
    db.write(batch).unwrap();
    set_perf_stats(PerfStatsLevel::EnableCount);
    let _reset = ResetPerf;
    let mut perf = PerfContext::default();
    perf.reset();
    for _ in 0..20 {
        plain.seek(b"b");
        assert_eq!(plain.key(), Some(b"z".as_slice()));
    }
    let plain_skipped = perf.metric(PerfMetric::InternalRecentSkippedCount);
    perf.reset();
    for _ in 0..20 {
        bounded.seek_with_bounds(b"b", b"b", b"c").unwrap();
        assert!(!bounded.valid());
        bounded.seek_with_bounds(b"a", b"a", b"b").unwrap();
        assert_eq!(bounded.value(), Some(b"old".as_slice()));
        bounded.next();
        assert!(!bounded.valid());
        bounded.status().unwrap();
    }
    let bounded_skipped = perf.metric(PerfMetric::InternalRecentSkippedCount);
    eprintln!(
        "forward snapshot recent_skipped: unbounded={plain_skipped}, bounded={bounded_skipped}"
    );
    assert!(plain_skipped >= 20_000);
    assert!(bounded_skipped < plain_skipped / 10);
}

#[test]
fn dynamic_bounds_follow_custom_comparator_order() {
    let path = DBPath::new("dynamic_bounds_reverse_comparator");
    let mut options = Options::default();
    options.create_if_missing(true);
    options.set_comparator("dynamic.reverse", Box::new(|a, b| b.cmp(a)));
    let db = DB::open(&options, &path).unwrap();
    for key in [b"a", b"b", b"c", b"d"] {
        db.put(key, key).unwrap();
    }
    let mut iter = db.raw_iterator_opt(dynamic_options(4, b"d", b"a"));
    iter.seek_with_bounds(b"c", b"c", b"a").unwrap();
    assert_eq!(iter.key(), Some(b"c".as_slice()));
    iter.next();
    assert_eq!(iter.key(), Some(b"b".as_slice()));
    iter.next();
    assert!(!iter.valid());
    iter.seek_for_prev_with_bounds(b"c", b"d", b"b").unwrap();
    assert_eq!(iter.key(), Some(b"c".as_slice()));
    iter.prev();
    assert_eq!(iter.key(), Some(b"d".as_slice()));
    iter.prev();
    assert!(!iter.valid());
}

#[test]
fn dynamic_bounds_with_prefix_mode() {
    let path = DBPath::new("dynamic_bounds_prefix");
    let mut options = Options::default();
    options.create_if_missing(true);
    options.set_prefix_extractor(rocksdb::SliceTransform::create_fixed_prefix(1));
    let db = DB::open(&options, &path).unwrap();
    for key in [b"a1", b"a2", b"b1", b"b2"] {
        db.put(key, key).unwrap();
    }
    db.flush().unwrap();
    let mut read = ReadOptions::default();
    read.set_prefix_same_as_start(true);
    // Each upper bound has the same extracted prefix as its seek target.
    read.set_dynamic_iterate_bounds(2, b"a0", b"a9").unwrap();
    let mut iter = db.raw_iterator_opt(read);
    for prefix in [b'a', b'b', b'a'] {
        iter.seek_with_bounds([prefix, b'0'], [prefix, b'0'], [prefix, b'9'])
            .unwrap();
        assert_eq!(iter.key(), Some([prefix, b'1'].as_slice()));
        iter.next();
        assert_eq!(iter.key(), Some([prefix, b'2'].as_slice()));
        iter.next();
        assert!(!iter.valid());
        iter.status().unwrap();
    }
}
