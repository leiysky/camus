use bytes::Bytes;
use camus::ops::{self, CompactMode, PurgeTarget, RepairOptions, SegmentState, VerifyLevel};
use camus::{Capacity, Config, Error, ErrorKind, Log, ReadLimits, Record, StreamId};
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_camusctl")
}

fn set_tree_readonly(path: &Path, readonly: bool) {
    if path.is_dir() {
        if !readonly {
            fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            set_tree_readonly(&entry.path(), readonly);
        }
        if readonly {
            fs::set_permissions(path, fs::Permissions::from_mode(0o555)).unwrap();
        }
    } else {
        let mode = if readonly { 0o444 } else { 0o644 };
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }
}

#[tokio::test]
async fn inspect_verify_and_dump_work_on_readonly_roots_and_reject_live_locks() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let cfg = Config::new(root, Capacity::Unbounded)
        .with_max_epoch_bytes(768)
        .with_segment_bytes(1024)
        .with_max_release_records(64)
        .with_max_commit_bytes(2048);

    let fast_stream_id = StreamId::new(1);
    let pinning_stream_id = StreamId::new(2);

    let log = Log::open(cfg.clone()).await.unwrap();
    let fast = log.stream(fast_stream_id);
    let pinning = log.stream(pinning_stream_id);

    let fast_first = fast
        .append(
            Record::new(Bytes::from(vec![b'f'; 300]))
                .with_metadata(Bytes::from_static(b"key=fast-0")),
        )
        .await
        .unwrap();
    let pin_id = pinning
        .append(
            Record::new(Bytes::from(vec![b'p'; 300]))
                .with_metadata(Bytes::from_static(b"key=pin-0")),
        )
        .await
        .unwrap();
    // Roll into segment 1 and release fast_first so segment 0 stays pinned solely by stream 2.
    let fast_second = fast
        .append(
            Record::new(Bytes::from(vec![b'g'; 600]))
                .with_metadata(Bytes::from_static(b"key=fast-1")),
        )
        .await
        .unwrap();
    fast.release(vec![fast_first]).await.unwrap();

    // While `log` is open, all ops APIs and CLI subcommands must report RootInUse (exit code 3).
    assert!(matches!(ops::inspect(root), Err(Error::RootInUse { .. })));
    assert!(matches!(
        ops::verify(root, VerifyLevel::Full),
        Err(Error::RootInUse { .. })
    ));
    assert!(matches!(
        ops::repair(root, RepairOptions::default()),
        Err(Error::RootInUse { .. })
    ));
    let locked_cli = Command::new(bin())
        .arg("inspect")
        .arg(root)
        .arg("--json")
        .output()
        .unwrap();
    assert_eq!(locked_cli.status.code(), Some(3));
    assert!(String::from_utf8_lossy(&locked_cli.stderr).contains("\"error_kind\":\"root_in_use\""));

    let expected_actual_bytes = log.stats().storage.actual_file_bytes;
    log.shutdown().await.unwrap();

    // Freeze the entire root directory tree as read-only (0555 dirs / 0444 files) to prove
    // inspect, verify, and dump_stream perform zero writes or truncations.
    set_tree_readonly(root, true);

    let inspection = ops::inspect(root).unwrap();
    assert_eq!(inspection.actual_file_bytes, expected_actual_bytes);
    assert_eq!(inspection.raw_disk_bytes, expected_actual_bytes);
    assert!(!inspection.pending_repairs.has_any());
    assert_eq!(inspection.durable_streams, 2);
    assert_eq!(inspection.pending_records, 2);
    assert_eq!(inspection.segments.len(), 2);
    assert_eq!(inspection.segments[0].state, SegmentState::Sealed);
    assert_eq!(
        inspection.segments[0].pinning_streams,
        vec![pinning_stream_id]
    );
    assert_eq!(inspection.segments[1].state, SegmentState::Active);
    assert_eq!(inspection.segments[1].pinning_streams, vec![fast_stream_id]);

    let verify_report = ops::verify(root, VerifyLevel::Full).unwrap();
    assert_eq!(verify_report.segments_verified, 2);
    assert_eq!(verify_report.records_verified, 3);
    assert_eq!(verify_report.payload_records_verified, 3);
    assert_eq!(verify_report.payload_bytes_verified, 1_200);

    let dumped = ops::dump_stream(root, pinning_stream_id, None, ReadLimits::new(8, 4096)).unwrap();
    assert_eq!(dumped.len(), 1);
    assert_eq!(dumped[0].id, pin_id);
    assert_eq!(dumped[0].segment_id, 0);
    assert_eq!(dumped[0].metadata, Bytes::from_static(b"key=pin-0"));

    let dumped_after = ops::dump_stream(
        root,
        fast_stream_id,
        Some(fast_first),
        ReadLimits::new(8, 4096),
    )
    .unwrap();
    assert_eq!(dumped_after.len(), 1);
    assert_eq!(dumped_after[0].id, fast_second);

    let cli_inspect = Command::new(bin())
        .args(["inspect", "--json"])
        .arg(root)
        .output()
        .unwrap();
    assert_eq!(cli_inspect.status.code(), Some(0));
    let stdout = String::from_utf8(cli_inspect.stdout).unwrap();
    assert!(stdout.contains("\"ok\":true"));
    assert!(stdout.contains("\"pinning_streams\":[2]"));

    let cli_dump = Command::new(bin())
        .arg("dump")
        .arg(root)
        .args([
            "--stream",
            "1",
            "--after",
            &fast_first.to_string(),
            "--include-bytes",
        ])
        .output()
        .unwrap();
    assert_eq!(cli_dump.status.code(), Some(0));
    assert!(String::from_utf8(cli_dump.stdout)
        .unwrap()
        .contains(&fast_second.to_string()));

    set_tree_readonly(root, false);
}

#[tokio::test]
async fn inspect_reports_crash_tails_without_mutating_then_repair_heals_and_reclaims() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let cfg = Config::new(root, Capacity::Unbounded)
        .with_max_epoch_bytes(900)
        .with_segment_bytes(1024)
        .with_max_release_records(64)
        .with_max_commit_bytes(2048);

    let stream_id = StreamId::new(9);
    {
        let log = Log::open(cfg).await.unwrap();
        let stream = log.stream(stream_id);
        let first = stream
            .append(Record::new(Bytes::from(vec![b'a'; 700])))
            .await
            .unwrap();
        let _second = stream
            .append(Record::new(Bytes::from(vec![b'b'; 400])))
            .await
            .unwrap();
        // Release `first` so segment 0 is sealed and 100% released.
        stream.release(vec![first]).await.unwrap();
        log.shutdown().await.unwrap();
    }

    // Inject torn active segment tail, torn manifest tail, and two stale `.tmp` files.
    let active_seg = root.join("segments/segment-00000000000000000001.log");
    {
        let mut f = OpenOptions::new().append(true).open(&active_seg).unwrap();
        f.write_all(&[0xde, 0xad, 0xbe, 0xef]).unwrap();
        f.sync_data().unwrap();
    }
    let manifest_log = root.join("MANIFEST.log");
    {
        let mut f = OpenOptions::new().append(true).open(&manifest_log).unwrap();
        f.write_all(&[0xca, 0xfe, 0xba]).unwrap();
        f.sync_data().unwrap();
    }
    fs::write(root.join("MANIFEST.chk.tmp"), b"stale-chk").unwrap();
    fs::write(
        root.join("segments/segment-00000000000000000002.log.tmp"),
        b"stale-seg",
    )
    .unwrap();

    let dirty_seg_len = fs::metadata(&active_seg).unwrap().len();
    let dirty_manifest_len = fs::metadata(&manifest_log).unwrap().len();

    let before = ops::inspect(root).unwrap();
    assert!(before.pending_repairs.has_any());
    assert_eq!(before.pending_repairs.repaired_active_tail_bytes, 4);
    assert_eq!(before.pending_repairs.repaired_manifest_tail_bytes, 3);
    assert_eq!(before.pending_repairs.temporary_files, 2);
    assert!(before.raw_disk_bytes > before.actual_file_bytes);
    // Confirm read-only inspect left every single dirty artifact untouched on disk.
    assert_eq!(fs::metadata(&active_seg).unwrap().len(), dirty_seg_len);
    assert_eq!(
        fs::metadata(&manifest_log).unwrap().len(),
        dirty_manifest_len
    );
    assert!(root.join("MANIFEST.chk.tmp").exists());

    let repair_cli = Command::new(bin())
        .arg("repair")
        .arg(root)
        .arg("--json")
        .output()
        .unwrap();
    assert_eq!(repair_cli.status.code(), Some(0));
    let repair_stdout = String::from_utf8(repair_cli.stdout).unwrap();
    assert!(repair_stdout.contains("\"repaired_active_tails\":1"));
    assert!(repair_stdout.contains("\"repaired_manifest_tails\":1"));
    assert!(repair_stdout.contains("\"removed_temporary_files\":2"));

    let after = ops::inspect(root).unwrap();
    assert!(!after.pending_repairs.has_any());
    assert_eq!(after.raw_disk_bytes, after.actual_file_bytes);
    assert_eq!(after.reclaimable_segments, 0);
    assert_eq!(after.pending_records, 1);
}

#[tokio::test]
async fn verify_levels_distinguish_released_bitrot_from_pending_and_purge_unpins_segments() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let cfg = Config::new(root, Capacity::Unbounded)
        .with_max_epoch_bytes(400 * 1024)
        .with_segment_bytes(512 * 1024)
        .with_max_release_records(64)
        .with_max_commit_bytes(400 * 1024);

    let stream_ok = StreamId::new(10);
    let stream_wedged = StreamId::new(20);
    let released_marker = b"RELEASED-RECORD-MARKER-0123456789";
    let poison_marker = b"POISON-PILL-RECORD-MARKER-ABCDEF";

    {
        let log = Log::open(cfg).await.unwrap();
        let ok = log.stream(stream_ok);
        let wedged = log.stream(stream_wedged);

        let released_id = ok
            .append(Record::new(Bytes::from_static(released_marker)))
            .await
            .unwrap();
        // Multi-chunk record (> 256 KiB VERIFY_SCRATCH_BYTES) + poison pill on stream_wedged.
        wedged
            .append(Record::new(Bytes::from_static(poison_marker)))
            .await
            .unwrap();
        wedged
            .append(Record::new(Bytes::from(vec![0x5a; 320 * 1024])))
            .await
            .unwrap();
        // Roll over into segment 1 with a healthy record on stream_ok.
        ok.append(Record::new(Bytes::from(vec![0x33; 320 * 1024])))
            .await
            .unwrap();
        ok.release(vec![released_id]).await.unwrap();
        log.shutdown().await.unwrap();
    }

    // Corrupt 1 byte inside `released_marker` in segment 0.
    let seg0 = root.join("segments/segment-00000000000000000000.log");
    let raw = fs::read(&seg0).unwrap();
    let rel_pos = raw
        .windows(released_marker.len())
        .position(|w| w == released_marker)
        .unwrap();
    {
        let mut f = OpenOptions::new().write(true).open(&seg0).unwrap();
        f.seek(SeekFrom::Start(rel_pos as u64)).unwrap();
        f.write_all(&[0xff]).unwrap();
        f.sync_data().unwrap();
    }

    // Structure and PendingPayloads pass (including streaming > 256 KiB chunks!), while Full catches bitrot!
    ops::verify(root, VerifyLevel::Structure).unwrap();
    let pending_verify = ops::verify(root, VerifyLevel::PendingPayloads).unwrap();
    assert_eq!(pending_verify.payload_records_verified, 3);
    assert_eq!(
        ops::verify(root, VerifyLevel::Full).unwrap_err().kind(),
        ErrorKind::Corruption
    );

    let cli_full = Command::new(bin())
        .arg("verify")
        .arg(root)
        .output()
        .unwrap();
    assert_eq!(cli_full.status.code(), Some(4));

    let cli_pending = Command::new(bin())
        .args(["verify", "--pending-only"])
        .arg(root)
        .output()
        .unwrap();
    assert_eq!(cli_pending.status.code(), Some(0));

    // Also corrupt `poison_marker` (head pending record of stream_wedged), verify `--pending-only`
    // now catches it with exit code 4, then purge stream_wedged offline without reading payloads!
    let poison_pos = raw
        .windows(poison_marker.len())
        .position(|w| w == poison_marker)
        .unwrap();
    {
        let mut f = OpenOptions::new().write(true).open(&seg0).unwrap();
        f.seek(SeekFrom::Start(poison_pos as u64)).unwrap();
        f.write_all(&[0xee]).unwrap();
        f.sync_data().unwrap();
    }
    assert_eq!(
        ops::verify(root, VerifyLevel::PendingPayloads)
            .unwrap_err()
            .kind(),
        ErrorKind::Corruption
    );

    // Drop the 1 corrupt poison pill via CLI `--records 1`, then drop remaining via `--all` so seg 0 reclaims!
    let purge_one = Command::new(bin())
        .arg("purge")
        .arg(root)
        .args(["--stream", "20", "--records", "1"])
        .output()
        .unwrap();
    assert_eq!(purge_one.status.code(), Some(0));
    ops::verify(root, VerifyLevel::PendingPayloads).unwrap();

    let purge_rest = ops::purge_stream(root, stream_wedged, PurgeTarget::All).unwrap();
    assert_eq!(purge_rest.purged.records, 1);
    assert_eq!(purge_rest.reclaimed.segments, 1);
    assert_eq!(purge_rest.remaining_pending_records, 0);
    assert!(!seg0.exists());

    // Now even Full verification and Force manifest compaction pass cleanly!
    ops::verify(root, VerifyLevel::Full).unwrap();
    let forced = ops::repair(
        root,
        RepairOptions::new().with_compact_manifest(CompactMode::Force),
    )
    .unwrap();
    assert_eq!(forced.pending_records_after, 1);
}

#[test]
fn mutating_ops_never_initialize_an_empty_or_missing_directory() {
    let empty_dir = tempfile::tempdir().unwrap();
    let missing_dir = empty_dir.path().join("does-not-exist");

    for target in [empty_dir.path(), missing_dir.as_path()] {
        let err = ops::repair(target, RepairOptions::default()).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Io);
        let err = ops::purge_stream(target, StreamId::new(1), PurgeTarget::All).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Io);
    }
    assert!(fs::read_dir(empty_dir.path()).unwrap().next().is_none());

    // Also double-check RecordId hex round-trip and invalid usage exit code 2.
    let bad_cli = Command::new(bin()).arg("unknown-cmd").output().unwrap();
    assert_eq!(bad_cli.status.code(), Some(2));

    let mut sample = [0_u8; 32];
    for (i, b) in sample.iter_mut().enumerate() {
        *b = (i as u8).wrapping_mul(7);
    }
    let id = camus::RecordId::from_bytes(sample);
    let parsed = ops::parse_record_id(&id.to_string().to_uppercase()).unwrap();
    assert_eq!(parsed, id);

    // Unused import guard for Seek/Read completeness on segment checks:
    let _ = SeekFrom::Start(0);
    let mut _buf = [0_u8; 0];
    let _ = (&[][..]).read(&mut _buf);
}

#[tokio::test]
async fn bounded_purge_preflights_partial_release_and_allows_reclaiming_purge() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let stream_id = StreamId::new(1);

    let (first_id, second_id) = {
        let setup_cfg = Config::new(root, Capacity::Unbounded)
            .with_max_epoch_bytes(256)
            .with_segment_bytes(512)
            .with_max_release_records(1)
            .with_max_commit_bytes(256);
        let log = Log::open(setup_cfg).await.unwrap();
        let ids = log
            .stream(stream_id)
            .append_batch(vec![
                Record::new(Bytes::from_static(b"a")),
                Record::new(Bytes::from_static(b"b")),
            ])
            .await
            .unwrap();
        log.shutdown().await.unwrap();
        (ids[0], ids[1])
    };

    let tight_cfg = || {
        Config::new(
            root,
            Capacity::Bounded {
                total_bytes: 922,
                when_full: camus::FullPolicy::RejectNew,
            },
        )
        .with_max_epoch_bytes(256)
        .with_segment_bytes(512)
        .with_max_release_records(1)
        .with_max_commit_bytes(256)
    };

    {
        let reopened = Log::open(tight_cfg()).await.unwrap();
        let storage = reopened.stats().storage;
        assert_eq!(storage.actual_file_bytes, 378);
        assert_eq!(storage.maintenance_headroom_bytes, 544);
        reopened.shutdown().await.unwrap();
    }

    let manifest_before = fs::read(root.join("MANIFEST.log")).unwrap();

    let err = ops::purge_stream_with_config(tight_cfg(), stream_id, PurgeTarget::OldestRecords(1))
        .unwrap_err();
    assert!(matches!(
        err,
        Error::ExceedsCapacity {
            needed_bytes: 1_010,
            total_bytes: 922
        }
    ));
    assert_eq!(
        fs::read(root.join("MANIFEST.log")).unwrap(),
        manifest_before
    );

    let cli_partial = Command::new(bin())
        .arg("purge")
        .arg(root)
        .args([
            "--stream",
            "1",
            "--records",
            "1",
            "--capacity-bytes",
            "922",
            "--max-release-records",
            "1",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(cli_partial.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&cli_partial.stderr)
        .contains("\"error_kind\":\"exceeds_capacity\""));
    assert_eq!(
        fs::read(root.join("MANIFEST.log")).unwrap(),
        manifest_before
    );

    {
        let reopened = Log::open(tight_cfg()).await.unwrap();
        let snapshot = reopened
            .stream(stream_id)
            .read(ReadLimits::new(4, 64))
            .await
            .unwrap();
        assert_eq!(snapshot.len(), 2);
        assert_eq!(snapshot[0].id, first_id);
        assert_eq!(snapshot[1].id, second_id);
        reopened.shutdown().await.unwrap();
    }

    // On an active segment, persisting the footer before/during `[SegmentSealed, SegmentRemoved]`
    // produces crash states that recover with an added 80 B `SegmentSealed` frame (`922 + 80 = 1,002` B).
    let err_all_tight =
        ops::purge_stream_with_config(tight_cfg(), stream_id, PurgeTarget::All).unwrap_err();
    assert!(matches!(
        err_all_tight,
        Error::ExceedsCapacity {
            needed_bytes: 1_002,
            total_bytes: 922
        }
    ));
    assert_eq!(
        fs::read(root.join("MANIFEST.log")).unwrap(),
        manifest_before
    );

    let cli_all = Command::new(bin())
        .arg("purge")
        .arg(root)
        .args([
            "--stream",
            "1",
            "--all",
            "--capacity-bytes",
            "1002",
            "--max-release-records",
            "1",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(cli_all.status.code(), Some(0));
    let out = String::from_utf8(cli_all.stdout).unwrap();
    assert!(out.contains("\"purged_records\":2"));
    assert!(out.contains("\"reclaimed_segments\":1"));

    let reopened = Log::open(tight_cfg()).await.unwrap();
    assert_eq!(reopened.stream(stream_id).stats().pending_records, 0);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn bounded_purge_reclaims_first_segment_without_inflating_active_checkpoint() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();

    // Put 1 one-byte record for stream 1 in segment 0, then roll over and put 1 one-byte record
    // each for streams 2..=31 in active segment 1 (so segment 1 is not yet in MANIFEST.chk).
    {
        let setup_cfg = Config::new(root, Capacity::Unbounded)
            .with_max_epoch_bytes(256)
            .with_segment_bytes(352)
            .with_max_release_records(1)
            .with_max_commit_bytes(256);
        let log = Log::open(setup_cfg).await.unwrap();
        log.stream(StreamId::new(1))
            .append(Record::new(Bytes::from_static(b"x")))
            .await
            .unwrap();
        // Force rollover into segment 1 by reopened lower segment_bytes? No, segment 0 has
        // 48 + 129 = 177 B; appending streams 2..=31 into segment 1: let's reopen with a large
        // segment_bytes after forcing rollover with a second stream!
        log.shutdown().await.unwrap();
    }
    // Roll segment 0 by reopening with tight segment_bytes=300 (177 + 129 + 48 > 300), appending
    // stream 2 into segment 1, then reopening with segment_bytes=8192 for streams 3..=31 so all
    // streams 2..=31 share active segment 1!
    {
        let roll_cfg = Config::new(root, Capacity::Unbounded)
            .with_max_epoch_bytes(200)
            .with_segment_bytes(300)
            .with_max_release_records(1)
            .with_max_commit_bytes(200);
        let log = Log::open(roll_cfg).await.unwrap();
        log.stream(StreamId::new(2))
            .append(Record::new(Bytes::from_static(b"y")))
            .await
            .unwrap();
        assert_eq!(log.stats().storage.live_segments, 2);
        log.shutdown().await.unwrap();
    }
    let exact_reopen_bytes = {
        let fill_cfg = Config::new(root, Capacity::Unbounded)
            .with_max_epoch_bytes(4096)
            .with_segment_bytes(16 * 1024)
            .with_max_release_records(1)
            .with_max_commit_bytes(4096);
        let log = Log::open(fill_cfg).await.unwrap();
        for s in 3_u64..=31 {
            log.stream(StreamId::new(s))
                .append(Record::new(Bytes::from_static(b"z")))
                .await
                .unwrap();
        }
        assert_eq!(log.stats().storage.live_segments, 2);
        let st = log.stats().storage;
        let total = st.actual_file_bytes + st.maintenance_headroom_bytes;
        log.shutdown().await.unwrap();
        total
    };

    let bounded_cfg = |total_bytes: u64| {
        Config::new(
            root,
            Capacity::Bounded {
                total_bytes,
                when_full: camus::FullPolicy::RejectNew,
            },
        )
        .with_max_epoch_bytes(4096)
        .with_segment_bytes(16 * 1024)
        .with_max_release_records(1)
        .with_max_commit_bytes(4096)
    };

    // Verify exact bounded reopen before purge.
    {
        let reopened = Log::open(bounded_cfg(exact_reopen_bytes)).await.unwrap();
        assert_eq!(reopened.stats().storage.pending_records, 31);
        reopened.shutdown().await.unwrap();
    }

    // Purging stream 1 reclaims segment 0 without prematurely checkpointing active segment 1,
    // succeeding cleanly and reopening within `exact_reopen_bytes`!
    let report = ops::purge_stream_with_config(
        bounded_cfg(exact_reopen_bytes),
        StreamId::new(1),
        PurgeTarget::All,
    )
    .unwrap();
    assert_eq!(report.purged.records, 1);
    assert_eq!(report.reclaimed.segments, 1);

    let reopened = Log::open(bounded_cfg(exact_reopen_bytes)).await.unwrap();
    assert_eq!(reopened.stats().storage.pending_records, 30);
    assert_eq!(reopened.stream(StreamId::new(1)).stats().pending_records, 0);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn bounded_repair_force_compact_preflights_before_rewriting_checkpoint() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let stream_id = StreamId::new(1);

    // Append two 1-byte records and release one under unbounded so MANIFEST.chk stays 80 B and
    // MANIFEST.log holds one 88-byte Release frame (`466 actual + 544 reserve = 1,010` B).
    let second_id = {
        let setup_cfg = Config::new(root, Capacity::Unbounded)
            .with_max_epoch_bytes(256)
            .with_segment_bytes(512)
            .with_max_release_records(1)
            .with_max_commit_bytes(256);
        let log = Log::open(setup_cfg).await.unwrap();
        let stream = log.stream(stream_id);
        let ids = stream
            .append_batch(vec![
                Record::new(Bytes::from_static(b"a")),
                Record::new(Bytes::from_static(b"b")),
            ])
            .await
            .unwrap();
        stream.release(vec![ids[0]]).await.unwrap();
        log.shutdown().await.unwrap();
        ids[1]
    };

    let cfg_1010 = || {
        Config::new(
            root,
            Capacity::Bounded {
                total_bytes: 1_010,
                when_full: camus::FullPolicy::RejectNew,
            },
        )
        .with_max_epoch_bytes(256)
        .with_segment_bytes(512)
        .with_max_release_records(1)
        .with_max_commit_bytes(256)
    };

    {
        let reopened = Log::open(cfg_1010()).await.unwrap();
        let st = reopened.stats().storage;
        assert_eq!(st.actual_file_bytes + st.maintenance_headroom_bytes, 1_010);
        reopened.shutdown().await.unwrap();
    }

    let chk_before = fs::read(root.join("MANIFEST.chk")).unwrap();
    let log_before = fs::read(root.join("MANIFEST.log")).unwrap();

    // Forced compaction rewrites MANIFEST.chk from 80 B to 176 B before resetting MANIFEST.log
    // (128 B -> 40 B), so the intermediate crash boundary after renaming MANIFEST.chk requires
    // `1,018 + 88 = 1,106` B (`> 1,010` B). `repair_with_config` must reject at preflight without
    // modifying MANIFEST.chk or MANIFEST.log!
    let err = ops::repair_with_config(
        cfg_1010(),
        RepairOptions::new().with_compact_manifest(CompactMode::Force),
    )
    .unwrap_err();
    assert!(matches!(
        err,
        Error::ExceedsCapacity {
            needed_bytes: 1_106,
            total_bytes: 1_010
        }
    ));
    assert_eq!(fs::read(root.join("MANIFEST.chk")).unwrap(), chk_before);
    assert_eq!(fs::read(root.join("MANIFEST.log")).unwrap(), log_before);

    // ShrinkOnly repair succeeds without rewriting and preserves 1,010-byte reopen!
    let shrink_report = ops::repair_with_config(cfg_1010(), RepairOptions::default()).unwrap();
    assert!(!shrink_report.manifest_compacted);

    let reopened = Log::open(cfg_1010()).await.unwrap();
    let snapshot = reopened
        .stream(stream_id)
        .read(ReadLimits::new(4, 64))
        .await
        .unwrap();
    assert_eq!(snapshot.len(), 1);
    assert_eq!(snapshot[0].id, second_id);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn bounded_multi_batch_purge_cli_reports_working_space_and_succeeds_at_reported_limit() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let stream_id = StreamId::new(1);

    // 100 one-byte records in one active segment (`4,396 actual + 552 reserve = 4,948` B).
    {
        let setup_cfg = Config::new(root, Capacity::Unbounded)
            .with_max_epoch_bytes(8 * 1024)
            .with_segment_bytes(16 * 1024)
            .with_max_release_records(1)
            .with_max_commit_bytes(8 * 1024);
        let log = Log::open(setup_cfg).await.unwrap();
        let records = (0_u8..100)
            .map(|idx| Record::new(Bytes::from(vec![idx])))
            .collect::<Vec<_>>();
        log.stream(stream_id).append_batch(records).await.unwrap();
        let st = log.stats().storage;
        assert_eq!(st.actual_file_bytes, 4_396);
        assert_eq!(st.maintenance_headroom_bytes, 552);
        log.shutdown().await.unwrap();
    }

    let bounded_cfg = |total_bytes: u64| {
        Config::new(
            root,
            Capacity::Bounded {
                total_bytes,
                when_full: camus::FullPolicy::RejectNew,
            },
        )
        .with_max_epoch_bytes(8 * 1024)
        .with_segment_bytes(16 * 1024)
        .with_max_release_records(1)
        .with_max_commit_bytes(8 * 1024)
    };

    // Verify 4,948-byte reopen budget before purge.
    {
        let reopened = Log::open(bounded_cfg(4_948)).await.unwrap();
        assert_eq!(reopened.stream(stream_id).stats().pending_records, 100);
        reopened.shutdown().await.unwrap();
    }

    let chk_before = fs::read(root.join("MANIFEST.chk")).unwrap();
    let log_before = fs::read(root.join("MANIFEST.log")).unwrap();

    // Multi-batch partial purge (`--records 95`, `max_release_records=1`) requires 5,140 B across
    // intermediate compactions; at 4,948 B it must reject before the first release!
    let err_partial = ops::purge_stream_with_config(
        bounded_cfg(4_948),
        stream_id,
        PurgeTarget::OldestRecords(95),
    )
    .unwrap_err();
    assert!(matches!(
        err_partial,
        Error::ExceedsCapacity {
            needed_bytes: 5_140,
            total_bytes: 4_948
        }
    ));
    assert_eq!(fs::read(root.join("MANIFEST.chk")).unwrap(), chk_before);
    assert_eq!(fs::read(root.join("MANIFEST.log")).unwrap(), log_before);

    // Full active-segment purge (`--all`) requires 5,028 B (`4,948 + 80` seal crash boundary).
    let err_all =
        ops::purge_stream_with_config(bounded_cfg(4_948), stream_id, PurgeTarget::All).unwrap_err();
    assert!(matches!(
        err_all,
        Error::ExceedsCapacity {
            needed_bytes: 5_028,
            total_bytes: 4_948
        }
    ));
    assert_eq!(fs::read(root.join("MANIFEST.chk")).unwrap(), chk_before);
    assert_eq!(fs::read(root.join("MANIFEST.log")).unwrap(), log_before);

    // Running `--records 95` via CLI at the reported 5,140 B working limit succeeds and keeps the
    // root reopenable within 5,140 B!
    let cli_partial = Command::new(bin())
        .arg("purge")
        .arg(root)
        .args([
            "--stream",
            "1",
            "--records",
            "95",
            "--capacity-bytes",
            "5140",
            "--max-release-records",
            "1",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(cli_partial.status.code(), Some(0));
    let partial_out = String::from_utf8(cli_partial.stdout).unwrap();
    assert!(partial_out.contains("\"purged_records\":95"));
    assert!(partial_out.contains("\"remaining_pending_records\":5"));

    {
        let reopened = Log::open(bounded_cfg(5_140)).await.unwrap();
        let snap = reopened
            .stream(stream_id)
            .read(ReadLimits::new(10, 64))
            .await
            .unwrap();
        assert_eq!(snap.len(), 5);
        assert_eq!(snap[0].payload, Bytes::from_static(&[95]));
        assert_eq!(snap[4].payload, Bytes::from_static(&[99]));
        reopened.shutdown().await.unwrap();
    }

    // Draining the remaining 5 records via `--all` at 5,140 B removes the segment and shrinks back
    // well below the original 4,948 B budget.
    let final_report =
        ops::purge_stream_with_config(bounded_cfg(5_140), stream_id, PurgeTarget::All).unwrap();
    assert_eq!(final_report.purged.records, 5);
    assert_eq!(final_report.reclaimed.segments, 1);

    let reopened = Log::open(bounded_cfg(4_948)).await.unwrap();
    assert_eq!(reopened.stream(stream_id).stats().pending_records, 0);
    reopened.shutdown().await.unwrap();
}

const SIGKILL_ROOT_ENV: &str = "CAMUS_SIGKILL_PIPELINE_ROOT";

#[tokio::test]
async fn sigkill_during_pipelined_cursor_reads_and_releases_recovers_without_loss() {
    use std::io::{BufRead, BufReader};
    use std::process::Stdio;

    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let exe = std::env::current_exe().unwrap();

    let mut child = Command::new(exe)
        .args(["--exact", "sigkill_pipelined_child_helper", "--nocapture"])
        .env(SIGKILL_ROOT_ENV, root)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();

    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);
    let mut ready_line = String::new();
    loop {
        ready_line.clear();
        let n = reader.read_line(&mut ready_line).unwrap();
        assert_ne!(n, 0, "child exited before reaching pipelined barrier");
        if ready_line.starts_with("READY:") {
            break;
        }
    }
    let parts = ready_line
        .trim()
        .strip_prefix("READY:")
        .unwrap()
        .split(';')
        .collect::<Vec<_>>();
    let released_ids = parts[0]
        .split(',')
        .map(|s| ops::parse_record_id(s).unwrap())
        .collect::<Vec<_>>();
    let baseline_unacked_ids = parts[1]
        .split(',')
        .map(|s| ops::parse_record_id(s).unwrap())
        .collect::<Vec<_>>();

    // Deliver hard SIGKILL while child's concurrent append, read_after, and release tasks are active.
    child.kill().unwrap();
    let status = child.wait().unwrap();
    assert!(!status.success());

    // Read-only verify must succeed immediately after SIGKILL (kernel released flock).
    ops::verify(root, VerifyLevel::Full).unwrap();

    // Reopen and resume statelessly via `try_read` -> `try_read_after`.
    let reopened = Log::open(sigkill_test_config(root)).await.unwrap();
    let stream = reopened.stream(StreamId::new(77));
    let mut recovered_ids = Vec::new();
    let mut cursor = None;
    while let Some(batch) = stream
        .try_read_after(cursor, ReadLimits::new(2, 4096))
        .await
        .unwrap()
    {
        cursor = batch.last().map(|record| record.id);
        recovered_ids.extend(batch.into_iter().map(|record| record.id));
    }

    for released in &released_ids {
        assert!(
            !recovered_ids.contains(released),
            "out-of-order released record reappeared after SIGKILL"
        );
    }
    assert_eq!(
        &recovered_ids[..baseline_unacked_ids.len()],
        baseline_unacked_ids.as_slice()
    );
    stream.release(recovered_ids).await.unwrap();
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn sigkill_pipelined_child_helper() {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    let Some(root_os) = std::env::var_os(SIGKILL_ROOT_ENV) else {
        return;
    };
    let root = Path::new(&root_os);
    let log = Log::open(sigkill_test_config(root)).await.unwrap();
    let stream = log.stream(StreamId::new(77));
    let churn_stream = log.stream(StreamId::new(78));

    let mut ids = Vec::new();
    for idx in 0_u8..6 {
        ids.push(
            stream
                .append(
                    Record::new(Bytes::from(vec![b'A' + idx; 220]))
                        .with_metadata(Bytes::from(format!("batch-{idx}"))),
                )
                .await
                .unwrap(),
        );
    }

    // Pipeline two batches via `read_after` and release ONLY batch 2 out-of-order (`ids[2..4]`).
    let first_batch = stream
        .read_after(None, ReadLimits::new(2, 4096))
        .await
        .unwrap();
    let second_batch = stream
        .read_after(Some(first_batch[1].id), ReadLimits::new(2, 4096))
        .await
        .unwrap();
    let released = vec![second_batch[0].id, second_batch[1].id];
    stream.release(released.clone()).await.unwrap();
    let unacked = [ids[0], ids[1], ids[4], ids[5]];

    // Launch concurrent append, cursor-read, and release loops on `churn_stream` (sharing the
    // physical segments & manifest with `stream`) and wait until all three loops are actively
    // executing before signaling READY so SIGKILL lands mid-flight across all three operations.
    let append_progress = Arc::new(AtomicU64::new(0));
    let read_progress = Arc::new(AtomicU64::new(0));
    let release_progress = Arc::new(AtomicU64::new(0));

    let writer_stream = churn_stream.clone();
    let writer_progress = append_progress.clone();
    tokio::spawn(async move {
        let mut seq = 0_u64;
        loop {
            if writer_stream
                .append(Record::new(Bytes::from(vec![(seq & 0xff) as u8; 180])))
                .await
                .is_ok()
            {
                writer_progress.fetch_add(1, Ordering::Release);
            }
            seq += 1;
        }
    });

    let reader_stream = churn_stream.clone();
    let releaser_stream = churn_stream;
    let r_progress = read_progress.clone();
    let rel_progress = release_progress.clone();
    tokio::spawn(async move {
        let mut cursor = None;
        loop {
            if let Ok(batch) = reader_stream
                .read_after(cursor, ReadLimits::new(2, 4096))
                .await
            {
                cursor = batch.last().map(|rec| rec.id);
                r_progress.fetch_add(1, Ordering::Release);
                let to_release = vec![batch[0].id];
                let rs = releaser_stream.clone();
                let rp = rel_progress.clone();
                tokio::spawn(async move {
                    if rs.release(to_release).await.is_ok() {
                        rp.fetch_add(1, Ordering::Release);
                    }
                });
            }
        }
    });

    while append_progress.load(Ordering::Acquire) < 4
        || read_progress.load(Ordering::Acquire) < 4
        || release_progress.load(Ordering::Acquire) < 4
    {
        tokio::task::yield_now().await;
    }

    println!(
        "READY:{};{}",
        released
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(","),
        unacked
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(",")
    );
    std::io::stdout().flush().unwrap();

    let mut extra = 0_u64;
    loop {
        let _ = stream
            .append(Record::new(Bytes::from(format!("inflight-{extra}"))))
            .await;
        extra += 1;
    }
}

fn sigkill_test_config(root: &Path) -> Config {
    Config::new(root, Capacity::Unbounded)
        .with_max_epoch_bytes(768)
        .with_segment_bytes(1024)
        .with_max_release_records(64)
        .with_max_commit_bytes(2048)
}
