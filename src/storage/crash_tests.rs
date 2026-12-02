use super::*;
use crate::config::FullPolicy;
use bytes::Bytes;
use std::path::{Path, PathBuf};
use std::process::Command;
use tempfile::TempDir;

const SCENARIO_ENV: &str = "CAMUS_TEST_CRASH_SCENARIO";
const ROOT_ENV: &str = "CAMUS_TEST_CRASH_ROOT";
const STREAM: StreamId = StreamId::new(41);

#[derive(Clone, Copy)]
struct CrashCase {
    scenario: &'static str,
    point: &'static str,
    target: Option<&'static str>,
    expected_pending: u64,
    expected_highwater: Option<u64>,
    expected_segments: usize,
    expected_completed_seals: u64,
    expected_completed_deletions: u64,
    expected_removed_temporaries: u64,
}

#[derive(Clone, Copy)]
struct FaultCase {
    scenario: &'static str,
    point: &'static str,
    target: Option<&'static str>,
    kind: &'static str,
    expected_pending: u64,
    expected_highwater: Option<u64>,
    expected_segments: usize,
    expected_completed_seals: u64,
    expected_completed_deletions: u64,
    expected_removed_temporaries: u64,
    expected_repaired_active_tails: u64,
    expected_repaired_manifest_tails: u64,
}

#[test]
fn durable_boundaries_recover_after_deterministic_process_crashes() {
    let cases = [
        case("create", "segment.create.after_data_sync", 0, None, 0),
        case("create", "segment.create.after_rename", 1, Some(0), 1),
        case(
            "create",
            "segment.create.after_directory_sync",
            1,
            Some(0),
            1,
        ),
        case("append", "segment.append.after_data_sync", 2, Some(1), 1),
        CrashCase {
            expected_completed_seals: 1,
            ..case("seal", "segment.seal.after_data_sync", 1, Some(0), 1)
        },
        case("seal", "seal.after_manifest_sync", 1, Some(0), 1),
        case("release", "release.after_manifest_sync", 0, Some(0), 1),
        CrashCase {
            expected_completed_deletions: 1,
            ..case("reclaim", "reclaim.after_manifest_sync", 0, Some(0), 0)
        },
        case("reclaim", "reclaim.after_delete", 0, Some(0), 0),
        case("reclaim", "reclaim.after_directory_sync", 0, Some(0), 0),
        case("evict", "evict.after_manifest_sync", 0, Some(0), 1),
        CrashCase {
            expected_completed_deletions: 1,
            ..case(
                "evict_sealed_segment",
                "evict_segment.after_manifest_sync",
                1,
                Some(1),
                1,
            )
        },
        case(
            "evict_sealed_segment",
            "evict_segment.after_delete",
            1,
            Some(1),
            1,
        ),
        case(
            "evict_sealed_segment",
            "evict_segment.after_directory_sync",
            1,
            Some(1),
            1,
        ),
        CrashCase {
            expected_completed_seals: 1,
            ..case(
                "evict_active_segment",
                "segment.seal.after_data_sync",
                1,
                Some(0),
                1,
            )
        },
        CrashCase {
            expected_completed_deletions: 1,
            ..case(
                "evict_active_segment",
                "evict_segment.after_manifest_sync",
                0,
                Some(0),
                0,
            )
        },
        case(
            "evict_active_segment",
            "evict_segment.after_delete",
            0,
            Some(0),
            0,
        ),
        case(
            "evict_active_segment",
            "evict_segment.after_directory_sync",
            0,
            Some(0),
            0,
        ),
        atomic_case("atomic_replace.after_data_sync", files::CHECKPOINT_FILE),
        atomic_case("atomic_replace.after_rename", files::CHECKPOINT_FILE),
        atomic_case(
            "atomic_replace.after_directory_sync",
            files::CHECKPOINT_FILE,
        ),
        atomic_case("atomic_replace.after_data_sync", files::MANIFEST_LOG_FILE),
        atomic_case("atomic_replace.after_rename", files::MANIFEST_LOG_FILE),
        atomic_case(
            "atomic_replace.after_directory_sync",
            files::MANIFEST_LOG_FILE,
        ),
    ];

    for crash_case in cases {
        run_case(crash_case);
    }
}

#[test]
fn io_failures_return_unknown_and_recover_the_observed_durable_state() {
    let cases = [
        FaultCase {
            kind: "enospc",
            ..fault_case("create", "segment.create.sync_data", 0, None, 0, 1)
        },
        fault_case("create", "segment.create.rename", 0, None, 0, 1),
        fault_case("create", "segment.create.directory_sync", 1, Some(0), 1, 0),
        fault_case("append", "segment.append.sync_data", 2, Some(1), 1, 0),
        FaultCase {
            expected_completed_seals: 1,
            ..fault_case("seal", "segment.seal.sync_data", 1, Some(0), 1, 0)
        },
        FaultCase {
            kind: "enospc",
            ..fault_case("release", "manifest.append.sync_data", 0, Some(0), 1, 0)
        },
        FaultCase {
            expected_completed_deletions: 1,
            ..fault_case("reclaim", "reclaim.delete", 0, Some(0), 0, 0)
        },
        fault_case("reclaim", "reclaim.directory_sync", 0, Some(0), 0, 0),
        FaultCase {
            kind: "enospc",
            ..fault_case("evict", "manifest.append.sync_data", 0, Some(0), 1, 0)
        },
        FaultCase {
            expected_completed_deletions: 1,
            ..fault_case(
                "evict_sealed_segment",
                "evict_segment.delete",
                1,
                Some(1),
                1,
                0,
            )
        },
        fault_case(
            "evict_sealed_segment",
            "evict_segment.directory_sync",
            1,
            Some(1),
            1,
            0,
        ),
        FaultCase {
            expected_completed_seals: 1,
            ..fault_case(
                "evict_active_segment",
                "segment.seal.sync_data",
                1,
                Some(0),
                1,
                0,
            )
        },
        FaultCase {
            expected_completed_deletions: 1,
            ..fault_case(
                "evict_active_segment",
                "evict_segment.delete",
                0,
                Some(0),
                0,
                0,
            )
        },
        fault_case(
            "evict_active_segment",
            "evict_segment.directory_sync",
            0,
            Some(0),
            0,
            0,
        ),
        atomic_fault("atomic_replace.sync_data", files::CHECKPOINT_FILE, 1),
        atomic_fault("atomic_replace.rename", files::CHECKPOINT_FILE, 1),
        atomic_fault("atomic_replace.directory_sync", files::CHECKPOINT_FILE, 0),
        atomic_fault("atomic_replace.sync_data", files::MANIFEST_LOG_FILE, 1),
        atomic_fault("atomic_replace.rename", files::MANIFEST_LOG_FILE, 1),
        atomic_fault("atomic_replace.directory_sync", files::MANIFEST_LOG_FILE, 0),
        short_write_fault("create", "segment.epoch.short_write", 0, None, 0, 1),
        FaultCase {
            expected_repaired_active_tails: 1,
            ..short_write_fault("append", "segment.epoch.short_write", 1, Some(0), 1, 0)
        },
        FaultCase {
            expected_repaired_active_tails: 1,
            ..short_write_fault("seal", "segment.footer.short_write", 1, Some(0), 1, 0)
        },
        FaultCase {
            expected_repaired_manifest_tails: 1,
            ..short_write_fault("release", "manifest.frame.short_write", 1, Some(0), 1, 0)
        },
        FaultCase {
            expected_repaired_manifest_tails: 1,
            ..short_write_fault("evict", "manifest.frame.short_write", 1, Some(0), 1, 0)
        },
        FaultCase {
            expected_completed_seals: 1,
            expected_repaired_manifest_tails: 1,
            ..short_write_fault(
                "evict_active_segment",
                "manifest.frame.short_write",
                1,
                Some(0),
                1,
                0,
            )
        },
        atomic_short_write(files::CHECKPOINT_FILE),
        atomic_short_write(files::MANIFEST_LOG_FILE),
    ];

    for fault_case in cases {
        run_fault_case(fault_case);
    }
}

fn case(
    scenario: &'static str,
    point: &'static str,
    expected_pending: u64,
    expected_highwater: Option<u64>,
    expected_segments: usize,
) -> CrashCase {
    CrashCase {
        scenario,
        point,
        target: None,
        expected_pending,
        expected_highwater,
        expected_segments,
        expected_completed_seals: 0,
        expected_completed_deletions: 0,
        expected_removed_temporaries: u64::from(matches!(point, "segment.create.after_data_sync")),
    }
}

fn atomic_case(point: &'static str, target: &'static str) -> CrashCase {
    CrashCase {
        target: Some(target),
        expected_removed_temporaries: u64::from(point == "atomic_replace.after_data_sync"),
        ..case("compact", point, 0, Some(0), 1)
    }
}

const fn fault_case(
    scenario: &'static str,
    point: &'static str,
    expected_pending: u64,
    expected_highwater: Option<u64>,
    expected_segments: usize,
    expected_removed_temporaries: u64,
) -> FaultCase {
    FaultCase {
        scenario,
        point,
        target: None,
        kind: "eio",
        expected_pending,
        expected_highwater,
        expected_segments,
        expected_completed_seals: 0,
        expected_completed_deletions: 0,
        expected_removed_temporaries,
        expected_repaired_active_tails: 0,
        expected_repaired_manifest_tails: 0,
    }
}

const fn atomic_fault(
    point: &'static str,
    target: &'static str,
    expected_removed_temporaries: u64,
) -> FaultCase {
    FaultCase {
        target: Some(target),
        ..fault_case(
            "compact",
            point,
            0,
            Some(0),
            1,
            expected_removed_temporaries,
        )
    }
}

const fn short_write_fault(
    scenario: &'static str,
    point: &'static str,
    expected_pending: u64,
    expected_highwater: Option<u64>,
    expected_segments: usize,
    expected_removed_temporaries: u64,
) -> FaultCase {
    FaultCase {
        kind: "write_zero",
        ..fault_case(
            scenario,
            point,
            expected_pending,
            expected_highwater,
            expected_segments,
            expected_removed_temporaries,
        )
    }
}

const fn atomic_short_write(target: &'static str) -> FaultCase {
    FaultCase {
        target: Some(target),
        ..short_write_fault("compact", "atomic_replace.short_write", 0, Some(0), 1, 1)
    }
}

fn run_case(crash_case: CrashCase) {
    let directory = TempDir::new().unwrap();
    prepare(directory.path(), crash_case.scenario);

    let mut child = Command::new(std::env::current_exe().unwrap());
    child
        .arg("--exact")
        .arg("storage::crash_tests::crash_child")
        .arg("--nocapture")
        .env(SCENARIO_ENV, crash_case.scenario)
        .env(ROOT_ENV, directory.path())
        .env(crate::test_crash::POINT_ENV, crash_case.point)
        .env("RUST_BACKTRACE", "0");
    if let Some(target) = crash_case.target {
        child.env(crate::test_crash::TARGET_ENV, target);
    }
    let output = child.output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(crate::test_crash::EXIT_CODE),
        "scenario {} did not terminate at {} (target {:?}); stderr:\n{}",
        crash_case.scenario,
        crash_case.point,
        crash_case.target,
        stderr
    );
    assert!(
        stderr.contains(crate::test_crash::MARKER) && stderr.contains(crash_case.point),
        "scenario {} exited without the selected crash marker; stderr:\n{}",
        crash_case.scenario,
        stderr
    );

    let storage = Storage::open(crash_config(
        directory.path(),
        crash_case.scenario == "compact",
    ))
    .unwrap_or_else(|error| {
        panic!(
            "scenario {} failed recovery after {} (target {:?}): {error}",
            crash_case.scenario, crash_case.point, crash_case.target
        )
    });
    assert_eq!(
        storage.stream_stats(STREAM).pending_records,
        crash_case.expected_pending,
        "scenario {} at {} (target {:?})",
        crash_case.scenario,
        crash_case.point,
        crash_case.target
    );
    assert_eq!(
        storage.stream_highwater(STREAM),
        crash_case.expected_highwater,
        "scenario {} at {} (target {:?})",
        crash_case.scenario,
        crash_case.point,
        crash_case.target
    );
    assert_eq!(
        storage.segments.len(),
        crash_case.expected_segments,
        "scenario {} at {} (target {:?})",
        crash_case.scenario,
        crash_case.point,
        crash_case.target
    );
    assert_eq!(
        storage.recovery_stats().completed_segment_seals,
        crash_case.expected_completed_seals,
        "scenario {} at {} (target {:?})",
        crash_case.scenario,
        crash_case.point,
        crash_case.target
    );
    assert_eq!(
        storage.recovery_stats().completed_segment_deletions,
        crash_case.expected_completed_deletions,
        "scenario {} at {} (target {:?})",
        crash_case.scenario,
        crash_case.point,
        crash_case.target
    );
    assert_eq!(
        storage.recovery_stats().removed_temporary_files,
        crash_case.expected_removed_temporaries,
        "scenario {} at {} (target {:?})",
        crash_case.scenario,
        crash_case.point,
        crash_case.target
    );
}

fn run_fault_case(fault_case: FaultCase) {
    let directory = TempDir::new().unwrap();
    prepare(directory.path(), fault_case.scenario);

    let mut child = Command::new(std::env::current_exe().unwrap());
    child
        .arg("--exact")
        .arg("storage::crash_tests::fault_child")
        .arg("--nocapture")
        .env(SCENARIO_ENV, fault_case.scenario)
        .env(ROOT_ENV, directory.path())
        .env(crate::test_crash::FAULT_POINT_ENV, fault_case.point)
        .env(crate::test_crash::FAULT_KIND_ENV, fault_case.kind)
        .env("RUST_BACKTRACE", "0");
    if let Some(target) = fault_case.target {
        child.env(crate::test_crash::FAULT_TARGET_ENV, target);
    }
    let output = child.output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "scenario {} did not return the injected error at {} (target {:?}); stderr:\n{}",
        fault_case.scenario,
        fault_case.point,
        fault_case.target,
        stderr
    );
    assert!(
        stderr.contains(crate::test_crash::FAULT_MARKER) && stderr.contains(fault_case.point),
        "scenario {} exited without the selected fault marker; stderr:\n{}",
        fault_case.scenario,
        stderr
    );

    let storage = Storage::open(crash_config(
        directory.path(),
        fault_case.scenario == "compact",
    ))
    .unwrap_or_else(|error| {
        panic!(
            "scenario {} failed recovery after {} (target {:?}): {error}",
            fault_case.scenario, fault_case.point, fault_case.target
        )
    });
    let context = || {
        format!(
            "scenario {} at {} (target {:?})",
            fault_case.scenario, fault_case.point, fault_case.target
        )
    };
    assert_eq!(
        storage.stream_stats(STREAM).pending_records,
        fault_case.expected_pending,
        "{}",
        context()
    );
    assert_eq!(
        storage.stream_highwater(STREAM),
        fault_case.expected_highwater,
        "{}",
        context()
    );
    assert_eq!(
        storage.segments.len(),
        fault_case.expected_segments,
        "{}",
        context()
    );
    assert_eq!(
        storage.recovery_stats().completed_segment_seals,
        fault_case.expected_completed_seals,
        "{}",
        context()
    );
    assert_eq!(
        storage.recovery_stats().completed_segment_deletions,
        fault_case.expected_completed_deletions,
        "{}",
        context()
    );
    assert_eq!(
        storage.recovery_stats().removed_temporary_files,
        fault_case.expected_removed_temporaries,
        "{}",
        context()
    );
    assert_eq!(
        storage.recovery_stats().repaired_active_tails,
        fault_case.expected_repaired_active_tails,
        "{}",
        context()
    );
    assert_eq!(
        storage.recovery_stats().repaired_manifest_tails,
        fault_case.expected_repaired_manifest_tails,
        "{}",
        context()
    );
}

fn prepare(root: &Path, scenario: &str) {
    let bounded = scenario == "compact";
    let mut storage = Storage::open(crash_config(root, bounded)).unwrap();
    match scenario {
        "create" => {}
        "append" | "release" | "reclaim" | "compact" | "evict" | "evict_active_segment" => {
            append(&mut storage, Bytes::from_static(b"parent"));
            if scenario == "reclaim" {
                release_all(&mut storage);
            }
        }
        "seal" => append(&mut storage, Bytes::from(vec![0x5a; 300])),
        "evict_sealed_segment" => {
            append(&mut storage, Bytes::from(vec![0x5a; 300]));
            append(&mut storage, Bytes::from(vec![0xa5; 300]));
        }
        _ => panic!("unknown crash scenario: {scenario}"),
    }
}

#[test]
fn crash_child() {
    let Ok(scenario) = std::env::var(SCENARIO_ENV) else {
        return;
    };
    let root = PathBuf::from(std::env::var_os(ROOT_ENV).expect("crash root is set"));
    let mut storage = Storage::open(crash_config(&root, scenario == "compact")).unwrap();
    match scenario.as_str() {
        "create" | "append" => append(&mut storage, Bytes::from_static(b"child")),
        "seal" => append(&mut storage, Bytes::from(vec![0xa5; 300])),
        "release" => release_all(&mut storage),
        "compact" => {
            release_all(&mut storage);
            storage.compact_manifest().unwrap();
        }
        "reclaim" => {
            storage.reclaim(ReclaimKind::Explicit).unwrap();
        }
        "evict" => {
            storage.evict_stream_oldest(STREAM, 1).unwrap();
        }
        "evict_sealed_segment" | "evict_active_segment" => {
            storage.evict_oldest_segment().unwrap();
        }
        _ => panic!("unknown crash scenario: {scenario}"),
    }
    panic!("scenario {scenario} completed without reaching the selected crash point");
}

#[test]
fn fault_child() {
    let Ok(scenario) = std::env::var(SCENARIO_ENV) else {
        return;
    };
    let point = std::env::var(crate::test_crash::FAULT_POINT_ENV).expect("fault point is set");
    let root = PathBuf::from(std::env::var_os(ROOT_ENV).expect("fault root is set"));
    let mut storage = Storage::open(crash_config(&root, scenario == "compact")).unwrap();
    let result = match scenario.as_str() {
        "create" | "append" => append_result(&mut storage, Bytes::from_static(b"child")),
        "seal" => append_result(&mut storage, Bytes::from(vec![0xa5; 300])),
        "release" => release_all_result(&mut storage),
        "compact" => release_all_result(&mut storage).and_then(|()| storage.compact_manifest()),
        "reclaim" => storage.reclaim(ReclaimKind::Explicit).map(|_| ()),
        "evict" => storage.evict_stream_oldest(STREAM, 1).map(|_| ()),
        "evict_sealed_segment" | "evict_active_segment" => {
            storage.evict_oldest_segment().map(|_| ())
        }
        _ => panic!("unknown fault scenario: {scenario}"),
    };
    let error = result.expect_err("selected operation must observe the injected I/O error");
    assert_eq!(error.kind(), crate::error::ErrorKind::Io);
    assert_eq!(error.durability_outcome(), DurabilityOutcome::Unknown);
    let source = match &error {
        Error::Io { source, .. } => source,
        _ => unreachable!("error kind was checked"),
    };
    match std::env::var(crate::test_crash::FAULT_KIND_ENV).as_deref() {
        Ok("enospc") => assert_eq!(source.raw_os_error(), Some(28)),
        Ok("eio") => assert_eq!(source.raw_os_error(), Some(5)),
        Ok("write_zero") => assert_eq!(source.kind(), std::io::ErrorKind::WriteZero),
        kind => panic!("unexpected injected I/O kind: {kind:?}"),
    }
    eprintln!("{}: {point}", crate::test_crash::FAULT_MARKER);
}

fn crash_config(root: &Path, bounded: bool) -> Config {
    let capacity = if bounded {
        Capacity::Bounded {
            total_bytes: 1024 * 1024,
            when_full: FullPolicy::RejectNew,
        }
    } else {
        Capacity::Unbounded
    };
    Config::new(root, capacity)
        .with_max_epoch_bytes(512)
        .with_segment_bytes(900)
        .with_max_release_records(8)
        .with_max_commit_bytes(512)
}

fn append(storage: &mut Storage, payload: Bytes) {
    append_result(storage, payload).unwrap();
}

fn append_result(storage: &mut Storage, payload: Bytes) -> Result<()> {
    storage
        .append_group(vec![AppendUnit {
            stream_id: STREAM,
            records: vec![Record::new(payload)],
        }])
        .map(|_| ())
}

fn release_all(storage: &mut Storage) {
    release_all_result(storage).unwrap();
}

fn release_all_result(storage: &mut Storage) -> Result<()> {
    let ids = storage
        .read(STREAM, ReadLimits::new(8, 1024))
        .unwrap()
        .expect("prepared record is pending")
        .iter()
        .map(|record| record.id)
        .collect();
    storage.release_group(vec![ReleaseUnit {
        stream_id: STREAM,
        ids,
    }])
}

const OPS_CRASH_SCENARIO_ENV: &str = "CAMUS_TEST_OPS_CRASH_SCENARIO";
const OPS_CRASH_CAPACITY_ENV: &str = "CAMUS_TEST_OPS_CRASH_CAPACITY";

fn copy_root_tree(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).unwrap();
    for entry in fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        let target = dst.join(entry.file_name());
        if path.is_dir() {
            copy_root_tree(&path, &target);
        } else {
            fs::copy(&path, &target).unwrap();
        }
    }
}

fn spawn_ops_crash_child(
    root: &Path,
    scenario: &str,
    capacity_bytes: u64,
    point: &str,
    target: Option<&str>,
    hit_number: Option<u64>,
) {
    let exe = std::env::current_exe().unwrap();
    let mut cmd = Command::new(exe);
    cmd.args([
        "--exact",
        "storage::crash_tests::ops_crash_child",
        "--nocapture",
    ])
    .env(ROOT_ENV, root)
    .env(OPS_CRASH_SCENARIO_ENV, scenario)
    .env(OPS_CRASH_CAPACITY_ENV, capacity_bytes.to_string())
    .env(crate::test_crash::POINT_ENV, point);
    if let Some(target) = target {
        cmd.env(crate::test_crash::TARGET_ENV, target);
    }
    if let Some(hit) = hit_number {
        cmd.env(crate::test_crash::HIT_NUMBER_ENV, hit.to_string());
    }
    let output = cmd.output().unwrap();
    assert_eq!(
        output.status.code(),
        Some(crate::test_crash::EXIT_CODE),
        "ops crash child did not exit at crash point {point}: stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(crate::test_crash::MARKER) && stderr.contains(point),
        "unexpected crash stderr: {stderr}"
    );
}

#[test]
fn ops_crash_child() {
    let Ok(scenario) = std::env::var(OPS_CRASH_SCENARIO_ENV) else {
        return;
    };
    let root = PathBuf::from(std::env::var_os(ROOT_ENV).expect("ops crash root set"));
    let total_bytes: u64 = std::env::var(OPS_CRASH_CAPACITY_ENV)
        .expect("ops crash capacity set")
        .parse()
        .unwrap();

    match scenario.as_str() {
        "active_purge_2" => {
            let cfg = Config::new(
                &root,
                Capacity::Bounded {
                    total_bytes,
                    when_full: FullPolicy::RejectNew,
                },
            )
            .with_max_epoch_bytes(256)
            .with_segment_bytes(512)
            .with_max_release_records(1)
            .with_max_commit_bytes(256);
            crate::ops::purge_stream_with_config(
                cfg,
                StreamId::new(1),
                crate::ops::PurgeTarget::All,
            )
            .unwrap();
        }
        "active_purge_100" => {
            let cfg = Config::new(
                &root,
                Capacity::Bounded {
                    total_bytes,
                    when_full: FullPolicy::RejectNew,
                },
            )
            .with_max_epoch_bytes(8 * 1024)
            .with_segment_bytes(16 * 1024)
            .with_max_release_records(1)
            .with_max_commit_bytes(8 * 1024);
            crate::ops::purge_stream_with_config(
                cfg,
                StreamId::new(1),
                crate::ops::PurgeTarget::All,
            )
            .unwrap();
        }
        "partial_purge_95" => {
            let cfg = Config::new(
                &root,
                Capacity::Bounded {
                    total_bytes,
                    when_full: FullPolicy::RejectNew,
                },
            )
            .with_max_epoch_bytes(8 * 1024)
            .with_segment_bytes(16 * 1024)
            .with_max_release_records(1)
            .with_max_commit_bytes(8 * 1024);
            crate::ops::purge_stream_with_config(
                cfg,
                StreamId::new(1),
                crate::ops::PurgeTarget::OldestRecords(95),
            )
            .unwrap();
        }
        "sealed_purge_31" => {
            let cfg = Config::new(
                &root,
                Capacity::Bounded {
                    total_bytes,
                    when_full: FullPolicy::RejectNew,
                },
            )
            .with_max_epoch_bytes(4 * 1024)
            .with_segment_bytes(16 * 1024)
            .with_max_release_records(1)
            .with_max_commit_bytes(4 * 1024);
            crate::ops::purge_stream_with_config(
                cfg,
                StreamId::new(1),
                crate::ops::PurgeTarget::All,
            )
            .unwrap();
        }
        _ => panic!("unknown ops crash scenario: {scenario}"),
    }
    panic!("ops scenario {scenario} completed without hitting crash point");
}

#[test]
fn bounded_ops_active_segment_purge_recovers_across_footer_and_torn_removal_crashes() {
    for (record_count, scenario, tight_limit, needed_limit, max_epoch, seg_bytes) in [
        (
            2_usize,
            "active_purge_2",
            922_u64,
            1_002_u64,
            256_u64,
            512_u64,
        ),
        (
            100_usize,
            "active_purge_100",
            4_948_u64,
            5_028_u64,
            8 * 1024,
            16 * 1024,
        ),
    ] {
        let base_dir = TempDir::new().unwrap();
        {
            let setup_cfg = Config::new(base_dir.path(), Capacity::Unbounded)
                .with_max_epoch_bytes(max_epoch)
                .with_segment_bytes(seg_bytes)
                .with_max_release_records(1)
                .with_max_commit_bytes(max_epoch);
            let mut storage = Storage::open(setup_cfg).unwrap();
            let records = (0..record_count)
                .map(|idx| Record::new(Bytes::from(vec![(idx & 0xff) as u8])))
                .collect::<Vec<_>>();
            storage
                .append_group(vec![AppendUnit {
                    stream_id: StreamId::new(1),
                    records,
                }])
                .unwrap();
            let stats = storage.storage_stats().unwrap();
            assert_eq!(
                stats.actual_file_bytes + stats.maintenance_headroom_bytes,
                tight_limit
            );
        }

        let make_cfg = |root: &Path, total_bytes: u64| {
            Config::new(
                root,
                Capacity::Bounded {
                    total_bytes,
                    when_full: FullPolicy::RejectNew,
                },
            )
            .with_max_epoch_bytes(max_epoch)
            .with_segment_bytes(seg_bytes)
            .with_max_release_records(1)
            .with_max_commit_bytes(max_epoch)
        };

        // 1. Crash Image C1: footer persisted on active segment, neither manifest frame written.
        {
            let copy = TempDir::new().unwrap();
            copy_root_tree(base_dir.path(), copy.path());
            spawn_ops_crash_child(
                copy.path(),
                scenario,
                needed_limit,
                "segment.seal.after_data_sync",
                None,
                None,
            );
            let inspection = crate::ops::inspect(copy.path()).unwrap();
            assert!(inspection.raw_disk_bytes <= needed_limit);
            assert_eq!(inspection.pending_repairs.unpublished_segment_seals, 1);

            let recovered = Storage::open(make_cfg(copy.path(), needed_limit)).unwrap();
            assert_eq!(recovered.recovery_stats().completed_segment_seals, 1);
            assert_eq!(
                recovered.stream_stats(StreamId::new(1)).pending_records,
                record_count as u64
            );
        }

        // 2. Crash Image C2: complete SegmentSealed frame + torn SegmentRemoved frame.
        {
            let copy = TempDir::new().unwrap();
            copy_root_tree(base_dir.path(), copy.path());
            spawn_ops_crash_child(
                copy.path(),
                scenario,
                needed_limit,
                "manifest.partial_second_frame",
                None,
                None,
            );
            let inspection = crate::ops::inspect(copy.path()).unwrap();
            assert!(inspection.raw_disk_bytes <= needed_limit);
            assert!(inspection.pending_repairs.repaired_manifest_tail_bytes > 0);

            let recovered = Storage::open(make_cfg(copy.path(), needed_limit)).unwrap();
            assert_eq!(recovered.recovery_stats().repaired_manifest_tails, 1);
            assert_eq!(
                recovered.stream_stats(StreamId::new(1)).pending_records,
                record_count as u64
            );
        }

        // 3. Crash Image C3: both frames synced, before segment file unlink.
        {
            let copy = TempDir::new().unwrap();
            copy_root_tree(base_dir.path(), copy.path());
            spawn_ops_crash_child(
                copy.path(),
                scenario,
                needed_limit,
                "ops.remove_segment.after_manifest_sync",
                None,
                None,
            );
            let seg_file = segment_path(&copy.path().join(files::SEGMENTS_DIRECTORY), 0);
            assert!(seg_file.exists());
            let inspection = crate::ops::inspect(copy.path()).unwrap();
            assert!(inspection.raw_disk_bytes <= needed_limit);
            assert_eq!(inspection.pending_repairs.unlinked_removed_segments, 1);

            let recovered = Storage::open(make_cfg(copy.path(), needed_limit)).unwrap();
            assert_eq!(recovered.recovery_stats().completed_segment_deletions, 1);
            assert_eq!(recovered.stream_stats(StreamId::new(1)).pending_records, 0);
        }
    }
}

#[test]
fn bounded_ops_sealed_segment_purge_recovers_before_unlink_preserving_other_streams() {
    let base_dir = TempDir::new().unwrap();
    let root = base_dir.path();

    // Put 1 one-byte record for stream 1 in segment 0, roll over, and put 1 one-byte record each
    // for streams 2..=31 in active segment 1 (`7,343` B reopen budget).
    {
        let mut storage = Storage::open(
            Config::new(root, Capacity::Unbounded)
                .with_max_epoch_bytes(256)
                .with_segment_bytes(352)
                .with_max_release_records(1)
                .with_max_commit_bytes(256),
        )
        .unwrap();
        storage
            .append_group(vec![AppendUnit {
                stream_id: StreamId::new(1),
                records: vec![Record::new(Bytes::from_static(b"x"))],
            }])
            .unwrap();
    }
    {
        let mut storage = Storage::open(
            Config::new(root, Capacity::Unbounded)
                .with_max_epoch_bytes(200)
                .with_segment_bytes(300)
                .with_max_release_records(1)
                .with_max_commit_bytes(200),
        )
        .unwrap();
        storage
            .append_group(vec![AppendUnit {
                stream_id: StreamId::new(2),
                records: vec![Record::new(Bytes::from_static(b"y"))],
            }])
            .unwrap();
    }
    let exact_reopen_bytes = {
        let mut storage = Storage::open(
            Config::new(root, Capacity::Unbounded)
                .with_max_epoch_bytes(4 * 1024)
                .with_segment_bytes(16 * 1024)
                .with_max_release_records(1)
                .with_max_commit_bytes(4 * 1024),
        )
        .unwrap();
        for s in 3_u64..=31 {
            storage
                .append_group(vec![AppendUnit {
                    stream_id: StreamId::new(s),
                    records: vec![Record::new(Bytes::from(vec![(s & 0xff) as u8]))],
                }])
                .unwrap();
        }
        let st = storage.storage_stats().unwrap();
        st.actual_file_bytes + st.maintenance_headroom_bytes
    };
    assert_eq!(exact_reopen_bytes, 7_343);

    spawn_ops_crash_child(
        root,
        "sealed_purge_31",
        exact_reopen_bytes,
        "ops.remove_segment.after_manifest_sync",
        None,
        None,
    );

    let seg0_path = segment_path(&root.join(files::SEGMENTS_DIRECTORY), 0);
    assert!(seg0_path.exists(), "segment 0 must still await unlink");
    let inspection = crate::ops::inspect(root).unwrap();
    assert!(
        inspection.raw_disk_bytes <= exact_reopen_bytes,
        "coexisting bytes {} exceeded {}",
        inspection.raw_disk_bytes,
        exact_reopen_bytes
    );
    assert_eq!(inspection.pending_repairs.unlinked_removed_segments, 1);

    let bounded_cfg = Config::new(
        root,
        Capacity::Bounded {
            total_bytes: exact_reopen_bytes,
            when_full: FullPolicy::RejectNew,
        },
    )
    .with_max_epoch_bytes(4 * 1024)
    .with_segment_bytes(16 * 1024)
    .with_max_release_records(1)
    .with_max_commit_bytes(4 * 1024);

    let recovered = Storage::open(bounded_cfg).unwrap();
    assert_eq!(recovered.recovery_stats().completed_segment_deletions, 1);
    assert!(!seg0_path.exists());
    assert_eq!(recovered.stream_stats(StreamId::new(1)).pending_records, 0);
    assert_eq!(recovered.stream_highwater(StreamId::new(1)), Some(0));

    let snap2 = recovered
        .read(StreamId::new(2), ReadLimits::new(2, 64))
        .unwrap()
        .unwrap();
    assert_eq!(snap2.len(), 1);
    assert_eq!(snap2[0].payload, Bytes::from_static(b"y"));
    for s in 3_u64..=31 {
        let snap = recovered
            .read(StreamId::new(s), ReadLimits::new(2, 64))
            .unwrap()
            .unwrap();
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0].payload, Bytes::from(vec![(s & 0xff) as u8]));
    }
}

#[test]
fn bounded_ops_interrupted_multi_batch_purge_stays_within_capacity_and_reopens() {
    let base_dir = TempDir::new().unwrap();
    {
        let mut storage = Storage::open(
            Config::new(base_dir.path(), Capacity::Unbounded)
                .with_max_epoch_bytes(8 * 1024)
                .with_segment_bytes(16 * 1024)
                .with_max_release_records(1)
                .with_max_commit_bytes(8 * 1024),
        )
        .unwrap();
        let records = (0_u8..100)
            .map(|idx| Record::new(Bytes::from(vec![idx])))
            .collect::<Vec<_>>();
        storage
            .append_group(vec![AppendUnit {
                stream_id: StreamId::new(1),
                records,
            }])
            .unwrap();
        let st = storage.storage_stats().unwrap();
        assert_eq!(st.actual_file_bytes, 4_396);
        assert_eq!(st.maintenance_headroom_bytes, 552);
    }

    let make_cfg = |root: &Path, total_bytes: u64| {
        Config::new(
            root,
            Capacity::Bounded {
                total_bytes,
                when_full: FullPolicy::RejectNew,
            },
        )
        .with_max_epoch_bytes(8 * 1024)
        .with_segment_bytes(16 * 1024)
        .with_max_release_records(1)
        .with_max_commit_bytes(8 * 1024)
    };

    // Rejects at 4,948 and 5,139 before the first release, reporting exact 5,140 B working space.
    for insufficient in [4_948_u64, 5_139_u64] {
        let err = crate::ops::purge_stream_with_config(
            make_cfg(base_dir.path(), insufficient),
            StreamId::new(1),
            crate::ops::PurgeTarget::OldestRecords(95),
        )
        .unwrap_err();
        assert!(matches!(
            err,
            Error::ExceedsCapacity {
                needed_bytes: 5_140,
                total_bytes
            } if total_bytes == insufficient
        ));
    }

    // 1. Interrupt worker right after the 90th durable release batch at 5,140 B.
    {
        let copy = TempDir::new().unwrap();
        copy_root_tree(base_dir.path(), copy.path());
        spawn_ops_crash_child(
            copy.path(),
            "partial_purge_95",
            5_140,
            "ops.release.after_manifest_sync",
            None,
            Some(90),
        );

        let inspection = crate::ops::inspect(copy.path()).unwrap();
        assert_eq!(inspection.pending_records, 10);
        assert!(
            inspection.actual_file_bytes <= 5_140,
            "intermediate canonical bytes {} exceeded 5,140",
            inspection.actual_file_bytes
        );
        assert!(
            inspection.raw_disk_bytes <= 5_140,
            "intermediate raw bytes {} exceeded 5,140",
            inspection.raw_disk_bytes
        );

        // Ordinary reopen at 5,140 B must succeed and see sequences 90..100!
        {
            let reopened = Storage::open(make_cfg(copy.path(), 5_140)).unwrap();
            let snap = reopened
                .read(StreamId::new(1), ReadLimits::new(16, 1024))
                .unwrap()
                .unwrap();
            assert_eq!(snap.len(), 10);
            assert_eq!(snap[0].payload, Bytes::from_static(&[90]));
            assert_eq!(snap[9].payload, Bytes::from_static(&[99]));
        }

        // Offline retry finishes purging the remaining 5 records of the 95-record request.
        let retry = crate::ops::purge_stream_with_config(
            make_cfg(copy.path(), 5_140),
            StreamId::new(1),
            crate::ops::PurgeTarget::OldestRecords(5),
        )
        .unwrap();
        assert_eq!(retry.purged.records, 5);
        assert_eq!(retry.remaining_pending_records, 5);

        let reopened = Storage::open(make_cfg(copy.path(), 5_140)).unwrap();
        assert_eq!(reopened.stream_stats(StreamId::new(1)).pending_records, 5);
    }

    // 2. Interrupt worker mid-compaction (after MANIFEST.chk rename, before MANIFEST.log reset).
    {
        let copy = TempDir::new().unwrap();
        copy_root_tree(base_dir.path(), copy.path());
        spawn_ops_crash_child(
            copy.path(),
            "partial_purge_95",
            5_140,
            "atomic_replace.after_directory_sync",
            Some("MANIFEST.chk"),
            Some(45),
        );

        let inspection = crate::ops::inspect(copy.path()).unwrap();
        assert!(inspection.raw_disk_bytes <= 5_140);

        let reopened = Storage::open(make_cfg(copy.path(), 5_140)).unwrap();
        assert_eq!(reopened.stream_stats(StreamId::new(1)).pending_records, 55);
    }
}
