use bytes::Bytes;
use camus::{
    Capacity, Config, Error, ErrorKind, FullPolicy, Log, ReadLimits, Record, RecordId, RootState,
    StreamId,
};
use std::time::Duration;

fn config(root: &std::path::Path) -> Config {
    Config::new(root, Capacity::Unbounded)
}

#[tokio::test]
async fn unreleased_record_is_replayed_until_release() {
    let directory = tempfile::tempdir().unwrap();
    let stream_id = StreamId::new(7);
    let id = {
        let log = Log::open(config(directory.path())).await.unwrap();
        let stream = log.stream(stream_id);
        let id = stream
            .append(
                Record::new(Bytes::from_static(b"payload"))
                    .with_metadata(Bytes::from_static(b"metadata")),
            )
            .await
            .unwrap();
        log.shutdown().await.unwrap();
        id
    };

    let log = Log::open(config(directory.path())).await.unwrap();
    let stream = log.stream(stream_id);
    let pending = stream.read(ReadLimits::new(8, 1024)).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id, id);
    assert_eq!(pending[0].metadata, Bytes::from_static(b"metadata"));
    assert_eq!(pending[0].payload, Bytes::from_static(b"payload"));
    stream.release(vec![id]).await.unwrap();
    log.shutdown().await.unwrap();

    let log = Log::open(config(directory.path())).await.unwrap();
    assert_eq!(log.stream(stream_id).stats().pending_records, 0);
    log.shutdown().await.unwrap();
}

#[tokio::test]
async fn waiting_read_is_woken_by_a_durable_append() {
    let directory = tempfile::tempdir().unwrap();
    let log = Log::open(config(directory.path())).await.unwrap();
    let stream = log.stream(StreamId::new(11));
    let waiter_stream = stream.clone();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let waiter = tokio::spawn(async move {
        started_tx.send(()).unwrap();
        waiter_stream.read(ReadLimits::new(1, 1024)).await
    });
    started_rx.await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while log.stats().pressure.readiness_wait.current == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("read did not enter the readiness wait");

    let id = stream
        .append(Record::new(Bytes::from_static(b"ready")))
        .await
        .unwrap();
    let snapshot = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("waiting read did not wake")
        .unwrap()
        .unwrap();
    assert_eq!(snapshot[0].id, id);
    let waits = log.stats().pressure.readiness_wait;
    assert_eq!(waits.current, 0);
    assert_eq!(waits.waits, 1);
    assert_eq!(waits.elapsed.observations, 1);
    stream.release(vec![id]).await.unwrap();
    log.shutdown().await.unwrap();
}

#[tokio::test]
async fn logical_stream_handles_share_pending_state_without_cross_stream_release() {
    let directory = tempfile::tempdir().unwrap();
    let first_id = StreamId::new(21);
    let second_id = StreamId::new(22);
    let log = Log::open(config(directory.path())).await.unwrap();
    let first = log.stream(first_id);
    let first_again = log.stream(first_id);
    let second = log.stream(second_id);

    let first_record = first
        .append(Record::new(Bytes::from_static(b"first")))
        .await
        .unwrap();
    let second_record = second
        .append(Record::new(Bytes::from_static(b"second")))
        .await
        .unwrap();
    assert_eq!(log.known_streams(), vec![first_id, second_id]);

    let observed = first_again.read(ReadLimits::new(8, 1024)).await.unwrap();
    assert_eq!(observed[0].id, first_record);
    first.release(vec![first_record]).await.unwrap();
    assert_eq!(first_again.stats().pending_records, 0);
    assert_eq!(second.stats().pending_records, 1);

    second.release(vec![second_record]).await.unwrap();
    log.shutdown().await.unwrap();
}

#[tokio::test]
async fn read_returns_the_longest_in_order_prefix_within_hard_limits() {
    let directory = tempfile::tempdir().unwrap();
    let log = Log::open(config(directory.path())).await.unwrap();
    let stream = log.stream(StreamId::new(25));
    let ids = stream
        .append_batch(vec![
            Record::new(Bytes::from_static(b"one")),
            Record::new(Bytes::from_static(b"three")),
            Record::new(Bytes::from_static(b"two")),
        ])
        .await
        .unwrap();

    let error = stream.read(ReadLimits::new(8, 2)).await.unwrap_err();
    assert!(matches!(
        error,
        Error::ReadLimitTooSmall {
            id,
            required_bytes: 3,
            max_bytes: 2,
        } if id == ids[0]
    ));

    let prefix = stream.read(ReadLimits::new(8, 7)).await.unwrap();
    assert_eq!(prefix.len(), 1);
    assert_eq!(prefix[0].id, ids[0]);

    let count_limited = stream.read(ReadLimits::new(2, 8)).await.unwrap();
    assert_eq!(
        count_limited
            .iter()
            .map(|record| record.id)
            .collect::<Vec<_>>(),
        ids[..2]
    );

    stream.release(ids).await.unwrap();
    log.shutdown().await.unwrap();
}

#[tokio::test]
async fn release_validates_scope_and_future_ids_but_is_idempotent_after_reclaim() {
    let directory = tempfile::tempdir().unwrap();
    let log = Log::open(config(directory.path())).await.unwrap();
    let stream_id = StreamId::new(27);
    let stream = log.stream(stream_id);
    let id = stream
        .append(Record::new(Bytes::from_static(b"release")))
        .await
        .unwrap();

    let other_stream = log.stream(StreamId::new(28));
    let other_stream_id = other_stream
        .append(Record::new(Bytes::from_static(b"other stream")))
        .await
        .unwrap();
    assert!(matches!(
        stream.release(vec![other_stream_id]).await,
        Err(Error::RecordIdScopeMismatch {
            id: rejected,
            expected_stream,
        }) if rejected == other_stream_id && expected_stream == stream_id
    ));

    let other_directory = tempfile::tempdir().unwrap();
    let other_log = Log::open(config(other_directory.path())).await.unwrap();
    let other_root_id = other_log
        .stream(stream_id)
        .append(Record::new(Bytes::from_static(b"other root")))
        .await
        .unwrap();
    assert!(matches!(
        stream.release(vec![other_root_id]).await,
        Err(Error::RecordIdScopeMismatch { id: rejected, .. }) if rejected == other_root_id
    ));

    let mut future_bytes = id.to_bytes();
    future_bytes[24..].copy_from_slice(&1_u64.to_le_bytes());
    let future_id = RecordId::from_bytes(future_bytes);
    assert!(matches!(
        stream.release(vec![future_id]).await,
        Err(Error::UnknownRecordId { id: rejected }) if rejected == future_id
    ));

    stream.release(vec![id, id]).await.unwrap();
    log.reclaim().await.unwrap();
    stream.release(vec![id]).await.unwrap();
    assert_eq!(stream.stats().pending_records, 0);

    other_stream.release(vec![other_stream_id]).await.unwrap();
    other_log
        .stream(stream_id)
        .release(vec![other_root_id])
        .await
        .unwrap();
    other_log.shutdown().await.unwrap();
    log.shutdown().await.unwrap();
}

fn bounded_config(root: &std::path::Path, when_full: FullPolicy) -> Config {
    Config::new(
        root,
        Capacity::Bounded {
            total_bytes: 12 * 1024,
            when_full,
        },
    )
    .with_max_epoch_bytes(2 * 1024)
    .with_segment_bytes(4 * 1024)
    .with_max_release_records(64)
    .with_max_commit_bytes(4 * 1024)
}

#[tokio::test]
async fn bounded_reject_and_block_preserve_existing_pending_data() {
    let directory = tempfile::tempdir().unwrap();
    let stream_id = StreamId::new(31);
    let mut ids = Vec::new();
    {
        let log = Log::open(bounded_config(directory.path(), FullPolicy::RejectNew))
            .await
            .unwrap();
        let stream = log.stream(stream_id);
        loop {
            match stream
                .append(Record::new(Bytes::from(vec![0x5a; 512])))
                .await
            {
                Ok(id) => ids.push(id),
                Err(Error::RejectedCapacity { .. }) => break,
                Err(error) => panic!("unexpected bounded append error: {error}"),
            }
        }
        assert!(!ids.is_empty());
        assert_eq!(stream.stats().pending_records, ids.len() as u64);
        assert!(log.stats().storage.actual_file_bytes <= 12 * 1024);
        log.shutdown().await.unwrap();
    }

    let log = Log::open(bounded_config(directory.path(), FullPolicy::Block))
        .await
        .unwrap();
    let stream = log.stream(stream_id);
    let blocked_stream = stream.clone();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let admitted_before = log.stats().pressure.admitted_commands;
    let blocked = tokio::spawn(async move {
        started_tx.send(()).unwrap();
        blocked_stream
            .append(Record::new(Bytes::from(vec![0x33; 512])))
            .await
    });
    started_rx.await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let stats = log.stats();
            if stats.pressure.admitted_commands > admitted_before
                && stats.pressure.capacity_wait.current > 0
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("append did not reach the capacity wait");
    let blocked_admissions = log.stats().pressure.admitted_commands;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(log.stats().pressure.admitted_commands, blocked_admissions);

    stream.release(ids).await.unwrap();
    let admitted = tokio::time::timeout(Duration::from_secs(5), blocked)
        .await
        .expect("blocked append did not resume after capacity was reclaimed")
        .unwrap()
        .unwrap();
    assert_eq!(stream.stats().pending_records, 1);
    stream.release(vec![admitted]).await.unwrap();
    log.shutdown().await.unwrap();
}

#[tokio::test]
async fn bounded_block_rejects_an_append_that_can_never_fit() {
    let directory = tempfile::tempdir().unwrap();
    let config = Config::new(
        directory.path(),
        Capacity::Bounded {
            total_bytes: 600,
            when_full: FullPolicy::Block,
        },
    )
    .with_max_epoch_bytes(1_024)
    .with_segment_bytes(2_048)
    .with_max_release_records(8)
    .with_max_commit_bytes(1_024);
    let log = Log::open(config).await.unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        log.stream(StreamId::new(37))
            .append(Record::new(Bytes::from_static(b"cannot fit"))),
    )
    .await
    .expect("an impossible append waited under Block");
    assert!(matches!(result, Err(Error::ExceedsCapacity { .. })));
    log.shutdown().await.unwrap();
}

#[tokio::test]
async fn root_observability_separates_calls_commits_and_maintenance() {
    let directory = tempfile::tempdir().unwrap();
    let log = Log::open(config(directory.path()).with_detailed_observability())
        .await
        .unwrap();
    let stream = log.stream(StreamId::new(41));

    assert_eq!(log.health().state, RootState::Running);
    assert!(log.stats().detailed_timings);

    let error = stream.read(ReadLimits::new(0, 1024)).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidReadLimits);
    assert_eq!(error.kind().as_str(), "invalid_read_limits");

    let ids = stream
        .append_batch(vec![
            Record::new(Bytes::from_static(b"first")),
            Record::new(Bytes::from_static(b"second")),
        ])
        .await
        .unwrap();
    let snapshot = stream.read(ReadLimits::new(2, 1024)).await.unwrap();
    assert_eq!(snapshot.len(), 2);
    stream.release(vec![ids[0], ids[0], ids[1]]).await.unwrap();
    log.reclaim().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while log.stats().pressure.storage_job_elapsed.observations < 4 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("completed storage-job timings were not published");

    let stats = log.stats();
    assert_eq!(stats.storage.pending_records, 0);
    assert_eq!(stats.operations.append.started, 1);
    assert_eq!(stats.operations.append.succeeded, 1);
    assert_eq!(stats.operations.append.records, 2);
    assert_eq!(stats.operations.append.payload_bytes, 11);
    assert_eq!(stats.operations.append.elapsed.observations, 1);
    assert_eq!(stats.operations.read.started, 2);
    assert_eq!(stats.operations.read.succeeded, 1);
    assert_eq!(stats.operations.read.failed, 1);
    assert_eq!(stats.operations.read.records, 2);
    assert_eq!(stats.operations.read.elapsed.observations, 2);
    assert_eq!(stats.operations.release.succeeded, 1);
    assert_eq!(stats.operations.release.records, 3);
    assert_eq!(stats.operations.release.elapsed.observations, 1);
    assert_eq!(stats.operations.reclaim.succeeded, 1);
    assert_eq!(stats.operations.reclaim.elapsed.observations, 1);

    assert_eq!(stats.commits.append_groups, 1);
    assert_eq!(stats.commits.append_units, 1);
    assert_eq!(stats.commits.append_records, 2);
    assert_eq!(stats.commits.release_groups, 1);
    assert_eq!(stats.commits.release_units, 1);
    assert_eq!(stats.commits.release_records, 2);
    assert!(stats.pressure.storage_job_elapsed.observations >= 4);
    // Reads execute concurrently outside the write reactor queue, so only the
    // three mutating/maintenance commands (`append_batch`, `release`, `reclaim`)
    // observe reactor queue dispatch wait.
    assert!(stats.pressure.reactor_dispatch_wait.observations >= 3);
    assert_eq!(stats.pressure.storage_jobs.append.observations, 1);
    assert_eq!(stats.pressure.storage_jobs.read.observations, 1);
    assert_eq!(stats.pressure.storage_jobs.release.observations, 1);
    assert!(stats.pressure.storage_jobs.reclaim.observations >= 1);
    assert_eq!(stats.pressure.storage_jobs.segment_rollover.observations, 0);
    assert_eq!(stats.maintenance.explicit_reclaim_passes, 1);
    assert_eq!(stats.maintenance.reclaimed_segments, 1);
    assert_eq!(stats.pressure.queue_wait.waits, 0);
    assert_eq!(log.health().state, RootState::Running);

    log.shutdown().await.unwrap();
}

#[tokio::test]
async fn default_observability_counts_without_detailed_call_timing() {
    let directory = tempfile::tempdir().unwrap();
    let log = Log::open(config(directory.path())).await.unwrap();
    log.stream(StreamId::new(43))
        .append(Record::new(Bytes::from_static(b"payload")))
        .await
        .unwrap();

    let stats = log.stats();
    assert!(!stats.detailed_timings);
    assert_eq!(stats.operations.append.succeeded, 1);
    assert_eq!(stats.operations.append.elapsed.observations, 0);
    assert_eq!(stats.commits.append_groups, 1);
    assert_eq!(stats.pressure.storage_job_elapsed.observations, 0);
    assert_eq!(stats.pressure.reactor_dispatch_wait.observations, 0);
    assert_eq!(stats.pressure.storage_jobs.append.observations, 0);
    log.shutdown().await.unwrap();
}

#[tokio::test]
async fn dropping_a_waiting_read_is_reported_as_cancellation() {
    let directory = tempfile::tempdir().unwrap();
    let log = Log::open(config(directory.path()).with_detailed_observability())
        .await
        .unwrap();
    let stream = log.stream(StreamId::new(47));
    let mut waiting = Box::pin(stream.read(ReadLimits::new(1, 1024)));

    tokio::select! {
        biased;
        result = &mut waiting => panic!("empty stream read completed unexpectedly: {result:?}"),
        () = tokio::task::yield_now() => {}
    }
    assert_eq!(log.stats().pressure.readiness_wait.current, 1);
    drop(waiting);

    let stats = log.stats();
    assert_eq!(stats.pressure.readiness_wait.current, 0);
    assert_eq!(stats.pressure.readiness_wait.waits, 1);
    assert_eq!(stats.operations.read.started, 1);
    assert_eq!(stats.operations.read.cancelled, 1);
    assert_eq!(stats.operations.read.elapsed.observations, 1);
    log.shutdown().await.unwrap();
}

#[tokio::test]
async fn cursor_reads_support_pipelining_out_of_order_release_and_reclaimed_cursors() {
    let directory = tempfile::tempdir().unwrap();
    let stream_config = Config::new(directory.path(), Capacity::Unbounded)
        .with_max_epoch_bytes(512)
        .with_segment_bytes(900)
        .with_max_release_records(64)
        .with_max_commit_bytes(2_048);
    let log = Log::open(stream_config.clone()).await.unwrap();
    let stream_id = StreamId::new(51);
    let stream = log.stream(stream_id);
    let other_stream = log.stream(StreamId::new(52));

    assert_eq!(
        stream.try_read(ReadLimits::new(4, 1024)).await.unwrap(),
        None
    );
    assert_eq!(
        stream
            .try_read_after(None, ReadLimits::new(4, 1024))
            .await
            .unwrap(),
        None
    );
    assert_eq!(log.stats().pressure.readiness_wait.waits, 0);

    let other_id = other_stream
        .append(Record::new(Bytes::from_static(b"other")))
        .await
        .unwrap();
    assert!(matches!(
        stream.try_read_after(Some(other_id), ReadLimits::new(4, 1024)).await,
        Err(Error::RecordIdScopeMismatch {
            id,
            expected_stream,
        }) if id == other_id && expected_stream == stream_id
    ));

    let mut ids = Vec::new();
    for index in 0_u8..4 {
        ids.push(
            stream
                .append(Record::new(Bytes::from(vec![b'a' + index; 240])))
                .await
                .unwrap(),
        );
    }
    assert!(log.stats().storage.live_segments >= 2);

    let mut future_bytes = ids[3].to_bytes();
    future_bytes[24..].copy_from_slice(&4_u64.to_le_bytes());
    let future_id = RecordId::from_bytes(future_bytes);
    assert!(matches!(
        stream.read_after(Some(future_id), ReadLimits::new(4, 1024)).await,
        Err(Error::UnknownRecordId { id }) if id == future_id
    ));

    // Pipeline two non-overlapping batches without waiting for the first batch's ACK.
    let batch_one = stream
        .read_after(None, ReadLimits::new(2, 1024))
        .await
        .unwrap();
    assert_eq!(
        batch_one.iter().map(|record| record.id).collect::<Vec<_>>(),
        ids[..2]
    );
    let batch_two = stream
        .read_after(Some(batch_one[1].id), ReadLimits::new(2, 1024))
        .await
        .unwrap();
    assert_eq!(
        batch_two.iter().map(|record| record.id).collect::<Vec<_>>(),
        ids[2..4]
    );
    assert_eq!(
        stream
            .try_read_after(Some(batch_two[1].id), ReadLimits::new(2, 1024))
            .await
            .unwrap(),
        None
    );

    // Start a blocking cursor read after ids[3] while ids[0..4] are still pending;
    // existing unacked prefix records must NOT wake it prematurely.
    let waiter_stream = stream.clone();
    let cursor = batch_two[1].id;
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let waiter = tokio::spawn(async move {
        started_tx.send(()).unwrap();
        waiter_stream
            .read_after(Some(cursor), ReadLimits::new(2, 1024))
            .await
    });
    started_rx.await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while log.stats().pressure.readiness_wait.current == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cursor read did not enter readiness wait");

    // Acknowledge batch 2 out of order before batch 1.
    stream.release(vec![ids[2], ids[3]]).await.unwrap();
    let remaining_head = stream.read(ReadLimits::new(4, 1024)).await.unwrap();
    assert_eq!(
        remaining_head
            .iter()
            .map(|record| record.id)
            .collect::<Vec<_>>(),
        ids[..2]
    );
    assert_eq!(log.stats().pressure.readiness_wait.current, 1);

    // Acknowledge batch 1 and reclaim every segment so cursor's physical segment is gone.
    stream.release(vec![ids[0], ids[1]]).await.unwrap();
    other_stream.release(vec![other_id]).await.unwrap();
    log.reclaim().await.unwrap();
    assert_eq!(log.stats().storage.live_segments, 0);
    assert_eq!(
        stream
            .try_read_after(Some(cursor), ReadLimits::new(2, 1024))
            .await
            .unwrap(),
        None
    );
    assert_eq!(log.stats().pressure.readiness_wait.current, 1);

    // Appending record 4 wakes the waiting cursor read cleanly.
    let fifth = stream
        .append(Record::new(Bytes::from_static(b"after-reclaim")))
        .await
        .unwrap();
    let woken = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("cursor waiter did not wake on new record")
        .unwrap()
        .unwrap();
    assert_eq!(woken.len(), 1);
    assert_eq!(woken[0].id, fifth);
    assert_eq!(woken[0].payload, Bytes::from_static(b"after-reclaim"));

    stream.release(vec![fifth]).await.unwrap();
    log.shutdown().await.unwrap();
}

#[tokio::test]
async fn spool_drop_oldest_rolls_over_segments_within_budget_and_recovers_cleanly() {
    let directory = tempfile::tempdir().unwrap();
    let total_bytes = 24 * 1024;
    let spool_config = Config::spool(directory.path(), total_bytes, FullPolicy::DropOldest)
        .with_detailed_observability();
    let first_stream_id = StreamId::new(61);
    let second_stream_id = StreamId::new(62);

    let (evicted_sample, expected_first, expected_second) = {
        let log = Log::open(spool_config.clone()).await.unwrap();
        let first = log.stream(first_stream_id);
        let second = log.stream(second_stream_id);

        let mut first_ids = Vec::new();
        let mut second_ids = Vec::new();
        for index in 0_u32..24 {
            let payload = Bytes::from(vec![(index & 0xff) as u8; 512]);
            first_ids.push(first.append(Record::new(payload.clone())).await.unwrap());
            second_ids.push(second.append(Record::new(payload)).await.unwrap());
            let storage = log.stats().storage;
            assert!(
                storage.actual_file_bytes + storage.maintenance_headroom_bytes <= total_bytes,
                "bounded spool exceeded budget: {:?}",
                storage
            );
        }

        let stats = log.stats();
        assert_eq!(stats.storage.full_policy, Some(FullPolicy::DropOldest));
        assert!(stats.maintenance.evicted_segments > 0);
        assert!(stats.maintenance.evicted_records > 0);
        assert!(stats.maintenance.evicted_payload_bytes > 0);
        assert_eq!(
            first.stats().evicted_records + second.stats().evicted_records,
            stats.maintenance.evicted_records
        );
        assert_eq!(
            first.stats().evicted_payload_bytes + second.stats().evicted_payload_bytes,
            stats.maintenance.evicted_payload_bytes
        );

        // An impossible append must fail with ExceedsCapacity without evicting live data.
        let pending_before = log.stats().storage.pending_records;
        let small_dir = tempfile::tempdir().unwrap();
        let small_log = Log::open(
            Config::new(
                small_dir.path(),
                Capacity::Bounded {
                    total_bytes: 3_600,
                    when_full: FullPolicy::DropOldest,
                },
            )
            .with_max_epoch_bytes(3 * 1024)
            .with_segment_bytes(4 * 1024)
            .with_max_release_records(16)
            .with_max_commit_bytes(4 * 1024),
        )
        .await
        .unwrap();
        let small_stream = small_log.stream(StreamId::new(63));
        let kept = small_stream
            .append(Record::new(Bytes::from(vec![0x11; 256])))
            .await
            .unwrap();
        assert!(matches!(
            small_stream
                .append(Record::new(Bytes::from(vec![0x22; 2_800])))
                .await,
            Err(Error::ExceedsCapacity { .. })
        ));
        let still_there = small_stream.read(ReadLimits::new(4, 4096)).await.unwrap();
        assert_eq!(still_there.len(), 1);
        assert_eq!(still_there[0].id, kept);
        small_log.shutdown().await.unwrap();
        assert_eq!(log.stats().storage.pending_records, pending_before);

        // Late release of already-evicted record IDs is an idempotent no-op.
        first.release(vec![first_ids[0]]).await.unwrap();

        let remaining_first = first
            .read(ReadLimits::new(64, 64 * 1024))
            .await
            .unwrap()
            .into_iter()
            .map(|record| record.id)
            .collect::<Vec<_>>();
        let remaining_second = second
            .read(ReadLimits::new(64, 64 * 1024))
            .await
            .unwrap()
            .into_iter()
            .map(|record| record.id)
            .collect::<Vec<_>>();
        assert!(!remaining_first.is_empty());
        assert!(remaining_first.len() < first_ids.len());
        assert_eq!(remaining_first.last().copied(), first_ids.last().copied());
        log.shutdown().await.unwrap();
        (first_ids[0], remaining_first, remaining_second)
    };

    // Reopen must validate capacity, preserve surviving tail, and advance sequences monotonically.
    let reopened = Log::open(spool_config).await.unwrap();
    let first = reopened.stream(first_stream_id);
    let second = reopened.stream(second_stream_id);
    first.release(vec![evicted_sample]).await.unwrap();
    let recovered_first = first
        .read(ReadLimits::new(64, 64 * 1024))
        .await
        .unwrap()
        .into_iter()
        .map(|record| record.id)
        .collect::<Vec<_>>();
    let recovered_second = second
        .read(ReadLimits::new(64, 64 * 1024))
        .await
        .unwrap()
        .into_iter()
        .map(|record| record.id)
        .collect::<Vec<_>>();
    assert_eq!(recovered_first, expected_first);
    assert_eq!(recovered_second, expected_second);

    let next_id = first
        .append(Record::new(Bytes::from_static(b"post-recovery")))
        .await
        .unwrap();
    assert!(next_id.to_bytes()[24..] > expected_first.last().unwrap().to_bytes()[24..]);
    reopened.shutdown().await.unwrap();

    // Also exercise sole-active-segment rollover (`eviction_rollovers > 0`).
    let single_seg_dir = tempfile::tempdir().unwrap();
    let single_seg_config = Config::new(
        single_seg_dir.path(),
        Capacity::Bounded {
            total_bytes: 4_096,
            when_full: FullPolicy::DropOldest,
        },
    )
    .with_max_epoch_bytes(1_024)
    .with_segment_bytes(3_072)
    .with_max_release_records(16)
    .with_max_commit_bytes(1_536);
    let single_log = Log::open(single_seg_config).await.unwrap();
    let single_stream = single_log.stream(StreamId::new(64));
    for round in 0_u8..6 {
        single_stream
            .append(Record::new(Bytes::from(vec![round; 600])))
            .await
            .unwrap();
    }
    assert!(single_log.stats().maintenance.eviction_rollovers >= 1);
    assert!(single_log.stats().maintenance.evicted_segments >= 1);
    let surviving = single_stream.read(ReadLimits::new(8, 8192)).await.unwrap();
    assert_eq!(
        surviving.last().unwrap().payload,
        Bytes::from(vec![5_u8; 600])
    );
    single_log.shutdown().await.unwrap();
}

#[tokio::test]
async fn stream_evict_oldest_advances_without_reading_payloads_and_spans_batches() {
    use std::io::{Seek, SeekFrom, Write};

    let directory = tempfile::tempdir().unwrap();
    let evict_config = Config::new(directory.path(), Capacity::Unbounded)
        .with_max_epoch_bytes(4 * 1024)
        .with_segment_bytes(16 * 1024)
        .with_max_release_records(2)
        .with_max_commit_bytes(4 * 1024)
        .with_detailed_observability();
    let log = Log::open(evict_config.clone()).await.unwrap();
    let stream_a = log.stream(StreamId::new(71));
    let stream_b = log.stream(StreamId::new(72));

    let corrupt_marker = b"evict-without-disk-read!";
    let mut ids_a = Vec::new();
    ids_a.push(
        stream_a
            .append(Record::new(Bytes::from_static(corrupt_marker)))
            .await
            .unwrap(),
    );
    for index in 1_u8..5 {
        ids_a.push(
            stream_a
                .append(Record::new(Bytes::from(vec![b'0' + index; 24])))
                .await
                .unwrap(),
        );
    }
    let id_b = stream_b
        .append(Record::new(Bytes::from_static(b"untouched-stream-b")))
        .await
        .unwrap();

    // Corrupt record 0's payload bytes on disk while the log is open.
    let seg_path = std::fs::read_dir(directory.path().join("segments"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .next()
        .expect("active segment file exists");
    let raw = std::fs::read(&seg_path).unwrap();
    let marker_offset = raw
        .windows(corrupt_marker.len())
        .position(|window| window == corrupt_marker)
        .expect("record 0 payload marker exists in segment");
    {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(&seg_path)
            .unwrap();
        file.seek(SeekFrom::Start(marker_offset as u64)).unwrap();
        file.write_all(&[0xff]).unwrap();
        file.sync_data().unwrap();
    }

    // Evicting records 0..3 spans two `max_release_records = 2` manifest batches and
    // must succeed without reading record 0's corrupted payload bytes from disk.
    let report = stream_a.evict_oldest(3 * 64).await.unwrap();
    assert_eq!(report.records, 3);
    assert_eq!(report.payload_bytes, 72);
    assert_eq!(report.encoded_bytes, 3 * 64);

    let stats = log.stats();
    assert_eq!(stats.operations.evict.succeeded, 1);
    assert_eq!(stats.operations.evict.records, 3);
    assert_eq!(stats.operations.evict.payload_bytes, 72);
    assert_eq!(stats.maintenance.evicted_records, 3);
    assert_eq!(stats.maintenance.evicted_payload_bytes, 72);
    assert_eq!(stream_a.stats().evicted_records, 3);
    assert_eq!(stream_a.stats().evicted_payload_bytes, 72);
    assert_eq!(stream_b.stats().evicted_records, 0);

    // Remaining records 3 and 4 on stream_a and record 0 on stream_b read cleanly.
    let remaining_a = stream_a.read(ReadLimits::new(8, 1024)).await.unwrap();
    assert_eq!(
        remaining_a
            .iter()
            .map(|record| record.id)
            .collect::<Vec<_>>(),
        ids_a[3..]
    );
    let remaining_b = stream_b.read(ReadLimits::new(8, 1024)).await.unwrap();
    assert_eq!(remaining_b.len(), 1);
    assert_eq!(remaining_b[0].id, id_b);

    // Release surviving records and reclaim so the segment with the corrupted evicted
    // byte is deleted cleanly, then verify reopen succeeds with empty pending state.
    stream_a.release(ids_a[3..].to_vec()).await.unwrap();
    stream_b.release(vec![id_b]).await.unwrap();
    log.reclaim().await.unwrap();
    assert_eq!(log.stats().storage.live_segments, 0);
    log.shutdown().await.unwrap();

    let reopened = Log::open(evict_config).await.unwrap();
    assert_eq!(
        reopened.stream(StreamId::new(71)).stats().pending_records,
        0
    );
    assert_eq!(
        reopened.stream(StreamId::new(72)).stats().pending_records,
        0
    );
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn tight_bounded_reject_new_root_preserves_1_0_reopen_headroom() {
    let directory = tempfile::tempdir().unwrap();
    let tight_config = Config::new(
        directory.path(),
        Capacity::Bounded {
            total_bytes: 884,
            when_full: FullPolicy::RejectNew,
        },
    )
    .with_max_epoch_bytes(132)
    .with_segment_bytes(256)
    .with_max_release_records(1)
    .with_max_commit_bytes(132);

    let stream_id = StreamId::new(81);
    let id = {
        let log = Log::open(tight_config.clone()).await.unwrap();
        let stream = log.stream(stream_id);
        let id = stream
            .append(Record::new(Bytes::from_static(b"four")))
            .await
            .unwrap();
        let storage = log.stats().storage;
        assert_eq!(storage.actual_file_bytes, 340);
        assert_eq!(storage.maintenance_headroom_bytes, 544);
        assert_eq!(storage.data_admissible_bytes, Some(0));
        log.shutdown().await.unwrap();
        id
    };

    let reopened = Log::open(tight_config).await.unwrap();
    let storage = reopened.stats().storage;
    assert_eq!(storage.actual_file_bytes, 340);
    assert_eq!(storage.maintenance_headroom_bytes, 544);
    let stream = reopened.stream(stream_id);
    let snapshot = stream.read(ReadLimits::new(4, 64)).await.unwrap();
    assert_eq!(snapshot.len(), 1);
    assert_eq!(snapshot[0].id, id);
    assert_eq!(snapshot[0].payload, Bytes::from_static(b"four"));
    stream.release(vec![id]).await.unwrap();
    reopened.shutdown().await.unwrap();
}
