#[cfg(test)]
mod crash_tests;
mod files;
mod manifest;
mod segment;

use crate::config::{Capacity, Config};
use crate::error::{DurabilityOutcome, Error, Result};
use crate::format::{
    Checkpoint, CheckpointSegment, ManifestBody, ManifestLogHeader, ReleaseBody, ReleaseEncoding,
    RootSuperblock, SegmentLifecycle, SegmentRemovedBody, SegmentSealedBody, SequenceRange,
    StreamHighwater, CHECKPOINT_HEADER_LEN, MANIFEST_FRAME_HEADER_LEN, MANIFEST_LOG_HEADER_LEN,
    RECORD_DESCRIPTOR_LEN, ROOT_SUPERBLOCK_LEN, SEGMENT_FOOTER_LEN, SEGMENT_HEADER_LEN,
};
use crate::model::{
    CommitStats, EvictReport, MaintenanceStats, PendingSnapshot, ReadLimits, ReclaimReport, Record,
    RecordId, RecoveryStats, RootId, StorageStats, StreamId, StreamStats,
};
use files::{
    acquire_lock, atomic_replace, ensure_root_directory, ensure_segments_directory, file_len,
    parse_segment_name, parse_segment_temporary_name, read_complete_file, segment_path,
    sync_directory, RootLock, CHECKPOINT_FILE, MANIFEST_LOG_FILE, ROOT_FILE, ROOT_TEMP_FILE,
};
use manifest::{checkpoint_from_state, ControlRecovery, Manifest, ReadonlyControlRecovery};
pub(crate) use segment::{read_records_from_file, verify_record_checksums_streaming, StoredRecord};
use segment::{validate_removed_segment_header, PreparedEpoch, Segment};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

const AUTOMATIC_RECLAIM_SEGMENTS_PER_JOB: usize = 4;
const MANIFEST_COMPACTION_TRIGGER_BYTES: u64 = 8 * 1024 * 1024;

fn manifest_compaction_required(
    log_bytes: u64,
    actual_file_bytes: u64,
    maintenance_headroom_bytes: u64,
    capacity: Capacity,
) -> bool {
    log_bytes >= MANIFEST_COMPACTION_TRIGGER_BYTES
        || match capacity {
            Capacity::Unbounded => false,
            Capacity::Bounded { total_bytes, .. } => actual_file_bytes
                .checked_add(maintenance_headroom_bytes)
                .is_none_or(|required| required > total_bytes),
        }
}

#[derive(Debug)]
pub(crate) struct AppendUnit {
    pub(crate) stream_id: StreamId,
    pub(crate) records: Vec<Record>,
}

#[derive(Debug)]
pub(crate) struct ReleaseUnit {
    pub(crate) stream_id: StreamId,
    pub(crate) ids: Vec<RecordId>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CapacityCheck {
    Admit,
    Wait {
        needed_bytes: u64,
        available_bytes: u64,
    },
    Exceeds {
        needed_bytes: u64,
        total_bytes: u64,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ReclaimKind {
    Automatic,
    Explicit,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SealReason {
    Size,
    Age,
    Reclaim,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct RecordPointer {
    pub(crate) segment_id: u64,
    pub(crate) ordinal: usize,
}

#[derive(Debug)]
enum OpsExecAction {
    ReleaseBatch {
        stream_id: StreamId,
        sequences: Vec<u64>,
        ranges: Vec<SequenceRange>,
        payload_bytes: u64,
        encoded_bytes: u64,
    },
    RemoveSegment {
        segment_id: u64,
        sealing_active: bool,
        purged_records: u64,
        purged_payload_bytes: u64,
        purged_encoded_bytes: u64,
    },
    CompactManifest {
        #[cfg(debug_assertions)]
        expected_chk_bytes: u64,
    },
}

#[derive(Debug)]
struct OpsExecStep {
    action: OpsExecAction,
    #[cfg(debug_assertions)]
    expected_actual_bytes: u64,
    #[cfg(debug_assertions)]
    expected_log_bytes: u64,
}

#[derive(Debug)]
pub(crate) struct OpsPlan {
    steps: Vec<OpsExecStep>,
    #[cfg(debug_assertions)]
    projected_final_weight: Option<u64>,
}

#[derive(Debug, Default)]
pub(crate) struct OpsExecutionReport {
    pub(crate) purged: EvictReport,
    pub(crate) reclaimed: ReclaimReport,
    pub(crate) manifest_compacted: bool,
}

pub(crate) struct ReadableSegment {
    pub(crate) path: PathBuf,
    pub(crate) file: Arc<File>,
    pub(crate) records: Vec<StoredRecord>,
}

#[derive(Default)]
pub(crate) struct PublishedStreamState {
    pub(crate) highwater: Option<u64>,
    pub(crate) closed_pending_records: Option<u64>,
    pub(crate) pending: BTreeMap<u64, RecordPointer>,
    pub(crate) pending_payload_bytes: u64,
    pub(crate) evicted_records: u64,
    pub(crate) evicted_payload_bytes: u64,
}

impl PublishedStreamState {
    pub(crate) fn stats(&self) -> StreamStats {
        StreamStats {
            durable_known: self.highwater.is_some(),
            pending_records: self
                .closed_pending_records
                .unwrap_or_else(|| u64::try_from(self.pending.len()).unwrap_or(u64::MAX)),
            pending_payload_bytes: self.pending_payload_bytes,
            evicted_records: self.evicted_records,
            evicted_payload_bytes: self.evicted_payload_bytes,
        }
    }

    pub(crate) fn has_pending_after(&self, after_sequence: Option<u64>) -> bool {
        match after_sequence {
            None => !self.pending.is_empty(),
            Some(sequence) => self
                .pending
                .last_key_value()
                .is_some_and(|(&last, _)| last > sequence),
        }
    }
}

#[derive(Default)]
pub(crate) struct PublishedState {
    pub(crate) storage: StorageStats,
    pub(crate) commits: CommitStats,
    pub(crate) maintenance: MaintenanceStats,
    pub(crate) recovery: RecoveryStats,
    pub(crate) known_streams: Vec<StreamId>,
    pub(crate) segments: BTreeMap<u64, ReadableSegment>,
    pub(crate) streams: BTreeMap<StreamId, PublishedStreamState>,
}

pub(crate) struct ReadSegmentBatch {
    path: PathBuf,
    file: Arc<File>,
    records: Vec<StoredRecord>,
}

pub(crate) struct ReadPlan {
    root_id: RootId,
    batches: Vec<ReadSegmentBatch>,
}

impl ReadPlan {
    pub(crate) fn execute(self) -> Result<PendingSnapshot> {
        let total = self.batches.iter().map(|batch| batch.records.len()).sum();
        let mut records = Vec::with_capacity(total);
        for batch in &self.batches {
            records.extend(read_records_from_file(
                &batch.file,
                &batch.path,
                self.root_id,
                &batch.records,
            )?);
        }
        Ok(PendingSnapshot::new(records))
    }
}

impl PublishedState {
    pub(crate) fn close_files(&mut self) {
        self.segments.clear();
        for stream in self.streams.values_mut() {
            if stream.closed_pending_records.is_none() {
                stream.closed_pending_records =
                    Some(u64::try_from(stream.pending.len()).unwrap_or(u64::MAX));
            }
            stream.pending.clear();
        }
    }

    pub(crate) fn validate_cursor(
        &self,
        root_id: RootId,
        stream_id: StreamId,
        after: Option<RecordId>,
    ) -> Result<Option<u64>> {
        let Some(cursor) = after else {
            return Ok(None);
        };
        if cursor.root_id() != root_id || cursor.stream_id() != stream_id {
            return Err(Error::RecordIdScopeMismatch {
                id: cursor,
                expected_stream: stream_id,
            });
        }
        let highwater = self
            .streams
            .get(&stream_id)
            .and_then(|stream| stream.highwater);
        if highwater.is_none_or(|value| cursor.sequence() > value) {
            return Err(Error::UnknownRecordId { id: cursor });
        }
        Ok(Some(cursor.sequence()))
    }

    pub(crate) fn prepare_read(
        &self,
        root_id: RootId,
        stream_id: StreamId,
        after: Option<RecordId>,
        limits: ReadLimits,
        segments_directory: &Path,
    ) -> Result<Option<ReadPlan>> {
        if limits.max_records == 0 {
            return Err(Error::InvalidReadLimits);
        }
        let after_sequence = self.validate_cursor(root_id, stream_id, after)?;
        let Some(stream) = self.streams.get(&stream_id) else {
            return Ok(None);
        };
        let range = match after_sequence {
            Some(sequence) => stream
                .pending
                .range((Bound::Excluded(sequence), Bound::Unbounded)),
            None => stream.pending.range(..),
        };
        let mut batches = Vec::<ReadSegmentBatch>::new();
        let mut payload_bytes = 0_u64;
        for (sequence, pointer) in range.take(limits.max_records) {
            let segment = self.segments.get(&pointer.segment_id).ok_or_else(|| {
                Error::corruption(
                    segments_directory,
                    0,
                    "pending index points to missing segment",
                )
            })?;
            let record = segment
                .records
                .get(pointer.ordinal)
                .copied()
                .ok_or_else(|| {
                    Error::corruption(
                        &segment.path,
                        0,
                        "pending index points outside segment records",
                    )
                })?;
            let projected = payload_bytes
                .checked_add(record.payload_len)
                .ok_or_else(|| {
                    Error::corruption(
                        &segment.path,
                        record.descriptor_offset,
                        "read payload byte count overflow",
                    )
                })?;
            if projected > limits.max_bytes {
                if batches.is_empty() {
                    return Err(Error::ReadLimitTooSmall {
                        id: RecordId::from_parts(root_id, stream_id, *sequence),
                        required_bytes: record.payload_len,
                        max_bytes: limits.max_bytes,
                    });
                }
                break;
            }
            payload_bytes = projected;
            match batches.last_mut() {
                Some(last) if last.path == segment.path => last.records.push(record),
                _ => batches.push(ReadSegmentBatch {
                    path: segment.path.clone(),
                    file: segment.file.clone(),
                    records: vec![record],
                }),
            }
        }
        if batches.is_empty() {
            return Ok(None);
        }
        Ok(Some(ReadPlan { root_id, batches }))
    }
}

#[derive(Default)]
struct StreamState {
    highwater: Option<u64>,
    persisted_highwater: Option<u64>,
    // Used only for equality with the current active segment. Segment IDs are
    // never reused, so reclamation does not need to repair this marker.
    last_segment_id: Option<u64>,
}

pub(crate) struct Storage {
    config: Config,
    root_id: RootId,
    #[allow(dead_code)]
    lock: RootLock,
    segments_directory: PathBuf,
    manifest: Manifest,
    segments: BTreeMap<u64, Segment>,
    active_segment: Option<u64>,
    streams: BTreeMap<StreamId, StreamState>,
    published: Arc<RwLock<PublishedState>>,
    next_segment_id: u64,
    actual_file_bytes: u64,
    durable_streams: u64,
    pending_records: u64,
    pending_payload_bytes: u64,
    reclaimable_segments: u64,
    reclaimable_bytes: u64,
    commits: CommitStats,
    maintenance: MaintenanceStats,
    recovery: RecoveryStats,
    state_changed: bool,
    defer_stats_publication: bool,
}

impl Storage {
    pub(crate) fn open(config: Config) -> Result<Self> {
        Self::open_inner(config, true, true)
    }

    pub(crate) fn open_existing_for_ops_with_config(
        config: Config,
        validate_on_open: bool,
    ) -> Result<Self> {
        let root = &config.root;
        if !root.exists() {
            return Err(Error::io(
                "open storage root",
                root,
                DurabilityOutcome::NotApplicable,
                std::io::Error::new(std::io::ErrorKind::NotFound, "storage root does not exist"),
            ));
        }
        if !root.is_dir() {
            return Err(Error::invalid_config(format!(
                "root path is not a directory: {}",
                root.display()
            )));
        }
        if !has_any_camus_entry(root) {
            let root_file = root.join(ROOT_FILE);
            return Err(Error::io(
                "open file",
                &root_file,
                DurabilityOutcome::NotApplicable,
                std::io::Error::new(std::io::ErrorKind::NotFound, "ROOT file does not exist"),
            ));
        }
        Self::open_inner(config, false, validate_on_open)
    }

    fn open_inner(config: Config, allow_create: bool, validate_on_open: bool) -> Result<Self> {
        let started = Instant::now();
        config.validate()?;
        if allow_create {
            ensure_root_directory(&config.root)?;
        }
        let lock = acquire_lock(&config.root)?;
        let initialized_temporaries = initialize_or_validate_root(&config.root, allow_create)?;
        let root_path = config.root.join(ROOT_FILE);
        let root_bytes = read_complete_file(&root_path)?;
        let root = RootSuperblock::decode(&root_bytes)
            .map_err(|error| Error::corruption(&root_path, 0, error.to_string()))?;
        let segments_directory = ensure_segments_directory(&config.root)?;
        complete_empty_control_initialization(&config.root, root.root_id, &segments_directory)?;
        let root_temporaries = remove_root_temporaries(&config.root)?;

        let control = manifest::recover(&config.root, root.root_id)?;
        let mut storage = Self::recover_segments(
            config,
            root.root_id,
            lock,
            segments_directory,
            control,
            initialized_temporaries.saturating_add(root_temporaries),
        )?;
        storage.actual_file_bytes = storage.calculate_actual_file_bytes_from_disk()?;
        storage.recovery.elapsed = started.elapsed();
        if validate_on_open {
            storage.validate_capacity()?;
        }
        storage.sync_published_stats()?;
        storage.state_changed = false;
        Ok(storage)
    }

    pub(crate) fn ensure_within_configured_capacity(&self) -> Result<()> {
        self.validate_capacity()
    }

    #[cfg(debug_assertions)]
    pub(crate) fn current_bounded_weight(&self) -> Result<Option<u64>> {
        match self.config.capacity {
            Capacity::Unbounded => Ok(None),
            Capacity::Bounded { .. } => self
                .actual_file_bytes
                .checked_add(self.maintenance_headroom_bytes()?)
                .ok_or_else(|| Error::invalid_config("capacity accounting overflow"))
                .map(Some),
        }
    }

    pub(crate) const fn recovery(&self) -> RecoveryStats {
        self.recovery
    }

    pub(crate) fn stream_stats_snapshot(&self, stream_id: StreamId) -> StreamStats {
        self.published
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .streams
            .get(&stream_id)
            .map_or_else(StreamStats::default, PublishedStreamState::stats)
    }

    #[cfg(debug_assertions)]
    fn exact_checkpoint_bytes_current(&self) -> Result<u64> {
        let segments = self
            .segments
            .iter()
            .map(|(segment_id, segment)| {
                (
                    *segment_id,
                    CheckpointSegment {
                        lifecycle: segment
                            .footer
                            .map_or(SegmentLifecycle::Active, SegmentLifecycle::Sealed),
                        record_count: u64::try_from(segment.record_count())
                            .expect("segment record count fits u64"),
                        releases: ReleaseEncoding::from_flags(&segment.released),
                    },
                )
            })
            .collect();
        let stream_highwaters = self
            .streams
            .iter()
            .filter_map(|(stream_id, stream)| stream.highwater.map(|value| (*stream_id, value)))
            .collect();
        let checkpoint = checkpoint_from_state(
            self.root_id,
            self.manifest.last_seq,
            self.next_segment_id,
            stream_highwaters,
            segments,
        );
        let encoded = checkpoint.encode().map_err(|error| {
            Error::corruption(self.config.root.join(CHECKPOINT_FILE), 0, error.to_string())
        })?;
        u64::try_from(encoded.len()).map_err(|_| {
            Error::corruption(
                self.config.root.join(CHECKPOINT_FILE),
                0,
                "checkpoint length does not fit u64",
            )
        })
    }

    pub(crate) fn published(&self) -> Arc<RwLock<PublishedState>> {
        self.published.clone()
    }

    pub(crate) fn segments_directory(&self) -> &Path {
        &self.segments_directory
    }

    pub(crate) fn set_defer_stats_publication(&mut self, defer: bool) {
        self.defer_stats_publication = defer;
    }

    pub(crate) fn take_state_changed(&mut self) -> bool {
        std::mem::replace(&mut self.state_changed, false)
    }

    pub(crate) fn manifest_has_uncompacted_frames(&self) -> bool {
        self.manifest.file_len() > MANIFEST_LOG_HEADER_LEN
    }

    pub(crate) fn compact_manifest_for_capacity(&mut self) -> Result<bool> {
        if !self.manifest_has_uncompacted_frames() {
            return Ok(false);
        }
        let current_control_bytes = self.manifest.control_file_len()?;
        let projected_control_bytes = self
            .projected_checkpoint_bytes_current()?
            .checked_add(MANIFEST_LOG_HEADER_LEN)
            .ok_or_else(|| Error::invalid_config("control byte projection overflow"))?;
        if projected_control_bytes >= current_control_bytes {
            return Ok(false);
        }
        self.compact_manifest()?;
        self.sync_published_stats()?;
        Ok(true)
    }

    fn projected_checkpoint_bytes_current(&self) -> Result<u64> {
        let stream_count = u64::try_from(
            self.streams
                .values()
                .filter(|stream| stream.highwater.is_some())
                .count(),
        )
        .map_err(|_| Error::invalid_config("stream count does not fit u64"))?;
        let mut checkpoint = CHECKPOINT_HEADER_LEN
            .checked_add(24)
            .and_then(|bytes| bytes.checked_add(stream_count.checked_mul(16)?))
            .ok_or_else(|| Error::invalid_config("checkpoint projection overflow"))?;
        for segment in self.segments.values() {
            let records = u64::try_from(segment.record_count())
                .map_err(|_| Error::invalid_config("record count does not fit u64"))?;
            let bitmap_bytes = records
                .div_ceil(64)
                .checked_mul(8)
                .ok_or_else(|| Error::invalid_config("checkpoint bitmap projection overflow"))?;
            checkpoint = checkpoint
                .checked_add(72)
                .and_then(|bytes| bytes.checked_add(bitmap_bytes))
                .ok_or_else(|| Error::invalid_config("checkpoint projection overflow"))?;
        }
        Ok(checkpoint)
    }

    fn recover_segments(
        config: Config,
        root_id: RootId,
        lock: RootLock,
        segments_directory: PathBuf,
        mut control: ControlRecovery,
        removed_root_temporaries: u64,
    ) -> Result<Self> {
        let (disk_segments, completed_deletions, removed_segment_temporaries) =
            enumerate_segments(&segments_directory, root_id, &control)?;
        let mut segments = BTreeMap::new();
        let mut scanned_records = BTreeMap::new();
        let mut missing_seals = Vec::new();
        let mut active_candidates = Vec::new();

        for (segment_id, path) in disk_segments {
            let expected = control.live_segments.get(&segment_id);
            let allow_active_tail_repair = expected
                .is_none_or(|segment| matches!(segment.lifecycle, SegmentLifecycle::Active));
            let checkpoint_record_count =
                expected.and_then(|segment| segment.checkpoint_record_count);
            let (segment, records) = Segment::scan(
                path,
                root_id,
                segment_id,
                allow_active_tail_repair,
                checkpoint_record_count,
            )?;
            match (expected, segment.footer) {
                (Some(expected), Some(footer)) => match expected.lifecycle {
                    SegmentLifecycle::Sealed(authoritative) if authoritative == footer => {}
                    SegmentLifecycle::Sealed(_) => {
                        return Err(Error::corruption(
                            &segment.path,
                            segment.file_len - SEGMENT_FOOTER_LEN,
                            "segment footer contradicts manifest state",
                        ));
                    }
                    SegmentLifecycle::Active => missing_seals.push(footer),
                },
                (Some(expected), None) => match expected.lifecycle {
                    SegmentLifecycle::Active => active_candidates.push(segment_id),
                    SegmentLifecycle::Sealed(_) => {
                        return Err(Error::corruption(
                            &segment.path,
                            segment.file_len,
                            "manifest-sealed segment has no complete footer",
                        ));
                    }
                },
                (None, Some(footer)) => missing_seals.push(footer),
                (None, None) => active_candidates.push(segment_id),
            }
            segments.insert(segment_id, segment);
            scanned_records.insert(segment_id, records);
        }

        for segment_id in control.live_segments.keys() {
            if !segments.contains_key(segment_id) {
                return Err(Error::corruption(
                    segment_path(&segments_directory, *segment_id),
                    0,
                    "manifest-live segment is missing",
                ));
            }
        }
        if active_candidates.len() > 1 {
            return Err(Error::corruption(
                &segments_directory,
                0,
                "more than one physical segment is active",
            ));
        }
        let active_segment = active_candidates.first().copied();
        if active_segment.is_some()
            && segments.last_key_value().map(|(segment_id, _)| *segment_id) != active_segment
        {
            return Err(Error::corruption(
                &segments_directory,
                0,
                "active segment is not the greatest extant segment",
            ));
        }

        missing_seals.sort_by_key(|footer| footer.segment_id);
        for footer in &missing_seals {
            let body = ManifestBody::SegmentSealed(SegmentSealedBody {
                segment_id: footer.segment_id,
                segment_bytes: footer.segment_bytes,
                epoch_count: footer.epoch_count,
                segment_digest: footer.segment_digest,
            });
            control
                .manifest
                .append_group(&[body], DurabilityOutcome::Unknown)?;
            control
                .live_segments
                .entry(footer.segment_id)
                .and_modify(|segment| {
                    segment.lifecycle = SegmentLifecycle::Sealed(*footer);
                })
                .or_insert(manifest::ControlSegment {
                    lifecycle: SegmentLifecycle::Sealed(*footer),
                    checkpoint_sealed: false,
                    checkpoint_record_count: None,
                    checkpoint_releases: None,
                });
        }

        let recovery = RecoveryStats {
            manifest_frames_scanned: control.frames_scanned,
            segments_scanned: u64::try_from(segments.len()).unwrap_or(u64::MAX),
            epochs_scanned: segments.values().fold(0_u64, |total, segment| {
                total.saturating_add(u64::try_from(segment.epochs.len()).unwrap_or(u64::MAX))
            }),
            records_scanned: segments.values().fold(0_u64, |total, segment| {
                total.saturating_add(u64::try_from(segment.record_count()).unwrap_or(u64::MAX))
            }),
            repaired_active_tails: segments
                .values()
                .filter(|segment| segment.repaired_tail)
                .count()
                .try_into()
                .unwrap_or(u64::MAX),
            repaired_manifest_tails: u64::from(control.repaired_tail),
            completed_segment_seals: u64::try_from(missing_seals.len()).unwrap_or(u64::MAX),
            completed_segment_deletions: completed_deletions,
            removed_temporary_files: removed_root_temporaries
                .saturating_add(removed_segment_temporaries),
            elapsed: std::time::Duration::ZERO,
        };
        let mut storage = Self {
            config,
            root_id,
            lock,
            segments_directory,
            manifest: control.manifest,
            segments,
            active_segment,
            streams: BTreeMap::new(),
            published: Arc::new(RwLock::new(PublishedState::default())),
            next_segment_id: 0,
            actual_file_bytes: 0,
            durable_streams: 0,
            pending_records: 0,
            pending_payload_bytes: 0,
            reclaimable_segments: 0,
            reclaimable_bytes: 0,
            commits: CommitStats::default(),
            maintenance: MaintenanceStats::default(),
            recovery,
            state_changed: false,
            defer_stats_publication: false,
        };
        storage.rebuild_indexes(
            scanned_records,
            &control.checkpoint_stream_highwaters,
            &control.stream_highwaters,
            &control.live_segments,
            &control.removed_segments,
            &control.releases,
        )?;
        storage.next_segment_id = derive_next_segment_id(
            control.checkpoint_next_segment_id,
            storage.segments.keys().copied(),
            control.removed_segments.keys().copied(),
        )?;
        storage.refresh_recovered_aggregates()?;
        Ok(storage)
    }

    fn refresh_recovered_aggregates(&mut self) -> Result<()> {
        for segment in self.segments.values_mut() {
            segment.refresh_unreleased_records()?;
        }
        self.durable_streams = u64::try_from(
            self.streams
                .values()
                .filter(|stream| stream.highwater.is_some())
                .count(),
        )
        .map_err(|_| Error::invalid_config("stream count does not fit u64"))?;
        {
            let published = self
                .published
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.pending_records =
                published
                    .streams
                    .values()
                    .try_fold(0_u64, |total, stream| {
                        total
                            .checked_add(u64::try_from(stream.pending.len()).map_err(|_| {
                                Error::invalid_config("pending record count does not fit u64")
                            })?)
                            .ok_or_else(|| Error::invalid_config("pending record count overflow"))
                    })?;
            self.pending_payload_bytes =
                published
                    .streams
                    .values()
                    .try_fold(0_u64, |total, stream| {
                        total
                            .checked_add(stream.pending_payload_bytes)
                            .ok_or_else(|| {
                                Error::invalid_config("pending payload byte count overflow")
                            })
                    })?;
        }
        self.reclaimable_segments = 0;
        self.reclaimable_bytes = 0;
        for segment in self.segments.values() {
            if segment.footer.is_some() && segment.unreleased_records == 0 {
                self.reclaimable_segments = self.reclaimable_segments.saturating_add(1);
                self.reclaimable_bytes = self.reclaimable_bytes.saturating_add(segment.file_len);
            }
        }
        Ok(())
    }

    fn rebuild_indexes(
        &mut self,
        scanned_records: BTreeMap<u64, Vec<StoredRecord>>,
        checkpoint_stream_highwaters: &BTreeMap<StreamId, u64>,
        durable_stream_highwaters: &BTreeMap<StreamId, u64>,
        control_segments: &BTreeMap<u64, manifest::ControlSegment>,
        removed_segments: &BTreeMap<u64, SegmentRemovedBody>,
        releases: &[ReleaseBody],
    ) -> Result<()> {
        let (published_segments, published_streams, known_streams) = rebuild_recovered_indexes(
            &mut self.segments,
            &mut self.streams,
            scanned_records,
            self.manifest.path(),
            checkpoint_stream_highwaters,
            durable_stream_highwaters,
            control_segments,
            removed_segments,
            releases,
        )?;
        let mut published = self
            .published
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        published.segments = published_segments;
        published.streams = published_streams;
        published.known_streams = known_streams;
        Ok(())
    }

    pub(crate) fn append_group(&mut self, units: Vec<AppendUnit>) -> Result<Vec<Vec<RecordId>>> {
        if units.is_empty() {
            return Ok(Vec::new());
        }
        let unit_count = u64::try_from(units.len())
            .map_err(|_| Error::invalid_config("append unit count does not fit u64"))?;
        let appended_records =
            units.iter().try_fold(0_u64, |total, unit| {
                total
                    .checked_add(u64::try_from(unit.records.len()).map_err(|_| {
                        Error::invalid_config("append record count does not fit u64")
                    })?)
                    .ok_or_else(|| Error::invalid_config("append record count overflow"))
            })?;
        let mut next_sequences = self
            .streams
            .iter()
            .map(|(stream_id, stream)| (*stream_id, stream.highwater))
            .collect::<BTreeMap<_, _>>();
        let mut prepared = Vec::with_capacity(units.len());
        for unit in units {
            let first_sequence = match next_sequences.get(&unit.stream_id).copied().flatten() {
                Some(value) => value.checked_add(1).ok_or(Error::SequenceExhausted {
                    stream_id: unit.stream_id,
                })?,
                None => 0,
            };
            let epoch = PreparedEpoch::new(unit.stream_id, first_sequence, unit.records)?;
            if epoch.encoded_bytes > self.config.max_epoch_bytes {
                return Err(Error::EpochTooLarge {
                    encoded_bytes: epoch.encoded_bytes,
                    max_bytes: self.config.max_epoch_bytes,
                });
            }
            let count = u64::try_from(epoch.record_count())
                .map_err(|_| Error::invalid_config("append record count does not fit u64"))?;
            next_sequences.insert(
                unit.stream_id,
                Some(
                    first_sequence
                        .checked_add(count - 1)
                        .ok_or(Error::SequenceExhausted {
                            stream_id: unit.stream_id,
                        })?,
                ),
            );
            prepared.push(epoch);
        }

        let group_bytes = prepared.iter().try_fold(0_u64, |total, epoch| {
            total
                .checked_add(epoch.encoded_bytes)
                .ok_or_else(|| Error::invalid_config("append commit-group length overflow"))
        })?;
        let fresh_capacity = self
            .config
            .segment_bytes
            .checked_sub(SEGMENT_HEADER_LEN + SEGMENT_FOOTER_LEN)
            .expect("configuration validated segment bounds");
        if group_bytes > fresh_capacity {
            return Err(Error::Runtime {
                message: "reactor selected an append commit group larger than one segment"
                    .to_string(),
            });
        }
        if let Some(active) = self.active_segment {
            if self.active_expired()? {
                self.seal_active(SealReason::Age)?;
            } else if group_bytes > self.segment_epoch_capacity(active)? {
                self.seal_active(SealReason::Size)?;
            }
        }

        let (output, segment_id, start, appended, previous_segment_bytes, current_segment_bytes) =
            if let Some(active) = self.active_segment {
                let previous_segment_bytes = self.segments[&active].file_len;
                let start = self.segments[&active].record_count();
                let (appended, ids) = self
                    .segments
                    .get_mut(&active)
                    .expect("active segment exists")
                    .append(self.root_id, prepared)?;
                (
                    ids,
                    active,
                    start,
                    appended,
                    previous_segment_bytes,
                    self.segments[&active].file_len,
                )
            } else {
                let segment_id = self.allocate_segment_id()?;
                let created_at = unix_millis()?;
                let (segment, appended, ids) = Segment::create(
                    &self.segments_directory,
                    self.root_id,
                    segment_id,
                    created_at,
                    prepared,
                )?;
                let current_segment_bytes = segment.file_len;
                self.segments.insert(segment_id, segment);
                self.active_segment = Some(segment_id);
                (ids, segment_id, 0, appended, 0, current_segment_bytes)
            };
        self.replace_actual_file_bytes(previous_segment_bytes, current_segment_bytes)?;
        self.commits.append_groups = self.commits.append_groups.saturating_add(1);
        self.commits.append_units = self.commits.append_units.saturating_add(unit_count);
        self.commits.append_records = self.commits.append_records.saturating_add(appended_records);
        self.commits.append_encoded_bytes = self
            .commits
            .append_encoded_bytes
            .saturating_add(group_bytes);
        self.commits.max_append_units = self.commits.max_append_units.max(unit_count);
        self.commits.max_append_encoded_bytes =
            self.commits.max_append_encoded_bytes.max(group_bytes);
        self.index_durable_records(segment_id, start, appended)?;
        self.sync_published_stats()?;
        Ok(output)
    }

    fn allocate_segment_id(&mut self) -> Result<u64> {
        if self.next_segment_id == u64::MAX {
            return Err(Error::SegmentIdExhausted);
        }
        let id = self.next_segment_id;
        self.next_segment_id = id.saturating_add(1);
        Ok(id)
    }

    fn segment_epoch_capacity(&self, segment_id: u64) -> Result<u64> {
        let segment = &self.segments[&segment_id];
        Ok(self
            .config
            .segment_bytes
            .saturating_sub(segment.file_len)
            .saturating_sub(SEGMENT_FOOTER_LEN))
    }

    fn active_expired(&self) -> Result<bool> {
        let Some(max_age) = self.config.max_segment_age else {
            return Ok(false);
        };
        let Some(active) = self.active_segment else {
            return Ok(false);
        };
        let now = unix_millis()?;
        let age = u64::try_from(max_age.as_millis())
            .map_err(|_| Error::invalid_config("segment age does not fit u64"))?;
        Ok(now.saturating_sub(self.segments[&active].header.created_at_unix_millis) >= age)
    }

    fn index_durable_records(
        &mut self,
        segment_id: u64,
        start: usize,
        records: Vec<StoredRecord>,
    ) -> Result<()> {
        let path = self.segments[&segment_id].path.clone();
        let file = self.segments[&segment_id].file.clone();
        let mut published = self
            .published
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for (relative, record) in records.iter().copied().enumerate() {
            let ordinal = start
                .checked_add(relative)
                .ok_or_else(|| Error::corruption(&path, 0, "record ordinal overflow"))?;
            let stream = self.streams.entry(record.stream_id).or_default();
            let became_durable = stream.highwater.is_none();
            let expected = stream.highwater.map_or(0, |value| value.saturating_add(1));
            if stream.highwater == Some(u64::MAX) || record.sequence != expected {
                return Err(Error::corruption(
                    &path,
                    record.descriptor_offset,
                    "durable append produced a noncontiguous stream sequence",
                ));
            }
            stream.highwater = Some(record.sequence);
            stream.last_segment_id = Some(segment_id);
            let pub_stream = published.streams.entry(record.stream_id).or_default();
            pub_stream.highwater = Some(record.sequence);
            pub_stream.pending.insert(
                record.sequence,
                RecordPointer {
                    segment_id,
                    ordinal,
                },
            );
            pub_stream.pending_payload_bytes = pub_stream
                .pending_payload_bytes
                .checked_add(record.payload_len)
                .ok_or_else(|| Error::corruption(&path, 0, "pending payload bytes overflow"))?;
            if became_durable {
                self.durable_streams = self.durable_streams.saturating_add(1);
                if let Err(index) = published.known_streams.binary_search(&record.stream_id) {
                    published.known_streams.insert(index, record.stream_id);
                }
            }
            self.pending_records = self.pending_records.saturating_add(1);
            self.pending_payload_bytes = self
                .pending_payload_bytes
                .checked_add(record.payload_len)
                .ok_or_else(|| {
                    Error::corruption(&path, 0, "root pending payload bytes overflow")
                })?;
        }
        published
            .segments
            .entry(segment_id)
            .and_modify(|segment| segment.records.extend_from_slice(&records))
            .or_insert(ReadableSegment {
                path,
                file,
                records,
            });
        Ok(())
    }

    pub(crate) fn sync_published_stats(&mut self) -> Result<()> {
        if self.defer_stats_publication {
            return Ok(());
        }
        self.flush_published_stats()
    }

    pub(crate) fn flush_published_stats(&mut self) -> Result<()> {
        let storage_stats = self.storage_stats()?;
        let mut published = self
            .published
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if published.storage != storage_stats
            || published.commits != self.commits
            || published.maintenance != self.maintenance
            || published.recovery != self.recovery
        {
            self.state_changed = true;
        }
        published.storage = storage_stats;
        published.commits = self.commits;
        published.maintenance = self.maintenance;
        published.recovery = self.recovery;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn read(
        &self,
        stream_id: StreamId,
        limits: ReadLimits,
    ) -> Result<Option<PendingSnapshot>> {
        self.read_after(stream_id, None, limits)
    }

    #[cfg(test)]
    pub(crate) fn read_after(
        &self,
        stream_id: StreamId,
        after: Option<RecordId>,
        limits: ReadLimits,
    ) -> Result<Option<PendingSnapshot>> {
        let plan = self
            .published
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .prepare_read(
                self.root_id,
                stream_id,
                after,
                limits,
                &self.segments_directory,
            )?;
        plan.map(ReadPlan::execute).transpose()
    }

    pub(crate) fn release_group(&mut self, units: Vec<ReleaseUnit>) -> Result<()> {
        let mut scheduled = BTreeSet::new();
        let mut bodies = Vec::new();
        let mut applications = Vec::new();
        let mut release_units = 0_u64;
        let mut release_records = 0_u64;
        let mut release_encoded_bytes = 0_u64;
        {
            let published = self
                .published
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for unit in units {
                self.validate_release(&unit)?;
                let stream = published.streams.get(&unit.stream_id);
                let mut sequences = unit
                    .ids
                    .iter()
                    .map(|id| id.sequence())
                    .filter(|sequence| {
                        stream.is_some_and(|state| state.pending.contains_key(sequence))
                            && scheduled.insert((unit.stream_id, *sequence))
                    })
                    .collect::<Vec<_>>();
                sequences.sort_unstable();
                sequences.dedup();
                if sequences.is_empty() {
                    continue;
                }
                let ranges = coalesce_sequences(&sequences);
                release_units = release_units.saturating_add(1);
                release_records = release_records
                    .saturating_add(u64::try_from(sequences.len()).unwrap_or(u64::MAX));
                let range_count = u64::try_from(ranges.len())
                    .map_err(|_| Error::invalid_config("release range count does not fit u64"))?;
                let frame_bytes = MANIFEST_FRAME_HEADER_LEN
                    .checked_add(24)
                    .and_then(|bytes| bytes.checked_add(range_count.checked_mul(16)?))
                    .ok_or_else(|| Error::invalid_config("release frame byte count overflow"))?;
                release_encoded_bytes = release_encoded_bytes.saturating_add(frame_bytes);
                bodies.push(ManifestBody::Release(ReleaseBody {
                    stream_id: unit.stream_id,
                    ranges,
                }));
                applications.push((unit.stream_id, sequences));
            }
        }
        if bodies.is_empty() {
            return Ok(());
        }
        self.append_manifest_group(&bodies, DurabilityOutcome::Unknown)?;
        #[cfg(test)]
        crate::test_crash::hit("release.after_manifest_sync");
        self.commits.release_groups = self.commits.release_groups.saturating_add(1);
        self.commits.release_units = self.commits.release_units.saturating_add(release_units);
        self.commits.release_records = self.commits.release_records.saturating_add(release_records);
        self.commits.release_encoded_bytes = self
            .commits
            .release_encoded_bytes
            .saturating_add(release_encoded_bytes);
        self.commits.max_release_units = self.commits.max_release_units.max(release_units);
        self.commits.max_release_encoded_bytes = self
            .commits
            .max_release_encoded_bytes
            .max(release_encoded_bytes);
        self.apply_pending_removals(&applications, false);
        self.maybe_compact_manifest()?;
        self.sync_published_stats()?;
        Ok(())
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) fn plan_ops_maintenance(
        &self,
        purge: Option<(StreamId, Option<u64>, Option<u64>)>,
        run_reclaim: bool,
        compact_mode: crate::ops::CompactMode,
    ) -> Result<OpsPlan> {
        #[derive(Clone)]
        struct SelectedPurgeRecord {
            sequence: u64,
            pointer: RecordPointer,
            payload_len: u64,
            encoded_bytes: u64,
        }

        #[derive(Clone)]
        enum PlanStep {
            ReleaseBatch {
                stream_id: StreamId,
                sequences: Vec<u64>,
                ranges: Vec<SequenceRange>,
                pointers: Vec<RecordPointer>,
                payload_bytes: u64,
                encoded_bytes: u64,
                frame_bytes: u64,
            },
            RemoveSegment {
                segment_id: u64,
                sealing_active: bool,
                purged_records: u64,
                purged_payload_bytes: u64,
                purged_encoded_bytes: u64,
            },
        }

        impl PlanStep {
            fn to_exec_action(&self) -> OpsExecAction {
                match self {
                    Self::ReleaseBatch {
                        stream_id,
                        sequences,
                        ranges,
                        payload_bytes,
                        encoded_bytes,
                        ..
                    } => OpsExecAction::ReleaseBatch {
                        stream_id: *stream_id,
                        sequences: sequences.clone(),
                        ranges: ranges.clone(),
                        payload_bytes: *payload_bytes,
                        encoded_bytes: *encoded_bytes,
                    },
                    Self::RemoveSegment {
                        segment_id,
                        sealing_active,
                        purged_records,
                        purged_payload_bytes,
                        purged_encoded_bytes,
                    } => OpsExecAction::RemoveSegment {
                        segment_id: *segment_id,
                        sealing_active: *sealing_active,
                        purged_records: *purged_records,
                        purged_payload_bytes: *purged_payload_bytes,
                        purged_encoded_bytes: *purged_encoded_bytes,
                    },
                }
            }
        }

        struct SimSegment {
            file_len: u64,
            record_count: u64,
            released: Vec<bool>,
            released_count: u64,
            range_count: u64,
            stream_max_sequences: BTreeMap<StreamId, u64>,
        }

        impl SimSegment {
            fn from_segment(seg: &Segment) -> Result<Self> {
                let record_count = u64::try_from(seg.record_count())
                    .map_err(|_| Error::invalid_config("record count does not fit u64"))?;
                let mut released_count = 0_u64;
                let mut range_count = 0_u64;
                let mut prev = false;
                for &flag in &seg.released {
                    if flag {
                        released_count += 1;
                        if !prev {
                            range_count += 1;
                        }
                    }
                    prev = flag;
                }
                Ok(Self {
                    file_len: seg.file_len,
                    record_count,
                    released: seg.released.clone(),
                    released_count,
                    range_count,
                    stream_max_sequences: seg.stream_max_sequences.clone(),
                })
            }

            fn mark_released(&mut self, ordinal: usize) {
                if ordinal >= self.released.len() || self.released[ordinal] {
                    return;
                }
                let left = ordinal > 0 && self.released[ordinal - 1];
                let right = ordinal + 1 < self.released.len() && self.released[ordinal + 1];
                self.released[ordinal] = true;
                self.released_count += 1;
                match (left, right) {
                    (false, false) => self.range_count += 1,
                    (true, true) => self.range_count -= 1,
                    (true, false) | (false, true) => {}
                }
            }

            fn release_encoding_bytes(&self) -> Result<u64> {
                if self.released_count == 0 {
                    return Ok(0);
                }
                let range_bytes = self
                    .range_count
                    .checked_mul(16)
                    .ok_or_else(|| Error::invalid_config("checkpoint range projection overflow"))?;
                let bitmap_bytes =
                    self.record_count
                        .div_ceil(64)
                        .checked_mul(8)
                        .ok_or_else(|| {
                            Error::invalid_config("checkpoint bitmap projection overflow")
                        })?;
                Ok(range_bytes.min(bitmap_bytes))
            }
        }

        #[derive(Clone, Copy)]
        struct TopologySnapshot {
            segment_bytes: u64,
            headroom_bytes: u64,
            exact_chk_bytes: u64,
            segments_empty: bool,
        }

        #[derive(Clone, Copy)]
        enum StepMeta {
            Release { frame_bytes: u64 },
            RemoveSealed { removal_frame_uncompacted: u64 },
            RemoveActive { removal_frame_uncompacted: u64 },
        }

        #[derive(Clone, Copy)]
        struct CompactSimState {
            chk_bytes: u64,
            log_bytes: u64,
            has_compacted: bool,
        }

        let flush_releases = |stream_id: StreamId,
                              pending: &mut Vec<SelectedPurgeRecord>,
                              out: &mut Vec<PlanStep>|
         -> Result<()> {
            if pending.is_empty() {
                return Ok(());
            }
            for chunk in pending.chunks(self.config.max_release_records) {
                let sequences = chunk.iter().map(|rec| rec.sequence).collect::<Vec<_>>();
                let ranges = coalesce_sequences(&sequences);
                let range_bytes = u64::try_from(ranges.len())
                    .map_err(|_| Error::invalid_config("range count does not fit u64"))?
                    .checked_mul(16)
                    .ok_or_else(|| Error::invalid_config("release frame projection overflow"))?;
                let frame_bytes = MANIFEST_FRAME_HEADER_LEN
                    .checked_add(24)
                    .and_then(|bytes| bytes.checked_add(range_bytes))
                    .ok_or_else(|| Error::invalid_config("release frame projection overflow"))?;
                let pointers = chunk.iter().map(|rec| rec.pointer).collect::<Vec<_>>();
                let payload_bytes = chunk
                    .iter()
                    .fold(0_u64, |acc, rec| acc.saturating_add(rec.payload_len));
                let encoded_bytes = chunk
                    .iter()
                    .fold(0_u64, |acc, rec| acc.saturating_add(rec.encoded_bytes));
                out.push(PlanStep::ReleaseBatch {
                    stream_id,
                    sequences,
                    ranges,
                    pointers,
                    payload_bytes,
                    encoded_bytes,
                    frame_bytes,
                });
            }
            pending.clear();
            Ok(())
        };

        let mut selected_by_segment = BTreeMap::<u64, Vec<SelectedPurgeRecord>>::new();
        if let Some((stream_id, max_records, min_encoded_bytes)) = purge {
            let published = self
                .published
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(stream) = published.streams.get(&stream_id) {
                if let Some(record_cap) = max_records {
                    if record_cap > 0 {
                        let take_n = usize::try_from(record_cap).unwrap_or(usize::MAX);
                        for (&sequence, &pointer) in stream.pending.iter().take(take_n) {
                            let seg =
                                published.segments.get(&pointer.segment_id).ok_or_else(|| {
                                    Error::corruption(
                                        &self.segments_directory,
                                        0,
                                        "pending index points to missing segment",
                                    )
                                })?;
                            let rec =
                                seg.records.get(pointer.ordinal).copied().ok_or_else(|| {
                                    Error::corruption(
                                        &seg.path,
                                        0,
                                        "pending index points outside segment records",
                                    )
                                })?;
                            let encoded_bytes = rec.encoded_bytes(&seg.path)?;
                            selected_by_segment
                                .entry(pointer.segment_id)
                                .or_default()
                                .push(SelectedPurgeRecord {
                                    sequence,
                                    pointer,
                                    payload_len: rec.payload_len,
                                    encoded_bytes,
                                });
                        }
                    }
                } else if let Some(target_bytes) = min_encoded_bytes {
                    if target_bytes > 0 {
                        let mut accumulated = 0_u64;
                        for (&sequence, &pointer) in &stream.pending {
                            let seg =
                                published.segments.get(&pointer.segment_id).ok_or_else(|| {
                                    Error::corruption(
                                        &self.segments_directory,
                                        0,
                                        "pending index points to missing segment",
                                    )
                                })?;
                            let rec =
                                seg.records.get(pointer.ordinal).copied().ok_or_else(|| {
                                    Error::corruption(
                                        &seg.path,
                                        0,
                                        "pending index points outside segment records",
                                    )
                                })?;
                            let encoded_bytes = rec.encoded_bytes(&seg.path)?;
                            accumulated = accumulated.saturating_add(encoded_bytes);
                            selected_by_segment
                                .entry(pointer.segment_id)
                                .or_default()
                                .push(SelectedPurgeRecord {
                                    sequence,
                                    pointer,
                                    payload_len: rec.payload_len,
                                    encoded_bytes,
                                });
                            if accumulated >= target_bytes {
                                break;
                            }
                        }
                    }
                }
            }
        }

        let mut base_steps = Vec::<PlanStep>::new();
        if run_reclaim {
            for (&seg_id, seg) in &self.segments {
                if seg.footer.is_some() && seg.unreleased_records == 0 {
                    base_steps.push(PlanStep::RemoveSegment {
                        segment_id: seg_id,
                        sealing_active: false,
                        purged_records: 0,
                        purged_payload_bytes: 0,
                        purged_encoded_bytes: 0,
                    });
                }
            }
        }
        if let Some((stream_id, _, _)) = purge {
            let mut pending_releases = Vec::<SelectedPurgeRecord>::new();
            for (seg_id, group) in selected_by_segment {
                let seg = &self.segments[&seg_id];
                let group_records = u64::try_from(group.len()).unwrap_or(u64::MAX);
                if run_reclaim && group_records == seg.unreleased_records {
                    flush_releases(stream_id, &mut pending_releases, &mut base_steps)?;
                    let purged_payload_bytes = group
                        .iter()
                        .fold(0_u64, |acc, rec| acc.saturating_add(rec.payload_len));
                    let purged_encoded_bytes = group
                        .iter()
                        .fold(0_u64, |acc, rec| acc.saturating_add(rec.encoded_bytes));
                    base_steps.push(PlanStep::RemoveSegment {
                        segment_id: seg_id,
                        sealing_active: seg.footer.is_none(),
                        purged_records: group_records,
                        purged_payload_bytes,
                        purged_encoded_bytes,
                    });
                } else {
                    pending_releases.extend(group);
                }
            }
            flush_releases(stream_id, &mut pending_releases, &mut base_steps)?;
        }
        if run_reclaim {
            if let Some(active_id) = self.active_segment {
                if self.segments[&active_id].unreleased_records == 0 {
                    base_steps.push(PlanStep::RemoveSegment {
                        segment_id: active_id,
                        sealing_active: true,
                        purged_records: 0,
                        purged_payload_bytes: 0,
                        purged_encoded_bytes: 0,
                    });
                }
            }
        }

        let all_stream_count = u64::try_from(self.streams.len())
            .map_err(|_| Error::invalid_config("stream count does not fit u64"))?;
        let durable_stream_count = u64::try_from(
            self.streams
                .values()
                .filter(|stream| stream.highwater.is_some())
                .count(),
        )
        .map_err(|_| Error::invalid_config("stream count does not fit u64"))?;

        let compute_snapshot = |sim_segments: &BTreeMap<u64, SimSegment>,
                                sim_active: Option<u64>|
         -> Result<TopologySnapshot> {
            let mut checkpoint_reserve = CHECKPOINT_HEADER_LEN
                .checked_add(24)
                .and_then(|bytes| bytes.checked_add(all_stream_count.checked_mul(16)?))
                .ok_or_else(|| Error::invalid_config("checkpoint reserve overflow"))?;
            let mut exact_chk_bytes = CHECKPOINT_HEADER_LEN
                .checked_add(24)
                .and_then(|bytes| bytes.checked_add(durable_stream_count.checked_mul(16)?))
                .ok_or_else(|| Error::invalid_config("checkpoint projection overflow"))?;
            let mut largest_segment_streams = 0_u64;
            let mut segment_bytes = 0_u64;

            for seg in sim_segments.values() {
                let bitmap_bytes = seg
                    .record_count
                    .div_ceil(64)
                    .checked_mul(8)
                    .ok_or_else(|| Error::invalid_config("checkpoint bitmap reserve overflow"))?;
                checkpoint_reserve = checkpoint_reserve
                    .checked_add(72)
                    .and_then(|bytes| bytes.checked_add(bitmap_bytes))
                    .ok_or_else(|| Error::invalid_config("checkpoint reserve overflow"))?;
                let enc_bytes = seg.release_encoding_bytes()?;
                exact_chk_bytes = exact_chk_bytes
                    .checked_add(72)
                    .and_then(|bytes| bytes.checked_add(enc_bytes))
                    .ok_or_else(|| Error::invalid_config("checkpoint projection overflow"))?;
                largest_segment_streams = largest_segment_streams.max(
                    u64::try_from(seg.stream_max_sequences.len())
                        .map_err(|_| Error::invalid_config("segment stream count overflow"))?,
                );
                segment_bytes = segment_bytes
                    .checked_add(seg.file_len)
                    .ok_or_else(|| Error::invalid_config("segment byte projection overflow"))?;
            }

            let manifest_reserve = self.largest_manifest_group(largest_segment_streams)?;
            let headroom_bytes = checkpoint_reserve
                .checked_add(manifest_reserve)
                .and_then(|bytes| {
                    bytes.checked_add(if sim_active.is_some() {
                        SEGMENT_FOOTER_LEN
                    } else {
                        0
                    })
                })
                .ok_or_else(|| Error::invalid_config("maintenance headroom overflow"))?;

            Ok(TopologySnapshot {
                segment_bytes,
                headroom_bytes,
                exact_chk_bytes,
                segments_empty: sim_segments.is_empty(),
            })
        };

        let mut sim_segments = BTreeMap::new();
        for (&seg_id, seg) in &self.segments {
            sim_segments.insert(seg_id, SimSegment::from_segment(seg)?);
        }
        let mut sim_active = self.active_segment;
        let mut sim_persisted_hw = self
            .streams
            .iter()
            .filter_map(|(id, state)| state.persisted_highwater.map(|hw| (*id, hw)))
            .collect::<BTreeMap<_, _>>();

        let step_count = base_steps.len();
        let mut snapshots = Vec::with_capacity(step_count + 1);
        let mut step_metas = Vec::with_capacity(step_count);
        snapshots.push(compute_snapshot(&sim_segments, sim_active)?);

        for step in &base_steps {
            match step {
                PlanStep::ReleaseBatch {
                    pointers,
                    frame_bytes,
                    ..
                } => {
                    for ptr in pointers {
                        if let Some(seg) = sim_segments.get_mut(&ptr.segment_id) {
                            seg.mark_released(ptr.ordinal);
                        }
                    }
                    step_metas.push(StepMeta::Release {
                        frame_bytes: *frame_bytes,
                    });
                }
                PlanStep::RemoveSegment {
                    segment_id,
                    sealing_active,
                    ..
                } => {
                    let seg = &sim_segments[segment_id];
                    let mut advancing = 0_u64;
                    for (&s_id, &seq) in &seg.stream_max_sequences {
                        if sim_persisted_hw.get(&s_id).is_none_or(|&cur| seq > cur) {
                            sim_persisted_hw.insert(s_id, seq);
                            advancing += 1;
                        }
                    }
                    let removal_frame_uncompacted = 64_u64
                        .checked_add(advancing.checked_mul(16).ok_or_else(|| {
                            Error::invalid_config("removal frame projection overflow")
                        })?)
                        .ok_or_else(|| {
                            Error::invalid_config("removal frame projection overflow")
                        })?;
                    if *sealing_active {
                        sim_active = None;
                        step_metas.push(StepMeta::RemoveActive {
                            removal_frame_uncompacted,
                        });
                    } else {
                        step_metas.push(StepMeta::RemoveSealed {
                            removal_frame_uncompacted,
                        });
                    }
                    sim_segments.remove(segment_id);
                }
            }
            snapshots.push(compute_snapshot(&sim_segments, sim_active)?);
        }

        let removes_any_segment = base_steps
            .iter()
            .any(|step| matches!(step, PlanStep::RemoveSegment { .. }));

        let initial_log_bytes = self.manifest.file_len();
        let initial_chk_bytes = self
            .manifest
            .control_file_len()?
            .checked_sub(initial_log_bytes)
            .ok_or_else(|| Error::corruption(&self.config.root, 0, "control byte underflow"))?;
        let initial_state = CompactSimState {
            chk_bytes: initial_chk_bytes,
            log_bytes: initial_log_bytes,
            has_compacted: false,
        };

        let actual_at = |idx: usize, state: CompactSimState| -> Result<u64> {
            ROOT_SUPERBLOCK_LEN
                .checked_add(state.chk_bytes)
                .and_then(|bytes| bytes.checked_add(state.log_bytes))
                .and_then(|bytes| bytes.checked_add(snapshots[idx].segment_bytes))
                .ok_or_else(|| Error::invalid_config("root byte projection overflow"))
        };

        let reopen_at = |idx: usize, state: CompactSimState| -> Result<u64> {
            actual_at(idx, state)?
                .checked_add(snapshots[idx].headroom_bytes)
                .ok_or_else(|| Error::invalid_config("capacity projection overflow"))
        };

        let apply_compact =
            |idx: usize, state: CompactSimState| -> Result<(CompactSimState, u64)> {
                let pre_actual = actual_at(idx, state)?;
                let snap = snapshots[idx];
                let new_chk = snap.exact_chk_bytes;
                let exec_chk_tmp = pre_actual
                    .checked_add(new_chk)
                    .ok_or_else(|| Error::invalid_config("capacity projection overflow"))?;
                let mid_actual = ROOT_SUPERBLOCK_LEN
                    .checked_add(new_chk)
                    .and_then(|bytes| bytes.checked_add(state.log_bytes))
                    .and_then(|bytes| bytes.checked_add(snap.segment_bytes))
                    .ok_or_else(|| Error::invalid_config("capacity projection overflow"))?;
                let mid_reopen = mid_actual
                    .checked_add(snap.headroom_bytes)
                    .ok_or_else(|| Error::invalid_config("capacity projection overflow"))?;
                let exec_log_tmp = mid_actual
                    .checked_add(MANIFEST_LOG_HEADER_LEN)
                    .ok_or_else(|| Error::invalid_config("capacity projection overflow"))?;
                let next_state = CompactSimState {
                    chk_bytes: new_chk,
                    log_bytes: MANIFEST_LOG_HEADER_LEN,
                    has_compacted: true,
                };
                let post_reopen = reopen_at(idx, next_state)?;
                Ok((
                    next_state,
                    exec_chk_tmp
                        .max(mid_reopen)
                        .max(exec_log_tmp)
                        .max(post_reopen),
                ))
            };

        let apply_step = |idx: usize, state: CompactSimState| -> Result<(CompactSimState, u64)> {
            let pre_actual = actual_at(idx, state)?;
            match step_metas[idx] {
                StepMeta::Release { frame_bytes } => {
                    let next_state = CompactSimState {
                        chk_bytes: state.chk_bytes,
                        log_bytes: state
                            .log_bytes
                            .checked_add(frame_bytes)
                            .ok_or_else(|| Error::invalid_config("control byte overflow"))?,
                        has_compacted: state.has_compacted,
                    };
                    let exec_disk = pre_actual
                        .checked_add(frame_bytes)
                        .ok_or_else(|| Error::invalid_config("capacity projection overflow"))?;
                    let post_reopen = reopen_at(idx + 1, next_state)?;
                    Ok((next_state, exec_disk.max(post_reopen)))
                }
                StepMeta::RemoveSealed {
                    removal_frame_uncompacted,
                } => {
                    let rf = if state.has_compacted {
                        64
                    } else {
                        removal_frame_uncompacted
                    };
                    let exec_before_unlink = pre_actual
                        .checked_add(rf)
                        .ok_or_else(|| Error::invalid_config("capacity projection overflow"))?;
                    let next_state = CompactSimState {
                        chk_bytes: state.chk_bytes,
                        log_bytes: state
                            .log_bytes
                            .checked_add(rf)
                            .ok_or_else(|| Error::invalid_config("control byte overflow"))?,
                        has_compacted: state.has_compacted,
                    };
                    let post_reopen = reopen_at(idx + 1, next_state)?;
                    Ok((next_state, exec_before_unlink.max(post_reopen)))
                }
                StepMeta::RemoveActive {
                    removal_frame_uncompacted,
                } => {
                    let pre_reopen = reopen_at(idx, state)?;
                    let sealed_live_reopen = pre_reopen
                        .checked_add(80)
                        .ok_or_else(|| Error::invalid_config("capacity projection overflow"))?;
                    let rf = if state.has_compacted {
                        64
                    } else {
                        removal_frame_uncompacted
                    };
                    let exec_before_unlink = pre_actual
                        .checked_add(SEGMENT_FOOTER_LEN)
                        .and_then(|bytes| bytes.checked_add(80))
                        .and_then(|bytes| bytes.checked_add(rf))
                        .ok_or_else(|| Error::invalid_config("capacity projection overflow"))?;
                    let next_state = CompactSimState {
                        chk_bytes: state.chk_bytes,
                        log_bytes: state
                            .log_bytes
                            .checked_add(80)
                            .and_then(|bytes| bytes.checked_add(rf))
                            .ok_or_else(|| Error::invalid_config("control byte overflow"))?,
                        has_compacted: state.has_compacted,
                    };
                    let post_reopen = reopen_at(idx + 1, next_state)?;
                    Ok((
                        next_state,
                        exec_before_unlink.max(sealed_live_reopen).max(post_reopen),
                    ))
                }
            }
        };

        let finish_plan = |state: CompactSimState,
                           out_steps: Option<&mut Vec<OpsExecStep>>,
                           budget: Option<u64>|
         -> Result<Option<(CompactSimState, u64)>> {
            let must_compact = (removes_any_segment
                && snapshots[step_count].segments_empty
                && state.log_bytes > MANIFEST_LOG_HEADER_LEN)
                || (matches!(compact_mode, crate::ops::CompactMode::Force)
                    && state.log_bytes > MANIFEST_LOG_HEADER_LEN);

            if must_compact {
                let (compacted, c_peak) = apply_compact(step_count, state)?;
                if budget.is_some_and(|limit| c_peak > limit) {
                    return Ok(None);
                }
                if let Some(steps) = out_steps {
                    #[cfg(debug_assertions)]
                    let expected_actual_bytes = actual_at(step_count, compacted)?;
                    steps.push(OpsExecStep {
                        action: OpsExecAction::CompactManifest {
                            #[cfg(debug_assertions)]
                            expected_chk_bytes: compacted.chk_bytes,
                        },
                        #[cfg(debug_assertions)]
                        expected_actual_bytes,
                        #[cfg(debug_assertions)]
                        expected_log_bytes: compacted.log_bytes,
                    });
                }
                return Ok(Some((compacted, c_peak)));
            }

            if matches!(compact_mode, crate::ops::CompactMode::ShrinkOnly)
                && state.log_bytes > MANIFEST_LOG_HEADER_LEN
            {
                let current_ctrl = state
                    .chk_bytes
                    .checked_add(state.log_bytes)
                    .ok_or_else(|| Error::invalid_config("control byte overflow"))?;
                let compacted_ctrl = snapshots[step_count]
                    .exact_chk_bytes
                    .checked_add(MANIFEST_LOG_HEADER_LEN)
                    .ok_or_else(|| Error::invalid_config("control byte overflow"))?;
                if compacted_ctrl <= current_ctrl {
                    let (compacted, c_peak) = apply_compact(step_count, state)?;
                    match budget {
                        Some(limit) => {
                            if c_peak <= limit {
                                if let Some(steps) = out_steps {
                                    #[cfg(debug_assertions)]
                                    let expected_actual_bytes = actual_at(step_count, compacted)?;
                                    steps.push(OpsExecStep {
                                        action: OpsExecAction::CompactManifest {
                                            #[cfg(debug_assertions)]
                                            expected_chk_bytes: compacted.chk_bytes,
                                        },
                                        #[cfg(debug_assertions)]
                                        expected_actual_bytes,
                                        #[cfg(debug_assertions)]
                                        expected_log_bytes: compacted.log_bytes,
                                    });
                                }
                                return Ok(Some((compacted, c_peak)));
                            }
                        }
                        None => {
                            if out_steps.is_some() {
                                if let Some(steps) = out_steps {
                                    #[cfg(debug_assertions)]
                                    let expected_actual_bytes = actual_at(step_count, compacted)?;
                                    steps.push(OpsExecStep {
                                        action: OpsExecAction::CompactManifest {
                                            #[cfg(debug_assertions)]
                                            expected_chk_bytes: compacted.chk_bytes,
                                        },
                                        #[cfg(debug_assertions)]
                                        expected_actual_bytes,
                                        #[cfg(debug_assertions)]
                                        expected_log_bytes: compacted.log_bytes,
                                    });
                                }
                                return Ok(Some((compacted, c_peak)));
                            }
                            let uncompacted_reopen = reopen_at(step_count, state)?;
                            if c_peak <= uncompacted_reopen {
                                return Ok(Some((compacted, c_peak)));
                            }
                            return Ok(Some((state, uncompacted_reopen)));
                        }
                    }
                }
            }

            let final_reopen = reopen_at(step_count, state)?;
            if budget.is_some_and(|limit| final_reopen > limit) {
                return Ok(None);
            }
            Ok(Some((state, final_reopen)))
        };

        let Capacity::Bounded { total_bytes, .. } = self.config.capacity else {
            let mut state = initial_state;
            let mut steps = Vec::with_capacity(step_count + 2);
            for (idx, step) in base_steps.iter().enumerate() {
                let (next_state, _) = apply_step(idx, state)?;
                state = next_state;
                #[cfg(debug_assertions)]
                let expected_actual_bytes = actual_at(idx + 1, state)?;
                steps.push(OpsExecStep {
                    action: step.to_exec_action(),
                    #[cfg(debug_assertions)]
                    expected_actual_bytes,
                    #[cfg(debug_assertions)]
                    expected_log_bytes: state.log_bytes,
                });
                if idx + 1 < step_count && state.log_bytes >= MANIFEST_COMPACTION_TRIGGER_BYTES {
                    let (compacted, _) = apply_compact(idx + 1, state)?;
                    state = compacted;
                    #[cfg(debug_assertions)]
                    let compacted_actual = actual_at(idx + 1, state)?;
                    steps.push(OpsExecStep {
                        action: OpsExecAction::CompactManifest {
                            #[cfg(debug_assertions)]
                            expected_chk_bytes: state.chk_bytes,
                        },
                        #[cfg(debug_assertions)]
                        expected_actual_bytes: compacted_actual,
                        #[cfg(debug_assertions)]
                        expected_log_bytes: state.log_bytes,
                    });
                }
            }
            finish_plan(state, Some(&mut steps), None)?;
            return Ok(OpsPlan {
                steps,
                #[cfg(debug_assertions)]
                projected_final_weight: None,
            });
        };

        let can_reach_viable = |start_idx: usize,
                                start_state: CompactSimState,
                                budget: u64|
         -> Result<Option<usize>> {
            if start_idx == step_count {
                return Ok(finish_plan(start_state, None, Some(budget))?.map(|_| step_count));
            }
            if apply_compact(start_idx, start_state)?.1 <= budget {
                return Ok(Some(start_idx));
            }
            let mut cur = start_state;
            for j in start_idx..step_count {
                if cur.log_bytes >= MANIFEST_COMPACTION_TRIGGER_BYTES {
                    return Ok(None);
                }
                let (next, peak) = apply_step(j, cur)?;
                if peak > budget {
                    return Ok(None);
                }
                cur = next;
                if j + 1 == step_count {
                    return Ok(finish_plan(cur, None, Some(budget))?.map(|_| step_count));
                }
                if apply_compact(j + 1, cur)?.1 <= budget {
                    return Ok(Some(j + 1));
                }
            }
            Ok(None)
        };

        let try_build_bounded =
            |budget: u64, record_steps: bool| -> Result<Option<(Vec<OpsExecStep>, u64)>> {
                let mut state = initial_state;
                let mut steps = if record_steps {
                    Vec::with_capacity(step_count + 2)
                } else {
                    Vec::new()
                };
                let mut verified_uncompacted_until = 0_usize;

                for (idx, step) in base_steps.iter().enumerate() {
                    let mut take_defer = false;
                    let mut deferred_state = state;
                    if state.log_bytes == MANIFEST_LOG_HEADER_LEN {
                        let (next, peak) = apply_step(idx, state)?;
                        if peak > budget {
                            return Ok(None);
                        }
                        deferred_state = next;
                        take_defer = true;
                    } else if state.log_bytes < MANIFEST_COMPACTION_TRIGGER_BYTES {
                        let (next, peak) = apply_step(idx, state)?;
                        if peak <= budget {
                            if idx < verified_uncompacted_until {
                                deferred_state = next;
                                take_defer = true;
                            } else if let Some(until) = can_reach_viable(idx + 1, next, budget)? {
                                verified_uncompacted_until = until;
                                deferred_state = next;
                                take_defer = true;
                            }
                        }
                    }

                    if take_defer {
                        state = deferred_state;
                        if record_steps {
                            #[cfg(debug_assertions)]
                            let expected_actual_bytes = actual_at(idx + 1, state)?;
                            steps.push(OpsExecStep {
                                action: step.to_exec_action(),
                                #[cfg(debug_assertions)]
                                expected_actual_bytes,
                                #[cfg(debug_assertions)]
                                expected_log_bytes: state.log_bytes,
                            });
                        }
                    } else {
                        verified_uncompacted_until = 0;
                        let (compacted, c_peak) = apply_compact(idx, state)?;
                        if c_peak > budget {
                            return Ok(None);
                        }
                        if record_steps {
                            #[cfg(debug_assertions)]
                            let compacted_actual = actual_at(idx, compacted)?;
                            steps.push(OpsExecStep {
                                action: OpsExecAction::CompactManifest {
                                    #[cfg(debug_assertions)]
                                    expected_chk_bytes: compacted.chk_bytes,
                                },
                                #[cfg(debug_assertions)]
                                expected_actual_bytes: compacted_actual,
                                #[cfg(debug_assertions)]
                                expected_log_bytes: compacted.log_bytes,
                            });
                        }
                        let (next, m_peak) = apply_step(idx, compacted)?;
                        if m_peak > budget {
                            return Ok(None);
                        }
                        state = next;
                        if record_steps {
                            #[cfg(debug_assertions)]
                            let expected_actual_bytes = actual_at(idx + 1, state)?;
                            steps.push(OpsExecStep {
                                action: step.to_exec_action(),
                                #[cfg(debug_assertions)]
                                expected_actual_bytes,
                                #[cfg(debug_assertions)]
                                expected_log_bytes: state.log_bytes,
                            });
                        }
                    }
                }

                let out_ref = if record_steps { Some(&mut steps) } else { None };
                let Some((final_state, _)) = finish_plan(state, out_ref, Some(budget))? else {
                    return Ok(None);
                };
                let final_weight = reopen_at(step_count, final_state)?;
                Ok(Some((steps, final_weight)))
            };

        if let Some((steps, final_weight)) = try_build_bounded(total_bytes, true)? {
            #[cfg(not(debug_assertions))]
            let _ = final_weight;
            return Ok(OpsPlan {
                steps,
                #[cfg(debug_assertions)]
                projected_final_weight: Some(final_weight),
            });
        }

        let simulate_fixed_peak = |compact_between_steps: bool| -> Result<u64> {
            let mut state = initial_state;
            let mut max_peak = 0_u64;
            for idx in 0..step_count {
                if state.log_bytes > MANIFEST_LOG_HEADER_LEN
                    && (compact_between_steps
                        || state.log_bytes >= MANIFEST_COMPACTION_TRIGGER_BYTES)
                {
                    let (compacted, c_peak) = apply_compact(idx, state)?;
                    max_peak = max_peak.max(c_peak);
                    state = compacted;
                }
                let (next, m_peak) = apply_step(idx, state)?;
                max_peak = max_peak.max(m_peak);
                state = next;
            }
            let (_, f_peak) = finish_plan(state, None, None)?
                .expect("unbounded finish_plan always returns a terminal state");
            Ok(max_peak.max(f_peak))
        };

        let mut low = total_bytes.saturating_add(1);
        let mut high = simulate_fixed_peak(false)?
            .min(simulate_fixed_peak(true)?)
            .max(low);
        while low < high {
            let mid = low + (high - low) / 2;
            if try_build_bounded(mid, false)?.is_some() {
                high = mid;
            } else {
                low = mid + 1;
            }
        }
        Err(Error::ExceedsCapacity {
            needed_bytes: low,
            total_bytes,
        })
    }

    pub(crate) fn execute_ops_plan(&mut self, plan: OpsPlan) -> Result<OpsExecutionReport> {
        let mut report = OpsExecutionReport::default();
        for step in plan.steps {
            match step.action {
                OpsExecAction::ReleaseBatch {
                    stream_id,
                    sequences,
                    ranges,
                    payload_bytes,
                    encoded_bytes,
                } => {
                    self.append_manifest_group(
                        &[ManifestBody::Release(ReleaseBody { stream_id, ranges })],
                        DurabilityOutcome::Unknown,
                    )?;
                    #[cfg(test)]
                    crate::test_crash::hit("ops.release.after_manifest_sync");
                    let released_records = u64::try_from(sequences.len()).unwrap_or(u64::MAX);
                    self.maintenance.evicted_records = self
                        .maintenance
                        .evicted_records
                        .saturating_add(released_records);
                    self.maintenance.evicted_payload_bytes = self
                        .maintenance
                        .evicted_payload_bytes
                        .saturating_add(payload_bytes);
                    self.apply_pending_removals(&[(stream_id, sequences)], true);
                    report.purged.records = report.purged.records.saturating_add(released_records);
                    report.purged.payload_bytes =
                        report.purged.payload_bytes.saturating_add(payload_bytes);
                    report.purged.encoded_bytes =
                        report.purged.encoded_bytes.saturating_add(encoded_bytes);
                }
                OpsExecAction::RemoveSegment {
                    segment_id,
                    sealing_active,
                    purged_records,
                    purged_payload_bytes,
                    purged_encoded_bytes,
                } => {
                    let removed_bytes = self.execute_ops_remove_segment(
                        segment_id,
                        sealing_active,
                        purged_records,
                        purged_payload_bytes,
                    )?;
                    report.purged.records = report.purged.records.saturating_add(purged_records);
                    report.purged.payload_bytes = report
                        .purged
                        .payload_bytes
                        .saturating_add(purged_payload_bytes);
                    report.purged.encoded_bytes = report
                        .purged
                        .encoded_bytes
                        .saturating_add(purged_encoded_bytes);
                    report.reclaimed.segments = report.reclaimed.segments.saturating_add(1);
                    report.reclaimed.bytes = report.reclaimed.bytes.saturating_add(removed_bytes);
                }
                OpsExecAction::CompactManifest {
                    #[cfg(debug_assertions)]
                    expected_chk_bytes,
                } => {
                    #[cfg(debug_assertions)]
                    debug_assert_eq!(self.exact_checkpoint_bytes_current()?, expected_chk_bytes);
                    self.compact_manifest()?;
                    report.manifest_compacted = true;
                }
            }
            #[cfg(debug_assertions)]
            {
                debug_assert_eq!(self.actual_file_bytes, step.expected_actual_bytes);
                debug_assert_eq!(self.manifest.file_len(), step.expected_log_bytes);
            }
        }
        self.sync_published_stats()?;
        self.ensure_within_configured_capacity()?;
        #[cfg(debug_assertions)]
        debug_assert_eq!(self.current_bounded_weight()?, plan.projected_final_weight);
        Ok(report)
    }

    fn execute_ops_remove_segment(
        &mut self,
        segment_id: u64,
        sealing_active: bool,
        expected_purged_records: u64,
        expected_purged_payload_bytes: u64,
    ) -> Result<u64> {
        let mut frames = Vec::with_capacity(2);
        if sealing_active {
            debug_assert_eq!(self.active_segment, Some(segment_id));
            let previous_segment_bytes = self.segments[&segment_id].file_len;
            let footer = self
                .segments
                .get_mut(&segment_id)
                .expect("active segment exists")
                .seal_data()?;
            self.replace_actual_file_bytes(previous_segment_bytes, footer.segment_bytes)?;
            self.active_segment = None;
            self.maintenance.reclaim_rollovers =
                self.maintenance.reclaim_rollovers.saturating_add(1);
            frames.push(ManifestBody::SegmentSealed(SegmentSealedBody {
                segment_id,
                segment_bytes: footer.segment_bytes,
                epoch_count: footer.epoch_count,
                segment_digest: footer.segment_digest,
            }));
        } else {
            debug_assert!(self.segments[&segment_id].footer.is_some());
        }

        let persisted_highwaters = self
            .streams
            .iter()
            .filter_map(|(stream_id, stream)| {
                stream
                    .persisted_highwater
                    .map(|sequence| (*stream_id, sequence))
            })
            .collect::<BTreeMap<_, _>>();
        let removal = self.removal_body(segment_id, &persisted_highwaters);
        let advancing_highwaters = removal.highwaters.clone();
        frames.push(ManifestBody::SegmentRemoved(removal));
        self.append_manifest_group(&frames, DurabilityOutcome::Unknown)?;
        #[cfg(test)]
        crate::test_crash::hit("ops.remove_segment.after_manifest_sync");

        for highwater in &advancing_highwaters {
            self.streams
                .get_mut(&highwater.stream_id)
                .expect("removed segment stream exists")
                .persisted_highwater = Some(highwater.sequence);
        }

        let segment = self
            .segments
            .remove(&segment_id)
            .expect("removed segment exists");
        if !sealing_active && segment.footer.is_some() && segment.unreleased_records == 0 {
            self.reclaimable_segments = self
                .reclaimable_segments
                .checked_sub(1)
                .expect("reclaimable segment accounting is exact");
            self.reclaimable_bytes = self
                .reclaimable_bytes
                .checked_sub(segment.file_len)
                .expect("reclaimable byte accounting is exact");
        }
        let bytes = segment.file_len;
        let path = segment.path.clone();
        let released = segment.released.clone();
        drop(segment);

        fs::remove_file(&path).map_err(|error| {
            Error::io(
                "delete reclaimed segment",
                &path,
                DurabilityOutcome::Unknown,
                error,
            )
        })?;
        sync_directory(&self.segments_directory, DurabilityOutcome::Unknown)?;
        self.subtract_actual_file_bytes(bytes)?;
        self.maintenance.reclaimed_segments = self.maintenance.reclaimed_segments.saturating_add(1);
        self.maintenance.reclaimed_bytes = self.maintenance.reclaimed_bytes.saturating_add(bytes);

        {
            let mut published = self
                .published
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let readable = published
                .segments
                .remove(&segment_id)
                .expect("removed readable segment exists");
            let mut evicted_records = 0_u64;
            let mut evicted_payload_bytes = 0_u64;
            for (ordinal, record) in readable.records.iter().enumerate() {
                if released[ordinal] {
                    continue;
                }
                if let Some(pub_stream) = published.streams.get_mut(&record.stream_id) {
                    if pub_stream.pending.remove(&record.sequence).is_some() {
                        pub_stream.pending_payload_bytes = pub_stream
                            .pending_payload_bytes
                            .checked_sub(record.payload_len)
                            .expect("pending payload accounting is exact");
                        pub_stream.evicted_records = pub_stream.evicted_records.saturating_add(1);
                        pub_stream.evicted_payload_bytes = pub_stream
                            .evicted_payload_bytes
                            .saturating_add(record.payload_len);
                    }
                }
                self.pending_records = self
                    .pending_records
                    .checked_sub(1)
                    .expect("root pending record accounting is exact");
                self.pending_payload_bytes = self
                    .pending_payload_bytes
                    .checked_sub(record.payload_len)
                    .expect("root pending payload accounting is exact");
                evicted_records = evicted_records.saturating_add(1);
                evicted_payload_bytes = evicted_payload_bytes.saturating_add(record.payload_len);
            }
            debug_assert_eq!(evicted_records, expected_purged_records);
            debug_assert_eq!(evicted_payload_bytes, expected_purged_payload_bytes);
            self.maintenance.evicted_records = self
                .maintenance
                .evicted_records
                .saturating_add(evicted_records);
            self.maintenance.evicted_payload_bytes = self
                .maintenance
                .evicted_payload_bytes
                .saturating_add(evicted_payload_bytes);
        }
        let _ = (expected_purged_records, expected_purged_payload_bytes);
        Ok(bytes)
    }

    pub(crate) fn evict_stream_oldest(
        &mut self,
        stream_id: StreamId,
        min_encoded_bytes: u64,
    ) -> Result<EvictReport> {
        if min_encoded_bytes == 0 {
            return Ok(EvictReport::default());
        }
        let mut total_report = EvictReport::default();
        while total_report.encoded_bytes < min_encoded_bytes {
            let remaining_bytes = min_encoded_bytes.saturating_sub(total_report.encoded_bytes);
            let (sequences, payload_bytes, encoded_bytes) = {
                let published = self
                    .published
                    .read()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let Some(stream) = published.streams.get(&stream_id) else {
                    break;
                };
                let mut sequences = Vec::new();
                let mut payload_bytes = 0_u64;
                let mut encoded_bytes = 0_u64;
                for (&sequence, &pointer) in
                    stream.pending.iter().take(self.config.max_release_records)
                {
                    let segment = published.segments.get(&pointer.segment_id).ok_or_else(|| {
                        Error::corruption(
                            &self.segments_directory,
                            0,
                            "pending index points to missing segment",
                        )
                    })?;
                    let record =
                        segment
                            .records
                            .get(pointer.ordinal)
                            .copied()
                            .ok_or_else(|| {
                                Error::corruption(
                                    &segment.path,
                                    0,
                                    "pending index points outside segment records",
                                )
                            })?;
                    let record_encoded = record.encoded_bytes(&segment.path)?;
                    sequences.push(sequence);
                    payload_bytes = payload_bytes.saturating_add(record.payload_len);
                    encoded_bytes = encoded_bytes.saturating_add(record_encoded);
                    if encoded_bytes >= remaining_bytes {
                        break;
                    }
                }
                (sequences, payload_bytes, encoded_bytes)
            };
            if sequences.is_empty() {
                break;
            }
            let ranges = coalesce_sequences(&sequences);
            self.append_manifest_group(
                &[ManifestBody::Release(ReleaseBody { stream_id, ranges })],
                DurabilityOutcome::Unknown,
            )?;
            #[cfg(test)]
            crate::test_crash::hit("evict.after_manifest_sync");
            let evicted_records = u64::try_from(sequences.len()).unwrap_or(u64::MAX);
            self.maintenance.evicted_records = self
                .maintenance
                .evicted_records
                .saturating_add(evicted_records);
            self.maintenance.evicted_payload_bytes = self
                .maintenance
                .evicted_payload_bytes
                .saturating_add(payload_bytes);
            self.apply_pending_removals(&[(stream_id, sequences)], true);
            self.maybe_compact_manifest()?;
            total_report.records = total_report.records.saturating_add(evicted_records);
            total_report.payload_bytes = total_report.payload_bytes.saturating_add(payload_bytes);
            total_report.encoded_bytes = total_report.encoded_bytes.saturating_add(encoded_bytes);
        }
        if total_report.records > 0 {
            self.sync_published_stats()?;
        }
        Ok(total_report)
    }

    fn validate_release(&self, unit: &ReleaseUnit) -> Result<()> {
        if unit.ids.len() > self.config.max_release_records {
            return Err(Error::ReleaseTooLarge {
                records: unit.ids.len(),
                max_records: self.config.max_release_records,
            });
        }
        let highwater = self
            .streams
            .get(&unit.stream_id)
            .and_then(|stream| stream.highwater);
        for id in &unit.ids {
            if id.root_id() != self.root_id || id.stream_id() != unit.stream_id {
                return Err(Error::RecordIdScopeMismatch {
                    id: *id,
                    expected_stream: unit.stream_id,
                });
            }
            if highwater.is_none_or(|value| id.sequence() > value) {
                return Err(Error::UnknownRecordId { id: *id });
            }
        }
        Ok(())
    }

    fn apply_pending_removals(
        &mut self,
        applications: &[(StreamId, Vec<u64>)],
        count_as_eviction: bool,
    ) {
        let mut published = self
            .published
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for (stream_id, sequences) in applications {
            for &sequence in sequences {
                let pointer = published
                    .streams
                    .get_mut(stream_id)
                    .and_then(|stream| stream.pending.remove(&sequence));
                let Some(pointer) = pointer else {
                    continue;
                };
                let payload_len =
                    published.segments[&pointer.segment_id].records[pointer.ordinal].payload_len;
                let segment = self
                    .segments
                    .get_mut(&pointer.segment_id)
                    .expect("pending segment exists");
                segment.released[pointer.ordinal] = true;
                let became_reclaimable =
                    segment.footer.is_some() && segment.unreleased_records == 1;
                segment.unreleased_records = segment
                    .unreleased_records
                    .checked_sub(1)
                    .expect("pending segment release accounting is exact");
                let reclaimable_bytes = became_reclaimable.then_some(segment.file_len);
                let pub_stream = published.streams.get_mut(stream_id).expect("stream exists");
                pub_stream.pending_payload_bytes = pub_stream
                    .pending_payload_bytes
                    .checked_sub(payload_len)
                    .expect("pending payload accounting is exact");
                if count_as_eviction {
                    pub_stream.evicted_records = pub_stream.evicted_records.saturating_add(1);
                    pub_stream.evicted_payload_bytes =
                        pub_stream.evicted_payload_bytes.saturating_add(payload_len);
                }
                self.pending_records = self
                    .pending_records
                    .checked_sub(1)
                    .expect("root pending record accounting is exact");
                self.pending_payload_bytes = self
                    .pending_payload_bytes
                    .checked_sub(payload_len)
                    .expect("root pending payload accounting is exact");
                if let Some(bytes) = reclaimable_bytes {
                    self.reclaimable_segments = self.reclaimable_segments.saturating_add(1);
                    self.reclaimable_bytes = self.reclaimable_bytes.saturating_add(bytes);
                }
            }
        }
    }

    pub(crate) fn evict_oldest_segment(&mut self) -> Result<bool> {
        let Some(&segment_id) = self.segments.keys().next() else {
            return Ok(false);
        };
        let mut frames = Vec::with_capacity(2);
        let sealing_active = self.active_segment == Some(segment_id);
        if sealing_active {
            let previous_segment_bytes = self.segments[&segment_id].file_len;
            let footer = self
                .segments
                .get_mut(&segment_id)
                .expect("active segment exists")
                .seal_data()?;
            self.replace_actual_file_bytes(previous_segment_bytes, footer.segment_bytes)?;
            self.active_segment = None;
            self.maintenance.eviction_rollovers =
                self.maintenance.eviction_rollovers.saturating_add(1);
            frames.push(ManifestBody::SegmentSealed(SegmentSealedBody {
                segment_id,
                segment_bytes: footer.segment_bytes,
                epoch_count: footer.epoch_count,
                segment_digest: footer.segment_digest,
            }));
        }
        let persisted_highwaters = self
            .streams
            .iter()
            .filter_map(|(stream_id, stream)| {
                stream
                    .persisted_highwater
                    .map(|sequence| (*stream_id, sequence))
            })
            .collect::<BTreeMap<_, _>>();
        let removal = self.removal_body(segment_id, &persisted_highwaters);
        let advancing_highwaters = removal.highwaters.clone();
        frames.push(ManifestBody::SegmentRemoved(removal));
        self.append_manifest_group(&frames, DurabilityOutcome::Unknown)?;
        #[cfg(test)]
        crate::test_crash::hit("evict_segment.after_manifest_sync");
        for highwater in &advancing_highwaters {
            self.streams
                .get_mut(&highwater.stream_id)
                .expect("evicted segment stream exists")
                .persisted_highwater = Some(highwater.sequence);
        }

        let segment = self
            .segments
            .remove(&segment_id)
            .expect("evicted segment exists");
        if !sealing_active && segment.footer.is_some() && segment.unreleased_records == 0 {
            self.reclaimable_segments = self
                .reclaimable_segments
                .checked_sub(1)
                .expect("reclaimable segment accounting is exact");
            self.reclaimable_bytes = self
                .reclaimable_bytes
                .checked_sub(segment.file_len)
                .expect("reclaimable byte accounting is exact");
        }
        let bytes = segment.file_len;
        let path = segment.path.clone();
        let released = segment.released.clone();
        drop(segment);

        #[cfg(test)]
        crate::test_crash::inject_io("evict_segment.delete").map_err(|error| {
            Error::io(
                "delete evicted segment",
                &path,
                DurabilityOutcome::Unknown,
                error,
            )
        })?;
        fs::remove_file(&path).map_err(|error| {
            Error::io(
                "delete evicted segment",
                &path,
                DurabilityOutcome::Unknown,
                error,
            )
        })?;
        #[cfg(test)]
        crate::test_crash::hit("evict_segment.after_delete");
        #[cfg(test)]
        crate::test_crash::inject_io("evict_segment.directory_sync").map_err(|error| {
            Error::io(
                "sync segment directory",
                &self.segments_directory,
                DurabilityOutcome::Unknown,
                error,
            )
        })?;
        sync_directory(&self.segments_directory, DurabilityOutcome::Unknown)?;
        #[cfg(test)]
        crate::test_crash::hit("evict_segment.after_directory_sync");
        self.subtract_actual_file_bytes(bytes)?;

        {
            let mut published = self
                .published
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let readable = published
                .segments
                .remove(&segment_id)
                .expect("evicted readable segment exists");
            let mut evicted_records = 0_u64;
            let mut evicted_payload_bytes = 0_u64;
            for (ordinal, record) in readable.records.iter().enumerate() {
                if released[ordinal] {
                    continue;
                }
                if let Some(pub_stream) = published.streams.get_mut(&record.stream_id) {
                    if pub_stream.pending.remove(&record.sequence).is_some() {
                        pub_stream.pending_payload_bytes = pub_stream
                            .pending_payload_bytes
                            .checked_sub(record.payload_len)
                            .expect("pending payload accounting is exact");
                        pub_stream.evicted_records = pub_stream.evicted_records.saturating_add(1);
                        pub_stream.evicted_payload_bytes = pub_stream
                            .evicted_payload_bytes
                            .saturating_add(record.payload_len);
                    }
                }
                self.pending_records = self
                    .pending_records
                    .checked_sub(1)
                    .expect("root pending record accounting is exact");
                self.pending_payload_bytes = self
                    .pending_payload_bytes
                    .checked_sub(record.payload_len)
                    .expect("root pending payload accounting is exact");
                evicted_records = evicted_records.saturating_add(1);
                evicted_payload_bytes = evicted_payload_bytes.saturating_add(record.payload_len);
            }
            self.maintenance.evicted_segments = self.maintenance.evicted_segments.saturating_add(1);
            self.maintenance.evicted_records = self
                .maintenance
                .evicted_records
                .saturating_add(evicted_records);
            self.maintenance.evicted_payload_bytes = self
                .maintenance
                .evicted_payload_bytes
                .saturating_add(evicted_payload_bytes);
        }

        if self.segments.is_empty() {
            self.compact_manifest()?;
        } else {
            self.maybe_compact_manifest()?;
        }
        self.sync_published_stats()?;
        Ok(true)
    }

    pub(crate) fn reclaim(&mut self, kind: ReclaimKind) -> Result<ReclaimReport> {
        if let Some(active) = self.active_segment {
            if self.segments[&active].unreleased_records == 0 {
                self.seal_active(SealReason::Reclaim)?;
                self.maybe_compact_manifest()?;
            }
        }
        let limit = match kind {
            ReclaimKind::Automatic => AUTOMATIC_RECLAIM_SEGMENTS_PER_JOB,
            ReclaimKind::Explicit => usize::MAX,
        };
        let eligible = self
            .segments
            .iter()
            .filter(|(_, segment)| segment.footer.is_some() && segment.unreleased_records == 0)
            .map(|(segment_id, _)| *segment_id)
            .take(limit)
            .collect::<Vec<_>>();
        let mut report = ReclaimReport::default();
        let batches = eligible.chunks(AUTOMATIC_RECLAIM_SEGMENTS_PER_JOB).len();
        for (index, batch) in eligible
            .chunks(AUTOMATIC_RECLAIM_SEGMENTS_PER_JOB)
            .enumerate()
        {
            let reclaimed = self.reclaim_batch(batch)?;
            report.segments = report.segments.saturating_add(reclaimed.segments);
            report.bytes = report.bytes.saturating_add(reclaimed.bytes);
            if index + 1 < batches {
                self.maybe_compact_manifest()?;
            }
        }
        if !report.is_empty() && self.segments.is_empty() {
            self.compact_manifest()?;
        } else {
            self.maybe_compact_manifest()?;
        }
        match kind {
            ReclaimKind::Automatic => {
                self.maintenance.automatic_reclaim_passes =
                    self.maintenance.automatic_reclaim_passes.saturating_add(1);
            }
            ReclaimKind::Explicit => {
                self.maintenance.explicit_reclaim_passes =
                    self.maintenance.explicit_reclaim_passes.saturating_add(1);
            }
        }
        self.sync_published_stats()?;
        Ok(report)
    }

    fn reclaim_batch(&mut self, eligible: &[u64]) -> Result<ReclaimReport> {
        debug_assert!(eligible.len() <= AUTOMATIC_RECLAIM_SEGMENTS_PER_JOB);
        if eligible.is_empty() {
            return Ok(ReclaimReport::default());
        }
        let mut persisted_highwaters = self
            .streams
            .iter()
            .filter_map(|(stream_id, stream)| {
                stream
                    .persisted_highwater
                    .map(|sequence| (*stream_id, sequence))
            })
            .collect::<BTreeMap<_, _>>();
        let frames = eligible
            .iter()
            .map(|segment_id| {
                let body = self.removal_body(*segment_id, &persisted_highwaters);
                for highwater in &body.highwaters {
                    persisted_highwaters.insert(highwater.stream_id, highwater.sequence);
                }
                ManifestBody::SegmentRemoved(body)
            })
            .collect::<Vec<_>>();
        self.append_manifest_group(&frames, DurabilityOutcome::Unknown)?;
        #[cfg(test)]
        crate::test_crash::hit("reclaim.after_manifest_sync");
        for frame in &frames {
            let ManifestBody::SegmentRemoved(body) = frame else {
                unreachable!("reclaim group contains only segment removals");
            };
            for highwater in &body.highwaters {
                self.streams
                    .get_mut(&highwater.stream_id)
                    .expect("removed segment stream exists")
                    .persisted_highwater = Some(highwater.sequence);
            }
        }
        let mut removed = Vec::with_capacity(eligible.len());
        for segment_id in eligible {
            let segment = self
                .segments
                .remove(segment_id)
                .expect("eligible segment exists");
            let bytes = segment.file_len;
            self.reclaimable_segments = self
                .reclaimable_segments
                .checked_sub(1)
                .expect("eligible segment accounting is exact");
            self.reclaimable_bytes = self
                .reclaimable_bytes
                .checked_sub(bytes)
                .expect("eligible segment byte accounting is exact");
            let path = segment.path.clone();
            drop(segment);
            #[cfg(test)]
            crate::test_crash::inject_io("reclaim.delete").map_err(|error| {
                Error::io(
                    "delete reclaimed segment",
                    &path,
                    DurabilityOutcome::Unknown,
                    error,
                )
            })?;
            fs::remove_file(&path).map_err(|error| {
                Error::io(
                    "delete reclaimed segment",
                    &path,
                    DurabilityOutcome::Unknown,
                    error,
                )
            })?;
            #[cfg(test)]
            crate::test_crash::hit("reclaim.after_delete");
            removed.push(bytes);
        }
        #[cfg(test)]
        crate::test_crash::inject_io("reclaim.directory_sync").map_err(|error| {
            Error::io(
                "sync segment directory",
                &self.segments_directory,
                DurabilityOutcome::Unknown,
                error,
            )
        })?;
        sync_directory(&self.segments_directory, DurabilityOutcome::Unknown)?;
        #[cfg(test)]
        crate::test_crash::hit("reclaim.after_directory_sync");
        let report = ReclaimReport {
            segments: u64::try_from(removed.len()).unwrap_or(u64::MAX),
            bytes: removed
                .iter()
                .fold(0_u64, |total, bytes| total.saturating_add(*bytes)),
        };
        self.subtract_actual_file_bytes(report.bytes)?;
        self.maintenance.reclaimed_segments = self
            .maintenance
            .reclaimed_segments
            .saturating_add(report.segments);
        self.maintenance.reclaimed_bytes = self
            .maintenance
            .reclaimed_bytes
            .saturating_add(report.bytes);
        {
            let mut published = self
                .published
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for segment_id in eligible {
                published.segments.remove(segment_id);
            }
        }
        self.sync_published_stats()?;
        Ok(report)
    }

    fn removal_body(
        &self,
        segment_id: u64,
        persisted_highwaters: &BTreeMap<StreamId, u64>,
    ) -> SegmentRemovedBody {
        let highwaters = self.segments[&segment_id]
            .stream_max_sequences
            .iter()
            .filter_map(|(&stream_id, &sequence)| {
                persisted_highwaters
                    .get(&stream_id)
                    .copied()
                    .is_none_or(|current| sequence > current)
                    .then_some(StreamHighwater {
                        stream_id,
                        sequence,
                    })
            })
            .collect();
        SegmentRemovedBody {
            segment_id,
            highwaters,
        }
    }

    pub(crate) fn seal_expired(&mut self) -> Result<bool> {
        if self.active_segment.is_some() && self.active_expired()? {
            self.seal_active(SealReason::Age)?;
            self.maybe_compact_manifest()?;
            self.sync_published_stats()?;
            return Ok(true);
        }
        Ok(false)
    }

    pub(crate) fn next_age_delay(&self) -> Result<Option<std::time::Duration>> {
        let Some(max_age) = self.config.max_segment_age else {
            return Ok(None);
        };
        let Some(active) = self.active_segment else {
            return Ok(Some(max_age));
        };
        let now = unix_millis()?;
        let max_millis = u64::try_from(max_age.as_millis())
            .map_err(|_| Error::invalid_config("segment age does not fit u64"))?;
        let elapsed = now.saturating_sub(self.segments[&active].header.created_at_unix_millis);
        Ok(Some(std::time::Duration::from_millis(
            max_millis.saturating_sub(elapsed),
        )))
    }

    fn seal_active(&mut self, reason: SealReason) -> Result<()> {
        let Some(segment_id) = self.active_segment else {
            return Ok(());
        };
        let previous_segment_bytes = self.segments[&segment_id].file_len;
        let footer = self
            .segments
            .get_mut(&segment_id)
            .expect("active segment exists")
            .seal_data()?;
        self.replace_actual_file_bytes(previous_segment_bytes, footer.segment_bytes)?;
        self.append_manifest_group(
            &[ManifestBody::SegmentSealed(SegmentSealedBody {
                segment_id,
                segment_bytes: footer.segment_bytes,
                epoch_count: footer.epoch_count,
                segment_digest: footer.segment_digest,
            })],
            DurabilityOutcome::Unknown,
        )?;
        #[cfg(test)]
        crate::test_crash::hit("seal.after_manifest_sync");
        if self.segments[&segment_id].unreleased_records == 0 {
            self.reclaimable_segments = self.reclaimable_segments.saturating_add(1);
            self.reclaimable_bytes = self
                .reclaimable_bytes
                .saturating_add(self.segments[&segment_id].file_len);
        }
        match reason {
            SealReason::Size => {
                self.maintenance.size_rollovers = self.maintenance.size_rollovers.saturating_add(1);
            }
            SealReason::Age => {
                self.maintenance.age_rollovers = self.maintenance.age_rollovers.saturating_add(1);
            }
            SealReason::Reclaim => {
                self.maintenance.reclaim_rollovers =
                    self.maintenance.reclaim_rollovers.saturating_add(1);
            }
        }
        self.active_segment = None;
        Ok(())
    }

    fn compact_manifest(&mut self) -> Result<()> {
        let segments = self
            .segments
            .iter()
            .map(|(segment_id, segment)| {
                (
                    *segment_id,
                    CheckpointSegment {
                        lifecycle: segment
                            .footer
                            .map_or(SegmentLifecycle::Active, SegmentLifecycle::Sealed),
                        record_count: u64::try_from(segment.record_count())
                            .expect("segment record count fits u64"),
                        releases: ReleaseEncoding::from_flags(&segment.released),
                    },
                )
            })
            .collect();
        let stream_highwaters = self
            .streams
            .iter()
            .filter_map(|(stream_id, stream)| stream.highwater.map(|value| (*stream_id, value)))
            .collect();
        let checkpoint = checkpoint_from_state(
            self.root_id,
            self.manifest.last_seq,
            self.next_segment_id,
            stream_highwaters,
            segments,
        );
        let previous_control_bytes = self.manifest.control_file_len()?;
        self.manifest.compact(&checkpoint)?;
        let current_control_bytes = self.manifest.control_file_len()?;
        self.replace_actual_file_bytes(previous_control_bytes, current_control_bytes)?;
        self.maintenance.manifest_compactions =
            self.maintenance.manifest_compactions.saturating_add(1);
        for stream in self.streams.values_mut() {
            stream.persisted_highwater = stream.highwater;
        }
        Ok(())
    }

    fn maybe_compact_manifest(&mut self) -> Result<bool> {
        let log_bytes = self.manifest.file_len();
        if !manifest_compaction_required(
            log_bytes,
            self.actual_file_bytes,
            self.maintenance_headroom_bytes()?,
            self.config.capacity,
        ) {
            return Ok(false);
        }
        self.compact_manifest()?;
        Ok(true)
    }

    pub(crate) fn has_automatic_reclaim_work(&self) -> bool {
        self.reclaimable_segments != 0
            || self
                .active_segment
                .is_some_and(|segment_id| self.segments[&segment_id].unreleased_records == 0)
    }

    #[cfg(test)]
    pub(crate) fn known_streams(&self) -> Vec<StreamId> {
        self.published
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .known_streams
            .clone()
    }

    #[cfg(test)]
    pub(crate) fn stream_stats(&self, stream_id: StreamId) -> StreamStats {
        self.published
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .streams
            .get(&stream_id)
            .map_or_else(StreamStats::default, PublishedStreamState::stats)
    }

    pub(crate) fn storage_stats(&self) -> Result<StorageStats> {
        let headroom = self.maintenance_headroom_bytes()?;
        let data_admissible_bytes = match self.config.capacity {
            Capacity::Unbounded => None,
            Capacity::Bounded { total_bytes, .. } => {
                Some(total_bytes.saturating_sub(self.actual_file_bytes.saturating_add(headroom)))
            }
        };
        let live_segments = u64::try_from(self.segments.len())
            .map_err(|_| Error::invalid_config("segment count does not fit u64"))?;
        Ok(StorageStats {
            configured_capacity_bytes: match self.config.capacity {
                Capacity::Unbounded => None,
                Capacity::Bounded { total_bytes, .. } => Some(total_bytes),
            },
            full_policy: match self.config.capacity {
                Capacity::Unbounded => None,
                Capacity::Bounded { when_full, .. } => Some(when_full),
            },
            durable_streams: self.durable_streams,
            pending_records: self.pending_records,
            pending_payload_bytes: self.pending_payload_bytes,
            actual_file_bytes: self.actual_file_bytes,
            maintenance_headroom_bytes: headroom,
            data_admissible_bytes,
            live_segments,
            sealed_segments: live_segments.saturating_sub(u64::from(self.active_segment.is_some())),
            reclaimable_segments: self.reclaimable_segments,
            reclaimable_bytes: self.reclaimable_bytes,
        })
    }

    #[cfg(test)]
    pub(crate) const fn commit_stats(&self) -> CommitStats {
        self.commits
    }

    #[cfg(test)]
    pub(crate) const fn maintenance_stats(&self) -> MaintenanceStats {
        self.maintenance
    }

    #[cfg(test)]
    pub(crate) const fn recovery_stats(&self) -> RecoveryStats {
        self.recovery
    }

    pub(crate) fn stream_highwater(&self, stream_id: StreamId) -> Option<u64> {
        self.streams
            .get(&stream_id)
            .and_then(|stream| stream.highwater)
    }

    pub(crate) fn root_id(&self) -> RootId {
        self.root_id
    }

    pub(crate) fn check_append_capacity(&self, units: &[AppendUnit]) -> Result<CapacityCheck> {
        let Capacity::Bounded { total_bytes, .. } = self.config.capacity else {
            return Ok(CapacityCheck::Admit);
        };
        let mut record_counts = BTreeMap::<StreamId, u64>::new();
        let mut total_records = 0_u64;
        let mut group_bytes = 0_u64;
        for unit in units {
            let record_count = u64::try_from(unit.records.len())
                .map_err(|_| Error::invalid_config("append record count does not fit u64"))?;
            total_records = total_records
                .checked_add(record_count)
                .ok_or_else(|| Error::invalid_config("append record count overflow"))?;
            let stream_records = record_counts.entry(unit.stream_id).or_default();
            *stream_records = stream_records
                .checked_add(record_count)
                .ok_or_else(|| Error::invalid_config("append stream record count overflow"))?;
            group_bytes = group_bytes
                .checked_add(encoded_epoch_bytes(&unit.records)?)
                .ok_or_else(|| Error::invalid_config("append group byte count overflow"))?;
        }
        let active_fits = if let Some(active) = self.active_segment {
            !self.active_expired()? && group_bytes <= self.segment_epoch_capacity(active)?
        } else {
            false
        };
        let target_existing = if active_fits {
            self.active_segment
        } else {
            None
        };
        let creates_segment = target_existing.is_none();
        let seals_segment = self.active_segment.is_some() && creates_segment;

        let mut projected_actual = self
            .actual_file_bytes
            .checked_add(group_bytes)
            .ok_or_else(|| Error::invalid_config("append capacity projection overflow"))?;
        if creates_segment {
            projected_actual = projected_actual
                .checked_add(SEGMENT_HEADER_LEN)
                .ok_or_else(|| Error::invalid_config("append capacity projection overflow"))?;
        }
        if seals_segment {
            projected_actual = projected_actual
                .checked_add(SEGMENT_FOOTER_LEN)
                .and_then(|bytes| bytes.checked_add(80))
                .ok_or_else(|| Error::invalid_config("append capacity projection overflow"))?;
        }
        let projected_headroom = self.projected_headroom(
            &record_counts,
            total_records,
            target_existing,
            creates_segment,
        )?;
        let projected_weight = projected_actual
            .checked_add(projected_headroom)
            .ok_or_else(|| Error::invalid_config("append capacity projection overflow"))?;
        if projected_weight <= total_bytes {
            return Ok(CapacityCheck::Admit);
        }

        let current_weight = self
            .actual_file_bytes
            .checked_add(self.maintenance_headroom_bytes()?)
            .ok_or_else(|| Error::invalid_config("capacity accounting overflow"))?;
        let needed_bytes = projected_weight.saturating_sub(current_weight);
        let available_bytes = total_bytes.saturating_sub(current_weight);
        let minimum =
            self.minimum_root_weight_after_append(&record_counts, total_records, group_bytes)?;
        if minimum > total_bytes {
            Ok(CapacityCheck::Exceeds {
                needed_bytes: minimum,
                total_bytes,
            })
        } else {
            Ok(CapacityCheck::Wait {
                needed_bytes,
                available_bytes,
            })
        }
    }

    pub(crate) fn append_prefix_for_active_segment(&self, units: &[AppendUnit]) -> Result<usize> {
        let Some(active) = self.active_segment else {
            return Ok(units.len());
        };
        if self.active_expired()? {
            return Ok(units.len());
        }
        let available = self.segment_epoch_capacity(active)?;
        let mut bytes = 0_u64;
        let mut selected = 0;
        for unit in units {
            let epoch_bytes = encoded_epoch_bytes(&unit.records)?;
            let Some(projected) = bytes.checked_add(epoch_bytes) else {
                break;
            };
            if projected > available {
                break;
            }
            bytes = projected;
            selected += 1;
        }
        if selected == 0 {
            Ok(units.len())
        } else {
            Ok(selected)
        }
    }

    fn projected_headroom(
        &self,
        record_counts: &BTreeMap<StreamId, u64>,
        total_records: u64,
        target_existing: Option<u64>,
        creates_segment: bool,
    ) -> Result<u64> {
        let new_streams = record_counts
            .keys()
            .filter(|stream_id| !self.streams.contains_key(stream_id))
            .count();
        let projected_streams = self
            .streams
            .len()
            .checked_add(new_streams)
            .ok_or_else(|| Error::invalid_config("stream count overflow"))?;
        let stream_count = u64::try_from(projected_streams)
            .map_err(|_| Error::invalid_config("stream count does not fit u64"))?;
        let mut checkpoint = CHECKPOINT_HEADER_LEN
            .checked_add(24)
            .and_then(|bytes| bytes.checked_add(stream_count.checked_mul(16)?))
            .ok_or_else(|| Error::invalid_config("checkpoint reserve overflow"))?;
        let mut largest_segment_streams = 0_u64;
        for (segment_id, segment) in &self.segments {
            let added = u64::from(target_existing == Some(*segment_id))
                .checked_mul(total_records)
                .ok_or_else(|| Error::invalid_config("record count overflow"))?;
            let records = u64::try_from(segment.record_count())
                .map_err(|_| Error::invalid_config("record count does not fit u64"))?
                .checked_add(added)
                .ok_or_else(|| Error::invalid_config("record count overflow"))?;
            checkpoint = checkpoint
                .checked_add(72)
                .and_then(|bytes| bytes.checked_add(records.div_ceil(64).checked_mul(8)?))
                .ok_or_else(|| Error::invalid_config("checkpoint reserve overflow"))?;
            let mut streams = segment.unique_stream_count();
            if target_existing == Some(*segment_id) {
                let added_streams = record_counts
                    .keys()
                    .filter(|stream_id| {
                        self.streams
                            .get(stream_id)
                            .and_then(|stream| stream.last_segment_id)
                            != Some(*segment_id)
                    })
                    .count();
                streams = streams
                    .checked_add(added_streams)
                    .ok_or_else(|| Error::invalid_config("segment stream count overflow"))?;
            }
            largest_segment_streams = largest_segment_streams.max(
                u64::try_from(streams)
                    .map_err(|_| Error::invalid_config("segment stream count does not fit u64"))?,
            );
        }
        if creates_segment {
            checkpoint = checkpoint
                .checked_add(72)
                .and_then(|bytes| bytes.checked_add(total_records.div_ceil(64).checked_mul(8)?))
                .ok_or_else(|| Error::invalid_config("checkpoint reserve overflow"))?;
            largest_segment_streams = largest_segment_streams.max(
                u64::try_from(record_counts.len())
                    .map_err(|_| Error::invalid_config("stream count does not fit u64"))?,
            );
        }
        let manifest = self.largest_manifest_group(largest_segment_streams)?;
        checkpoint
            .checked_add(manifest)
            .and_then(|bytes| bytes.checked_add(SEGMENT_FOOTER_LEN))
            .ok_or_else(|| Error::invalid_config("maintenance headroom overflow"))
    }

    fn minimum_root_weight_after_append(
        &self,
        record_counts: &BTreeMap<StreamId, u64>,
        total_records: u64,
        group_bytes: u64,
    ) -> Result<u64> {
        let new_streams = record_counts
            .keys()
            .filter(|stream_id| !self.streams.contains_key(stream_id))
            .count();
        let stream_count = self
            .streams
            .len()
            .checked_add(new_streams)
            .ok_or_else(|| Error::invalid_config("stream count overflow"))?;
        let stream_count = u64::try_from(stream_count)
            .map_err(|_| Error::invalid_config("stream count does not fit u64"))?;
        let checkpoint_without_segment = CHECKPOINT_HEADER_LEN
            .checked_add(24)
            .and_then(|bytes| bytes.checked_add(stream_count.checked_mul(16)?))
            .ok_or_else(|| Error::invalid_config("minimum checkpoint size overflow"))?;
        let actual = ROOT_SUPERBLOCK_LEN
            .checked_add(checkpoint_without_segment)
            .and_then(|bytes| bytes.checked_add(MANIFEST_LOG_HEADER_LEN))
            .and_then(|bytes| bytes.checked_add(SEGMENT_HEADER_LEN))
            .and_then(|bytes| bytes.checked_add(group_bytes))
            .ok_or_else(|| Error::invalid_config("minimum root size overflow"))?;
        let checkpoint_reserve = checkpoint_without_segment
            .checked_add(72)
            .and_then(|bytes| bytes.checked_add(total_records.div_ceil(64).checked_mul(8)?))
            .ok_or_else(|| Error::invalid_config("minimum checkpoint reserve overflow"))?;
        let segment_streams = u64::try_from(record_counts.len())
            .map_err(|_| Error::invalid_config("stream count does not fit u64"))?;
        actual
            .checked_add(checkpoint_reserve)
            .and_then(|bytes| bytes.checked_add(self.largest_manifest_group(segment_streams).ok()?))
            .and_then(|bytes| bytes.checked_add(SEGMENT_FOOTER_LEN))
            .ok_or_else(|| Error::invalid_config("minimum root capacity overflow"))
    }

    fn validate_capacity(&self) -> Result<()> {
        if let Capacity::Bounded { total_bytes, .. } = self.config.capacity {
            let required = self
                .actual_file_bytes
                .checked_add(self.maintenance_headroom_bytes()?)
                .ok_or_else(|| Error::invalid_config("capacity accounting overflow"))?;
            if required > total_bytes {
                return Err(Error::invalid_config(format!(
                    "recovered root requires {required} bytes including maintenance headroom, exceeding bounded capacity {total_bytes}"
                )));
            }
        }
        Ok(())
    }

    fn maintenance_headroom_bytes(&self) -> Result<u64> {
        let stream_count = u64::try_from(self.streams.len())
            .map_err(|_| Error::invalid_config("stream count does not fit u64"))?;
        let mut checkpoint = CHECKPOINT_HEADER_LEN
            .checked_add(24)
            .and_then(|bytes| bytes.checked_add(stream_count.checked_mul(16)?))
            .ok_or_else(|| Error::invalid_config("checkpoint reserve overflow"))?;
        let mut largest_segment_streams = 0_u64;
        for segment in self.segments.values() {
            let records = u64::try_from(segment.record_count())
                .map_err(|_| Error::invalid_config("record count does not fit u64"))?;
            let bitmap_bytes = records
                .div_ceil(64)
                .checked_mul(8)
                .ok_or_else(|| Error::invalid_config("checkpoint bitmap reserve overflow"))?;
            checkpoint = checkpoint
                .checked_add(72)
                .and_then(|bytes| bytes.checked_add(bitmap_bytes))
                .ok_or_else(|| Error::invalid_config("checkpoint reserve overflow"))?;
            largest_segment_streams = largest_segment_streams.max(
                u64::try_from(segment.unique_stream_count())
                    .map_err(|_| Error::invalid_config("segment stream count does not fit u64"))?,
            );
        }
        let manifest = self.largest_manifest_group(largest_segment_streams)?;
        checkpoint
            .checked_add(manifest)
            .and_then(|bytes| {
                bytes.checked_add(if self.active_segment.is_some() {
                    SEGMENT_FOOTER_LEN
                } else {
                    0
                })
            })
            .ok_or_else(|| Error::invalid_config("maintenance headroom overflow"))
    }

    fn largest_manifest_group(&self, largest_segment_streams: u64) -> Result<u64> {
        let release_records = u64::try_from(self.config.max_release_records)
            .map_err(|_| Error::invalid_config("release bound does not fit u64"))?;
        let release_frame = MANIFEST_FRAME_HEADER_LEN
            .checked_add(24)
            .and_then(|bytes| bytes.checked_add(release_records.checked_mul(16)?))
            .ok_or_else(|| Error::invalid_config("release frame reserve overflow"))?;
        let removal_frame = 64_u64
            .checked_add(
                largest_segment_streams
                    .checked_mul(16)
                    .ok_or_else(|| Error::invalid_config("removal frame reserve overflow"))?,
            )
            .ok_or_else(|| Error::invalid_config("removal frame reserve overflow"))?;
        let removal_frames = u64::try_from(AUTOMATIC_RECLAIM_SEGMENTS_PER_JOB)
            .map_err(|_| Error::invalid_config("reclaim batch size does not fit u64"))?;
        let removal_group = removal_frame
            .checked_mul(removal_frames)
            .ok_or_else(|| Error::invalid_config("removal group reserve overflow"))?;
        let seal_and_single_removal = 80_u64
            .checked_add(removal_frame)
            .ok_or_else(|| Error::invalid_config("seal and removal reserve overflow"))?;
        Ok(release_frame
            .max(80)
            .max(seal_and_single_removal)
            .max(removal_group))
    }

    fn append_manifest_group(
        &mut self,
        bodies: &[ManifestBody],
        outcome: DurabilityOutcome,
    ) -> Result<()> {
        let previous_control_bytes = self.manifest.control_file_len()?;
        self.manifest.append_group(bodies, outcome)?;
        let current_control_bytes = self.manifest.control_file_len()?;
        self.replace_actual_file_bytes(previous_control_bytes, current_control_bytes)
    }

    fn replace_actual_file_bytes(&mut self, previous: u64, current: u64) -> Result<()> {
        self.actual_file_bytes = self
            .actual_file_bytes
            .checked_sub(previous)
            .and_then(|bytes| bytes.checked_add(current))
            .ok_or_else(|| {
                Error::corruption(
                    &self.config.root,
                    0,
                    "root byte accounting replacement overflow",
                )
            })?;
        Ok(())
    }

    fn subtract_actual_file_bytes(&mut self, bytes: u64) -> Result<()> {
        self.actual_file_bytes = self.actual_file_bytes.checked_sub(bytes).ok_or_else(|| {
            Error::corruption(&self.config.root, 0, "root byte accounting underflow")
        })?;
        Ok(())
    }

    fn calculate_actual_file_bytes_from_disk(&self) -> Result<u64> {
        let mut bytes = ROOT_SUPERBLOCK_LEN;
        for path in [
            self.config.root.join(CHECKPOINT_FILE),
            self.config.root.join(MANIFEST_LOG_FILE),
        ] {
            bytes = bytes
                .checked_add(file_len(&path)?)
                .ok_or_else(|| Error::corruption(&path, 0, "root byte accounting overflow"))?;
        }
        for segment in self.segments.values() {
            bytes = bytes.checked_add(segment.file_len).ok_or_else(|| {
                Error::corruption(&segment.path, 0, "root byte accounting overflow")
            })?;
        }
        Ok(bytes)
    }
}

fn has_any_camus_entry(root: &Path) -> bool {
    [
        files::LOCK_FILE,
        ROOT_FILE,
        ROOT_TEMP_FILE,
        CHECKPOINT_FILE,
        files::CHECKPOINT_TEMP_FILE,
        MANIFEST_LOG_FILE,
        files::MANIFEST_LOG_TEMP_FILE,
        files::SEGMENTS_DIRECTORY,
    ]
    .iter()
    .any(|name| root.join(name).exists())
}

fn initialize_or_validate_root(root: &Path, allow_create: bool) -> Result<u64> {
    let path = root.join(ROOT_FILE);
    if path.exists() {
        return Ok(0);
    }
    let segments = root.join(files::SEGMENTS_DIRECTORY);
    if segments.exists()
        && fs::read_dir(&segments)
            .map_err(|error| {
                Error::io(
                    "enumerate partial segment directory",
                    &segments,
                    DurabilityOutcome::NotApplicable,
                    error,
                )
            })?
            .next()
            .is_some()
    {
        return Err(Error::corruption(
            root,
            0,
            "ROOT is missing while canonical segment state exists",
        ));
    }
    if root.join(CHECKPOINT_FILE).exists() || root.join(MANIFEST_LOG_FILE).exists() {
        return Err(Error::corruption(
            root,
            0,
            "ROOT is missing while canonical manifest state exists",
        ));
    }
    if !allow_create {
        return Err(Error::io(
            "open file",
            &path,
            DurabilityOutcome::NotApplicable,
            std::io::Error::new(std::io::ErrorKind::NotFound, "ROOT file does not exist"),
        ));
    }
    let removed_temporaries = remove_root_temporaries(root)?;
    let root_id = RootId::random().map_err(|error| {
        Error::io(
            "generate root identity",
            root,
            DurabilityOutcome::Unknown,
            error,
        )
    })?;
    atomic_replace(
        &root.join(ROOT_TEMP_FILE),
        &path,
        &RootSuperblock { root_id }.encode(),
        DurabilityOutcome::Unknown,
    )?;
    Ok(removed_temporaries)
}

#[allow(clippy::too_many_arguments, clippy::type_complexity)]
fn rebuild_recovered_indexes(
    segments: &mut BTreeMap<u64, Segment>,
    streams: &mut BTreeMap<StreamId, StreamState>,
    mut scanned_records: BTreeMap<u64, Vec<StoredRecord>>,
    manifest_path: &Path,
    checkpoint_stream_highwaters: &BTreeMap<StreamId, u64>,
    durable_stream_highwaters: &BTreeMap<StreamId, u64>,
    control_segments: &BTreeMap<u64, manifest::ControlSegment>,
    removed_segments: &BTreeMap<u64, SegmentRemovedBody>,
    releases: &[ReleaseBody],
) -> Result<(
    BTreeMap<u64, ReadableSegment>,
    BTreeMap<StreamId, PublishedStreamState>,
    Vec<StreamId>,
)> {
    for (stream_id, highwater) in checkpoint_stream_highwaters {
        streams.insert(
            *stream_id,
            StreamState {
                highwater: Some(*highwater),
                persisted_highwater: Some(*highwater),
                ..StreamState::default()
            },
        );
    }

    let mut baseline_counts = BTreeMap::new();
    for (segment_id, segment) in segments.iter_mut() {
        let control_segment = control_segments.get(segment_id);
        let baseline = control_segment
            .and_then(|segment| segment.checkpoint_record_count)
            .unwrap_or(0);
        let record_count = u64::try_from(segment.record_count()).map_err(|_| {
            Error::corruption(&segment.path, 0, "segment record count does not fit u64")
        })?;
        if baseline > record_count || (baseline != 0 && !segment.has_checkpoint_boundary(baseline))
        {
            return Err(Error::corruption(
                &segment.path,
                0,
                "checkpoint record boundary does not match an epoch boundary",
            ));
        }
        if control_segment.is_some_and(|entry| entry.checkpoint_sealed && baseline != record_count)
        {
            return Err(Error::corruption(
                &segment.path,
                0,
                "checkpoint-sealed segment gained records after its checkpoint boundary",
            ));
        }
        if let Some(encoding) =
            control_segment.and_then(|segment| segment.checkpoint_releases.as_ref())
        {
            let flags = encoding.to_flags(baseline).map_err(|error| {
                Error::corruption(
                    &segment.path,
                    0,
                    format!("invalid checkpoint release state: {error}"),
                )
            })?;
            for (slot, released) in segment.released.iter_mut().zip(flags) {
                *slot = released;
            }
        }
        baseline_counts.insert(*segment_id, baseline);
    }

    let all_ids = segments
        .keys()
        .copied()
        .chain(removed_segments.keys().copied())
        .collect::<BTreeSet<_>>();
    let mut identities = BTreeSet::new();
    let mut locations = BTreeMap::new();
    let mut baseline_last = BTreeMap::new();
    for segment_id in all_ids {
        if let Some(segment) = segments.get(&segment_id) {
            let path = segment.path.clone();
            let records = &scanned_records[&segment_id];
            let baseline = baseline_counts[&segment_id];
            for (ordinal, record) in records.iter().enumerate() {
                if !identities.insert((record.stream_id, record.sequence)) {
                    return Err(Error::corruption(
                        &path,
                        record.descriptor_offset,
                        "duplicate stream sequence",
                    ));
                }
                locations.insert(
                    (record.stream_id, record.sequence),
                    RecordPointer {
                        segment_id,
                        ordinal,
                    },
                );
                if u64::try_from(ordinal).expect("usize fits u64") < baseline {
                    let highwater = streams
                        .get(&record.stream_id)
                        .and_then(|stream| stream.highwater)
                        .ok_or_else(|| {
                            Error::corruption(
                                &path,
                                record.descriptor_offset,
                                "checkpoint-baseline record belongs to an unknown stream",
                            )
                        })?;
                    if record.sequence > highwater {
                        return Err(Error::corruption(
                            &path,
                            record.descriptor_offset,
                            "checkpoint-baseline record exceeds stream high-water",
                        ));
                    }
                    if baseline_last
                        .insert(record.stream_id, record.sequence)
                        .is_some_and(|previous| previous >= record.sequence)
                    {
                        return Err(Error::corruption(
                            &path,
                            record.descriptor_offset,
                            "checkpoint-baseline stream sequences are not increasing",
                        ));
                    }
                } else {
                    advance_recovered_sequence_map(
                        streams,
                        record.stream_id,
                        record.sequence,
                        &path,
                        record.descriptor_offset,
                    )?;
                }
                streams.entry(record.stream_id).or_default().last_segment_id = Some(segment_id);
            }
        }
        if let Some(removed) = removed_segments.get(&segment_id) {
            for highwater in &removed.highwaters {
                let stream = streams.entry(highwater.stream_id).or_default();
                let expected = stream.highwater.map_or(0, |value| value.saturating_add(1));
                if stream.highwater == Some(u64::MAX) || highwater.sequence < expected {
                    return Err(Error::corruption(
                        manifest_path,
                        0,
                        "removed-segment high-water does not advance recovered sequence",
                    ));
                }
                stream.highwater = Some(highwater.sequence);
                stream.persisted_highwater = Some(highwater.sequence);
            }
        }
    }

    for release in releases {
        let highwater = streams
            .get(&release.stream_id)
            .and_then(|stream| stream.highwater)
            .ok_or_else(|| {
                Error::corruption(
                    manifest_path,
                    0,
                    "Release references a stream with no durable sequence",
                )
            })?;
        for range in &release.ranges {
            let end = range
                .end()
                .map_err(|error| Error::corruption(manifest_path, 0, error.to_string()))?;
            if end > highwater {
                return Err(Error::corruption(
                    manifest_path,
                    0,
                    "Release references an unknown future record",
                ));
            }
            for sequence in range.start..=end {
                if let Some(pointer) = locations.get(&(release.stream_id, sequence)) {
                    segments
                        .get_mut(&pointer.segment_id)
                        .expect("recovered record segment exists")
                        .released[pointer.ordinal] = true;
                }
            }
        }
    }

    let mut published_streams = BTreeMap::<StreamId, PublishedStreamState>::new();
    let mut published_segments = BTreeMap::<u64, ReadableSegment>::new();
    for (segment_id, segment) in segments.iter() {
        let records = scanned_records
            .remove(segment_id)
            .expect("scanned segment records exist");
        for (ordinal, record) in records.iter().enumerate() {
            let stream = streams.entry(record.stream_id).or_default();
            if stream
                .highwater
                .is_none_or(|highwater| record.sequence > highwater)
            {
                return Err(Error::corruption(
                    &segment.path,
                    record.descriptor_offset,
                    "record exceeds recovered stream high-water",
                ));
            }
            if !segment.released[ordinal] {
                let payload_offset = record.payload_offset(&segment.path)?;
                let pub_stream = published_streams.entry(record.stream_id).or_default();
                pub_stream.pending.insert(
                    record.sequence,
                    RecordPointer {
                        segment_id: *segment_id,
                        ordinal,
                    },
                );
                pub_stream.pending_payload_bytes = pub_stream
                    .pending_payload_bytes
                    .checked_add(record.payload_len)
                    .ok_or_else(|| {
                        Error::corruption(
                            &segment.path,
                            payload_offset,
                            "pending payload byte count overflow",
                        )
                    })?;
            }
        }
        published_segments.insert(
            *segment_id,
            ReadableSegment {
                path: segment.path.clone(),
                file: segment.file.clone(),
                records,
            },
        );
    }

    for (stream_id, persisted) in durable_stream_highwaters {
        let stream = streams.entry(*stream_id).or_default();
        if stream.highwater.is_none_or(|current| current < *persisted) {
            return Err(Error::corruption(
                manifest_path,
                0,
                "manifest high-water exceeds recovered sequence evidence",
            ));
        }
        if stream
            .persisted_highwater
            .is_none_or(|current| current < *persisted)
        {
            stream.persisted_highwater = Some(*persisted);
        }
    }

    let mut known_streams = Vec::new();
    for (&stream_id, stream) in streams.iter() {
        if let Some(highwater) = stream.highwater {
            known_streams.push(stream_id);
            published_streams.entry(stream_id).or_default().highwater = Some(highwater);
        }
    }
    Ok((published_segments, published_streams, known_streams))
}

fn advance_recovered_sequence_map(
    streams: &mut BTreeMap<StreamId, StreamState>,
    stream_id: StreamId,
    sequence: u64,
    path: &Path,
    offset: u64,
) -> Result<()> {
    let stream = streams.entry(stream_id).or_default();
    let expected = match stream.highwater {
        Some(value) => value.checked_add(1).ok_or_else(|| {
            Error::corruption(path, offset, "record follows exhausted stream high-water")
        })?,
        None => 0,
    };
    if sequence != expected {
        return Err(Error::corruption(
            path,
            offset,
            format!("stream sequence {sequence}, expected {expected}"),
        ));
    }
    stream.highwater = Some(sequence);
    Ok(())
}

pub(crate) struct ReadonlySegmentMeta {
    pub(crate) created_at_unix_millis: u64,
    pub(crate) file_bytes: u64,
    pub(crate) raw_file_bytes: u64,
    pub(crate) epochs: u64,
    pub(crate) sealed: bool,
    pub(crate) released: Vec<bool>,
}

pub(crate) struct ReadonlyRoot {
    _lock: files::SharedRootLock,
    pub(crate) root_id: RootId,
    pub(crate) segments_directory: PathBuf,
    pub(crate) segment_meta: BTreeMap<u64, ReadonlySegmentMeta>,
    pub(crate) active_segment: Option<u64>,
    pub(crate) next_segment_id: u64,
    pub(crate) published: PublishedState,
    pub(crate) actual_file_bytes: u64,
    pub(crate) raw_disk_bytes: u64,
    pub(crate) checkpoint_bytes: u64,
    pub(crate) manifest_log_bytes: u64,
    pub(crate) manifest_frames: u64,
    pub(crate) repaired_manifest_tail_bytes: u64,
    pub(crate) repaired_active_tail_bytes: u64,
    pub(crate) unpublished_segment_seals: u64,
    pub(crate) unlinked_removed_segments: u64,
    pub(crate) temporary_files: u64,
    pub(crate) incomplete_empty_root_control: bool,
}

impl ReadonlyRoot {
    pub(crate) fn open(root: &Path) -> Result<Self> {
        if !root.exists() {
            return Err(Error::io(
                "open storage root",
                root,
                DurabilityOutcome::NotApplicable,
                std::io::Error::new(std::io::ErrorKind::NotFound, "storage root does not exist"),
            ));
        }
        if !root.is_dir() {
            return Err(Error::invalid_config(format!(
                "root path is not a directory: {}",
                root.display()
            )));
        }
        let lock = files::acquire_shared_lock_if_present(root)?;
        let root_path = root.join(ROOT_FILE);
        let segments_directory = root.join(files::SEGMENTS_DIRECTORY);
        if !root_path.exists() {
            if segments_directory.exists()
                && fs::read_dir(&segments_directory)
                    .map_err(|error| {
                        Error::io(
                            "enumerate partial segment directory",
                            &segments_directory,
                            DurabilityOutcome::NotApplicable,
                            error,
                        )
                    })?
                    .next()
                    .is_some()
            {
                return Err(Error::corruption(
                    root,
                    0,
                    "ROOT is missing while canonical segment state exists",
                ));
            }
            if root.join(CHECKPOINT_FILE).exists() || root.join(MANIFEST_LOG_FILE).exists() {
                return Err(Error::corruption(
                    root,
                    0,
                    "ROOT is missing while canonical manifest state exists",
                ));
            }
            return Err(Error::io(
                "open file",
                &root_path,
                DurabilityOutcome::NotApplicable,
                std::io::Error::new(std::io::ErrorKind::NotFound, "ROOT file does not exist"),
            ));
        }

        let root_bytes = read_complete_file(&root_path)?;
        let superblock = RootSuperblock::decode(&root_bytes)
            .map_err(|error| Error::corruption(&root_path, 0, error.to_string()))?;

        let (root_temporaries, root_temporary_bytes) = count_root_temporaries(root)?;
        let segments_nonempty = if segments_directory.exists() {
            if !segments_directory.is_dir() {
                return Err(Error::corruption(
                    &segments_directory,
                    0,
                    "canonical segments path is not a directory",
                ));
            }
            fs::read_dir(&segments_directory)
                .map_err(|error| {
                    Error::io(
                        "enumerate segment directory",
                        &segments_directory,
                        DurabilityOutcome::NotApplicable,
                        error,
                    )
                })?
                .next()
                .is_some()
        } else {
            false
        };

        let mut control = manifest::recover_readonly(root, superblock.root_id, segments_nonempty)?;
        let (
            disk_segments,
            unlinked_removed_segments,
            unlinked_removed_bytes,
            segment_temporaries,
            segment_temporary_bytes,
        ) = enumerate_segments_readonly(&segments_directory, superblock.root_id, &control)?;

        let mut segments = BTreeMap::new();
        let mut raw_segment_lengths = BTreeMap::new();
        let mut scanned_records = BTreeMap::new();
        let mut missing_seals = Vec::new();
        let mut active_candidates = Vec::new();

        for (segment_id, (path, raw_len)) in disk_segments {
            let expected = control.live_segments.get(&segment_id);
            let allow_active_tail_repair = expected
                .is_none_or(|segment| matches!(segment.lifecycle, SegmentLifecycle::Active));
            let checkpoint_record_count =
                expected.and_then(|segment| segment.checkpoint_record_count);
            let (segment, records) = Segment::scan_readonly(
                path,
                superblock.root_id,
                segment_id,
                allow_active_tail_repair,
                checkpoint_record_count,
            )?;
            match (expected, segment.footer) {
                (Some(expected), Some(footer)) => match expected.lifecycle {
                    SegmentLifecycle::Sealed(authoritative) if authoritative == footer => {}
                    SegmentLifecycle::Sealed(_) => {
                        return Err(Error::corruption(
                            &segment.path,
                            segment.file_len - SEGMENT_FOOTER_LEN,
                            "segment footer contradicts manifest state",
                        ));
                    }
                    SegmentLifecycle::Active => missing_seals.push(footer),
                },
                (Some(expected), None) => match expected.lifecycle {
                    SegmentLifecycle::Active => active_candidates.push(segment_id),
                    SegmentLifecycle::Sealed(_) => {
                        return Err(Error::corruption(
                            &segment.path,
                            segment.file_len,
                            "manifest-sealed segment has no complete footer",
                        ));
                    }
                },
                (None, Some(footer)) => missing_seals.push(footer),
                (None, None) => active_candidates.push(segment_id),
            }
            raw_segment_lengths.insert(segment_id, raw_len);
            segments.insert(segment_id, segment);
            scanned_records.insert(segment_id, records);
        }

        for segment_id in control.live_segments.keys() {
            if !segments.contains_key(segment_id) {
                return Err(Error::corruption(
                    segment_path(&segments_directory, *segment_id),
                    0,
                    "manifest-live segment is missing",
                ));
            }
        }
        if active_candidates.len() > 1 {
            return Err(Error::corruption(
                &segments_directory,
                0,
                "more than one physical segment is active",
            ));
        }
        let active_segment = active_candidates.first().copied();
        if active_segment.is_some()
            && segments.last_key_value().map(|(segment_id, _)| *segment_id) != active_segment
        {
            return Err(Error::corruption(
                &segments_directory,
                0,
                "active segment is not the greatest extant segment",
            ));
        }

        missing_seals.sort_by_key(|footer| footer.segment_id);
        for footer in &missing_seals {
            control
                .live_segments
                .entry(footer.segment_id)
                .and_modify(|segment| {
                    segment.lifecycle = SegmentLifecycle::Sealed(*footer);
                })
                .or_insert(manifest::ControlSegment {
                    lifecycle: SegmentLifecycle::Sealed(*footer),
                    checkpoint_sealed: false,
                    checkpoint_record_count: None,
                    checkpoint_releases: None,
                });
        }

        let manifest_path = root.join(MANIFEST_LOG_FILE);
        let mut streams = BTreeMap::new();
        let (published_segments, published_streams, known_streams) = rebuild_recovered_indexes(
            &mut segments,
            &mut streams,
            scanned_records,
            &manifest_path,
            &control.checkpoint_stream_highwaters,
            &control.stream_highwaters,
            &control.live_segments,
            &control.removed_segments,
            &control.releases,
        )?;
        for segment in segments.values_mut() {
            segment.refresh_unreleased_records()?;
        }
        let next_segment_id = derive_next_segment_id(
            control.checkpoint_next_segment_id,
            segments.keys().copied(),
            control.removed_segments.keys().copied(),
        )?;

        let unpublished_segment_seals = u64::try_from(missing_seals.len()).unwrap_or(u64::MAX);
        let unpublished_seal_bytes = unpublished_segment_seals
            .checked_mul(80)
            .ok_or_else(|| Error::corruption(&manifest_path, 0, "manifest byte overflow"))?;
        let manifest_log_bytes = control
            .effective_log_len
            .checked_add(unpublished_seal_bytes)
            .ok_or_else(|| Error::corruption(&manifest_path, 0, "manifest byte overflow"))?;
        let mut actual_file_bytes = ROOT_SUPERBLOCK_LEN
            .checked_add(control.effective_checkpoint_len)
            .and_then(|bytes| bytes.checked_add(manifest_log_bytes))
            .ok_or_else(|| Error::corruption(root, 0, "root byte accounting overflow"))?;
        let mut raw_disk_bytes = ROOT_SUPERBLOCK_LEN
            .checked_add(control.raw_checkpoint_len)
            .and_then(|bytes| bytes.checked_add(control.raw_log_len))
            .and_then(|bytes| bytes.checked_add(root_temporary_bytes))
            .and_then(|bytes| bytes.checked_add(segment_temporary_bytes))
            .and_then(|bytes| bytes.checked_add(unlinked_removed_bytes))
            .ok_or_else(|| Error::corruption(root, 0, "raw disk byte accounting overflow"))?;

        let mut repaired_active_tail_bytes = 0_u64;
        let mut segment_meta = BTreeMap::new();
        for (segment_id, segment) in segments {
            actual_file_bytes =
                actual_file_bytes
                    .checked_add(segment.file_len)
                    .ok_or_else(|| {
                        Error::corruption(&segment.path, 0, "root byte accounting overflow")
                    })?;
            let raw_file_bytes = raw_segment_lengths[&segment_id];
            raw_disk_bytes = raw_disk_bytes.checked_add(raw_file_bytes).ok_or_else(|| {
                Error::corruption(&segment.path, 0, "raw disk byte accounting overflow")
            })?;
            repaired_active_tail_bytes =
                repaired_active_tail_bytes.saturating_add(segment.repaired_tail_bytes);
            segment_meta.insert(
                segment_id,
                ReadonlySegmentMeta {
                    created_at_unix_millis: segment.header.created_at_unix_millis,
                    file_bytes: segment.file_len,
                    raw_file_bytes,
                    epochs: u64::try_from(segment.epochs.len()).unwrap_or(u64::MAX),
                    sealed: segment.footer.is_some(),
                    released: segment.released,
                },
            );
        }

        let published = PublishedState {
            known_streams,
            segments: published_segments,
            streams: published_streams,
            ..PublishedState::default()
        };

        Ok(Self {
            _lock: lock,
            root_id: superblock.root_id,
            segments_directory,
            segment_meta,
            active_segment,
            next_segment_id,
            published,
            actual_file_bytes,
            raw_disk_bytes,
            checkpoint_bytes: control.effective_checkpoint_len,
            manifest_log_bytes,
            manifest_frames: control
                .frames_scanned
                .saturating_add(unpublished_segment_seals),
            repaired_manifest_tail_bytes: control.repaired_tail_bytes,
            repaired_active_tail_bytes,
            unpublished_segment_seals,
            unlinked_removed_segments,
            temporary_files: root_temporaries.saturating_add(segment_temporaries),
            incomplete_empty_root_control: control.incomplete_empty_root_control,
        })
    }
}

fn count_root_temporaries(root: &Path) -> Result<(u64, u64)> {
    let mut count = 0_u64;
    let mut bytes = 0_u64;
    for name in [
        ROOT_TEMP_FILE,
        files::CHECKPOINT_TEMP_FILE,
        files::MANIFEST_LOG_TEMP_FILE,
    ] {
        let path = root.join(name);
        if path.exists() {
            count = count.saturating_add(1);
            bytes = bytes.saturating_add(file_len(&path)?);
        }
    }
    Ok((count, bytes))
}

#[allow(clippy::type_complexity)]
fn enumerate_segments_readonly(
    directory: &Path,
    root_id: RootId,
    control: &ReadonlyControlRecovery,
) -> Result<(BTreeMap<u64, (PathBuf, u64)>, u64, u64, u64, u64)> {
    let mut segments = BTreeMap::new();
    let mut unlinked_deletions = 0_u64;
    let mut unlinked_bytes = 0_u64;
    let mut temporary_count = 0_u64;
    let mut temporary_bytes = 0_u64;
    if directory.exists() {
        for entry in fs::read_dir(directory).map_err(|error| {
            Error::io(
                "enumerate segment directory",
                directory,
                DurabilityOutcome::NotApplicable,
                error,
            )
        })? {
            let entry = entry.map_err(|error| {
                Error::io(
                    "read segment directory entry",
                    directory,
                    DurabilityOutcome::NotApplicable,
                    error,
                )
            })?;
            let name = entry.file_name();
            let path = entry.path();
            if parse_segment_temporary_name(&name).is_some() {
                temporary_count = temporary_count.saturating_add(1);
                temporary_bytes = temporary_bytes.saturating_add(file_len(&path)?);
                continue;
            }
            let Some(segment_id) = parse_segment_name(&name) else {
                return Err(Error::corruption(
                    &path,
                    0,
                    "unknown entry in canonical segment directory",
                ));
            };
            let length = file_len(&path)?;
            if control.removed_segments.contains_key(&segment_id) {
                validate_removed_segment_header(&path, root_id, segment_id)?;
                unlinked_deletions = unlinked_deletions.saturating_add(1);
                unlinked_bytes = unlinked_bytes.saturating_add(length);
                continue;
            }
            if segments
                .insert(segment_id, (path.clone(), length))
                .is_some()
            {
                return Err(Error::corruption(
                    &path,
                    0,
                    "duplicate canonical segment ID",
                ));
            }
        }
    }

    for segment_id in segments.keys() {
        if !control.live_segments.contains_key(segment_id)
            && *segment_id < control.checkpoint_next_segment_id
        {
            return Err(Error::corruption(
                &segments[segment_id].0,
                0,
                "unexplained canonical segment ID",
            ));
        }
    }
    let suffix_ids = control
        .live_segments
        .iter()
        .filter_map(|(segment_id, segment)| {
            (segment.checkpoint_record_count.is_none()
                && *segment_id >= control.checkpoint_next_segment_id)
                .then_some(*segment_id)
        })
        .chain(
            control
                .removed_segments
                .keys()
                .copied()
                .filter(|segment_id| *segment_id >= control.checkpoint_next_segment_id),
        )
        .chain(
            segments
                .keys()
                .copied()
                .filter(|segment_id| !control.live_segments.contains_key(segment_id)),
        )
        .collect::<BTreeSet<_>>();
    let mut expected = Some(control.checkpoint_next_segment_id);
    for segment_id in suffix_ids {
        if expected != Some(segment_id) {
            return Err(Error::corruption(
                directory,
                0,
                format!(
                    "post-checkpoint segment allocation has ID {segment_id}, expected {}",
                    expected.map_or_else(|| "exhausted".to_string(), |id| id.to_string())
                ),
            ));
        }
        expected = segment_id.checked_add(1);
    }
    Ok((
        segments,
        unlinked_deletions,
        unlinked_bytes,
        temporary_count,
        temporary_bytes,
    ))
}

fn complete_empty_control_initialization(
    root: &Path,
    root_id: RootId,
    segments_directory: &Path,
) -> Result<()> {
    let checkpoint = root.join(CHECKPOINT_FILE);
    let manifest_log = root.join(MANIFEST_LOG_FILE);
    if checkpoint.exists() && manifest_log.exists() {
        return Ok(());
    }
    if fs::read_dir(segments_directory)
        .map_err(|error| {
            Error::io(
                "enumerate segment directory",
                segments_directory,
                DurabilityOutcome::NotApplicable,
                error,
            )
        })?
        .next()
        .is_some()
    {
        return Err(Error::corruption(
            root,
            0,
            "manifest artifacts are missing while segment state exists",
        ));
    }
    if checkpoint.exists() {
        let bytes = read_complete_file(&checkpoint)?;
        let state = Checkpoint::decode(&bytes)
            .map_err(|error| Error::corruption(&checkpoint, 0, error.to_string()))?;
        if state.root_id != root_id
            || state.last_applied_seq != 0
            || state.next_segment_id != 0
            || !state.stream_highwaters.is_empty()
            || !state.segments.is_empty()
        {
            return Err(Error::corruption(
                &checkpoint,
                0,
                "missing manifest peer is not a partial empty-root initialization",
            ));
        }
    }
    if manifest_log.exists() {
        let bytes = read_complete_file(&manifest_log)?;
        let header = ManifestLogHeader::decode(&bytes)
            .map_err(|error| Error::corruption(&manifest_log, 0, error.to_string()))?;
        if header.root_id != root_id || header.base_seq != 1 {
            return Err(Error::corruption(
                &manifest_log,
                0,
                "missing checkpoint peer is not a partial empty-root initialization",
            ));
        }
    }
    for path in [&checkpoint, &manifest_log] {
        if path.exists() {
            fs::remove_file(path).map_err(|error| {
                Error::io(
                    "remove partial empty-root control file",
                    path,
                    DurabilityOutcome::Unknown,
                    error,
                )
            })?;
        }
    }
    sync_directory(root, DurabilityOutcome::Unknown)?;
    manifest::create_initial(root, root_id)
}

fn remove_root_temporaries(root: &Path) -> Result<u64> {
    let mut removed = 0_u64;
    for name in [
        ROOT_TEMP_FILE,
        files::CHECKPOINT_TEMP_FILE,
        files::MANIFEST_LOG_TEMP_FILE,
    ] {
        let path = root.join(name);
        if path.exists() {
            fs::remove_file(&path).map_err(|error| {
                Error::io(
                    "remove stale root temporary",
                    &path,
                    DurabilityOutcome::Unknown,
                    error,
                )
            })?;
            removed = removed.saturating_add(1);
        }
    }
    if removed != 0 {
        sync_directory(root, DurabilityOutcome::Unknown)?;
    }
    Ok(removed)
}

fn enumerate_segments(
    directory: &Path,
    root_id: RootId,
    control: &ControlRecovery,
) -> Result<(BTreeMap<u64, PathBuf>, u64, u64)> {
    let mut segments = BTreeMap::new();
    let mut completed_deletions = 0_u64;
    let mut removed_temporaries = 0_u64;
    for entry in fs::read_dir(directory).map_err(|error| {
        Error::io(
            "enumerate segment directory",
            directory,
            DurabilityOutcome::NotApplicable,
            error,
        )
    })? {
        let entry = entry.map_err(|error| {
            Error::io(
                "read segment directory entry",
                directory,
                DurabilityOutcome::NotApplicable,
                error,
            )
        })?;
        let name = entry.file_name();
        let path = entry.path();
        if parse_segment_temporary_name(&name).is_some() {
            fs::remove_file(&path).map_err(|error| {
                Error::io(
                    "remove stale temporary segment",
                    &path,
                    DurabilityOutcome::Unknown,
                    error,
                )
            })?;
            removed_temporaries = removed_temporaries.saturating_add(1);
            continue;
        }
        let Some(segment_id) = parse_segment_name(&name) else {
            return Err(Error::corruption(
                &path,
                0,
                "unknown entry in canonical segment directory",
            ));
        };
        if control.removed_segments.contains_key(&segment_id) {
            validate_removed_segment_header(&path, root_id, segment_id)?;
            fs::remove_file(&path).map_err(|error| {
                Error::io(
                    "complete durable segment deletion",
                    &path,
                    DurabilityOutcome::Unknown,
                    error,
                )
            })?;
            completed_deletions = completed_deletions.saturating_add(1);
            continue;
        }
        if segments.insert(segment_id, path.clone()).is_some() {
            return Err(Error::corruption(
                &path,
                0,
                "duplicate canonical segment ID",
            ));
        }
    }
    if completed_deletions != 0 || removed_temporaries != 0 {
        sync_directory(directory, DurabilityOutcome::Unknown)?;
    }

    for segment_id in segments.keys() {
        if !control.live_segments.contains_key(segment_id)
            && *segment_id < control.checkpoint_next_segment_id
        {
            return Err(Error::corruption(
                &segments[segment_id],
                0,
                "unexplained canonical segment ID",
            ));
        }
    }
    let suffix_ids = control
        .live_segments
        .iter()
        .filter_map(|(segment_id, segment)| {
            (segment.checkpoint_record_count.is_none()
                && *segment_id >= control.checkpoint_next_segment_id)
                .then_some(*segment_id)
        })
        .chain(
            control
                .removed_segments
                .keys()
                .copied()
                .filter(|segment_id| *segment_id >= control.checkpoint_next_segment_id),
        )
        .chain(
            segments
                .keys()
                .copied()
                .filter(|segment_id| !control.live_segments.contains_key(segment_id)),
        )
        .collect::<BTreeSet<_>>();
    let mut expected = Some(control.checkpoint_next_segment_id);
    for segment_id in suffix_ids {
        if expected != Some(segment_id) {
            return Err(Error::corruption(
                directory,
                0,
                format!(
                    "post-checkpoint segment allocation has ID {segment_id}, expected {}",
                    expected.map_or_else(|| "exhausted".to_string(), |id| id.to_string())
                ),
            ));
        }
        expected = segment_id.checked_add(1);
    }
    Ok((segments, completed_deletions, removed_temporaries))
}

fn derive_next_segment_id(
    checkpoint_next: u64,
    live: impl Iterator<Item = u64>,
    removed: impl Iterator<Item = u64>,
) -> Result<u64> {
    let greatest = live.chain(removed).max();
    let derived = match greatest {
        Some(u64::MAX) => return Err(Error::SegmentIdExhausted),
        Some(id) => id.checked_add(1).ok_or(Error::SegmentIdExhausted)?,
        None => 0,
    };
    Ok(checkpoint_next.max(derived))
}

fn coalesce_sequences(sequences: &[u64]) -> Vec<SequenceRange> {
    let mut ranges = Vec::new();
    for sequence in sequences {
        match ranges.last_mut() {
            Some(SequenceRange { start, len })
                if start
                    .checked_add(*len)
                    .is_some_and(|next| next == *sequence) =>
            {
                *len += 1;
            }
            _ => ranges.push(SequenceRange {
                start: *sequence,
                len: 1,
            }),
        }
    }
    ranges
}

fn unix_millis() -> Result<u64> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| Error::Runtime {
            message: format!("system clock is before Unix epoch: {error}"),
        })?;
    u64::try_from(duration.as_millis()).map_err(|_| Error::Runtime {
        message: "Unix millisecond timestamp does not fit u64".to_string(),
    })
}

pub(crate) fn encoded_epoch_bytes(records: &[Record]) -> Result<u64> {
    if records.is_empty() {
        return Err(Error::EmptyAppend);
    }
    records.iter().try_fold(
        crate::format::EPOCH_HEADER_LEN + crate::format::EPOCH_COMMIT_LEN,
        |total, record| {
            let metadata = u64::try_from(record.metadata.len())
                .map_err(|_| Error::invalid_config("metadata length does not fit u64"))?;
            let payload = u64::try_from(record.payload.len())
                .map_err(|_| Error::invalid_config("payload length does not fit u64"))?;
            total
                .checked_add(RECORD_DESCRIPTOR_LEN)
                .and_then(|bytes| bytes.checked_add(metadata))
                .and_then(|bytes| bytes.checked_add(payload))
                .ok_or_else(|| Error::invalid_config("encoded epoch length overflow"))
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use std::fs::OpenOptions;
    use std::io::{Read, Seek, SeekFrom, Write};
    use tempfile::TempDir;

    fn assert_file_byte_accounting(storage: &Storage) {
        let control_bytes = file_len(&storage.config.root.join(CHECKPOINT_FILE))
            .unwrap()
            .checked_add(file_len(&storage.config.root.join(MANIFEST_LOG_FILE)).unwrap())
            .unwrap();
        assert_eq!(storage.manifest.control_file_len().unwrap(), control_bytes);
        assert_eq!(
            storage.actual_file_bytes,
            storage.calculate_actual_file_bytes_from_disk().unwrap()
        );
    }

    fn config(directory: &TempDir) -> Config {
        Config::new(directory.path(), Capacity::Unbounded)
            .with_max_epoch_bytes(1024 * 1024)
            .with_segment_bytes(2 * 1024 * 1024)
            .with_max_commit_bytes(2 * 1024 * 1024)
    }

    #[test]
    fn manifest_compaction_policy_uses_log_and_capacity_thresholds() {
        assert!(!manifest_compaction_required(
            MANIFEST_COMPACTION_TRIGGER_BYTES - 1,
            100,
            100,
            Capacity::Unbounded,
        ));
        assert!(manifest_compaction_required(
            MANIFEST_COMPACTION_TRIGGER_BYTES,
            100,
            100,
            Capacity::Unbounded,
        ));
        let bounded = Capacity::Bounded {
            total_bytes: 200,
            when_full: crate::config::FullPolicy::RejectNew,
        };
        assert!(!manifest_compaction_required(1, 100, 100, bounded));
        assert!(manifest_compaction_required(1, 101, 100, bounded));
    }

    #[test]
    fn file_byte_accounting_tracks_every_durable_transition() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(91);
        {
            let mut storage = Storage::open(config(&directory)).unwrap();
            assert_file_byte_accounting(&storage);

            let first = storage
                .append_group(vec![AppendUnit {
                    stream_id,
                    records: vec![Record::new(Bytes::from_static(b"first"))],
                }])
                .unwrap()
                .remove(0)
                .remove(0);
            assert_file_byte_accounting(&storage);

            let second = storage
                .append_group(vec![AppendUnit {
                    stream_id,
                    records: vec![Record::new(Bytes::from_static(b"second"))],
                }])
                .unwrap()
                .remove(0)
                .remove(0);
            assert_file_byte_accounting(&storage);

            storage.seal_active(SealReason::Size).unwrap();
            assert_file_byte_accounting(&storage);

            storage.compact_manifest().unwrap();
            assert_file_byte_accounting(&storage);

            storage
                .release_group(vec![ReleaseUnit {
                    stream_id,
                    ids: vec![first, second],
                }])
                .unwrap();
            assert_file_byte_accounting(&storage);

            let report = storage.reclaim(ReclaimKind::Explicit).unwrap();
            assert_eq!(report.segments, 1);
            assert_file_byte_accounting(&storage);
        }

        let storage = Storage::open(config(&directory)).unwrap();
        assert_file_byte_accounting(&storage);
        assert_eq!(storage.stream_stats(stream_id).pending_records, 0);
    }

    #[test]
    fn segment_stream_count_tracks_appends_and_recovery() {
        let directory = TempDir::new().unwrap();
        let first = StreamId::new(1);
        let second = StreamId::new(2);
        let third = StreamId::new(3);
        {
            let mut storage = Storage::open(config(&directory)).unwrap();
            storage
                .append_group(vec![
                    AppendUnit {
                        stream_id: first,
                        records: vec![Record::new(Bytes::from_static(b"first"))],
                    },
                    AppendUnit {
                        stream_id: second,
                        records: vec![Record::new(Bytes::from_static(b"second"))],
                    },
                ])
                .unwrap();
            storage
                .append_group(vec![AppendUnit {
                    stream_id: first,
                    records: vec![Record::new(Bytes::from_static(b"again"))],
                }])
                .unwrap();
            let active = storage.active_segment.unwrap();
            assert_eq!(storage.segments[&active].unique_stream_count(), 2);
            assert_eq!(storage.streams[&first].last_segment_id, Some(active));
            assert_eq!(storage.streams[&second].last_segment_id, Some(active));
            storage.seal_active(SealReason::Size).unwrap();
            storage
                .append_group(vec![
                    AppendUnit {
                        stream_id: first,
                        records: vec![Record::new(Bytes::from_static(b"new segment"))],
                    },
                    AppendUnit {
                        stream_id: third,
                        records: vec![Record::new(Bytes::from_static(b"third"))],
                    },
                ])
                .unwrap();
            let next = storage.active_segment.unwrap();
            assert_ne!(next, active);
            assert_eq!(storage.segments[&active].unique_stream_count(), 2);
            assert_eq!(storage.segments[&next].unique_stream_count(), 2);
            assert_eq!(storage.streams[&first].last_segment_id, Some(next));
            assert_eq!(storage.streams[&second].last_segment_id, Some(active));
            assert_eq!(storage.streams[&third].last_segment_id, Some(next));
        }

        let mut storage = Storage::open(config(&directory)).unwrap();
        let active = storage.active_segment.unwrap();
        let sealed = *storage.segments.keys().next().unwrap();
        assert_ne!(active, sealed);
        assert_eq!(storage.segments[&sealed].unique_stream_count(), 2);
        assert_eq!(storage.segments[&active].unique_stream_count(), 2);
        assert_eq!(storage.streams[&first].last_segment_id, Some(active));
        assert_eq!(storage.streams[&second].last_segment_id, Some(sealed));
        assert_eq!(storage.streams[&third].last_segment_id, Some(active));

        storage
            .append_group(vec![AppendUnit {
                stream_id: second,
                records: vec![Record::new(Bytes::from_static(b"second again"))],
            }])
            .unwrap();
        assert_eq!(storage.segments[&active].unique_stream_count(), 3);
        assert_eq!(storage.streams[&second].last_segment_id, Some(active));
    }

    #[test]
    fn append_release_reclaim_and_recover() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(7);
        let ids = {
            let mut storage = Storage::open(config(&directory)).unwrap();
            let ids = storage
                .append_group(vec![AppendUnit {
                    stream_id,
                    records: vec![Record::new(Bytes::from_static(b"one"))],
                }])
                .unwrap()
                .remove(0);
            assert_eq!(storage.commit_stats().append_groups, 1);
            assert_eq!(storage.commit_stats().append_records, 1);
            let snapshot = storage
                .read(stream_id, ReadLimits::new(8, 1024))
                .unwrap()
                .unwrap();
            assert_eq!(snapshot[0].payload, Bytes::from_static(b"one"));
            storage
                .release_group(vec![ReleaseUnit {
                    stream_id,
                    ids: ids.clone(),
                }])
                .unwrap();
            assert_eq!(storage.commit_stats().release_groups, 1);
            assert_eq!(storage.commit_stats().release_records, 1);
            let report = storage.reclaim(ReclaimKind::Explicit).unwrap();
            assert_eq!(report.segments, 1);
            assert_eq!(storage.maintenance_stats().explicit_reclaim_passes, 1);
            assert_eq!(storage.maintenance_stats().reclaimed_segments, 1);
            ids
        };

        let storage = Storage::open(config(&directory)).unwrap();
        assert_eq!(storage.known_streams(), vec![stream_id]);
        assert!(storage
            .read(stream_id, ReadLimits::new(8, 1024))
            .unwrap()
            .is_none());
        assert_eq!(ids[0].stream_id(), stream_id);
    }

    #[test]
    fn multi_frame_manifest_group_recovers_every_release() {
        let directory = TempDir::new().unwrap();
        let first_stream = StreamId::new(81);
        let second_stream = StreamId::new(82);
        {
            let mut storage = Storage::open(config(&directory)).unwrap();
            let mut ids = storage
                .append_group(vec![
                    AppendUnit {
                        stream_id: first_stream,
                        records: vec![Record::new(Bytes::from_static(b"first"))],
                    },
                    AppendUnit {
                        stream_id: second_stream,
                        records: vec![Record::new(Bytes::from_static(b"second"))],
                    },
                ])
                .unwrap();
            storage
                .release_group(vec![
                    ReleaseUnit {
                        stream_id: first_stream,
                        ids: ids.remove(0),
                    },
                    ReleaseUnit {
                        stream_id: second_stream,
                        ids: ids.remove(0),
                    },
                ])
                .unwrap();
            assert_eq!(storage.commit_stats().release_groups, 1);
            assert_eq!(storage.commit_stats().release_units, 2);
            assert_eq!(
                storage.manifest.file_len(),
                MANIFEST_LOG_HEADER_LEN + 2 * (MANIFEST_FRAME_HEADER_LEN + 40)
            );
        }

        let storage = Storage::open(config(&directory)).unwrap();
        assert!(storage
            .read(first_stream, ReadLimits::new(1, 1024))
            .unwrap()
            .is_none());
        assert!(storage
            .read(second_stream, ReadLimits::new(1, 1024))
            .unwrap()
            .is_none());
    }

    #[test]
    fn coalesced_read_preserves_order_across_released_gaps() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(70);
        let mut storage = Storage::open(config(&directory)).unwrap();
        let ids = storage
            .append_group(vec![AppendUnit {
                stream_id,
                records: (0_u8..4)
                    .map(|value| Record {
                        metadata: Bytes::from(vec![value; 8]),
                        payload: Bytes::from(vec![value; 64]),
                    })
                    .collect(),
            }])
            .unwrap()
            .remove(0);
        storage
            .release_group(vec![ReleaseUnit {
                stream_id,
                ids: vec![ids[1], ids[2]],
            }])
            .unwrap();

        let snapshot = storage
            .read(stream_id, ReadLimits::new(4, 256))
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.len(), 2);
        assert_eq!(snapshot[0].id, ids[0]);
        assert_eq!(snapshot[0].metadata, Bytes::from(vec![0; 8]));
        assert_eq!(snapshot[0].payload, Bytes::from(vec![0; 64]));
        assert_eq!(snapshot[1].id, ids[3]);
        assert_eq!(snapshot[1].metadata, Bytes::from(vec![3; 8]));
        assert_eq!(snapshot[1].payload, Bytes::from(vec![3; 64]));
    }

    #[test]
    fn coalesced_read_fails_the_snapshot_on_body_corruption() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(71);
        let mut storage = Storage::open(config(&directory)).unwrap();
        storage
            .append_group(vec![AppendUnit {
                stream_id,
                records: (0_u8..4)
                    .map(|value| Record {
                        metadata: Bytes::from(vec![value; 8]),
                        payload: Bytes::from(vec![value; 64]),
                    })
                    .collect(),
            }])
            .unwrap();
        let segment_id = storage.active_segment.unwrap();
        let path = storage.segments[&segment_id].path.clone();
        let payload_offset = storage.published.read().unwrap().segments[&segment_id].records[2]
            .payload_offset(&path)
            .unwrap();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        file.seek(SeekFrom::Start(payload_offset)).unwrap();
        let mut byte = [0_u8; 1];
        file.read_exact(&mut byte).unwrap();
        byte[0] ^= 0xff;
        file.seek(SeekFrom::Start(payload_offset)).unwrap();
        file.write_all(&byte).unwrap();
        file.sync_data().unwrap();

        assert!(matches!(
            storage.read(stream_id, ReadLimits::new(4, 256)),
            Err(Error::Corruption { offset, .. }) if offset == payload_offset
        ));
    }

    #[test]
    fn checkpointed_active_segment_with_unpublished_seal_recovers_in_inspect_and_open() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(73);
        let kept_id = {
            let mut storage = Storage::open(config(&directory)).unwrap();
            let ids = storage
                .append_group(vec![AppendUnit {
                    stream_id,
                    records: vec![
                        Record::new(Bytes::from_static(b"released-before-checkpoint")),
                        Record::new(Bytes::from_static(b"survives-unpublished-seal")),
                    ],
                }])
                .unwrap()
                .remove(0);
            storage
                .release_group(vec![ReleaseUnit {
                    stream_id,
                    ids: vec![ids[0]],
                }])
                .unwrap();
            storage.compact_manifest().unwrap();
            let active = storage.active_segment.unwrap();
            storage
                .segments
                .get_mut(&active)
                .unwrap()
                .seal_data()
                .unwrap();
            ids[1]
        };

        let inspection = crate::ops::inspect(directory.path()).unwrap();
        assert_eq!(inspection.pending_repairs.unpublished_segment_seals, 1);
        assert_eq!(inspection.pending_records, 1);
        assert_eq!(inspection.segments.len(), 1);
        assert_eq!(inspection.segments[0].unreleased_records, 1);
        assert_eq!(inspection.segments[0].pinning_streams, vec![stream_id]);

        let verify_report =
            crate::ops::verify(directory.path(), crate::ops::VerifyLevel::Full).unwrap();
        assert_eq!(verify_report.records_verified, 2);
        assert_eq!(verify_report.payload_records_verified, 2);

        let dumped =
            crate::ops::dump_stream(directory.path(), stream_id, None, ReadLimits::new(4, 1024))
                .unwrap();
        assert_eq!(dumped.len(), 1);
        assert_eq!(dumped[0].id, kept_id);

        let recovered = Storage::open(config(&directory)).unwrap();
        assert_eq!(recovered.recovery_stats().completed_segment_seals, 1);
        assert_eq!(recovered.stream_stats(stream_id).pending_records, 1);
        let snapshot = recovered
            .read(stream_id, ReadLimits::new(4, 1024))
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].id, kept_id);
        assert_eq!(
            snapshot[0].payload,
            Bytes::from_static(b"survives-unpublished-seal")
        );
    }

    #[test]
    fn bounded_coalesced_read_preserves_records_across_span_splits() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(72);
        let mut storage = Storage::open(
            config(&directory)
                .with_max_epoch_bytes(2 * 1024 * 1024)
                .with_segment_bytes(3 * 1024 * 1024)
                .with_max_commit_bytes(2 * 1024 * 1024),
        )
        .unwrap();
        let expected = (0_u8..20)
            .map(|value| Record {
                metadata: Bytes::from(vec![value; 8]),
                payload: Bytes::from(vec![value; 64 * 1024]),
            })
            .collect::<Vec<_>>();
        let ids = storage
            .append_group(vec![AppendUnit {
                stream_id,
                records: expected.clone(),
            }])
            .unwrap()
            .remove(0);

        let snapshot = storage
            .read(stream_id, ReadLimits::new(expected.len(), 2 * 1024 * 1024))
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.len(), expected.len());
        for ((pending, expected), id) in snapshot.iter().zip(&expected).zip(ids) {
            assert_eq!(pending.id, id);
            assert_eq!(pending.metadata, expected.metadata);
            assert_eq!(pending.payload, expected.payload);
        }
    }

    #[test]
    fn vectored_epoch_write_preserves_records_across_platform_iovec_bounds() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(73);
        let expected = (0_u16..500)
            .map(|index| {
                let value = (index % 251) as u8;
                Record {
                    metadata: if index % 3 == 0 {
                        Bytes::new()
                    } else {
                        Bytes::from(vec![value; 8])
                    },
                    payload: if index % 4 == 0 {
                        Bytes::new()
                    } else {
                        Bytes::from(vec![value; 64])
                    },
                }
            })
            .collect::<Vec<_>>();
        let ids = {
            let mut storage = Storage::open(config(&directory)).unwrap();
            storage
                .append_group(vec![AppendUnit {
                    stream_id,
                    records: expected.clone(),
                }])
                .unwrap()
                .remove(0)
        };

        let storage = Storage::open(config(&directory)).unwrap();
        let snapshot = storage
            .read(stream_id, ReadLimits::new(expected.len(), 64 * 500))
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.len(), expected.len());
        for ((pending, expected), id) in snapshot.iter().zip(&expected).zip(ids) {
            assert_eq!(pending.id, id);
            assert_eq!(pending.metadata, expected.metadata);
            assert_eq!(pending.payload, expected.payload);
        }
    }

    #[test]
    fn bounded_release_keeps_a_small_durable_manifest_suffix() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(8);
        let bounded = Config::new(
            directory.path(),
            Capacity::Bounded {
                total_bytes: 16 * 1024 * 1024,
                when_full: crate::config::FullPolicy::RejectNew,
            },
        )
        .with_max_epoch_bytes(128 * 1024)
        .with_segment_bytes(256 * 1024)
        .with_max_release_records(1024)
        .with_max_commit_bytes(256 * 1024);
        {
            let mut storage = Storage::open(bounded.clone()).unwrap();
            let id = storage
                .append_group(vec![AppendUnit {
                    stream_id,
                    records: vec![Record::new(Bytes::from_static(b"pending"))],
                }])
                .unwrap()
                .remove(0)
                .remove(0);
            storage
                .release_group(vec![ReleaseUnit {
                    stream_id,
                    ids: vec![id],
                }])
                .unwrap();
            assert_eq!(storage.maintenance_stats().manifest_compactions, 0);
            assert!(storage.manifest.file_len() > MANIFEST_LOG_HEADER_LEN);
        }

        let storage = Storage::open(bounded).unwrap();
        assert_eq!(storage.stream_stats(stream_id).pending_records, 0);
    }

    #[test]
    fn automatic_reclaim_limits_and_batches_each_storage_job() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(9);
        let compact_segments = Config::new(directory.path(), Capacity::Unbounded)
            .with_max_epoch_bytes(128 * 1024)
            .with_segment_bytes(160 * 1024)
            .with_max_release_records(1024)
            .with_max_commit_bytes(256 * 1024);
        {
            let mut storage = Storage::open(compact_segments.clone()).unwrap();
            let mut ids = Vec::new();
            for value in 0_u8..10 {
                ids.extend(
                    storage
                        .append_group(vec![AppendUnit {
                            stream_id,
                            records: vec![Record::new(Bytes::from(vec![value; 120 * 1024]))],
                        }])
                        .unwrap()
                        .remove(0),
                );
            }
            storage
                .release_group(vec![ReleaseUnit { stream_id, ids }])
                .unwrap();

            let first = storage.reclaim(ReclaimKind::Automatic).unwrap();
            assert_eq!(first.segments, 4);
            assert!(storage.has_automatic_reclaim_work());
            let second = storage.reclaim(ReclaimKind::Automatic).unwrap();
            assert_eq!(second.segments, 4);
            assert!(storage.has_automatic_reclaim_work());
            let third = storage.reclaim(ReclaimKind::Automatic).unwrap();
            assert_eq!(third.segments, 2);
            assert!(!storage.has_automatic_reclaim_work());
            assert_eq!(storage.maintenance_stats().automatic_reclaim_passes, 3);
            assert_eq!(storage.maintenance_stats().manifest_compactions, 1);
        }

        let storage = Storage::open(compact_segments).unwrap();
        assert_eq!(storage.stream_stats(stream_id).pending_records, 0);
        assert_eq!(storage.storage_stats().unwrap().live_segments, 0);
    }

    #[test]
    fn explicit_reclaim_finishes_all_bounded_batches_in_one_pass() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(10);
        let config = Config::new(directory.path(), Capacity::Unbounded)
            .with_max_epoch_bytes(128 * 1024)
            .with_segment_bytes(160 * 1024)
            .with_max_release_records(1024)
            .with_max_commit_bytes(256 * 1024);
        let mut storage = Storage::open(config).unwrap();
        let mut ids = Vec::new();
        for value in 0_u8..10 {
            ids.extend(
                storage
                    .append_group(vec![AppendUnit {
                        stream_id,
                        records: vec![Record::new(Bytes::from(vec![value; 120 * 1024]))],
                    }])
                    .unwrap()
                    .remove(0),
            );
        }
        storage
            .release_group(vec![ReleaseUnit { stream_id, ids }])
            .unwrap();

        let report = storage.reclaim(ReclaimKind::Explicit).unwrap();
        assert_eq!(report.segments, 10);
        assert_eq!(storage.maintenance_stats().explicit_reclaim_passes, 1);
        assert_eq!(storage.maintenance_stats().reclaimed_segments, 10);
        assert_eq!(storage.storage_stats().unwrap().live_segments, 0);
    }

    #[test]
    fn release_frame_alone_excludes_record_after_recovery() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(11);
        {
            let mut storage = Storage::open(config(&directory)).unwrap();
            let id = storage
                .append_group(vec![AppendUnit {
                    stream_id,
                    records: vec![Record::new(Bytes::from_static(b"pending"))],
                }])
                .unwrap()
                .remove(0)
                .remove(0);
            storage
                .release_group(vec![ReleaseUnit {
                    stream_id,
                    ids: vec![id],
                }])
                .unwrap();
        }

        let storage = Storage::open(config(&directory)).unwrap();
        assert!(storage
            .read(stream_id, ReadLimits::new(1, 1024))
            .unwrap()
            .is_none());
    }

    #[test]
    fn incomplete_active_epoch_is_repaired_but_complete_corruption_fails() {
        let repair_root = TempDir::new().unwrap();
        let stream_id = StreamId::new(13);
        {
            let mut storage = Storage::open(config(&repair_root)).unwrap();
            for payload in [b"first".as_slice(), b"second".as_slice()] {
                storage
                    .append_group(vec![AppendUnit {
                        stream_id,
                        records: vec![Record::new(Bytes::copy_from_slice(payload))],
                    }])
                    .unwrap();
            }
        }
        let path = segment_path(&repair_root.path().join(files::SEGMENTS_DIRECTORY), 0);
        let length = fs::metadata(&path).unwrap().len();
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(length - 1)
            .unwrap();
        let repaired = Storage::open(config(&repair_root)).unwrap();
        assert_eq!(repaired.recovery_stats().repaired_active_tails, 1);
        let snapshot = repaired
            .read(stream_id, ReadLimits::new(8, 1024))
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].payload, Bytes::from_static(b"first"));

        let corrupt_root = TempDir::new().unwrap();
        {
            let mut storage = Storage::open(config(&corrupt_root)).unwrap();
            storage
                .append_group(vec![AppendUnit {
                    stream_id,
                    records: vec![Record::new(Bytes::from_static(b"complete"))],
                }])
                .unwrap();
        }
        let path = segment_path(&corrupt_root.path().join(files::SEGMENTS_DIRECTORY), 0);
        flip_last_byte(&path);
        assert!(matches!(
            Storage::open(config(&corrupt_root)),
            Err(Error::Corruption { .. })
        ));
    }

    #[test]
    fn recovery_reports_completion_of_an_unpublished_segment_seal() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(14);
        {
            let mut storage = Storage::open(config(&directory)).unwrap();
            storage
                .append_group(vec![AppendUnit {
                    stream_id,
                    records: vec![Record::new(Bytes::from_static(b"sealed"))],
                }])
                .unwrap();
            let active = storage.active_segment.unwrap();
            storage
                .segments
                .get_mut(&active)
                .unwrap()
                .seal_data()
                .unwrap();
        }

        {
            let recovered = Storage::open(config(&directory)).unwrap();
            assert_eq!(recovered.recovery_stats().completed_segment_seals, 1);
            assert_eq!(recovered.stream_stats(stream_id).pending_records, 1);
        }

        let stable = Storage::open(config(&directory)).unwrap();
        assert_eq!(stable.recovery_stats().completed_segment_seals, 0);
        assert_eq!(stable.recovery_stats().manifest_frames_scanned, 1);
    }

    #[test]
    fn checkpoint_baseline_damage_fails_without_truncating_the_segment() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(15);
        {
            let mut storage = Storage::open(config(&directory)).unwrap();
            for payload in [b"first".as_slice(), b"checkpointed".as_slice()] {
                storage
                    .append_group(vec![AppendUnit {
                        stream_id,
                        records: vec![Record::new(Bytes::copy_from_slice(payload))],
                    }])
                    .unwrap();
            }
            storage.compact_manifest().unwrap();
        }

        let path = segment_path(&directory.path().join(files::SEGMENTS_DIRECTORY), 0);
        let damaged_length = fs::metadata(&path).unwrap().len() - 1;
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(damaged_length).unwrap();
        file.sync_data().unwrap();
        drop(file);

        assert!(matches!(
            Storage::open(config(&directory)),
            Err(Error::Corruption { .. })
        ));
        assert_eq!(fs::metadata(&path).unwrap().len(), damaged_length);
    }

    #[test]
    fn incomplete_tail_after_checkpoint_baseline_is_repaired() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(16);
        {
            let mut storage = Storage::open(config(&directory)).unwrap();
            storage
                .append_group(vec![AppendUnit {
                    stream_id,
                    records: vec![Record::new(Bytes::from_static(b"checkpointed"))],
                }])
                .unwrap();
            storage.compact_manifest().unwrap();
            storage
                .append_group(vec![AppendUnit {
                    stream_id,
                    records: vec![Record::new(Bytes::from_static(b"incomplete"))],
                }])
                .unwrap();
        }

        let path = segment_path(&directory.path().join(files::SEGMENTS_DIRECTORY), 0);
        let damaged_length = fs::metadata(&path).unwrap().len() - 1;
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(damaged_length).unwrap();
        file.sync_data().unwrap();
        drop(file);

        let recovered = Storage::open(config(&directory)).unwrap();
        assert_eq!(recovered.recovery_stats().repaired_active_tails, 1);
        let snapshot = recovered
            .read(stream_id, ReadLimits::new(8, 1024))
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].payload, Bytes::from_static(b"checkpointed"));
    }

    #[test]
    fn incomplete_manifest_frame_is_repaired_but_complete_corruption_fails() {
        let repair_root = TempDir::new().unwrap();
        let stream_id = StreamId::new(17);
        {
            let mut storage = Storage::open(config(&repair_root)).unwrap();
            let ids = storage
                .append_group(vec![AppendUnit {
                    stream_id,
                    records: vec![
                        Record::new(Bytes::from_static(b"first")),
                        Record::new(Bytes::from_static(b"second")),
                    ],
                }])
                .unwrap()
                .remove(0);
            storage
                .release_group(vec![ReleaseUnit {
                    stream_id,
                    ids: vec![ids[0]],
                }])
                .unwrap();
        }
        let manifest = repair_root.path().join(MANIFEST_LOG_FILE);
        let length = fs::metadata(&manifest).unwrap().len();
        OpenOptions::new()
            .write(true)
            .open(&manifest)
            .unwrap()
            .set_len(length - 1)
            .unwrap();
        let repaired = Storage::open(config(&repair_root)).unwrap();
        assert_eq!(repaired.recovery_stats().repaired_manifest_tails, 1);
        assert_eq!(repaired.stream_stats(stream_id).pending_records, 2);

        let corrupt_root = TempDir::new().unwrap();
        {
            let mut storage = Storage::open(config(&corrupt_root)).unwrap();
            let ids = storage
                .append_group(vec![AppendUnit {
                    stream_id,
                    records: vec![
                        Record::new(Bytes::from_static(b"first")),
                        Record::new(Bytes::from_static(b"second")),
                    ],
                }])
                .unwrap()
                .remove(0);
            storage
                .release_group(vec![ReleaseUnit {
                    stream_id,
                    ids: vec![ids[0]],
                }])
                .unwrap();
        }
        let manifest = corrupt_root.path().join(MANIFEST_LOG_FILE);
        flip_last_byte(&manifest);
        assert!(matches!(
            Storage::open(config(&corrupt_root)),
            Err(Error::Corruption { .. })
        ));
    }

    #[test]
    fn missing_control_peer_cannot_reset_nonempty_durable_state() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(19);
        {
            let mut storage = Storage::open(config(&directory)).unwrap();
            let id = storage
                .append_group(vec![AppendUnit {
                    stream_id,
                    records: vec![Record::new(Bytes::from_static(b"record"))],
                }])
                .unwrap()
                .remove(0)
                .remove(0);
            storage
                .release_group(vec![ReleaseUnit {
                    stream_id,
                    ids: vec![id],
                }])
                .unwrap();
            storage.reclaim(ReclaimKind::Explicit).unwrap();
        }
        fs::remove_file(directory.path().join(MANIFEST_LOG_FILE)).unwrap();
        assert!(matches!(
            Storage::open(config(&directory)),
            Err(Error::Corruption { .. })
        ));
    }

    #[test]
    fn expired_active_segment_seals_at_the_reactor_deadline_boundary() {
        let directory = TempDir::new().unwrap();
        let mut storage = Storage::open(
            config(&directory).with_max_segment_age(std::time::Duration::from_millis(100)),
        )
        .unwrap();
        storage
            .append_group(vec![AppendUnit {
                stream_id: StreamId::new(23),
                records: vec![Record::new(Bytes::from_static(b"age"))],
            }])
            .unwrap();
        let active = storage.active_segment.unwrap();
        storage
            .segments
            .get_mut(&active)
            .unwrap()
            .header
            .created_at_unix_millis = unix_millis().unwrap().saturating_sub(100);
        assert_eq!(
            storage.next_age_delay().unwrap(),
            Some(std::time::Duration::ZERO)
        );
        assert!(storage.seal_expired().unwrap());
        assert!(storage.segments[&active].footer.is_some());
        assert!(storage.active_segment.is_none());
    }

    #[test]
    fn append_commit_group_rolls_over_as_one_physical_unit() {
        let directory = TempDir::new().unwrap();
        let config = Config::new(directory.path(), Capacity::Unbounded)
            .with_max_epoch_bytes(256)
            .with_segment_bytes(500)
            .with_max_release_records(8)
            .with_max_commit_bytes(404);
        let mut storage = Storage::open(config).unwrap();
        storage
            .append_group(vec![AppendUnit {
                stream_id: StreamId::new(29),
                records: vec![Record::new(Bytes::from(vec![0_u8; 72]))],
            }])
            .unwrap();

        let ids = storage
            .append_group(vec![
                AppendUnit {
                    stream_id: StreamId::new(29),
                    records: vec![Record::new(Bytes::from(vec![1_u8; 22]))],
                },
                AppendUnit {
                    stream_id: StreamId::new(30),
                    records: vec![Record::new(Bytes::from(vec![2_u8; 22]))],
                },
            ])
            .unwrap();

        assert_eq!(storage.segments.len(), 2);
        assert!(storage.segments[&0].footer.is_some());
        assert_eq!(storage.segments[&1].epochs.len(), 2);
        assert_eq!(storage.segments[&1].record_count(), 2);
        assert_eq!(storage.active_segment, Some(1));
        assert_eq!(ids[0][0].sequence(), 1);
        assert_eq!(ids[1][0].sequence(), 0);
    }

    #[test]
    fn post_checkpoint_segment_id_gap_fails_closed() {
        let directory = TempDir::new().unwrap();
        {
            let _storage = Storage::open(config(&directory)).unwrap();
        }
        let root_path = directory.path().join(ROOT_FILE);
        let root = RootSuperblock::decode(&read_complete_file(&root_path).unwrap()).unwrap();
        let segments = directory.path().join(files::SEGMENTS_DIRECTORY);
        for (segment_id, sequence) in [(0, 0), (2, 1)] {
            let epoch = PreparedEpoch::new(
                StreamId::new(31),
                sequence,
                vec![Record::new(Bytes::from_static(b"record"))],
            )
            .unwrap();
            let (segment, _, _) = Segment::create(
                &segments,
                root.root_id,
                segment_id,
                unix_millis().unwrap(),
                vec![epoch],
            )
            .unwrap();
            drop(segment);
        }

        assert!(matches!(
            Storage::open(config(&directory)),
            Err(Error::Corruption { .. })
        ));
    }

    #[test]
    fn lower_reopen_writer_bound_seals_an_oversized_active_segment() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(33);
        {
            let mut storage = Storage::open(
                Config::new(directory.path(), Capacity::Unbounded)
                    .with_max_epoch_bytes(512)
                    .with_segment_bytes(1_000)
                    .with_max_release_records(8)
                    .with_max_commit_bytes(512),
            )
            .unwrap();
            storage
                .append_group(vec![AppendUnit {
                    stream_id,
                    records: vec![Record::new(Bytes::from(vec![0_u8; 300]))],
                }])
                .unwrap();
        }

        let mut storage = Storage::open(
            Config::new(directory.path(), Capacity::Unbounded)
                .with_max_epoch_bytes(256)
                .with_segment_bytes(400)
                .with_max_release_records(8)
                .with_max_commit_bytes(256),
        )
        .unwrap();
        storage
            .append_group(vec![AppendUnit {
                stream_id,
                records: vec![Record::new(Bytes::from_static(b"new bound"))],
            }])
            .unwrap();

        assert_eq!(storage.segments.len(), 2);
        assert!(storage.segments[&0].footer.is_some());
        assert_eq!(storage.active_segment, Some(1));
        assert_eq!(storage.stream_stats(stream_id).pending_records, 2);
    }

    #[test]
    fn sequence_gap_inside_one_segment_fails_closed() {
        let directory = TempDir::new().unwrap();
        {
            let _storage = Storage::open(config(&directory)).unwrap();
        }
        let root_path = directory.path().join(ROOT_FILE);
        let root = RootSuperblock::decode(&read_complete_file(&root_path).unwrap()).unwrap();
        let stream_id = StreamId::new(35);
        let epochs = vec![
            PreparedEpoch::new(stream_id, 0, vec![Record::new(Bytes::from_static(b"zero"))])
                .unwrap(),
            PreparedEpoch::new(stream_id, 2, vec![Record::new(Bytes::from_static(b"gap"))])
                .unwrap(),
        ];
        let (segment, _, _) = Segment::create(
            &directory.path().join(files::SEGMENTS_DIRECTORY),
            root.root_id,
            0,
            unix_millis().unwrap(),
            epochs,
        )
        .unwrap();
        drop(segment);

        assert!(matches!(
            Storage::open(config(&directory)),
            Err(Error::Corruption { .. })
        ));
    }

    #[test]
    fn active_checkpoint_segment_that_gains_records_and_seals_in_log_recovers() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(1);
        let cfg = Config::spool(directory.path(), 32 * 1024, crate::FullPolicy::DropOldest)
            .with_segment_bytes(4 * 1024)
            .with_max_epoch_bytes(3_800)
            .with_max_commit_bytes(3_800);
        {
            let mut storage = Storage::open(cfg.clone()).unwrap();
            storage
                .append_group(vec![AppendUnit {
                    stream_id,
                    records: vec![Record::new(vec![b'a'; 512])],
                }])
                .unwrap();
            // Compact `MANIFEST.chk` while segment 0 is still `Active` with 1 record.
            storage.compact_manifest().unwrap();
            // Append more records into segment 0 and roll over so `SegmentSealed(0)` is logged in
            // `MANIFEST.log` after segment 0 grew past its checkpoint record count!
            for _ in 0..8 {
                storage
                    .append_group(vec![AppendUnit {
                        stream_id,
                        records: vec![Record::new(vec![b'b'; 900])],
                    }])
                    .unwrap();
            }
        }
        let snap = crate::ops::inspect(directory.path()).unwrap();
        assert!(snap.pending_records > 0);
        let reopened = Storage::open(cfg).unwrap();
        assert_eq!(
            reopened.storage_stats().unwrap().pending_records,
            snap.pending_records
        );
    }

    fn flip_last_byte(path: &Path) {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        let length = file.metadata().unwrap().len();
        file.seek(SeekFrom::Start(length - 1)).unwrap();
        let mut byte = [0_u8; 1];
        file.read_exact(&mut byte).unwrap();
        byte[0] ^= 1;
        file.seek(SeekFrom::Start(length - 1)).unwrap();
        file.write_all(&byte).unwrap();
        file.sync_data().unwrap();
    }
}
