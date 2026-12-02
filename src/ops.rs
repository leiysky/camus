//! Offline and read-only operational tooling for Camus storage roots.
//!
//! These functions operate directly on a filesystem root without starting an
//! async [`crate::Log`] reactor:
//!
//! - [`inspect`], [`verify`], and [`dump_stream`] are strictly read-only: they
//!   open artifacts with `O_RDONLY`, acquire a non-blocking shared lock when
//!   `camus.lock` is present, and never create, truncate, or delete files. They
//!   can safely inspect closed roots, crashed forensic copies, and read-only
//!   filesystem snapshots, while returning [`crate::Error::RootInUse`] if a live
//!   writer currently owns the root.
//! - [`repair`] and [`purge_stream`] acquire the exclusive root lock, execute
//!   deterministic crash recovery and bounded maintenance on an existing root,
//!   and never initialize a brand-new root in an empty directory.
//!
//! Because these functions perform synchronous filesystem I/O, callers invoking
//! them from an async executor should run them on a blocking thread pool.

use crate::config::{Capacity, Config};
use crate::error::{Error, Result};
use crate::model::{EvictReport, ReadLimits, ReclaimReport, RecordId, RecoveryStats, StreamId};
use crate::storage::{
    read_records_from_file, verify_record_checksums_streaming, ReadonlyRoot, ReclaimKind, Storage,
    StoredRecord,
};
use bytes::Bytes;
use std::collections::BTreeSet;
use std::fmt;
use std::ops::Bound;
use std::path::Path;
use std::time::{Duration, Instant};

const VERIFY_SCRATCH_BYTES: usize = 256 * 1024;

/// Lifecycle state of one physical segment observed during [`inspect`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SegmentState {
    /// Open write-frontier segment without a seal footer.
    Active,
    /// Sealed immutable segment that still holds unreleased records.
    Sealed,
    /// Sealed immutable segment whose records are all released.
    Reclaimable,
}

impl SegmentState {
    /// Returns a stable snake-case label for this state.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Sealed => "sealed",
            Self::Reclaimable => "reclaimable",
        }
    }
}

impl fmt::Display for SegmentState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Non-destructive crash-recovery actions observed by a read-only scan.
///
/// When [`PendingRepairs::has_any`] is `true`, opening the root with
/// [`crate::Log::open`] or running [`repair`] will apply these exact documented
/// format-v1 recovery completions on disk.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct PendingRepairs {
    /// Trailing incomplete `MANIFEST.log` bytes that recovery will truncate.
    pub repaired_manifest_tail_bytes: u64,
    /// Trailing incomplete active-segment bytes that recovery will truncate.
    pub repaired_active_tail_bytes: u64,
    /// Physically sealed segments whose `SegmentSealed` frame is not yet logged.
    pub unpublished_segment_seals: u64,
    /// Segments with a durable `SegmentRemoved` frame whose file still exists.
    pub unlinked_removed_segments: u64,
    /// Uncommitted `.tmp` control or segment files that recovery will delete.
    pub temporary_files: u64,
    /// Empty root whose initial control-file pair was interrupted mid-creation.
    pub incomplete_empty_root_control: bool,
}

impl PendingRepairs {
    /// Returns whether any on-disk recovery action is pending.
    #[must_use]
    pub const fn has_any(&self) -> bool {
        self.repaired_manifest_tail_bytes != 0
            || self.repaired_active_tail_bytes != 0
            || self.unpublished_segment_seals != 0
            || self.unlinked_removed_segments != 0
            || self.temporary_files != 0
            || self.incomplete_empty_root_control
    }
}

/// Per-segment physical and stream-pinning summary from [`inspect`].
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct SegmentInspection {
    /// Monotonic physical segment identifier.
    pub segment_id: u64,
    /// Current lifecycle state after simulated recovery.
    pub state: SegmentState,
    /// Segment creation timestamp recorded in the segment header.
    pub created_at_unix_millis: u64,
    /// Authoritative segment bytes after any active-tail truncation.
    pub file_bytes: u64,
    /// Raw on-disk file length prior to any active-tail truncation.
    pub raw_file_bytes: u64,
    /// Number of complete committed epochs in this segment.
    pub epochs: u64,
    /// Total committed records in this segment.
    pub total_records: u64,
    /// Number of records in this segment that have not yet been released.
    pub unreleased_records: u64,
    /// Sum of payload bytes across unreleased records in this segment.
    pub unreleased_payload_bytes: u64,
    /// Sorted list of streams that still retain unreleased records here.
    pub pinning_streams: Vec<StreamId>,
}

/// Per-stream durable state and pending backlog summary from [`inspect`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct StreamInspection {
    /// Logical stream identifier.
    pub stream_id: StreamId,
    /// Highest durable sequence ever allocated on this stream.
    pub highwater_sequence: u64,
    /// Number of unreleased records currently pending on this stream.
    pub pending_records: u64,
    /// Sum of payload bytes currently pending on this stream.
    pub pending_payload_bytes: u64,
    /// Earliest unreleased record sequence on this stream, if any.
    pub oldest_pending_sequence: Option<u64>,
    /// Latest unreleased record sequence on this stream, if any.
    pub newest_pending_sequence: Option<u64>,
    /// Physical segment containing the earliest unreleased record, if any.
    pub oldest_segment_id: Option<u64>,
    /// Number of live segments containing unreleased records for this stream.
    pub segment_span: u64,
}

/// Complete read-only structural snapshot of one Camus storage root.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct RootInspection {
    /// Lowercase 32-character hex encoding of the 16-byte root identity.
    pub root_id_hex: String,
    /// Canonical encoded bytes charged to the root after recovery simulation.
    pub actual_file_bytes: u64,
    /// Raw bytes currently present across root artifacts and temporary files.
    pub raw_disk_bytes: u64,
    /// Effective `MANIFEST.chk` size in bytes.
    pub checkpoint_bytes: u64,
    /// Effective `MANIFEST.log` size in bytes after recovery simulation.
    pub manifest_log_bytes: u64,
    /// Number of valid manifest frames after the checkpoint baseline.
    pub manifest_frames: u64,
    /// Next physical segment ID that will be allocated.
    pub next_segment_id: u64,
    /// Currently open active segment ID, if any.
    pub active_segment_id: Option<u64>,
    /// Number of streams with durable sequence history.
    pub durable_streams: u64,
    /// Total unreleased records across all streams.
    pub pending_records: u64,
    /// Total unreleased payload bytes across all streams.
    pub pending_payload_bytes: u64,
    /// Number of sealed segments with zero unreleased records.
    pub reclaimable_segments: u64,
    /// Sum of `file_bytes` across reclaimable segments.
    pub reclaimable_bytes: u64,
    /// Non-destructive crash-recovery actions pending on disk.
    pub pending_repairs: PendingRepairs,
    /// Ordered per-segment breakdown.
    pub segments: Vec<SegmentInspection>,
    /// Ordered per-stream breakdown.
    pub streams: Vec<StreamInspection>,
}

/// Depth of integrity checking performed by [`verify`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum VerifyLevel {
    /// Verify control files, headers, descriptors, epoch/segment digests, and
    /// cross-file sequence invariants without reading record bodies.
    Structure,
    /// Verify structure plus xxHash3-64 checksums of all unreleased record
    /// metadata and payload bodies.
    PendingPayloads,
    /// Verify structure plus xxHash3-64 checksums of every committed record
    /// body in every live segment, including already released records.
    #[default]
    Full,
}

impl VerifyLevel {
    /// Returns a stable snake-case label for this verification level.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Structure => "structure",
            Self::PendingPayloads => "pending_payloads",
            Self::Full => "full",
        }
    }
}

impl fmt::Display for VerifyLevel {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Summary returned by a successful [`verify`] scrub.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct VerifyReport {
    /// Verification depth executed.
    pub level: VerifyLevel,
    /// Number of live physical segments verified.
    pub segments_verified: u64,
    /// Total committed record descriptors verified across live segments.
    pub records_verified: u64,
    /// Number of records whose metadata and payload checksums were verified.
    pub payload_records_verified: u64,
    /// Total metadata bytes read and checksum-verified.
    pub metadata_bytes_verified: u64,
    /// Total payload bytes read and checksum-verified.
    pub payload_bytes_verified: u64,
    /// Non-destructive crash-recovery actions observed during the scan.
    pub pending_repairs: PendingRepairs,
    /// Wall-clock duration of the verification pass.
    pub elapsed: Duration,
}

/// Manifest checkpoint compaction policy for [`repair`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum CompactMode {
    /// Leave valid `MANIFEST.log` frames uncompacted unless segment reclamation
    /// triggers normal automatic compaction.
    None,
    /// Fold `MANIFEST.log` into `MANIFEST.chk` only when doing so does not
    /// increase total control-file bytes, preserving tight bounded capacities.
    #[default]
    ShrinkOnly,
    /// Unconditionally fold any `MANIFEST.log` frames into `MANIFEST.chk`.
    Force,
}

/// Maintenance options executed by [`repair`] after crash recovery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RepairOptions {
    /// Seal an all-released active segment and delete all reclaimable segments.
    pub reclaim: bool,
    /// Manifest compaction policy after recovery and reclamation.
    pub compact_manifest: CompactMode,
}

impl Default for RepairOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl RepairOptions {
    /// Creates default repair options (`reclaim = true`, `ShrinkOnly` compact).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            reclaim: true,
            compact_manifest: CompactMode::ShrinkOnly,
        }
    }

    /// Configures whether reclaimable segments are deleted after recovery.
    #[must_use]
    pub const fn with_reclaim(mut self, reclaim: bool) -> Self {
        self.reclaim = reclaim;
        self
    }

    /// Configures manifest compaction behavior after recovery and reclamation.
    #[must_use]
    pub const fn with_compact_manifest(mut self, mode: CompactMode) -> Self {
        self.compact_manifest = mode;
        self
    }
}

/// Summary of crash recovery and offline maintenance performed by [`repair`].
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct RepairReport {
    /// Lowercase 32-character hex encoding of the 16-byte root identity.
    pub root_id_hex: String,
    /// Crash-recovery actions executed while opening the root.
    pub recovery: RecoveryStats,
    /// Physical segments and bytes reclaimed during maintenance.
    pub reclaimed: ReclaimReport,
    /// Whether `MANIFEST.log` was explicitly compacted into `MANIFEST.chk`.
    pub manifest_compacted: bool,
    /// Canonical root bytes immediately after crash recovery.
    pub actual_file_bytes_before_maintenance: u64,
    /// Canonical root bytes after reclamation and compaction.
    pub actual_file_bytes_after: u64,
    /// Number of extant physical segments remaining after maintenance.
    pub live_segments_after: u64,
    /// Number of pending records remaining across all streams.
    pub pending_records_after: u64,
}

/// One checksum-verified pending record returned by [`dump_stream`].
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct InspectedRecord {
    /// Stable 32-byte record identity.
    pub id: RecordId,
    /// Monotonic per-stream sequence number.
    pub sequence: u64,
    /// Physical segment currently storing this record.
    pub segment_id: u64,
    /// Verified opaque metadata bytes.
    pub metadata: Bytes,
    /// Verified opaque payload bytes.
    pub payload: Bytes,
}

/// Scope of oldest pending records durably dropped by [`purge_stream`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PurgeTarget {
    /// Drop up to the given number of oldest pending records.
    OldestRecords(u64),
    /// Drop oldest pending records until at least this many encoded bytes are
    /// released, or the stream is drained.
    OldestEncodedBytes(u64),
    /// Drop every currently pending record on the stream.
    All,
}

/// Summary of records dropped and segments reclaimed by [`purge_stream`].
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct PurgeReport {
    /// Lowercase 32-character hex encoding of the 16-byte root identity.
    pub root_id_hex: String,
    /// Target logical stream.
    pub stream_id: StreamId,
    /// Records, payload bytes, and encoded bytes durably released.
    pub purged: EvictReport,
    /// Segments and bytes reclaimed immediately after purging.
    pub reclaimed: ReclaimReport,
    /// Whether `MANIFEST.log` was compacted after reclamation.
    pub manifest_compacted: bool,
    /// Canonical root file bytes remaining after purging and reclamation.
    pub actual_file_bytes_after: u64,
    /// Live physical segments remaining after purging and reclamation.
    pub live_segments_after: u64,
    /// Pending records remaining on this stream.
    pub remaining_pending_records: u64,
    /// Pending payload bytes remaining on this stream.
    pub remaining_pending_payload_bytes: u64,
}

/// Parses a 64-character hexadecimal [`RecordId`] string.
pub fn parse_record_id(hex: &str) -> Result<RecordId> {
    if hex.len() != RecordId::BYTE_LEN * 2 {
        return Err(Error::invalid_config(format!(
            "record ID hex must be exactly {} characters, got {}",
            RecordId::BYTE_LEN * 2,
            hex.len()
        )));
    }
    let mut bytes = [0_u8; RecordId::BYTE_LEN];
    for (index, slot) in bytes.iter_mut().enumerate() {
        let pair = &hex.as_bytes()[index * 2..index * 2 + 2];
        let high = decode_hex_nibble(pair[0]).ok_or_else(|| {
            Error::invalid_config(format!("invalid hex character at index {}", index * 2))
        })?;
        let low = decode_hex_nibble(pair[1]).ok_or_else(|| {
            Error::invalid_config(format!("invalid hex character at index {}", index * 2 + 1))
        })?;
        *slot = (high << 4) | low;
    }
    Ok(RecordId::from_bytes(bytes))
}

fn decode_hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Inspects a Camus storage root in read-only mode without modifying disk state.
///
/// Acquires a non-blocking shared lock on `camus.lock` when present, returning
/// [`Error::RootInUse`] if an active [`crate::Log`] owns the root.
pub fn inspect(root: impl AsRef<Path>) -> Result<RootInspection> {
    let readonly = ReadonlyRoot::open(root.as_ref())?;
    build_inspection(&readonly)
}

/// Verifies structural invariants and record checksums in read-only mode.
///
/// Record bodies are streamed in fixed-size chunks so multi-gigabyte roots can
/// be scrubbed with bounded memory.
pub fn verify(root: impl AsRef<Path>, level: VerifyLevel) -> Result<VerifyReport> {
    let started = Instant::now();
    let readonly = ReadonlyRoot::open(root.as_ref())?;
    let pending_repairs = pending_repairs_from(&readonly);
    let segments_verified = u64::try_from(readonly.segment_meta.len()).unwrap_or(u64::MAX);
    let mut records_verified = 0_u64;
    let mut payload_records_verified = 0_u64;
    let mut metadata_bytes_verified = 0_u64;
    let mut payload_bytes_verified = 0_u64;

    let mut scratch = if matches!(level, VerifyLevel::Structure) {
        Vec::new()
    } else {
        vec![0_u8; VERIFY_SCRATCH_BYTES]
    };

    for (&segment_id, meta) in &readonly.segment_meta {
        let segment = &readonly.published.segments[&segment_id];
        records_verified = records_verified
            .saturating_add(u64::try_from(segment.records.len()).unwrap_or(u64::MAX));
        if matches!(level, VerifyLevel::Structure) {
            continue;
        }
        for (ordinal, record) in segment.records.iter().enumerate() {
            if matches!(level, VerifyLevel::PendingPayloads) && meta.released[ordinal] {
                continue;
            }
            verify_record_checksums_streaming(&segment.file, &segment.path, record, &mut scratch)?;
            payload_records_verified = payload_records_verified.saturating_add(1);
            metadata_bytes_verified = metadata_bytes_verified.saturating_add(record.metadata_len);
            payload_bytes_verified = payload_bytes_verified.saturating_add(record.payload_len);
        }
    }

    Ok(VerifyReport {
        level,
        segments_verified,
        records_verified,
        payload_records_verified,
        metadata_bytes_verified,
        payload_bytes_verified,
        pending_repairs,
        elapsed: started.elapsed(),
    })
}

/// Reads and checksum-verifies pending records from `stream_id` in read-only mode.
///
/// Like [`crate::Stream::try_read_after`], returns an empty vector when the
/// stream does not exist or has no pending records after `after`.
pub fn dump_stream(
    root: impl AsRef<Path>,
    stream_id: StreamId,
    after: Option<RecordId>,
    limits: ReadLimits,
) -> Result<Vec<InspectedRecord>> {
    if limits.max_records == 0 {
        return Err(Error::InvalidReadLimits);
    }
    let readonly = ReadonlyRoot::open(root.as_ref())?;
    let after_sequence = readonly
        .published
        .validate_cursor(readonly.root_id, stream_id, after)?;
    let Some(stream) = readonly.published.streams.get(&stream_id) else {
        return Ok(Vec::new());
    };
    let range = match after_sequence {
        Some(sequence) => stream
            .pending
            .range((Bound::Excluded(sequence), Bound::Unbounded)),
        None => stream.pending.range(..),
    };

    struct SegmentDumpBatch {
        segment_id: u64,
        records: Vec<StoredRecord>,
    }

    let mut batches = Vec::<SegmentDumpBatch>::new();
    let mut payload_bytes = 0_u64;
    for (&sequence, pointer) in range.take(limits.max_records) {
        let segment = readonly
            .published
            .segments
            .get(&pointer.segment_id)
            .ok_or_else(|| {
                Error::corruption(
                    &readonly.segments_directory,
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
                    id: RecordId::from_parts(readonly.root_id, stream_id, sequence),
                    required_bytes: record.payload_len,
                    max_bytes: limits.max_bytes,
                });
            }
            break;
        }
        payload_bytes = projected;
        match batches.last_mut() {
            Some(last) if last.segment_id == pointer.segment_id => last.records.push(record),
            _ => batches.push(SegmentDumpBatch {
                segment_id: pointer.segment_id,
                records: vec![record],
            }),
        }
    }

    let total = batches.iter().map(|batch| batch.records.len()).sum();
    let mut output = Vec::with_capacity(total);
    for batch in batches {
        let segment = &readonly.published.segments[&batch.segment_id];
        let verified = read_records_from_file(
            &segment.file,
            &segment.path,
            readonly.root_id,
            &batch.records,
        )?;
        for (pending, stored) in verified.into_iter().zip(batch.records) {
            output.push(InspectedRecord {
                id: pending.id,
                sequence: stored.sequence,
                segment_id: batch.segment_id,
                metadata: pending.metadata,
                payload: pending.payload,
            });
        }
    }
    Ok(output)
}

/// Runs deterministic crash recovery, segment reclamation, and manifest
/// compaction on an existing offline root using unbounded maintenance capacity.
///
/// For roots that must subsequently reopen under a tight [`Capacity::Bounded`]
/// budget, prefer [`repair_with_config`] so the resulting root is validated
/// against that exact capacity and release-headroom configuration.
pub fn repair(root: impl AsRef<Path>, options: RepairOptions) -> Result<RepairReport> {
    repair_with_config(Config::new(root.as_ref(), Capacity::Unbounded), options)
}

/// Runs [`repair`] and preflights that the resulting post-reclamation,
/// post-compaction root satisfies `config`'s capacity and maintenance-headroom
/// bounds before replacing control artifacts.
pub fn repair_with_config(config: Config, options: RepairOptions) -> Result<RepairReport> {
    let mut storage = Storage::open_existing_for_ops_with_config(config, false)?;
    let projected =
        storage.preflight_ops_maintenance(None, options.reclaim, options.compact_manifest)?;
    let root_id_hex = storage.root_id().to_hex();
    let recovery = storage.recovery();
    let before = storage.storage_stats()?;
    let reclaimed = if options.reclaim {
        storage.reclaim(ReclaimKind::Explicit)?
    } else {
        ReclaimReport::default()
    };
    let manifest_compacted = match options.compact_manifest {
        CompactMode::None => false,
        CompactMode::ShrinkOnly => storage.compact_manifest_for_ops(false)?,
        CompactMode::Force => storage.compact_manifest_for_ops(true)?,
    };
    storage.ensure_within_configured_capacity()?;
    #[cfg(debug_assertions)]
    debug_assert_eq!(storage.current_bounded_weight()?, projected);
    let _ = projected;
    let after = storage.storage_stats()?;
    Ok(RepairReport {
        root_id_hex,
        recovery,
        reclaimed,
        manifest_compacted,
        actual_file_bytes_before_maintenance: before.actual_file_bytes,
        actual_file_bytes_after: after.actual_file_bytes,
        live_segments_after: after.live_segments,
        pending_records_after: after.pending_records,
    })
}

/// Durably drops oldest pending records on `stream_id` without reading payloads
/// from disk, then reclaims any newly emptied segments.
///
/// This convenience wrapper opens the root with [`Capacity::Unbounded`]. On a
/// tightly bounded root, a partial purge that frees no segment still appends a
/// `Release` frame to `MANIFEST.log`, increasing `actual_file_bytes` until a
/// segment becomes reclaimable. Call [`purge_stream_with_config`] with the
/// application's [`Config`] to preflight and enforce bounded reopen headroom
/// before committing the purge.
pub fn purge_stream(
    root: impl AsRef<Path>,
    stream_id: StreamId,
    target: PurgeTarget,
) -> Result<PurgeReport> {
    purge_stream_with_config(
        Config::new(root.as_ref(), Capacity::Unbounded),
        stream_id,
        target,
    )
}

/// Durably drops oldest pending records on `stream_id` after preflighting that
/// the post-purge, post-reclamation state fits `config`'s capacity and
/// maintenance headroom.
///
/// When `config` uses [`Capacity::Bounded`] and the requested purge would leave
/// the root unable to reopen within `total_bytes`, returns
/// [`Error::ExceedsCapacity`] before writing any manifest frame to disk.
pub fn purge_stream_with_config(
    config: Config,
    stream_id: StreamId,
    target: PurgeTarget,
) -> Result<PurgeReport> {
    let mut storage = Storage::open_existing_for_ops_with_config(config, false)?;
    let purge_spec = match target {
        PurgeTarget::OldestRecords(count) => (stream_id, Some(count), None),
        PurgeTarget::OldestEncodedBytes(bytes) => (stream_id, None, Some(bytes)),
        PurgeTarget::All => (stream_id, Some(u64::MAX), None),
    };
    let projected =
        storage.preflight_ops_maintenance(Some(purge_spec), true, CompactMode::ShrinkOnly)?;
    let root_id_hex = storage.root_id().to_hex();
    let purged = match target {
        PurgeTarget::OldestRecords(count) => {
            storage.purge_stream_oldest_records(stream_id, count)?
        }
        PurgeTarget::OldestEncodedBytes(bytes) => storage.evict_stream_oldest(stream_id, bytes)?,
        PurgeTarget::All => storage.purge_stream_oldest_records(stream_id, u64::MAX)?,
    };
    let reclaimed = storage.reclaim(ReclaimKind::Explicit)?;
    let manifest_compacted = storage.compact_manifest_for_ops(false)?;
    storage.ensure_within_configured_capacity()?;
    #[cfg(debug_assertions)]
    debug_assert_eq!(storage.current_bounded_weight()?, projected);
    let _ = projected;
    let after = storage.storage_stats()?;
    let remaining = storage.stream_stats_snapshot(stream_id);
    Ok(PurgeReport {
        root_id_hex,
        stream_id,
        purged,
        reclaimed,
        manifest_compacted,
        actual_file_bytes_after: after.actual_file_bytes,
        live_segments_after: after.live_segments,
        remaining_pending_records: remaining.pending_records,
        remaining_pending_payload_bytes: remaining.pending_payload_bytes,
    })
}

fn pending_repairs_from(readonly: &ReadonlyRoot) -> PendingRepairs {
    PendingRepairs {
        repaired_manifest_tail_bytes: readonly.repaired_manifest_tail_bytes,
        repaired_active_tail_bytes: readonly.repaired_active_tail_bytes,
        unpublished_segment_seals: readonly.unpublished_segment_seals,
        unlinked_removed_segments: readonly.unlinked_removed_segments,
        temporary_files: readonly.temporary_files,
        incomplete_empty_root_control: readonly.incomplete_empty_root_control,
    }
}

fn build_inspection(readonly: &ReadonlyRoot) -> Result<RootInspection> {
    let mut reclaimable_segments = 0_u64;
    let mut reclaimable_bytes = 0_u64;
    let mut segments = Vec::with_capacity(readonly.segment_meta.len());

    for (&segment_id, meta) in &readonly.segment_meta {
        let readable = &readonly.published.segments[&segment_id];
        let total_records = u64::try_from(readable.records.len()).unwrap_or(u64::MAX);
        let mut unreleased_records = 0_u64;
        let mut unreleased_payload_bytes = 0_u64;
        let mut pinning = BTreeSet::new();

        for (ordinal, record) in readable.records.iter().enumerate() {
            if !meta.released[ordinal] {
                unreleased_records = unreleased_records.saturating_add(1);
                unreleased_payload_bytes =
                    unreleased_payload_bytes.saturating_add(record.payload_len);
                pinning.insert(record.stream_id);
            }
        }

        let state = if !meta.sealed {
            SegmentState::Active
        } else if unreleased_records == 0 {
            reclaimable_segments = reclaimable_segments.saturating_add(1);
            reclaimable_bytes = reclaimable_bytes.saturating_add(meta.file_bytes);
            SegmentState::Reclaimable
        } else {
            SegmentState::Sealed
        };

        segments.push(SegmentInspection {
            segment_id,
            state,
            created_at_unix_millis: meta.created_at_unix_millis,
            file_bytes: meta.file_bytes,
            raw_file_bytes: meta.raw_file_bytes,
            epochs: meta.epochs,
            total_records,
            unreleased_records,
            unreleased_payload_bytes,
            pinning_streams: pinning.into_iter().collect(),
        });
    }

    let mut total_pending_records = 0_u64;
    let mut total_pending_payload_bytes = 0_u64;
    let mut streams = Vec::with_capacity(readonly.published.known_streams.len());

    for &stream_id in &readonly.published.known_streams {
        let pub_stream = &readonly.published.streams[&stream_id];
        let highwater_sequence = pub_stream
            .highwater
            .expect("known stream has a durable high-water");
        let pending_records = u64::try_from(pub_stream.pending.len()).unwrap_or(u64::MAX);
        let oldest = pub_stream.pending.first_key_value();
        let newest = pub_stream.pending.last_key_value();
        let mut touched_segments = BTreeSet::new();
        for pointer in pub_stream.pending.values() {
            touched_segments.insert(pointer.segment_id);
        }

        total_pending_records = total_pending_records.saturating_add(pending_records);
        total_pending_payload_bytes =
            total_pending_payload_bytes.saturating_add(pub_stream.pending_payload_bytes);

        streams.push(StreamInspection {
            stream_id,
            highwater_sequence,
            pending_records,
            pending_payload_bytes: pub_stream.pending_payload_bytes,
            oldest_pending_sequence: oldest.map(|(&seq, _)| seq),
            newest_pending_sequence: newest.map(|(&seq, _)| seq),
            oldest_segment_id: oldest.map(|(_, ptr)| ptr.segment_id),
            segment_span: u64::try_from(touched_segments.len()).unwrap_or(u64::MAX),
        });
    }

    Ok(RootInspection {
        root_id_hex: readonly.root_id.to_hex(),
        actual_file_bytes: readonly.actual_file_bytes,
        raw_disk_bytes: readonly.raw_disk_bytes,
        checkpoint_bytes: readonly.checkpoint_bytes,
        manifest_log_bytes: readonly.manifest_log_bytes,
        manifest_frames: readonly.manifest_frames,
        next_segment_id: readonly.next_segment_id,
        active_segment_id: readonly.active_segment,
        durable_streams: u64::try_from(streams.len()).unwrap_or(u64::MAX),
        pending_records: total_pending_records,
        pending_payload_bytes: total_pending_payload_bytes,
        reclaimable_segments,
        reclaimable_bytes,
        pending_repairs: pending_repairs_from(readonly),
        segments,
        streams,
    })
}
