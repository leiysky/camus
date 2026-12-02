use super::files::{
    atomic_replace, read_complete_file, read_exact_at, write_all_vectored, CHECKPOINT_FILE,
    CHECKPOINT_TEMP_FILE, MANIFEST_LOG_FILE, MANIFEST_LOG_TEMP_FILE,
};
use crate::error::{DurabilityOutcome, Error, Result};
use crate::format::{
    Checkpoint, CheckpointSegment, ManifestBody, ManifestFrame, ManifestFrameHeader,
    ManifestLogHeader, ReleaseBody, ReleaseEncoding, SegmentLifecycle, SegmentRemovedBody,
    MANIFEST_FRAME_HEADER_LEN, MANIFEST_LOG_HEADER_LEN,
};
use crate::model::{RootId, StreamId};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{IoSlice, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug)]
pub(super) struct ControlSegment {
    pub(super) lifecycle: SegmentLifecycle,
    pub(super) checkpoint_sealed: bool,
    pub(super) checkpoint_record_count: Option<u64>,
    pub(super) checkpoint_releases: Option<ReleaseEncoding>,
}

pub(super) struct ControlRecovery {
    pub(super) frames_scanned: u64,
    pub(super) repaired_tail: bool,
    pub(super) checkpoint_next_segment_id: u64,
    pub(super) checkpoint_stream_highwaters: BTreeMap<StreamId, u64>,
    pub(super) stream_highwaters: BTreeMap<StreamId, u64>,
    pub(super) live_segments: BTreeMap<u64, ControlSegment>,
    pub(super) removed_segments: BTreeMap<u64, SegmentRemovedBody>,
    pub(super) releases: Vec<ReleaseBody>,
    pub(super) manifest: Manifest,
}

pub(super) struct ReadonlyControlRecovery {
    pub(super) frames_scanned: u64,
    pub(super) repaired_tail_bytes: u64,
    pub(super) effective_checkpoint_len: u64,
    pub(super) effective_log_len: u64,
    pub(super) raw_checkpoint_len: u64,
    pub(super) raw_log_len: u64,
    pub(super) incomplete_empty_root_control: bool,
    pub(super) checkpoint_next_segment_id: u64,
    pub(super) checkpoint_stream_highwaters: BTreeMap<StreamId, u64>,
    pub(super) stream_highwaters: BTreeMap<StreamId, u64>,
    pub(super) live_segments: BTreeMap<u64, ControlSegment>,
    pub(super) removed_segments: BTreeMap<u64, SegmentRemovedBody>,
    pub(super) releases: Vec<ReleaseBody>,
}

struct ScannedManifestLog {
    frames_scanned: u64,
    valid_len: u64,
    last_seq: u64,
    live_segments: BTreeMap<u64, ControlSegment>,
    removed_segments: BTreeMap<u64, SegmentRemovedBody>,
    releases: Vec<ReleaseBody>,
    stream_highwaters: BTreeMap<StreamId, u64>,
}

pub(super) struct Manifest {
    root: PathBuf,
    path: PathBuf,
    file: File,
    checkpoint_len: u64,
    log_len: u64,
    pub(super) last_seq: u64,
}

pub(super) fn create_initial(root: &Path, root_id: RootId) -> Result<()> {
    let checkpoint = Checkpoint {
        root_id,
        last_applied_seq: 0,
        next_segment_id: 0,
        stream_highwaters: BTreeMap::new(),
        segments: BTreeMap::new(),
    };
    let checkpoint_bytes = checkpoint.encode().map_err(|error| {
        Error::corruption(
            root.join(CHECKPOINT_FILE),
            0,
            format!("cannot encode initial checkpoint: {error}"),
        )
    })?;
    atomic_replace(
        &root.join(CHECKPOINT_TEMP_FILE),
        &root.join(CHECKPOINT_FILE),
        &checkpoint_bytes,
        DurabilityOutcome::Unknown,
    )?;

    let log = ManifestLogHeader {
        root_id,
        base_seq: 1,
    }
    .encode();
    atomic_replace(
        &root.join(MANIFEST_LOG_TEMP_FILE),
        &root.join(MANIFEST_LOG_FILE),
        &log,
        DurabilityOutcome::Unknown,
    )
}

pub(super) fn recover(root: &Path, root_id: RootId) -> Result<ControlRecovery> {
    let checkpoint_path = root.join(CHECKPOINT_FILE);
    let checkpoint_bytes = read_complete_file(&checkpoint_path)?;
    let checkpoint_len = u64::try_from(checkpoint_bytes.len()).map_err(|_| {
        Error::corruption(&checkpoint_path, 0, "checkpoint length does not fit u64")
    })?;
    let checkpoint = Checkpoint::decode(&checkpoint_bytes)
        .map_err(|error| Error::corruption(&checkpoint_path, 0, error.to_string()))?;
    if checkpoint.root_id != root_id {
        return Err(Error::corruption(
            &checkpoint_path,
            8,
            "checkpoint root ID does not match ROOT",
        ));
    }
    let checkpoint_stream_highwaters = checkpoint.stream_highwaters.clone();
    let checkpoint_next_segment_id = checkpoint.next_segment_id;

    let log_path = root.join(MANIFEST_LOG_FILE);
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&log_path)
        .map_err(|error| {
            Error::io(
                "open manifest log",
                &log_path,
                DurabilityOutcome::NotApplicable,
                error,
            )
        })?;
    let file_len = file
        .metadata()
        .map_err(|error| {
            Error::io(
                "read manifest log metadata",
                &log_path,
                DurabilityOutcome::NotApplicable,
                error,
            )
        })?
        .len();
    let scanned = scan_manifest_frames(&file, &log_path, file_len, root_id, &checkpoint)?;
    let repaired_tail = scanned.valid_len < file_len;
    if repaired_tail {
        truncate_tail(&mut file, &log_path, scanned.valid_len)?;
    }

    file.seek(SeekFrom::Start(scanned.valid_len))
        .map_err(|error| {
            Error::io(
                "seek manifest log",
                &log_path,
                DurabilityOutcome::NotApplicable,
                error,
            )
        })?;

    Ok(ControlRecovery {
        frames_scanned: scanned.frames_scanned,
        repaired_tail,
        checkpoint_next_segment_id,
        checkpoint_stream_highwaters,
        stream_highwaters: scanned.stream_highwaters,
        live_segments: scanned.live_segments,
        removed_segments: scanned.removed_segments,
        releases: scanned.releases,
        manifest: Manifest {
            root: root.to_path_buf(),
            path: log_path,
            file,
            checkpoint_len,
            log_len: scanned.valid_len,
            last_seq: scanned.last_seq,
        },
    })
}

pub(super) fn recover_readonly(
    root: &Path,
    root_id: RootId,
    segments_nonempty: bool,
) -> Result<ReadonlyControlRecovery> {
    let checkpoint_path = root.join(CHECKPOINT_FILE);
    let log_path = root.join(MANIFEST_LOG_FILE);
    if !checkpoint_path.exists() || !log_path.exists() {
        if segments_nonempty {
            return Err(Error::corruption(
                root,
                0,
                "manifest artifacts are missing while segment state exists",
            ));
        }
        let mut raw_checkpoint_len = 0_u64;
        if checkpoint_path.exists() {
            let bytes = read_complete_file(&checkpoint_path)?;
            raw_checkpoint_len = u64::try_from(bytes.len()).map_err(|_| {
                Error::corruption(&checkpoint_path, 0, "checkpoint length does not fit u64")
            })?;
            let state = Checkpoint::decode(&bytes)
                .map_err(|error| Error::corruption(&checkpoint_path, 0, error.to_string()))?;
            if state.root_id != root_id
                || state.last_applied_seq != 0
                || state.next_segment_id != 0
                || !state.stream_highwaters.is_empty()
                || !state.segments.is_empty()
            {
                return Err(Error::corruption(
                    &checkpoint_path,
                    0,
                    "missing manifest peer is not a partial empty-root initialization",
                ));
            }
        }
        let mut raw_log_len = 0_u64;
        if log_path.exists() {
            let bytes = read_complete_file(&log_path)?;
            raw_log_len = u64::try_from(bytes.len()).map_err(|_| {
                Error::corruption(&log_path, 0, "manifest log length does not fit u64")
            })?;
            let header = ManifestLogHeader::decode(&bytes)
                .map_err(|error| Error::corruption(&log_path, 0, error.to_string()))?;
            if header.root_id != root_id || header.base_seq != 1 {
                return Err(Error::corruption(
                    &log_path,
                    0,
                    "missing checkpoint peer is not a partial empty-root initialization",
                ));
            }
        }
        let initial_checkpoint = Checkpoint {
            root_id,
            last_applied_seq: 0,
            next_segment_id: 0,
            stream_highwaters: BTreeMap::new(),
            segments: BTreeMap::new(),
        };
        let effective_checkpoint_len = u64::try_from(
            initial_checkpoint
                .encode()
                .map_err(|error| Error::corruption(&checkpoint_path, 0, error.to_string()))?
                .len(),
        )
        .map_err(|_| {
            Error::corruption(&checkpoint_path, 0, "checkpoint length does not fit u64")
        })?;
        return Ok(ReadonlyControlRecovery {
            frames_scanned: 0,
            repaired_tail_bytes: 0,
            effective_checkpoint_len,
            effective_log_len: MANIFEST_LOG_HEADER_LEN,
            raw_checkpoint_len,
            raw_log_len,
            incomplete_empty_root_control: true,
            checkpoint_next_segment_id: 0,
            checkpoint_stream_highwaters: BTreeMap::new(),
            stream_highwaters: BTreeMap::new(),
            live_segments: BTreeMap::new(),
            removed_segments: BTreeMap::new(),
            releases: Vec::new(),
        });
    }

    let checkpoint_bytes = read_complete_file(&checkpoint_path)?;
    let checkpoint_len = u64::try_from(checkpoint_bytes.len()).map_err(|_| {
        Error::corruption(&checkpoint_path, 0, "checkpoint length does not fit u64")
    })?;
    let checkpoint = Checkpoint::decode(&checkpoint_bytes)
        .map_err(|error| Error::corruption(&checkpoint_path, 0, error.to_string()))?;
    if checkpoint.root_id != root_id {
        return Err(Error::corruption(
            &checkpoint_path,
            8,
            "checkpoint root ID does not match ROOT",
        ));
    }
    let checkpoint_stream_highwaters = checkpoint.stream_highwaters.clone();
    let checkpoint_next_segment_id = checkpoint.next_segment_id;

    let file = File::open(&log_path).map_err(|error| {
        Error::io(
            "open manifest log",
            &log_path,
            DurabilityOutcome::NotApplicable,
            error,
        )
    })?;
    let file_len = file
        .metadata()
        .map_err(|error| {
            Error::io(
                "read manifest log metadata",
                &log_path,
                DurabilityOutcome::NotApplicable,
                error,
            )
        })?
        .len();
    let scanned = scan_manifest_frames(&file, &log_path, file_len, root_id, &checkpoint)?;
    Ok(ReadonlyControlRecovery {
        frames_scanned: scanned.frames_scanned,
        repaired_tail_bytes: file_len.saturating_sub(scanned.valid_len),
        effective_checkpoint_len: checkpoint_len,
        effective_log_len: scanned.valid_len,
        raw_checkpoint_len: checkpoint_len,
        raw_log_len: file_len,
        incomplete_empty_root_control: false,
        checkpoint_next_segment_id,
        checkpoint_stream_highwaters,
        stream_highwaters: scanned.stream_highwaters,
        live_segments: scanned.live_segments,
        removed_segments: scanned.removed_segments,
        releases: scanned.releases,
    })
}

fn scan_manifest_frames(
    file: &File,
    log_path: &Path,
    file_len: u64,
    root_id: RootId,
    checkpoint: &Checkpoint,
) -> Result<ScannedManifestLog> {
    if file_len < MANIFEST_LOG_HEADER_LEN {
        return Err(Error::corruption(
            log_path,
            0,
            "manifest log is shorter than its authoritative header",
        ));
    }

    let mut header_bytes = [0_u8; MANIFEST_LOG_HEADER_LEN as usize];
    read_exact_at(file, log_path, &mut header_bytes, 0)?;
    let header = ManifestLogHeader::decode(&header_bytes)
        .map_err(|error| Error::corruption(log_path, 0, error.to_string()))?;
    if header.root_id != root_id {
        return Err(Error::corruption(
            log_path,
            8,
            "manifest log root ID does not match ROOT",
        ));
    }
    if header.base_seq == 0 {
        return Err(Error::corruption(
            log_path,
            24,
            "manifest log base sequence must be nonzero",
        ));
    }
    if checkpoint.last_applied_seq < u64::MAX && header.base_seq > checkpoint.last_applied_seq + 1 {
        return Err(Error::corruption(
            log_path,
            24,
            "manifest log base creates a sequence gap after checkpoint",
        ));
    }

    let mut live_segments = checkpoint
        .segments
        .iter()
        .map(|(segment_id, segment)| {
            (
                *segment_id,
                ControlSegment {
                    lifecycle: segment.lifecycle,
                    checkpoint_sealed: matches!(segment.lifecycle, SegmentLifecycle::Sealed(_)),
                    checkpoint_record_count: Some(segment.record_count),
                    checkpoint_releases: Some(segment.releases.clone()),
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    let mut stream_highwaters = checkpoint.stream_highwaters.clone();
    let mut removed_segments = BTreeMap::new();
    let mut releases = Vec::new();

    let mut physical_seq = header.base_seq;
    let mut last_seq = checkpoint.last_applied_seq;
    let mut frames_scanned = 0_u64;
    let mut offset = MANIFEST_LOG_HEADER_LEN;
    let mut valid_len = file_len;
    while offset < file_len {
        let remaining = file_len - offset;
        if remaining < MANIFEST_FRAME_HEADER_LEN {
            valid_len = offset;
            break;
        }

        let mut frame_header_bytes = [0_u8; MANIFEST_FRAME_HEADER_LEN as usize];
        read_exact_at(file, log_path, &mut frame_header_bytes, offset)?;
        let frame_header = ManifestFrameHeader::decode(&frame_header_bytes)
            .map_err(|error| Error::corruption(log_path, offset, error.to_string()))?;
        if frame_header.manifest_seq != physical_seq {
            return Err(Error::corruption(
                log_path,
                offset + 8,
                format!(
                    "manifest sequence {}, expected {physical_seq}",
                    frame_header.manifest_seq
                ),
            ));
        }
        let frame_len = MANIFEST_FRAME_HEADER_LEN
            .checked_add(frame_header.body_len)
            .ok_or_else(|| Error::corruption(log_path, offset, "manifest frame length overflow"))?;
        let frame_end = offset
            .checked_add(frame_len)
            .ok_or_else(|| Error::corruption(log_path, offset, "manifest frame end overflow"))?;
        if frame_end > file_len {
            valid_len = offset;
            break;
        }
        let body_len = usize::try_from(frame_header.body_len).map_err(|_| {
            Error::corruption(
                log_path,
                offset + 24,
                "manifest body length does not fit usize",
            )
        })?;
        let mut body = Vec::new();
        body.try_reserve_exact(body_len)
            .map_err(|error| Error::Runtime {
                message: format!("cannot reserve manifest frame body: {error}"),
            })?;
        body.resize(body_len, 0);
        read_exact_at(
            file,
            log_path,
            &mut body,
            offset + MANIFEST_FRAME_HEADER_LEN,
        )?;
        let frame = ManifestFrame::decode(frame_header, &body)
            .map_err(|error| Error::corruption(log_path, offset, error.to_string()))?;
        frames_scanned = frames_scanned.saturating_add(1);

        if frame.manifest_seq > checkpoint.last_applied_seq {
            let expected = last_seq
                .checked_add(1)
                .ok_or_else(|| Error::corruption(log_path, offset, "manifest sequence overflow"))?;
            if frame.manifest_seq != expected {
                return Err(Error::corruption(
                    log_path,
                    offset + 8,
                    format!(
                        "manifest suffix sequence {}, expected {expected}",
                        frame.manifest_seq
                    ),
                ));
            }
            apply_frame(
                log_path,
                offset,
                frame.body,
                &mut live_segments,
                &mut removed_segments,
                &mut releases,
                &mut stream_highwaters,
            )?;
            last_seq = frame.manifest_seq;
        }

        offset = frame_end;
        if offset < file_len {
            physical_seq = physical_seq.checked_add(1).ok_or_else(|| {
                Error::corruption(log_path, offset, "manifest physical sequence overflow")
            })?;
        }
    }

    Ok(ScannedManifestLog {
        frames_scanned,
        valid_len,
        last_seq,
        live_segments,
        removed_segments,
        releases,
        stream_highwaters,
    })
}

fn apply_frame(
    path: &Path,
    offset: u64,
    body: ManifestBody,
    live_segments: &mut BTreeMap<u64, ControlSegment>,
    removed_segments: &mut BTreeMap<u64, SegmentRemovedBody>,
    releases: &mut Vec<ReleaseBody>,
    stream_highwaters: &mut BTreeMap<StreamId, u64>,
) -> Result<()> {
    match body {
        ManifestBody::Release(release) => releases.push(release),
        ManifestBody::SegmentSealed(sealed) => {
            if removed_segments.contains_key(&sealed.segment_id) {
                return Err(Error::corruption(
                    path,
                    offset,
                    "SegmentSealed follows SegmentRemoved for the same segment",
                ));
            }
            let footer = crate::format::SegmentFooter {
                segment_id: sealed.segment_id,
                segment_bytes: sealed.segment_bytes,
                epoch_count: sealed.epoch_count,
                segment_digest: sealed.segment_digest,
            };
            match live_segments.get_mut(&sealed.segment_id) {
                Some(segment) if matches!(segment.lifecycle, SegmentLifecycle::Active) => {
                    segment.lifecycle = SegmentLifecycle::Sealed(footer);
                }
                Some(_) => {
                    return Err(Error::corruption(
                        path,
                        offset,
                        "duplicate or contradictory SegmentSealed transition",
                    ));
                }
                None => {
                    live_segments.insert(
                        sealed.segment_id,
                        ControlSegment {
                            lifecycle: SegmentLifecycle::Sealed(footer),
                            checkpoint_sealed: false,
                            checkpoint_record_count: None,
                            checkpoint_releases: None,
                        },
                    );
                }
            }
        }
        ManifestBody::SegmentRemoved(removed) => {
            let Some(segment) = live_segments.remove(&removed.segment_id) else {
                return Err(Error::corruption(
                    path,
                    offset,
                    "SegmentRemoved references a segment that is not manifest-live",
                ));
            };
            if !matches!(segment.lifecycle, SegmentLifecycle::Sealed(_)) {
                return Err(Error::corruption(
                    path,
                    offset,
                    "SegmentRemoved references an active segment",
                ));
            }
            for highwater in &removed.highwaters {
                if stream_highwaters
                    .get(&highwater.stream_id)
                    .is_some_and(|current| *current >= highwater.sequence)
                {
                    return Err(Error::corruption(
                        path,
                        offset,
                        "SegmentRemoved high-water does not advance durable state",
                    ));
                }
                stream_highwaters.insert(highwater.stream_id, highwater.sequence);
            }
            if removed_segments
                .insert(removed.segment_id, removed)
                .is_some()
            {
                return Err(Error::corruption(
                    path,
                    offset,
                    "duplicate SegmentRemoved transition",
                ));
            }
        }
    }
    Ok(())
}

fn truncate_tail(file: &mut File, path: &Path, length: u64) -> Result<()> {
    file.set_len(length)
        .and_then(|()| file.sync_data())
        .map_err(|error| {
            Error::io(
                "repair incomplete manifest tail",
                path,
                DurabilityOutcome::Unknown,
                error,
            )
        })
}

impl Manifest {
    pub(super) fn file_len(&self) -> u64 {
        self.log_len
    }

    pub(super) fn control_file_len(&self) -> Result<u64> {
        self.checkpoint_len
            .checked_add(self.log_len)
            .ok_or_else(|| {
                Error::corruption(&self.path, 0, "control file byte accounting overflow")
            })
    }

    pub(super) fn append_group(
        &mut self,
        bodies: &[ManifestBody],
        outcome: DurabilityOutcome,
    ) -> Result<()> {
        if bodies.is_empty() {
            return Ok(());
        }
        let mut next = self
            .last_seq
            .checked_add(1)
            .ok_or(Error::ManifestSequenceExhausted)?;
        let mut frames = Vec::with_capacity(bodies.len());
        for body in bodies {
            let frame = ManifestFrame::encode_parts(next, body)
                .map_err(|error| Error::corruption(&self.path, 0, error.to_string()))?;
            frames.push(frame);
            if frames.len() < bodies.len() {
                next = next
                    .checked_add(1)
                    .ok_or(Error::ManifestSequenceExhausted)?;
            }
        }
        let appended_bytes = frames.iter().try_fold(0_u64, |total, frame| {
            total
                .checked_add(u64::try_from(frame.len()).map_err(|_| {
                    Error::corruption(
                        &self.path,
                        self.log_len,
                        "manifest frame length does not fit u64",
                    )
                })?)
                .ok_or_else(|| {
                    Error::corruption(&self.path, self.log_len, "manifest log length overflow")
                })
        })?;
        let log_len = self.log_len.checked_add(appended_bytes).ok_or_else(|| {
            Error::corruption(&self.path, self.log_len, "manifest log length overflow")
        })?;

        self.file
            .seek(SeekFrom::End(0))
            .map_err(|error| Error::io("seek manifest log", &self.path, outcome, error))?;
        #[cfg(test)]
        if let Some(error) = crate::test_crash::injected_io_error("manifest.frame.short_write") {
            let frame = frames.first().expect("manifest group contains a frame");
            self.file
                .write_all(&frame[..frame.len().div_ceil(2)])
                .map_err(|error| Error::io("write manifest frame", &self.path, outcome, error))?;
            return Err(Error::io(
                "write manifest frame",
                &self.path,
                outcome,
                error,
            ));
        }
        #[cfg(test)]
        if frames.len() >= 2
            && std::env::var(crate::test_crash::POINT_ENV).as_deref()
                == Ok("manifest.partial_second_frame")
        {
            self.file
                .write_all(&frames[0])
                .and_then(|()| {
                    self.file
                        .write_all(&frames[1][..frames[1].len().div_ceil(2)])
                })
                .and_then(|()| self.file.sync_data())
                .map_err(|error| Error::io("write manifest frame", &self.path, outcome, error))?;
            crate::test_crash::hit("manifest.partial_second_frame");
        }
        if let [frame] = frames.as_slice() {
            self.file
                .write_all(frame)
                .map_err(|error| Error::io("write manifest frame", &self.path, outcome, error))?;
        } else {
            let mut slices = frames
                .iter()
                .map(|frame| IoSlice::new(frame))
                .collect::<Vec<_>>();
            write_all_vectored(
                &mut self.file,
                &self.path,
                &mut slices,
                "write manifest frame",
                outcome,
            )?;
        }
        #[cfg(test)]
        crate::test_crash::inject_io("manifest.append.sync_data")
            .map_err(|error| Error::io("sync manifest log", &self.path, outcome, error))?;
        self.file
            .sync_data()
            .map_err(|error| Error::io("sync manifest log", &self.path, outcome, error))?;
        self.last_seq = next;
        self.log_len = log_len;
        Ok(())
    }

    pub(super) fn compact(&mut self, checkpoint: &Checkpoint) -> Result<()> {
        if checkpoint.last_applied_seq != self.last_seq {
            return Err(Error::corruption(
                self.root.join(CHECKPOINT_FILE),
                24,
                "checkpoint sequence does not match manifest state",
            ));
        }
        let checkpoint_bytes = checkpoint.encode().map_err(|error| {
            Error::corruption(self.root.join(CHECKPOINT_FILE), 0, error.to_string())
        })?;
        let checkpoint_len = u64::try_from(checkpoint_bytes.len()).map_err(|_| {
            Error::corruption(
                self.root.join(CHECKPOINT_FILE),
                0,
                "checkpoint length does not fit u64",
            )
        })?;
        atomic_replace(
            &self.root.join(CHECKPOINT_TEMP_FILE),
            &self.root.join(CHECKPOINT_FILE),
            &checkpoint_bytes,
            DurabilityOutcome::Unknown,
        )?;

        let base_seq = self.last_seq.saturating_add(1);
        let header = ManifestLogHeader {
            root_id: checkpoint.root_id,
            base_seq,
        }
        .encode();
        atomic_replace(
            &self.root.join(MANIFEST_LOG_TEMP_FILE),
            &self.path,
            &header,
            DurabilityOutcome::Unknown,
        )?;
        self.file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&self.path)
            .map_err(|error| {
                Error::io(
                    "reopen compacted manifest log",
                    &self.path,
                    DurabilityOutcome::Unknown,
                    error,
                )
            })?;
        self.file.seek(SeekFrom::End(0)).map_err(|error| {
            Error::io(
                "seek compacted manifest log",
                &self.path,
                DurabilityOutcome::Unknown,
                error,
            )
        })?;
        self.checkpoint_len = checkpoint_len;
        self.log_len = MANIFEST_LOG_HEADER_LEN;
        Ok(())
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }
}

pub(super) fn checkpoint_from_state(
    root_id: RootId,
    last_applied_seq: u64,
    next_segment_id: u64,
    stream_highwaters: BTreeMap<StreamId, u64>,
    segments: BTreeMap<u64, CheckpointSegment>,
) -> Checkpoint {
    Checkpoint {
        root_id,
        last_applied_seq,
        next_segment_id,
        stream_highwaters,
        segments,
    }
}
