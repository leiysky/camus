use crate::config::{Capacity, Config, FullPolicy};
use crate::error::{DurabilityOutcome, Error, Result};
use crate::model::{
    DurationStats, EvictReport, FailureInfo, OperationCounters, OperationKind, OperationStats,
    PendingSnapshot, PressureStats, ReadLimits, ReclaimReport, Record, RecordId, RootHealth,
    RootId, RootState, RootStats, StorageJobStats, StreamId, StreamStats, WaitStats,
};
use crate::runtime::{default_runtime, run_blocking, run_blocking_guarded, Runtime, RuntimeFuture};
use crate::storage::{
    encoded_epoch_bytes, AppendUnit, CapacityCheck, PublishedState, PublishedStreamState,
    ReclaimKind, ReleaseUnit, Storage,
};
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, watch, Notify};

const RUNNING: u8 = 0;
const SHUTTING_DOWN: u8 = 1;
const CLOSED: u8 = 2;
const POISONED: u8 = 3;

/// A thread-safe client for one open Camus storage root.
#[derive(Clone)]
pub struct Log {
    shared: Arc<Shared>,
}

/// A lightweight logical-stream handle backed by one root reactor.
#[derive(Clone)]
pub struct Stream {
    shared: Arc<Shared>,
    id: StreamId,
}

/// A non-owning asynchronous watch of low-frequency root health transitions.
///
/// A watch coalesces intermediate changes and never backpressures the root
/// reactor. It is an observability primitive, not a reliable event stream.
#[derive(Clone)]
pub struct HealthWatch {
    receiver: watch::Receiver<RootHealth>,
}

#[derive(Clone, Copy)]
struct Limits {
    capacity: Capacity,
    max_epoch_bytes: u64,
    max_release_records: usize,
    max_commit_units: usize,
    max_commit_bytes: u64,
    max_append_group_bytes: u64,
    max_bounded_release_group_bytes: u64,
}

struct ActiveJobs {
    count: AtomicUsize,
    reactor_finished: AtomicBool,
    published: Arc<RwLock<PublishedState>>,
    drained: Notify,
}

impl ActiveJobs {
    fn new(published: Arc<RwLock<PublishedState>>) -> Self {
        Self {
            count: AtomicUsize::new(0),
            reactor_finished: AtomicBool::new(false),
            published,
            drained: Notify::new(),
        }
    }
}

struct Shared {
    runtime: Arc<dyn Runtime>,
    sender: mpsc::Sender<Command>,
    shutdown: watch::Sender<bool>,
    events: watch::Sender<u64>,
    health: watch::Sender<RootHealth>,
    published: Arc<RwLock<PublishedState>>,
    segments_directory: PathBuf,
    root_id: RootId,
    limits: Limits,
    lifecycle: AtomicU8,
    shutdown_started: AtomicBool,
    active_jobs: Arc<ActiveJobs>,
    queue_depth: AtomicUsize,
    admitted_commands: AtomicU64,
    command_queue_capacity: usize,
    queue_wait: WaitCounters,
    readiness_wait: WaitCounters,
    capacity_wait: WaitCounters,
    reactor_dispatch_wait: AtomicDurationStats,
    operations: AtomicOperationStats,
    storage_job_elapsed: AtomicDurationStats,
    storage_jobs: AtomicStorageJobStats,
    detailed_observability: bool,
    #[cfg(test)]
    read_admission_gate: std::sync::Mutex<Option<Arc<tests::BlockingGate>>>,
}

#[derive(Default)]
struct AtomicDurationStats {
    observations: AtomicU64,
    total_nanos: AtomicU64,
    max_nanos: AtomicU64,
}

#[derive(Default)]
struct WaitCounters {
    current: AtomicUsize,
    waits: AtomicU64,
    elapsed: AtomicDurationStats,
}

#[derive(Default)]
struct AtomicOperationCounters {
    started: AtomicU64,
    succeeded: AtomicU64,
    failed: AtomicU64,
    cancelled: AtomicU64,
    records: AtomicU64,
    payload_bytes: AtomicU64,
    elapsed: AtomicDurationStats,
}

#[derive(Default)]
struct AtomicOperationStats {
    append: AtomicOperationCounters,
    read: AtomicOperationCounters,
    release: AtomicOperationCounters,
    evict: AtomicOperationCounters,
    reclaim: AtomicOperationCounters,
}

#[derive(Default)]
struct AtomicStorageJobStats {
    append: AtomicDurationStats,
    read: AtomicDurationStats,
    release: AtomicDurationStats,
    evict: AtomicDurationStats,
    reclaim: AtomicDurationStats,
    segment_rollover: AtomicDurationStats,
}

#[derive(Clone, Copy)]
enum StorageJobKind {
    Append,
    Read,
    Release,
    Evict,
    Reclaim,
    SegmentRollover,
}

#[derive(Clone, Copy)]
enum WaitKind {
    Readiness,
    Capacity,
}

struct WaitActivity<'a> {
    counters: &'a WaitCounters,
    started: Instant,
}

struct OperationActivity<'a> {
    counters: &'a AtomicOperationCounters,
    started: Option<Instant>,
    finished: bool,
}

enum AppendReply {
    Complete(Result<Vec<RecordId>>),
    Wait { records: Vec<Record> },
}

type AppendEntry = (StreamId, Vec<Record>, u64, oneshot::Sender<AppendReply>);

enum AppendJob {
    Complete {
        outputs: Vec<Vec<RecordId>>,
        selected: usize,
    },
    Capacity(CapacityCheck),
    Failure {
        error: Error,
        selected: usize,
    },
}

enum Command {
    Append {
        queued_at: Option<Instant>,
        stream_id: StreamId,
        records: Vec<Record>,
        encoded_bytes: u64,
        reply: oneshot::Sender<AppendReply>,
    },
    Release {
        queued_at: Option<Instant>,
        stream_id: StreamId,
        ids: Vec<RecordId>,
        encoded_bound: u64,
        reply: oneshot::Sender<Result<()>>,
    },
    EvictOldest {
        queued_at: Option<Instant>,
        stream_id: StreamId,
        min_encoded_bytes: u64,
        reply: oneshot::Sender<Result<EvictReport>>,
    },
    Reclaim {
        queued_at: Option<Instant>,
        reply: oneshot::Sender<Result<ReclaimReport>>,
    },
}

struct ReactorTask {
    future: Option<RuntimeFuture>,
    termination: ReactorTermination,
}

struct ReactorTermination {
    shared: Weak<Shared>,
    active_jobs: Arc<ActiveJobs>,
    finished: bool,
}

struct StorageJobActivity {
    active_jobs: Arc<ActiveJobs>,
    shared: Weak<Shared>,
    kind: StorageJobKind,
    started: Option<Instant>,
    observed: bool,
}

impl Log {
    /// Opens and recovers one storage root on the configured runtime.
    pub async fn open(config: Config) -> Result<Self> {
        config.validate()?;
        let runtime = match &config.runtime {
            Some(runtime) => runtime.clone(),
            None => default_runtime()?,
        };
        let limits = Limits {
            capacity: config.capacity,
            max_epoch_bytes: config.max_epoch_bytes,
            max_release_records: config.max_release_records,
            max_commit_units: config.max_commit_units,
            max_commit_bytes: config.max_commit_bytes,
            max_append_group_bytes: config.max_commit_bytes.min(
                config.segment_bytes
                    - crate::format::SEGMENT_HEADER_LEN
                    - crate::format::SEGMENT_FOOTER_LEN,
            ),
            max_bounded_release_group_bytes: config.max_commit_bytes.min(
                72_u64
                    .checked_add(
                        u64::try_from(config.max_release_records)
                            .map_err(|_| {
                                Error::invalid_config("max_release_records does not fit u64")
                            })?
                            .checked_mul(16)
                            .ok_or_else(|| {
                                Error::invalid_config("release group byte bound overflow")
                            })?,
                    )
                    .ok_or_else(|| Error::invalid_config("release group byte bound overflow"))?,
            ),
        };
        let queue_capacity = config.command_queue_capacity;
        let detailed_observability = config.detailed_observability;
        let storage = run_blocking(runtime.clone(), move || Storage::open(config)).await??;
        let root_id = storage.root_id();
        let published = storage.published();
        let segments_directory = storage.segments_directory().to_path_buf();
        let (sender, receiver) = mpsc::channel(queue_capacity);
        let (shutdown, shutdown_receiver) = watch::channel(false);
        let (events, _) = watch::channel(0_u64);
        let (health, _) = watch::channel(RootHealth::default());
        let active_jobs = Arc::new(ActiveJobs::new(published.clone()));
        let shared = Arc::new(Shared {
            runtime: runtime.clone(),
            sender,
            shutdown,
            events,
            health,
            published: published.clone(),
            segments_directory,
            root_id,
            limits,
            lifecycle: AtomicU8::new(RUNNING),
            shutdown_started: AtomicBool::new(false),
            active_jobs: active_jobs.clone(),
            queue_depth: AtomicUsize::new(0),
            admitted_commands: AtomicU64::new(0),
            command_queue_capacity: queue_capacity,
            queue_wait: WaitCounters::default(),
            readiness_wait: WaitCounters::default(),
            capacity_wait: WaitCounters::default(),
            reactor_dispatch_wait: AtomicDurationStats::default(),
            operations: AtomicOperationStats::default(),
            storage_job_elapsed: AtomicDurationStats::default(),
            storage_jobs: AtomicStorageJobStats::default(),
            detailed_observability,
            #[cfg(test)]
            read_admission_gate: std::sync::Mutex::new(None),
        });
        let weak = Arc::downgrade(&shared);
        let reactor = ReactorTask {
            future: Some(Box::pin(reactor_loop(
                runtime.clone(),
                storage,
                receiver,
                shutdown_receiver,
                weak.clone(),
                published,
                active_jobs.clone(),
                limits,
            ))),
            termination: ReactorTermination {
                shared: weak,
                active_jobs,
                finished: false,
            },
        };
        runtime
            .spawn(Box::pin(reactor))
            .map_err(|error| Error::Runtime {
                message: error.to_string(),
            })?;
        if shared.active_jobs.reactor_finished.load(Ordering::SeqCst) {
            return Err(Error::Runtime {
                message: "root reactor terminated during startup".to_string(),
            });
        }
        Ok(Self { shared })
    }

    /// Constructs a lightweight handle for a caller-selected logical stream.
    #[must_use]
    pub fn stream(&self, id: StreamId) -> Stream {
        Stream {
            shared: self.shared.clone(),
            id,
        }
    }

    /// Returns a sorted in-memory snapshot of every durably known stream.
    #[must_use]
    pub fn known_streams(&self) -> Vec<StreamId> {
        self.shared.read_published().known_streams.clone()
    }

    /// Returns a synchronous in-memory snapshot of root state.
    #[must_use]
    pub fn stats(&self) -> RootStats {
        self.shared.stats()
    }

    /// Returns the current low-frequency lifecycle and failure state.
    #[must_use]
    pub fn health(&self) -> RootHealth {
        self.shared.health.borrow().clone()
    }

    /// Creates a non-owning asynchronous watch of future health transitions.
    #[must_use]
    pub fn watch_health(&self) -> HealthWatch {
        HealthWatch {
            receiver: self.shared.health.subscribe(),
        }
    }

    /// Requests and awaits one physical maintenance pass.
    pub async fn reclaim(&self) -> Result<ReclaimReport> {
        let activity = OperationActivity::new(
            &self.shared.operations.reclaim,
            self.shared.detailed_observability,
        );
        let result = async {
            let (reply, response) = oneshot::channel();
            let permit = self.shared.reserve_running().await?;
            permit.send(Command::Reclaim {
                queued_at: self.shared.dispatch_timestamp(),
                reply,
            });
            receive_response(&self.shared, response).await
        }
        .await;
        match result {
            Ok(report) => {
                activity.succeed(0, 0);
                Ok(report)
            }
            Err(error) => {
                activity.fail();
                Err(error)
            }
        }
    }

    /// Closes operation admission and drains every already admitted command.
    pub async fn shutdown(&self) -> Result<()> {
        if self.shared.lifecycle.load(Ordering::SeqCst) == CLOSED {
            return Ok(());
        }
        let mut events = self.shared.events.subscribe();
        if !self.shared.shutdown_started.swap(true, Ordering::AcqRel) {
            if self
                .shared
                .lifecycle
                .compare_exchange(RUNNING, SHUTTING_DOWN, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                self.shared.set_health_state(RootState::ShuttingDown);
            }
            self.shared.shutdown.send_replace(true);
            self.shared.notify();
        }
        loop {
            if self.shared.lifecycle.load(Ordering::SeqCst) == CLOSED {
                return Ok(());
            }
            if self
                .shared
                .active_jobs
                .reactor_finished
                .load(Ordering::SeqCst)
                && self.shared.active_jobs.count.load(Ordering::SeqCst) == 0
            {
                close_published_files(&self.shared.published);
                if self.shared.lifecycle.swap(CLOSED, Ordering::SeqCst) != CLOSED {
                    self.shared.set_health_state(RootState::Closed);
                    self.shared.notify();
                }
                return Ok(());
            }
            events.changed().await.map_err(|_| Error::Runtime {
                message: "root reactor terminated before completing shutdown".to_string(),
            })?;
        }
    }
}

impl HealthWatch {
    /// Returns the latest lifecycle value without waiting.
    #[must_use]
    pub fn current(&self) -> RootHealth {
        self.receiver.borrow().clone()
    }

    /// Waits for a later published lifecycle value.
    ///
    /// Returns `None` after the root state has been dropped and no further
    /// transition can be published.
    pub async fn changed(&mut self) -> Option<RootHealth> {
        self.receiver.changed().await.ok()?;
        Some(self.current())
    }
}

impl Stream {
    /// Returns this handle's caller-selected logical stream ID.
    #[must_use]
    pub const fn id(&self) -> StreamId {
        self.id
    }

    /// Returns a synchronous in-memory snapshot of this stream.
    #[must_use]
    pub fn stats(&self) -> StreamStats {
        self.shared
            .read_published()
            .streams
            .get(&self.id)
            .map_or_else(StreamStats::default, PublishedStreamState::stats)
    }

    /// Appends one opaque record as one independent durability epoch.
    pub async fn append(&self, record: Record) -> Result<RecordId> {
        let mut ids = self.append_batch(vec![record]).await?;
        Ok(ids.remove(0))
    }

    /// Appends an ordered non-empty batch as one durability epoch.
    pub async fn append_batch(&self, mut records: Vec<Record>) -> Result<Vec<RecordId>> {
        let payload_bytes = records.iter().fold(0_u64, |total, record| {
            total.saturating_add(u64::try_from(record.payload.len()).unwrap_or(u64::MAX))
        });
        let activity = OperationActivity::new(
            &self.shared.operations.append,
            self.shared.detailed_observability,
        );
        let result = async {
            let encoded_bytes = encoded_epoch_bytes(&records)?;
            if encoded_bytes > self.shared.limits.max_epoch_bytes {
                return Err(Error::EpochTooLarge {
                    encoded_bytes,
                    max_bytes: self.shared.limits.max_epoch_bytes,
                });
            }
            self.preflight_sequence(records.len())?;
            let mut events = self.shared.events.subscribe();
            loop {
                let (reply, response) = oneshot::channel();
                let permit = self.shared.reserve_running().await?;
                permit.send(Command::Append {
                    queued_at: self.shared.dispatch_timestamp(),
                    stream_id: self.id,
                    records,
                    encoded_bytes,
                    reply,
                });
                match response.await {
                    Ok(AppendReply::Complete(result)) => break result,
                    Ok(AppendReply::Wait { records: returned }) => {
                        records = returned;
                        self.shared
                            .wait_for_change(&mut events, WaitKind::Capacity)
                            .await?;
                    }
                    Err(_) => break Err(self.shared.channel_error()),
                }
            }
        }
        .await;
        match result {
            Ok(ids) => {
                activity.succeed(u64::try_from(ids.len()).unwrap_or(u64::MAX), payload_bytes);
                Ok(ids)
            }
            Err(error) => {
                activity.fail();
                Err(error)
            }
        }
    }

    /// Waits for and returns a non-empty bounded snapshot of pending records.
    pub async fn read(&self, limits: ReadLimits) -> Result<PendingSnapshot> {
        self.read_after(None, limits).await
    }

    /// Waits for and returns a non-empty bounded snapshot of pending records
    /// strictly after `after`.
    ///
    /// Passing `None` starts at the earliest pending record in this stream,
    /// matching [`Stream::read`]. Passing `Some(cursor)` advances past `cursor`
    /// without stateful leases, allowing a caller to pipeline concurrent
    /// downstream deliveries on a single stream and call [`Stream::release`] as
    /// acknowledgments arrive out of order. `cursor` remains valid after it has
    /// been released or its physical segment has been reclaimed.
    pub async fn read_after(
        &self,
        after: Option<RecordId>,
        limits: ReadLimits,
    ) -> Result<PendingSnapshot> {
        let activity = OperationActivity::new(
            &self.shared.operations.read,
            self.shared.detailed_observability,
        );
        match self.execute_read(after, limits, true).await {
            Ok(Some(snapshot)) => {
                let payload_bytes = snapshot.iter().fold(0_u64, |total, record| {
                    total.saturating_add(u64::try_from(record.payload.len()).unwrap_or(u64::MAX))
                });
                activity.succeed(
                    u64::try_from(snapshot.len()).unwrap_or(u64::MAX),
                    payload_bytes,
                );
                Ok(snapshot)
            }
            Ok(None) => unreachable!("waiting read always returns a non-empty snapshot"),
            Err(error) => {
                activity.fail();
                Err(error)
            }
        }
    }

    /// Returns a bounded snapshot of currently pending records, or `Ok(None)`
    /// immediately if this stream currently has no pending records.
    pub async fn try_read(&self, limits: ReadLimits) -> Result<Option<PendingSnapshot>> {
        self.try_read_after(None, limits).await
    }

    /// Returns a bounded snapshot of currently pending records strictly after
    /// `after`, or `Ok(None)` immediately if none are currently pending.
    pub async fn try_read_after(
        &self,
        after: Option<RecordId>,
        limits: ReadLimits,
    ) -> Result<Option<PendingSnapshot>> {
        let activity = OperationActivity::new(
            &self.shared.operations.read,
            self.shared.detailed_observability,
        );
        match self.execute_read(after, limits, false).await {
            Ok(Some(snapshot)) => {
                let payload_bytes = snapshot.iter().fold(0_u64, |total, record| {
                    total.saturating_add(u64::try_from(record.payload.len()).unwrap_or(u64::MAX))
                });
                activity.succeed(
                    u64::try_from(snapshot.len()).unwrap_or(u64::MAX),
                    payload_bytes,
                );
                Ok(Some(snapshot))
            }
            Ok(None) => {
                activity.succeed(0, 0);
                Ok(None)
            }
            Err(error) => {
                activity.fail();
                Err(error)
            }
        }
    }

    async fn execute_read(
        &self,
        after: Option<RecordId>,
        limits: ReadLimits,
        wait: bool,
    ) -> Result<Option<PendingSnapshot>> {
        if limits.max_records == 0 {
            return Err(Error::InvalidReadLimits);
        }
        let mut events = self.shared.events.subscribe();
        loop {
            self.shared.ensure_running()?;
            let _ = *events.borrow_and_update();
            let weak = Arc::downgrade(&self.shared);
            let admitted = {
                let published = self.shared.read_published();
                let plan = if wait {
                    let after_seq =
                        published.validate_cursor(self.shared.root_id, self.id, after)?;
                    let ready = published
                        .streams
                        .get(&self.id)
                        .is_some_and(|stream| stream.has_pending_after(after_seq));
                    if !ready {
                        None
                    } else {
                        match published.prepare_read(
                            self.shared.root_id,
                            self.id,
                            after,
                            limits,
                            &self.shared.segments_directory,
                        ) {
                            Ok(plan) => plan,
                            Err(error) => {
                                drop(published);
                                if error.poisons_root() {
                                    self.shared.poison(OperationKind::Read, &error);
                                }
                                return Err(error);
                            }
                        }
                    }
                } else {
                    match published.prepare_read(
                        self.shared.root_id,
                        self.id,
                        after,
                        limits,
                        &self.shared.segments_directory,
                    ) {
                        Ok(plan) => plan,
                        Err(error) => {
                            drop(published);
                            if error.poisons_root() {
                                self.shared.poison(OperationKind::Read, &error);
                            }
                            return Err(error);
                        }
                    }
                };
                match plan {
                    Some(plan) => {
                        let job_activity = StorageJobActivity::new(
                            &self.shared.active_jobs,
                            &weak,
                            StorageJobKind::Read,
                        );
                        #[cfg(test)]
                        if let Some(gate) = self.shared.read_admission_gate.lock().unwrap().clone()
                        {
                            gate.park_if_blocked();
                        }
                        if let Err(error) = self.shared.ensure_running() {
                            drop(plan);
                            drop(published);
                            drop(job_activity);
                            return Err(error);
                        }
                        Some((plan, job_activity))
                    }
                    None => None,
                }
            };
            let Some((plan, job_activity)) = admitted else {
                if !wait {
                    return Ok(None);
                }
                self.shared
                    .wait_for_change(&mut events, WaitKind::Readiness)
                    .await?;
                continue;
            };
            let worker_shared = weak.clone();
            let result = run_blocking_guarded(
                self.shared.runtime.clone(),
                move || {
                    let _activity = job_activity;
                    let result = plan.execute();
                    if let Err(error) = &result {
                        if error.poisons_root() {
                            mark_poisoned(&worker_shared, OperationKind::Read, error);
                        }
                    }
                    result
                },
                (),
            )
            .await
            .and_then(|inner| inner);
            match result {
                Ok(snapshot) => return Ok(Some(snapshot)),
                Err(error) => {
                    if error.poisons_root() {
                        self.shared.poison(OperationKind::Read, &error);
                    }
                    return Err(error);
                }
            }
        }
    }

    /// Durably evicts the oldest pending records in this stream without reading
    /// payload bytes from disk.
    ///
    /// Eviction advances in sequence order across `max_release_records`-bounded
    /// manifest batches until the evicted records account for at least
    /// `min_encoded_bytes` on disk or no pending records remain (so a single
    /// call may evict the entire pending stream). Passing `0` is a no-op.
    pub async fn evict_oldest(&self, min_encoded_bytes: u64) -> Result<EvictReport> {
        let activity = OperationActivity::new(
            &self.shared.operations.evict,
            self.shared.detailed_observability,
        );
        let result = async {
            self.shared.ensure_running()?;
            if min_encoded_bytes == 0 {
                return Ok(EvictReport::default());
            }
            let (reply, response) = oneshot::channel();
            let permit = self.shared.reserve_running().await?;
            permit.send(Command::EvictOldest {
                queued_at: self.shared.dispatch_timestamp(),
                stream_id: self.id,
                min_encoded_bytes,
                reply,
            });
            receive_response(&self.shared, response).await
        }
        .await;
        match result {
            Ok(report) => {
                activity.succeed(report.records, report.payload_bytes);
                Ok(report)
            }
            Err(error) => {
                activity.fail();
                Err(error)
            }
        }
    }

    /// Durably removes an exact record subset from the shared pending set.
    pub async fn release(&self, ids: Vec<RecordId>) -> Result<()> {
        let released_records = u64::try_from(ids.len()).unwrap_or(u64::MAX);
        let activity = OperationActivity::new(
            &self.shared.operations.release,
            self.shared.detailed_observability,
        );
        let result = async {
            if ids.len() > self.shared.limits.max_release_records {
                return Err(Error::ReleaseTooLarge {
                    records: ids.len(),
                    max_records: self.shared.limits.max_release_records,
                });
            }
            self.preflight_release(&ids)?;
            if ids.is_empty() {
                return Ok(());
            }
            let count = u64::try_from(ids.len())
                .map_err(|_| Error::invalid_config("release ID count does not fit u64"))?;
            let encoded_bound = 72_u64
                .checked_add(
                    count
                        .checked_mul(16)
                        .ok_or_else(|| Error::invalid_config("release bound overflow"))?,
                )
                .ok_or_else(|| Error::invalid_config("release bound overflow"))?;
            let (reply, response) = oneshot::channel();
            let permit = self.shared.reserve_running().await?;
            permit.send(Command::Release {
                queued_at: self.shared.dispatch_timestamp(),
                stream_id: self.id,
                ids,
                encoded_bound,
                reply,
            });
            receive_response(&self.shared, response).await
        }
        .await;
        match result {
            Ok(()) => {
                activity.succeed(released_records, 0);
                Ok(())
            }
            Err(error) => {
                activity.fail();
                Err(error)
            }
        }
    }

    fn preflight_sequence(&self, records: usize) -> Result<()> {
        let count = u64::try_from(records)
            .map_err(|_| Error::invalid_config("append record count does not fit u64"))?;
        if let Some(highwater) = self
            .shared
            .read_published()
            .streams
            .get(&self.id)
            .and_then(|stream| stream.highwater)
        {
            highwater
                .checked_add(count)
                .ok_or(Error::SequenceExhausted { stream_id: self.id })?;
        }
        Ok(())
    }

    fn preflight_release(&self, ids: &[RecordId]) -> Result<()> {
        let published = self.shared.read_published();
        let highwater = published
            .streams
            .get(&self.id)
            .and_then(|stream| stream.highwater);
        for id in ids {
            if id.root_id() != self.shared.root_id || id.stream_id() != self.id {
                return Err(Error::RecordIdScopeMismatch {
                    id: *id,
                    expected_stream: self.id,
                });
            }
            if highwater.is_none_or(|value| id.sequence() > value) {
                return Err(Error::UnknownRecordId { id: *id });
            }
        }
        Ok(())
    }
}

impl fmt::Debug for Log {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Log")
            .field("known_streams", &self.known_streams().len())
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for Stream {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Stream")
            .field("id", &self.id)
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

impl Shared {
    fn dispatch_timestamp(&self) -> Option<Instant> {
        self.detailed_observability.then(Instant::now)
    }

    fn observe_dispatch_wait(&self, queued_at: Option<Instant>) {
        if let Some(queued_at) = queued_at {
            self.reactor_dispatch_wait.observe(queued_at.elapsed());
        }
    }

    async fn reserve_running(&self) -> Result<mpsc::Permit<'_, Command>> {
        self.ensure_running()?;
        let permit = match self.sender.try_reserve() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Full(_)) => {
                let waiting = WaitActivity::new(&self.queue_wait);
                let permit = self
                    .sender
                    .reserve()
                    .await
                    .map_err(|_| self.channel_error())?;
                drop(waiting);
                permit
            }
            Err(mpsc::error::TrySendError::Closed(_)) => return Err(self.channel_error()),
        };
        self.ensure_running()?;
        self.mark_admitted();
        Ok(permit)
    }

    async fn wait_for_change(
        &self,
        events: &mut watch::Receiver<u64>,
        kind: WaitKind,
    ) -> Result<()> {
        self.ensure_running()?;
        let counters = match kind {
            WaitKind::Readiness => &self.readiness_wait,
            WaitKind::Capacity => &self.capacity_wait,
        };
        let waiting = WaitActivity::new(counters);
        let changed = events.changed().await;
        drop(waiting);
        if changed.is_err() {
            return Err(self.channel_error());
        }
        self.ensure_running()
    }

    fn ensure_running(&self) -> Result<()> {
        match self.lifecycle.load(Ordering::SeqCst) {
            RUNNING => Ok(()),
            POISONED => Err(Error::Poisoned),
            SHUTTING_DOWN | CLOSED => Err(Error::Closed),
            _ => Err(Error::Runtime {
                message: "invalid root lifecycle state".to_string(),
            }),
        }
    }

    fn channel_error(&self) -> Error {
        match self.lifecycle.load(Ordering::SeqCst) {
            POISONED => Error::Poisoned,
            SHUTTING_DOWN | CLOSED => Error::Closed,
            _ => Error::Runtime {
                message: "root reactor terminated unexpectedly".to_string(),
            },
        }
    }

    fn read_published(&self) -> std::sync::RwLockReadGuard<'_, PublishedState> {
        self.published
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn stats(&self) -> RootStats {
        let (storage, commits, maintenance, recovery) = {
            let published = self.read_published();
            (
                published.storage,
                published.commits,
                published.maintenance,
                published.recovery,
            )
        };
        RootStats {
            detailed_timings: self.detailed_observability,
            storage,
            pressure: PressureStats {
                command_queue_capacity: self.command_queue_capacity,
                queue_depth: self.queue_depth.load(Ordering::Acquire),
                active_storage_jobs: self.active_jobs.count.load(Ordering::SeqCst),
                admitted_commands: self.admitted_commands.load(Ordering::Acquire),
                reactor_dispatch_wait: self.reactor_dispatch_wait.snapshot(),
                storage_job_elapsed: self.storage_job_elapsed.snapshot(),
                storage_jobs: self.storage_jobs.snapshot(),
                queue_wait: self.queue_wait.snapshot(),
                readiness_wait: self.readiness_wait.snapshot(),
                capacity_wait: self.capacity_wait.snapshot(),
            },
            operations: self.operations.snapshot(),
            commits,
            maintenance,
            recovery,
        }
    }

    fn mark_admitted(&self) {
        self.queue_depth.fetch_add(1, Ordering::AcqRel);
        atomic_saturating_add(&self.admitted_commands, 1);
    }

    fn mark_completed(&self, count: usize) {
        let _ = self
            .queue_depth
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                Some(current.saturating_sub(count))
            });
    }

    fn notify(&self) {
        self.events
            .send_modify(|version| *version = version.wrapping_add(1));
    }

    fn set_health_state(&self, state: RootState) {
        let _ = self.health.send_if_modified(|health| {
            if health.state != state {
                health.generation = health.generation.saturating_add(1);
                health.state = state;
                true
            } else {
                false
            }
        });
    }

    fn poison(&self, operation: OperationKind, error: &Error) {
        if self.lifecycle.load(Ordering::SeqCst) == CLOSED {
            return;
        }
        self.lifecycle.store(POISONED, Ordering::SeqCst);
        let failure = FailureInfo {
            operation,
            error_kind: error.kind(),
            durability_outcome: match error.durability_outcome() {
                DurabilityOutcome::Unknown => DurabilityOutcome::Unknown,
                DurabilityOutcome::NotApplicable
                    if matches!(
                        operation,
                        OperationKind::Append
                            | OperationKind::Release
                            | OperationKind::Evict
                            | OperationKind::Reclaim
                            | OperationKind::SegmentRollover
                            | OperationKind::StatePublication
                    ) || (operation == OperationKind::Reactor
                        && self.active_jobs.count.load(Ordering::SeqCst) != 0) =>
                {
                    DurabilityOutcome::Unknown
                }
                DurabilityOutcome::NotApplicable => DurabilityOutcome::NotApplicable,
            },
            message: error.to_string(),
        };
        let _ = self.health.send_if_modified(|health| {
            let mut changed = false;
            if health.state != RootState::Poisoned {
                health.generation = health.generation.saturating_add(1);
                health.state = RootState::Poisoned;
                changed = true;
            }
            if health.failure.is_none() {
                health.failure = Some(failure.clone());
                changed = true;
            }
            changed
        });
        self.notify();
    }
}

impl Command {
    fn queued_at(&self) -> Option<Instant> {
        match self {
            Self::Append { queued_at, .. }
            | Self::Release { queued_at, .. }
            | Self::EvictOldest { queued_at, .. }
            | Self::Reclaim { queued_at, .. } => *queued_at,
        }
    }
}

impl AtomicDurationStats {
    fn observe(&self, duration: Duration) {
        let nanos = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        atomic_saturating_add(&self.observations, 1);
        atomic_saturating_add(&self.total_nanos, nanos);
        self.max_nanos.fetch_max(nanos, Ordering::AcqRel);
    }

    fn snapshot(&self) -> DurationStats {
        DurationStats {
            observations: self.observations.load(Ordering::Acquire),
            total: Duration::from_nanos(self.total_nanos.load(Ordering::Acquire)),
            max: Duration::from_nanos(self.max_nanos.load(Ordering::Acquire)),
        }
    }
}

impl WaitCounters {
    fn snapshot(&self) -> WaitStats {
        WaitStats {
            current: self.current.load(Ordering::Acquire),
            waits: self.waits.load(Ordering::Acquire),
            elapsed: self.elapsed.snapshot(),
        }
    }
}

impl AtomicOperationCounters {
    fn snapshot(&self) -> OperationCounters {
        OperationCounters {
            started: self.started.load(Ordering::Acquire),
            succeeded: self.succeeded.load(Ordering::Acquire),
            failed: self.failed.load(Ordering::Acquire),
            cancelled: self.cancelled.load(Ordering::Acquire),
            records: self.records.load(Ordering::Acquire),
            payload_bytes: self.payload_bytes.load(Ordering::Acquire),
            elapsed: self.elapsed.snapshot(),
        }
    }
}

impl AtomicOperationStats {
    fn snapshot(&self) -> OperationStats {
        OperationStats {
            append: self.append.snapshot(),
            read: self.read.snapshot(),
            release: self.release.snapshot(),
            evict: self.evict.snapshot(),
            reclaim: self.reclaim.snapshot(),
        }
    }
}

impl AtomicStorageJobStats {
    fn observe(&self, kind: StorageJobKind, duration: Duration) {
        match kind {
            StorageJobKind::Append => &self.append,
            StorageJobKind::Read => &self.read,
            StorageJobKind::Release => &self.release,
            StorageJobKind::Evict => &self.evict,
            StorageJobKind::Reclaim => &self.reclaim,
            StorageJobKind::SegmentRollover => &self.segment_rollover,
        }
        .observe(duration);
    }

    fn snapshot(&self) -> StorageJobStats {
        StorageJobStats {
            append: self.append.snapshot(),
            read: self.read.snapshot(),
            release: self.release.snapshot(),
            evict: self.evict.snapshot(),
            reclaim: self.reclaim.snapshot(),
            segment_rollover: self.segment_rollover.snapshot(),
        }
    }
}

impl<'a> WaitActivity<'a> {
    fn new(counters: &'a WaitCounters) -> Self {
        counters.current.fetch_add(1, Ordering::AcqRel);
        atomic_saturating_add(&counters.waits, 1);
        Self {
            counters,
            started: Instant::now(),
        }
    }
}

impl Drop for WaitActivity<'_> {
    fn drop(&mut self) {
        self.counters.current.fetch_sub(1, Ordering::AcqRel);
        self.counters.elapsed.observe(self.started.elapsed());
    }
}

impl<'a> OperationActivity<'a> {
    fn new(counters: &'a AtomicOperationCounters, detailed: bool) -> Self {
        atomic_saturating_add(&counters.started, 1);
        Self {
            counters,
            started: detailed.then(Instant::now),
            finished: false,
        }
    }

    fn succeed(mut self, records: u64, payload_bytes: u64) {
        atomic_saturating_add(&self.counters.succeeded, 1);
        atomic_saturating_add(&self.counters.records, records);
        atomic_saturating_add(&self.counters.payload_bytes, payload_bytes);
        self.finish_timing();
        self.finished = true;
    }

    fn fail(mut self) {
        atomic_saturating_add(&self.counters.failed, 1);
        self.finish_timing();
        self.finished = true;
    }

    fn finish_timing(&self) {
        if let Some(started) = self.started {
            self.counters.elapsed.observe(started.elapsed());
        }
    }
}

impl Drop for OperationActivity<'_> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        atomic_saturating_add(&self.counters.cancelled, 1);
        self.finish_timing();
    }
}

fn atomic_saturating_add(value: &AtomicU64, amount: u64) {
    let _ = value.fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
        Some(current.saturating_add(amount))
    });
}

impl Future for ReactorTask {
    type Output = ();

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let Some(future) = this.future.as_mut() else {
            return Poll::Ready(());
        };
        if future.as_mut().poll(context).is_pending() {
            return Poll::Pending;
        }

        drop(this.future.take());
        this.termination.finish(true);
        Poll::Ready(())
    }
}

impl Drop for ReactorTask {
    fn drop(&mut self) {
        // Storage and the root lock live in the inner Future. Drop them before
        // publishing reactor termination so shutdown cannot return too early.
        drop(self.future.take());
        self.termination.finish(false);
    }
}

impl ReactorTermination {
    fn finish(&mut self, completed: bool) {
        if self.finished {
            return;
        }
        self.finished = true;
        if let Some(shared) = self.shared.upgrade() {
            if completed && self.active_jobs.count.load(Ordering::SeqCst) == 0 {
                shared.lifecycle.store(CLOSED, Ordering::SeqCst);
                shared.set_health_state(RootState::Closed);
            } else if !completed && shared.lifecycle.load(Ordering::SeqCst) != CLOSED {
                shared.poison(
                    OperationKind::Reactor,
                    &Error::Runtime {
                        message: "root reactor terminated before completing its lifecycle"
                            .to_string(),
                    },
                );
            }
        }
        self.active_jobs
            .reactor_finished
            .store(true, Ordering::SeqCst);
        if self.active_jobs.count.load(Ordering::SeqCst) == 0 {
            close_published_files(&self.active_jobs.published);
        }
        if let Some(shared) = self.shared.upgrade() {
            shared.notify();
        }
    }
}

impl StorageJobActivity {
    fn new(active_jobs: &Arc<ActiveJobs>, shared: &Weak<Shared>, kind: StorageJobKind) -> Self {
        active_jobs.count.fetch_add(1, Ordering::SeqCst);
        let started = shared
            .upgrade()
            .and_then(|shared| shared.detailed_observability.then(Instant::now));
        Self {
            active_jobs: active_jobs.clone(),
            shared: shared.clone(),
            kind,
            started,
            observed: false,
        }
    }

    fn observe_completed(&mut self) {
        if self.observed {
            return;
        }
        self.observed = true;
        if let (Some(started), Some(shared)) = (self.started, self.shared.upgrade()) {
            let elapsed = started.elapsed();
            shared.storage_job_elapsed.observe(elapsed);
            shared.storage_jobs.observe(self.kind, elapsed);
        }
    }
}

impl Drop for StorageJobActivity {
    fn drop(&mut self) {
        self.observe_completed();
        let previous = self.active_jobs.count.fetch_sub(1, Ordering::SeqCst);
        debug_assert_ne!(previous, 0);
        if previous == 1 {
            if self.active_jobs.reactor_finished.load(Ordering::SeqCst) {
                close_published_files(&self.active_jobs.published);
            }
            self.active_jobs.drained.notify_waiters();
            if let Some(shared) = self.shared.upgrade() {
                if shared.lifecycle.load(Ordering::SeqCst) != RUNNING
                    || self.active_jobs.reactor_finished.load(Ordering::SeqCst)
                {
                    shared.notify();
                }
            }
        }
    }
}

fn close_published_files(published: &RwLock<PublishedState>) {
    published
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .close_files();
}

fn begin_closing(shared: &Weak<Shared>) {
    if let Some(shared) = shared.upgrade() {
        if shared
            .lifecycle
            .compare_exchange(RUNNING, SHUTTING_DOWN, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            shared.set_health_state(RootState::ShuttingDown);
        }
        shared.notify();
    }
}

async fn receive_response<T>(shared: &Shared, response: oneshot::Receiver<Result<T>>) -> Result<T> {
    response
        .await
        .unwrap_or_else(|_| Err(shared.channel_error()))
}

#[allow(clippy::too_many_arguments)]
async fn reactor_loop(
    runtime: Arc<dyn Runtime>,
    storage: Storage,
    mut receiver: mpsc::Receiver<Command>,
    mut shutdown: watch::Receiver<bool>,
    shared: Weak<Shared>,
    published: Arc<RwLock<PublishedState>>,
    active_jobs: Arc<ActiveJobs>,
    limits: Limits,
) {
    let mut storage = Some(storage);
    let mut backlog = VecDeque::new();
    let mut closing = false;
    let mut age_timer = observed_age_timer(&runtime, storage.as_ref(), &shared);

    loop {
        if lifecycle(&shared) == RUNNING
            && backlog.is_empty()
            && receiver.is_empty()
            && storage
                .as_ref()
                .is_some_and(Storage::has_automatic_reclaim_work)
        {
            let result = storage_job(
                runtime.clone(),
                &mut storage,
                &active_jobs,
                &shared,
                StorageJobKind::Reclaim,
                |storage| storage.reclaim(ReclaimKind::Automatic),
            )
            .await;
            match result {
                Ok(_) => notify_if_changed(&shared, storage.as_mut()),
                Err(error) => {
                    if error.poisons_root() {
                        mark_poisoned(&shared, OperationKind::Reclaim, &error);
                    }
                    notify_if_changed(&shared, storage.as_mut());
                }
            }
            age_timer = observed_age_timer(&runtime, storage.as_ref(), &shared);
            continue;
        }

        let command = if let Some(command) = backlog.pop_front() {
            Some(command)
        } else if closing {
            receiver.recv().await
        } else if lifecycle(&shared) == RUNNING {
            if let Some(timer) = age_timer.as_mut() {
                tokio::select! {
                    command = receiver.recv() => command,
                    _ = shutdown.changed() => {
                        closing = true;
                        begin_closing(&shared);
                        receiver.close();
                        age_timer = None;
                        continue;
                    }
                    () = timer.as_mut() => {
                        let result = storage_job(
                            runtime.clone(),
                            &mut storage,
                            &active_jobs,
                            &shared,
                            StorageJobKind::SegmentRollover,
                            |storage| storage.seal_expired(),
                        )
                        .await;
                        match result {
                            Ok(_) => notify_if_changed(&shared, storage.as_mut()),
                            Err(error) if error.poisons_root() => {
                                mark_poisoned(&shared, OperationKind::SegmentRollover, &error);
                                notify_if_changed(&shared, storage.as_mut());
                            }
                            Err(_) => notify_if_changed(&shared, storage.as_mut()),
                        }
                        age_timer = observed_age_timer(&runtime, storage.as_ref(), &shared);
                        continue;
                    }
                }
            } else {
                tokio::select! {
                    command = receiver.recv() => command,
                    _ = shutdown.changed() => {
                        closing = true;
                        begin_closing(&shared);
                        receiver.close();
                        continue;
                    }
                }
            }
        } else {
            tokio::select! {
                command = receiver.recv() => command,
                _ = shutdown.changed() => {
                    closing = true;
                    begin_closing(&shared);
                    receiver.close();
                    age_timer = None;
                    continue;
                }
            }
        };
        let Some(command) = command else {
            break;
        };
        if let Some(shared) = shared.upgrade() {
            shared.observe_dispatch_wait(command.queued_at());
        }

        if lifecycle(&shared) == POISONED {
            reject_poisoned(command);
            mark_completed(&shared, 1);
            continue;
        }

        match command {
            Command::Append {
                queued_at: _,
                stream_id,
                records,
                encoded_bytes,
                reply,
            } => {
                let capacity = limits.capacity;
                let (max_units, max_bytes) =
                    (limits.max_commit_units, limits.max_append_group_bytes);
                let mut entries: Vec<AppendEntry> =
                    vec![(stream_id, records, encoded_bytes, reply)];
                let mut group_bytes = encoded_bytes;
                let mut group_records = BTreeMap::new();
                group_records.insert(
                    stream_id,
                    u64::try_from(entries[0].1.len()).unwrap_or(u64::MAX),
                );
                while entries.len() < max_units {
                    let Some(next) = backlog.pop_front().or_else(|| receiver.try_recv().ok())
                    else {
                        break;
                    };
                    match next {
                        Command::Append {
                            queued_at,
                            stream_id,
                            records,
                            encoded_bytes,
                            reply,
                        } => {
                            let record_count = u64::try_from(records.len()).unwrap_or(u64::MAX);
                            let cumulative = group_records
                                .get(&stream_id)
                                .copied()
                                .unwrap_or(0)
                                .checked_add(record_count);
                            let highwater = storage
                                .as_ref()
                                .and_then(|storage| storage.stream_highwater(stream_id));
                            let sequence_fits = cumulative.is_some_and(|count| {
                                highwater
                                    .is_none_or(|highwater| highwater.checked_add(count).is_some())
                            });
                            let bytes_fit = group_bytes
                                .checked_add(encoded_bytes)
                                .is_some_and(|bytes| bytes <= max_bytes);
                            if sequence_fits && bytes_fit {
                                if let Some(shared) = shared.upgrade() {
                                    shared.observe_dispatch_wait(queued_at);
                                }
                                group_bytes += encoded_bytes;
                                group_records.insert(
                                    stream_id,
                                    cumulative.expect("checked cumulative record count"),
                                );
                                entries.push((stream_id, records, encoded_bytes, reply));
                            } else {
                                backlog.push_front(Command::Append {
                                    queued_at,
                                    stream_id,
                                    records,
                                    encoded_bytes,
                                    reply,
                                });
                                break;
                            }
                        }
                        other => {
                            backlog.push_front(other);
                            break;
                        }
                    }
                }
                let units = entries
                    .iter()
                    .map(|(stream_id, records, _, _)| AppendUnit {
                        stream_id: *stream_id,
                        records: records.clone(),
                    })
                    .collect::<Vec<_>>();
                let count = entries.len();
                let result = storage_job(
                    runtime.clone(),
                    &mut storage,
                    &active_jobs,
                    &shared,
                    StorageJobKind::Append,
                    move |storage| Ok(execute_append_job(storage, units, capacity)),
                )
                .await;
                match &result {
                    Ok(AppendJob::Failure { error, selected })
                        if *selected != 0 && *selected <= count && error.poisons_root() =>
                    {
                        mark_poisoned(&shared, OperationKind::Append, error);
                    }
                    Err(error) if error.poisons_root() => {
                        mark_poisoned(&shared, OperationKind::Append, error);
                    }
                    _ => {}
                }
                notify_if_changed(&shared, storage.as_mut());
                age_timer = observed_age_timer(&runtime, storage.as_ref(), &shared);
                let completed = match result {
                    Ok(AppendJob::Complete { outputs, selected })
                        if selected != 0 && selected <= count && outputs.len() == selected =>
                    {
                        let deferred = entries.split_off(selected);
                        requeue_appends(&mut backlog, deferred, &shared);
                        for ((_, _, _, reply), ids) in entries.into_iter().zip(outputs) {
                            let _ = reply.send(AppendReply::Complete(Ok(ids)));
                        }
                        selected
                    }
                    Ok(AppendJob::Complete { .. }) => {
                        let error = Error::Runtime {
                            message: "storage returned the wrong append result count".to_string(),
                        };
                        mark_poisoned(&shared, OperationKind::Append, &error);
                        let mut entries = entries.into_iter();
                        if let Some((_, _, _, reply)) = entries.next() {
                            let _ = reply.send(AppendReply::Complete(Err(error)));
                        }
                        for (_, _, _, reply) in entries {
                            let _ = reply.send(AppendReply::Complete(Err(Error::Poisoned)));
                        }
                        count
                    }
                    Ok(AppendJob::Capacity(CapacityCheck::Wait {
                        needed_bytes,
                        available_bytes,
                    })) => {
                        let deferred = entries.split_off(1);
                        requeue_appends(&mut backlog, deferred, &shared);
                        let (_, records, _, reply) = entries.remove(0);
                        match capacity {
                            Capacity::Bounded {
                                when_full: FullPolicy::Block,
                                ..
                            } => {
                                let _ = reply.send(AppendReply::Wait { records });
                            }
                            Capacity::Bounded {
                                when_full: FullPolicy::RejectNew | FullPolicy::DropOldest,
                                ..
                            } => {
                                let _ = reply.send(AppendReply::Complete(Err(
                                    Error::RejectedCapacity {
                                        needed_bytes,
                                        available_bytes,
                                    },
                                )));
                            }
                            Capacity::Unbounded => unreachable!(),
                        }
                        1
                    }
                    Ok(AppendJob::Capacity(CapacityCheck::Exceeds {
                        needed_bytes,
                        total_bytes,
                    })) => {
                        let deferred = entries.split_off(1);
                        requeue_appends(&mut backlog, deferred, &shared);
                        let (_, _, _, reply) = entries.remove(0);
                        let _ = reply.send(AppendReply::Complete(Err(Error::ExceedsCapacity {
                            needed_bytes,
                            total_bytes,
                        })));
                        1
                    }
                    Ok(AppendJob::Capacity(CapacityCheck::Admit)) => unreachable!(),
                    Ok(AppendJob::Failure { error, selected })
                        if selected != 0 && selected <= count =>
                    {
                        let deferred = entries.split_off(selected);
                        requeue_appends(&mut backlog, deferred, &shared);
                        reply_append_error(entries, error);
                        selected
                    }
                    Ok(AppendJob::Failure { .. }) => {
                        let error = Error::Runtime {
                            message: "storage returned an invalid append failure scope".to_string(),
                        };
                        mark_poisoned(&shared, OperationKind::Append, &error);
                        reply_append_error(entries, error);
                        count
                    }
                    Err(error) => {
                        reply_append_error(entries, error);
                        count
                    }
                };
                mark_completed(&shared, completed);
            }
            Command::Release {
                queued_at: _,
                stream_id,
                ids,
                encoded_bound,
                reply,
            } => {
                let max_units = limits.max_commit_units;
                let max_bytes = if matches!(limits.capacity, Capacity::Bounded { .. }) {
                    limits.max_bounded_release_group_bytes
                } else {
                    limits.max_commit_bytes
                };
                let mut entries = vec![(stream_id, ids, encoded_bound, reply)];
                let mut group_bytes = encoded_bound;
                while entries.len() < max_units {
                    let Some(next) = backlog.pop_front().or_else(|| receiver.try_recv().ok())
                    else {
                        break;
                    };
                    match next {
                        Command::Release {
                            queued_at,
                            stream_id,
                            ids,
                            encoded_bound,
                            reply,
                        } if group_bytes
                            .checked_add(encoded_bound)
                            .is_some_and(|bytes| bytes <= max_bytes) =>
                        {
                            if let Some(shared) = shared.upgrade() {
                                shared.observe_dispatch_wait(queued_at);
                            }
                            group_bytes += encoded_bound;
                            entries.push((stream_id, ids, encoded_bound, reply));
                        }
                        other => {
                            backlog.push_front(other);
                            break;
                        }
                    }
                }
                let count = entries.len();
                let units = entries
                    .iter_mut()
                    .map(|(stream_id, ids, _, _)| ReleaseUnit {
                        stream_id: *stream_id,
                        ids: std::mem::take(ids),
                    })
                    .collect();
                let result = storage_job(
                    runtime.clone(),
                    &mut storage,
                    &active_jobs,
                    &shared,
                    StorageJobKind::Release,
                    move |storage| storage.release_group(units),
                )
                .await;
                let poisons = result.as_ref().err().is_some_and(Error::poisons_root);
                if poisons {
                    mark_poisoned(
                        &shared,
                        OperationKind::Release,
                        result.as_ref().expect_err("poisoning release has error"),
                    );
                }
                notify_if_changed(&shared, storage.as_mut());
                match result {
                    Ok(()) => {
                        for (_, _, _, reply) in entries {
                            let _ = reply.send(Ok(()));
                        }
                    }
                    Err(error) => {
                        let copies = (1..count)
                            .map(|_| error.copy_nonpoisoning().unwrap_or(Error::Poisoned))
                            .collect::<Vec<_>>();
                        let mut entries = entries.into_iter();
                        if let Some((_, _, _, reply)) = entries.next() {
                            let _ = reply.send(Err(error));
                        }
                        for ((_, _, _, reply), copy) in entries.zip(copies) {
                            let _ = reply.send(Err(copy));
                        }
                    }
                }
                mark_completed(&shared, count);
            }
            Command::EvictOldest {
                queued_at: _,
                stream_id,
                min_encoded_bytes,
                reply,
            } => {
                let result = storage_job(
                    runtime.clone(),
                    &mut storage,
                    &active_jobs,
                    &shared,
                    StorageJobKind::Evict,
                    move |storage| storage.evict_stream_oldest(stream_id, min_encoded_bytes),
                )
                .await;
                let poisons = result.as_ref().err().is_some_and(Error::poisons_root);
                if poisons {
                    mark_poisoned(
                        &shared,
                        OperationKind::Evict,
                        result.as_ref().expect_err("poisoning evict has error"),
                    );
                }
                notify_if_changed(&shared, storage.as_mut());
                let _ = reply.send(result);
                mark_completed(&shared, 1);
            }
            Command::Reclaim {
                queued_at: _,
                reply,
            } => {
                let result = storage_job(
                    runtime.clone(),
                    &mut storage,
                    &active_jobs,
                    &shared,
                    StorageJobKind::Reclaim,
                    |storage| storage.reclaim(ReclaimKind::Explicit),
                )
                .await;
                let poisons = result.as_ref().err().is_some_and(Error::poisons_root);
                if poisons {
                    mark_poisoned(
                        &shared,
                        OperationKind::Reclaim,
                        result.as_ref().expect_err("poisoning reclaim has error"),
                    );
                }
                notify_if_changed(&shared, storage.as_mut());
                let _ = reply.send(result);
                mark_completed(&shared, 1);
                age_timer = observed_age_timer(&runtime, storage.as_ref(), &shared);
            }
        }
    }

    begin_closing(&shared);
    loop {
        let notified = active_jobs.drained.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if active_jobs.count.load(Ordering::SeqCst) == 0 {
            break;
        }
        notified.await;
    }
    close_published_files(&published);
    drop(storage);
}

fn execute_append_job(
    storage: &mut Storage,
    mut units: Vec<AppendUnit>,
    capacity: Capacity,
) -> AppendJob {
    let physical_limit = match storage.append_prefix_for_active_segment(&units) {
        Ok(limit) => limit,
        Err(error) => return AppendJob::Failure { error, selected: 1 },
    };
    let Capacity::Bounded { when_full, .. } = capacity else {
        let selected_units = units.drain(..physical_limit).collect();
        return match storage.append_group(selected_units) {
            Ok(outputs) => AppendJob::Complete {
                outputs,
                selected: physical_limit,
            },
            Err(error) => AppendJob::Failure {
                error,
                selected: physical_limit,
            },
        };
    };

    let selection = (|| -> Result<(Option<usize>, CapacityCheck)> {
        let mut physical_limit = physical_limit;
        let mut selected = largest_admissible_append_prefix(storage, &units[..physical_limit])?;
        if matches!(selected.1, CapacityCheck::Wait { .. }) && storage.has_automatic_reclaim_work()
        {
            storage.reclaim(ReclaimKind::Automatic)?;
            physical_limit = storage.append_prefix_for_active_segment(&units)?;
            selected = largest_admissible_append_prefix(storage, &units[..physical_limit])?;
        }
        if matches!(selected.1, CapacityCheck::Wait { .. })
            && storage.manifest_has_uncompacted_frames()
        {
            storage.compact_manifest_for_capacity()?;
            physical_limit = storage.append_prefix_for_active_segment(&units)?;
            selected = largest_admissible_append_prefix(storage, &units[..physical_limit])?;
        }
        if when_full == FullPolicy::DropOldest {
            while matches!(selected.1, CapacityCheck::Wait { .. }) {
                if !storage.evict_oldest_segment()? {
                    break;
                }
                physical_limit = storage.append_prefix_for_active_segment(&units)?;
                selected = largest_admissible_append_prefix(storage, &units[..physical_limit])?;
            }
        }
        Ok(selected)
    })();
    let (selected, capacity) = match selection {
        Ok(selection) => selection,
        Err(error) => return AppendJob::Failure { error, selected: 1 },
    };
    let Some(selected) = selected else {
        return AppendJob::Capacity(capacity);
    };
    let selected_units = units.drain(..selected).collect();
    match storage.append_group(selected_units) {
        Ok(outputs) => AppendJob::Complete { outputs, selected },
        Err(error) => AppendJob::Failure { error, selected },
    }
}

fn largest_admissible_append_prefix(
    storage: &Storage,
    units: &[AppendUnit],
) -> Result<(Option<usize>, CapacityCheck)> {
    select_largest_admissible_prefix(units.len(), |selected| {
        storage.check_append_capacity(&units[..selected])
    })
}

fn select_largest_admissible_prefix(
    unit_count: usize,
    mut check: impl FnMut(usize) -> Result<CapacityCheck>,
) -> Result<(Option<usize>, CapacityCheck)> {
    debug_assert!(unit_count != 0);
    let first = check(1)?;
    if !matches!(first, CapacityCheck::Admit) {
        return Ok((None, first));
    }
    if unit_count == 1 || matches!(check(unit_count)?, CapacityCheck::Admit) {
        return Ok((Some(unit_count), CapacityCheck::Admit));
    }

    // The caller has already limited these units to one physical target. Every
    // additional unit can only increase its encoded bytes and reserved
    // maintenance state, so admission is monotonic across this prefix.
    let mut admitted = 1;
    let mut rejected = unit_count;
    while rejected - admitted > 1 {
        let selected = admitted + (rejected - admitted) / 2;
        if matches!(check(selected)?, CapacityCheck::Admit) {
            admitted = selected;
        } else {
            rejected = selected;
        }
    }
    Ok((Some(admitted), CapacityCheck::Admit))
}

fn requeue_appends(
    backlog: &mut VecDeque<Command>,
    entries: Vec<AppendEntry>,
    shared: &Weak<Shared>,
) {
    for (stream_id, records, encoded_bytes, reply) in entries.into_iter().rev() {
        backlog.push_front(Command::Append {
            queued_at: shared
                .upgrade()
                .and_then(|shared| shared.dispatch_timestamp()),
            stream_id,
            records,
            encoded_bytes,
            reply,
        });
    }
}

fn reply_append_error(entries: Vec<AppendEntry>, error: Error) {
    let copies = (1..entries.len())
        .map(|_| error.copy_nonpoisoning().unwrap_or(Error::Poisoned))
        .collect::<Vec<_>>();
    let mut entries = entries.into_iter();
    if let Some((_, _, _, reply)) = entries.next() {
        let _ = reply.send(AppendReply::Complete(Err(error)));
    }
    for ((_, _, _, reply), copy) in entries.zip(copies) {
        let _ = reply.send(AppendReply::Complete(Err(copy)));
    }
}

async fn storage_job<T, F>(
    runtime: Arc<dyn Runtime>,
    storage: &mut Option<Storage>,
    active_jobs: &Arc<ActiveJobs>,
    shared: &Weak<Shared>,
    kind: StorageJobKind,
    job: F,
) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce(&mut Storage) -> Result<T> + Send + 'static,
{
    let current = storage.take().ok_or(Error::Poisoned)?;
    let activity = StorageJobActivity::new(active_jobs, shared, kind);
    let publish_shared = shared.clone();
    let (return_tx, return_rx) = oneshot::channel();
    runtime
        .spawn_blocking(Box::new(move || {
            let mut activity = activity;
            let mut storage = current;
            storage.set_defer_stats_publication(true);
            let result = job(&mut storage);
            storage.set_defer_stats_publication(false);
            activity.observe_completed();
            if let Err(error) = storage.flush_published_stats() {
                mark_poisoned(&publish_shared, OperationKind::StatePublication, &error);
            }
            // Send `(storage, result)` before dropping `activity`. If the reactor
            // terminated early and dropped `return_rx`, `send` drops `storage`
            // (closing segment files and releasing `RootLock`) before `activity`
            // clears `PublishedState` and decrements `active_jobs` to zero.
            let _ = return_tx.send((storage, result));
            drop(activity);
        }))
        .map_err(|error| Error::Runtime {
            message: error.to_string(),
        })?;
    match return_rx.await {
        Ok((returned, result)) => {
            *storage = Some(returned);
            result
        }
        Err(_) => Err(Error::Runtime {
            message: "blocking runtime job terminated without a result".to_string(),
        }),
    }
}

fn notify_if_changed(shared: &Weak<Shared>, storage: Option<&mut Storage>) {
    if storage.is_some_and(Storage::take_state_changed) {
        if let Some(shared) = shared.upgrade() {
            shared.notify();
        }
    }
}

fn lifecycle(shared: &Weak<Shared>) -> u8 {
    shared
        .upgrade()
        .map_or(CLOSED, |shared| shared.lifecycle.load(Ordering::Acquire))
}

fn mark_poisoned(shared: &Weak<Shared>, operation: OperationKind, error: &Error) {
    if let Some(shared) = shared.upgrade() {
        shared.poison(operation, error);
    }
}

fn mark_completed(shared: &Weak<Shared>, count: usize) {
    if let Some(shared) = shared.upgrade() {
        shared.mark_completed(count);
    }
}

fn reject_poisoned(command: Command) {
    match command {
        Command::Append { reply, .. } => {
            let _ = reply.send(AppendReply::Complete(Err(Error::Poisoned)));
        }
        Command::Release { reply, .. } => {
            let _ = reply.send(Err(Error::Poisoned));
        }
        Command::EvictOldest { reply, .. } => {
            let _ = reply.send(Err(Error::Poisoned));
        }
        Command::Reclaim { reply, .. } => {
            let _ = reply.send(Err(Error::Poisoned));
        }
    }
}

fn make_age_timer(
    runtime: &Arc<dyn Runtime>,
    storage: Option<&Storage>,
) -> Result<Option<RuntimeFuture>> {
    let Some(storage) = storage else {
        return Ok(None);
    };
    Ok(storage
        .next_age_delay()?
        .map(|duration| runtime.sleep(duration)))
}

fn observed_age_timer(
    runtime: &Arc<dyn Runtime>,
    storage: Option<&Storage>,
    shared: &Weak<Shared>,
) -> Option<RuntimeFuture> {
    match make_age_timer(runtime, storage) {
        Ok(timer) => timer,
        Err(error) => {
            mark_poisoned(shared, OperationKind::SegmentRollover, &error);
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::RuntimeError;
    use bytes::Bytes;
    use std::sync::{Condvar, Mutex};
    use tempfile::TempDir;

    #[derive(Default)]
    struct HeldRuntime {
        reactor: Mutex<Option<RuntimeFuture>>,
    }

    #[derive(Default)]
    pub(super) struct BlockingGate {
        blocked: AtomicBool,
        block_once: AtomicBool,
        entered: AtomicBool,
        mutex: Mutex<()>,
        ready: Condvar,
    }

    impl BlockingGate {
        pub(super) fn park_if_blocked(&self) {
            if self.blocked.load(Ordering::Acquire) {
                self.entered.store(true, Ordering::Release);
                let guard = self.mutex.lock().unwrap();
                drop(
                    self.ready
                        .wait_while(guard, |_| self.blocked.load(Ordering::Acquire))
                        .unwrap(),
                );
            }
        }
    }

    #[derive(Default)]
    struct GatedRuntime {
        gate: Arc<BlockingGate>,
        reactor_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    }

    impl GatedRuntime {
        fn block_storage(&self) {
            self.gate.entered.store(false, Ordering::Release);
            self.gate.block_once.store(false, Ordering::Release);
            self.gate.blocked.store(true, Ordering::Release);
        }

        fn block_next_storage_job(&self) {
            self.gate.entered.store(false, Ordering::Release);
            self.gate.blocked.store(true, Ordering::Release);
            self.gate.block_once.store(true, Ordering::Release);
        }

        fn unblock_storage(&self) {
            self.gate.block_once.store(false, Ordering::Release);
            self.gate.blocked.store(false, Ordering::Release);
            self.gate.ready.notify_all();
        }

        async fn abort_reactor(&self) {
            let handle = self
                .reactor_handle
                .lock()
                .unwrap()
                .take()
                .expect("spawned reactor task");
            handle.abort();
            let _ = handle.await;
        }
    }

    impl HeldRuntime {
        fn start_reactor(&self) {
            let reactor = self
                .reactor
                .lock()
                .unwrap()
                .take()
                .expect("stored reactor task");
            drop(tokio::spawn(reactor));
        }

        fn terminate_reactor(&self) {
            let reactor = self.reactor.lock().unwrap().take();
            drop(reactor);
        }
    }

    impl Runtime for HeldRuntime {
        fn spawn(&self, future: RuntimeFuture) -> std::result::Result<(), RuntimeError> {
            let mut reactor = self.reactor.lock().unwrap();
            if reactor.is_some() {
                return Err(RuntimeError::new("reactor task already stored"));
            }
            *reactor = Some(future);
            Ok(())
        }

        fn spawn_blocking(
            &self,
            job: Box<dyn FnOnce() + Send + 'static>,
        ) -> std::result::Result<(), RuntimeError> {
            let handle = std::thread::Builder::new()
                .name("camus-test-blocking".to_string())
                .spawn(job)
                .map_err(|error| RuntimeError::new(error.to_string()))?;
            drop(handle);
            Ok(())
        }

        fn sleep(&self, _duration: Duration) -> RuntimeFuture {
            Box::pin(std::future::pending())
        }
    }

    impl Runtime for GatedRuntime {
        fn spawn(&self, future: RuntimeFuture) -> std::result::Result<(), RuntimeError> {
            let mut slot = self.reactor_handle.lock().unwrap();
            *slot = Some(tokio::spawn(future));
            Ok(())
        }

        fn spawn_blocking(
            &self,
            job: Box<dyn FnOnce() + Send + 'static>,
        ) -> std::result::Result<(), RuntimeError> {
            let gate = self.gate.clone();
            let should_park = if gate.block_once.swap(false, Ordering::AcqRel) {
                true
            } else {
                gate.blocked.load(Ordering::Acquire) && !gate.entered.load(Ordering::Acquire)
            };
            let handle = std::thread::Builder::new()
                .name("camus-test-gated-blocking".to_string())
                .spawn(move || {
                    if should_park && gate.blocked.load(Ordering::Acquire) {
                        gate.entered.store(true, Ordering::Release);
                        let guard = gate.mutex.lock().unwrap();
                        drop(
                            gate.ready
                                .wait_while(guard, |_| gate.blocked.load(Ordering::Acquire))
                                .unwrap(),
                        );
                    }
                    job();
                })
                .map_err(|error| RuntimeError::new(error.to_string()))?;
            drop(handle);
            Ok(())
        }

        fn sleep(&self, duration: Duration) -> RuntimeFuture {
            Box::pin(tokio::time::sleep(duration))
        }
    }

    fn config(directory: &TempDir) -> Config {
        Config::new(directory.path(), Capacity::Unbounded)
            .with_max_epoch_bytes(1024 * 1024)
            .with_segment_bytes(2 * 1024 * 1024)
            .with_max_commit_bytes(2 * 1024 * 1024)
    }

    #[tokio::test]
    async fn async_lifecycle_replays_until_release() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(9);
        let id = {
            let log = Log::open(config(&directory)).await.unwrap();
            let stream = log.stream(stream_id);
            let id = stream
                .append(Record::new(Bytes::from_static(b"payload")))
                .await
                .unwrap();
            log.shutdown().await.unwrap();
            id
        };

        let log = Log::open(config(&directory)).await.unwrap();
        let stream = log.stream(stream_id);
        let snapshot = stream.read(ReadLimits::new(4, 1024)).await.unwrap();
        assert_eq!(snapshot[0].id, id);
        stream.release(vec![id]).await.unwrap();
        log.shutdown().await.unwrap();

        let log = Log::open(config(&directory)).await.unwrap();
        assert_eq!(log.stream(stream_id).stats().pending_records, 0);
        log.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_keeps_progressing_if_the_initiating_future_is_dropped() {
        let directory = TempDir::new().unwrap();
        let log = Log::open(config(&directory)).await.unwrap();
        let mut initiating = Box::pin(log.shutdown());
        tokio::select! {
            biased;
            result = &mut initiating => result.unwrap(),
            () = tokio::task::yield_now() => {}
        }
        drop(initiating);

        tokio::time::timeout(Duration::from_secs(5), log.shutdown())
            .await
            .expect("reactor did not finish a cancellation-safe shutdown")
            .unwrap();
        assert_eq!(log.shared.lifecycle.load(Ordering::Acquire), CLOSED);
    }

    #[tokio::test]
    async fn runtime_termination_poisons_the_root_and_shutdown_releases_the_lock() {
        let directory = TempDir::new().unwrap();
        let runtime = Arc::new(HeldRuntime::default());
        let log = Log::open(config(&directory).with_runtime(runtime.clone()))
            .await
            .unwrap();
        let mut health_watch = log.watch_health();
        let activity = StorageJobActivity::new(
            &log.shared.active_jobs,
            &Arc::downgrade(&log.shared),
            StorageJobKind::Reclaim,
        );

        runtime.terminate_reactor();

        let poisoned = tokio::time::timeout(Duration::from_secs(5), health_watch.changed())
            .await
            .expect("health watch did not observe reactor termination")
            .expect("health channel closed before the poison transition");
        assert_eq!(poisoned.state, RootState::Poisoned);
        assert_eq!(
            poisoned.failure.as_ref().unwrap().operation,
            OperationKind::Reactor
        );
        assert_eq!(
            poisoned.failure.as_ref().map(|failure| failure.error_kind),
            Some(crate::ErrorKind::Runtime)
        );
        assert_eq!(
            poisoned.failure.as_ref().unwrap().durability_outcome,
            DurabilityOutcome::Unknown
        );
        let mut shutdown = Box::pin(log.shutdown());
        tokio::select! {
            biased;
            result = &mut shutdown => panic!("shutdown completed before the storage job ended: {result:?}"),
            () = tokio::task::yield_now() => {}
        }
        drop(activity);
        tokio::time::timeout(Duration::from_secs(5), &mut shutdown)
            .await
            .expect("shutdown did not observe reactor termination")
            .unwrap();
        assert_eq!(log.shared.lifecycle.load(Ordering::Acquire), CLOSED);
        let closed = tokio::time::timeout(Duration::from_secs(5), health_watch.changed())
            .await
            .expect("health watch did not observe closure")
            .expect("health channel closed before the closed transition");
        assert_eq!(closed.state, RootState::Closed);
        assert_eq!(closed.failure, poisoned.failure);

        drop(shutdown);
        drop(log);
        assert!(health_watch.changed().await.is_none());

        let reopened = Log::open(config(&directory)).await.unwrap();
        reopened.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn commit_stats_report_units_combined_by_group_commit() {
        let directory = TempDir::new().unwrap();
        let runtime = Arc::new(HeldRuntime::default());
        let log = Log::open(config(&directory).with_runtime(runtime.clone()))
            .await
            .unwrap();
        let first_stream = log.stream(StreamId::new(27));
        let second_stream = log.stream(StreamId::new(28));
        let first = tokio::spawn(async move {
            first_stream
                .append(Record::new(Bytes::from_static(b"first")))
                .await
        });
        let second = tokio::spawn(async move {
            second_stream
                .append(Record::new(Bytes::from_static(b"second")))
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while log.stats().pressure.queue_depth != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("append commands did not enter the held reactor queue");

        runtime.start_reactor();
        let first_id = first.await.unwrap().unwrap();
        let second_id = second.await.unwrap().unwrap();
        let stats = log.stats();
        assert_eq!(stats.operations.append.succeeded, 2);
        assert_eq!(stats.commits.append_groups, 1);
        assert_eq!(stats.commits.append_units, 2);
        assert_eq!(stats.commits.append_records, 2);
        assert_eq!(stats.commits.max_append_units, 2);

        log.stream(StreamId::new(27))
            .release(vec![first_id])
            .await
            .unwrap();
        log.stream(StreamId::new(28))
            .release(vec![second_id])
            .await
            .unwrap();
        log.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn automatic_reclaim_drains_all_bounded_batches_without_an_edge_signal() {
        let directory = TempDir::new().unwrap();
        let log = Log::open(
            Config::new(directory.path(), Capacity::Unbounded)
                .with_max_epoch_bytes(128 * 1024)
                .with_segment_bytes(160 * 1024)
                .with_max_release_records(1024)
                .with_max_commit_bytes(256 * 1024)
                .with_detailed_observability(),
        )
        .await
        .unwrap();
        let stream = log.stream(StreamId::new(28));
        let mut ids = Vec::new();
        for value in 0_u8..10 {
            ids.push(
                stream
                    .append(Record::new(Bytes::from(vec![value; 120 * 1024])))
                    .await
                    .unwrap(),
            );
        }
        let mut events = log.shared.events.subscribe();
        stream.release(ids).await.unwrap();

        let drained = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let stats = log.stats();
                if stats.storage.live_segments == 0 {
                    assert_eq!(stats.storage.reclaimable_segments, 0);
                    assert_eq!(stats.maintenance.reclaimed_segments, 10);
                    assert_eq!(stats.maintenance.automatic_reclaim_passes, 3);
                    assert_eq!(stats.pressure.storage_jobs.reclaim.observations, 3);
                    break;
                }
                events.changed().await.unwrap();
            }
        })
        .await;
        assert!(
            drained.is_ok(),
            "automatic reclaim did not drain every bounded batch: {:?}",
            log.stats()
        );

        log.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn queue_pressure_counts_only_reservations_that_find_a_full_queue() {
        let directory = TempDir::new().unwrap();
        let runtime = Arc::new(HeldRuntime::default());
        let log = Log::open(
            config(&directory)
                .with_runtime(runtime.clone())
                .with_command_queue_capacity(1),
        )
        .await
        .unwrap();
        let first_stream = log.stream(StreamId::new(29));
        let second_stream = log.stream(StreamId::new(30));
        let first = tokio::spawn(async move {
            first_stream
                .append(Record::new(Bytes::from_static(b"first")))
                .await
        });
        let second = tokio::spawn(async move {
            second_stream
                .append(Record::new(Bytes::from_static(b"second")))
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let pressure = log.stats().pressure;
                if pressure.queue_depth == 1 && pressure.queue_wait.current == 1 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("second append did not wait on the full held queue");

        runtime.start_reactor();
        let first_id = first.await.unwrap().unwrap();
        let second_id = second.await.unwrap().unwrap();
        let wait = log.stats().pressure.queue_wait;
        assert_eq!(wait.current, 0);
        assert_eq!(wait.waits, 1);
        assert_eq!(wait.elapsed.observations, 1);

        log.stream(StreamId::new(29))
            .release(vec![first_id])
            .await
            .unwrap();
        log.stream(StreamId::new(30))
            .release(vec![second_id])
            .await
            .unwrap();
        log.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn cancelled_admitted_append_is_separate_from_its_durable_commit() {
        let directory = TempDir::new().unwrap();
        let runtime = Arc::new(GatedRuntime::default());
        let log = Log::open(
            config(&directory)
                .with_runtime(runtime.clone())
                .with_detailed_observability(),
        )
        .await
        .unwrap();
        let stream = log.stream(StreamId::new(31));
        runtime.block_storage();

        let append_stream = stream.clone();
        let append = tokio::spawn(async move {
            append_stream
                .append(Record::new(Bytes::from_static(b"committed after cancel")))
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while !runtime.gate.entered.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("append storage job did not reach the gate");
        assert_eq!(log.stats().pressure.active_storage_jobs, 1);

        append.abort();
        assert!(append.await.unwrap_err().is_cancelled());
        assert_eq!(log.stats().operations.append.cancelled, 1);
        runtime.unblock_storage();

        tokio::time::timeout(Duration::from_secs(5), async {
            while log.stats().commits.append_groups == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("cancelled append did not finish durably");
        let stats = log.stats();
        assert_eq!(stats.operations.append.succeeded, 0);
        assert_eq!(stats.operations.append.cancelled, 1);
        assert_eq!(stats.operations.append.elapsed.observations, 1);
        assert_eq!(stats.commits.append_groups, 1);
        assert_eq!(stats.commits.append_records, 1);

        let pending = stream.read(ReadLimits::new(1, 1024)).await.unwrap();
        stream.release(vec![pending[0].id]).await.unwrap();
        log.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn reads_complete_concurrently_while_an_append_is_blocked_in_storage() {
        let directory = TempDir::new().unwrap();
        let runtime = Arc::new(GatedRuntime::default());
        let log = Log::open(config(&directory).with_runtime(runtime.clone()))
            .await
            .unwrap();
        let stream = log.stream(StreamId::new(32));
        let seed_id = stream
            .append(Record::new(Bytes::from_static(b"durable-seed")))
            .await
            .unwrap();

        runtime.block_next_storage_job();
        let append_stream = stream.clone();
        let blocked_append = tokio::spawn(async move {
            append_stream
                .append(Record::new(Bytes::from_static(b"blocked-in-sync")))
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while !runtime.gate.entered.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("append storage job did not park at the gate");

        let read_snapshot = tokio::time::timeout(
            Duration::from_secs(5),
            stream.read(ReadLimits::new(8, 1024)),
        )
        .await
        .expect("concurrent read blocked behind parked append")
        .unwrap();
        assert_eq!(read_snapshot.len(), 1);
        assert_eq!(read_snapshot[0].id, seed_id);
        assert_eq!(
            read_snapshot[0].payload,
            Bytes::from_static(b"durable-seed")
        );

        let try_snapshot = tokio::time::timeout(
            Duration::from_secs(5),
            stream.try_read(ReadLimits::new(8, 1024)),
        )
        .await
        .expect("concurrent try_read blocked behind parked append")
        .unwrap()
        .expect("seed record remains readable");
        assert_eq!(try_snapshot.len(), 1);
        assert_eq!(try_snapshot[0].id, seed_id);
        assert!(runtime.gate.blocked.load(Ordering::Acquire));

        runtime.unblock_storage();
        let next_id = blocked_append.await.unwrap().unwrap();
        let tail = stream
            .try_read_after(Some(seed_id), ReadLimits::new(8, 1024))
            .await
            .unwrap()
            .expect("unblocked append became readable");
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].id, next_id);

        stream.release(vec![seed_id, next_id]).await.unwrap();
        log.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn interleaved_reads_do_not_split_queued_append_group_commits() {
        let directory = TempDir::new().unwrap();
        let stream_id = StreamId::new(33);
        let seed_id = {
            let log = Log::open(config(&directory)).await.unwrap();
            let id = log
                .stream(stream_id)
                .append(Record::new(Bytes::from_static(b"seed")))
                .await
                .unwrap();
            log.shutdown().await.unwrap();
            id
        };

        let runtime = Arc::new(HeldRuntime::default());
        let log = Log::open(config(&directory).with_runtime(runtime.clone()))
            .await
            .unwrap();
        let stream = log.stream(stream_id);
        let first_stream = stream.clone();
        let second_stream = stream.clone();

        let first = tokio::spawn(async move {
            first_stream
                .append(Record::new(Bytes::from_static(b"first")))
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while log.stats().pressure.queue_depth != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("first append did not enter held reactor queue");

        // Interleave reads while the reactor is held and between queued appends.
        let observed = stream.read(ReadLimits::new(8, 1024)).await.unwrap();
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0].id, seed_id);

        let second = tokio::spawn(async move {
            second_stream
                .append(Record::new(Bytes::from_static(b"second")))
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while log.stats().pressure.queue_depth != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("second append did not enter held reactor queue");

        let try_observed = stream
            .try_read(ReadLimits::new(8, 1024))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(try_observed.len(), 1);
        assert_eq!(try_observed[0].id, seed_id);

        runtime.start_reactor();
        let first_id = first.await.unwrap().unwrap();
        let second_id = second.await.unwrap().unwrap();
        let stats = log.stats();
        assert_eq!(stats.commits.append_groups, 1);
        assert_eq!(stats.commits.append_units, 2);
        assert_eq!(stats.commits.append_records, 2);
        assert_eq!(stats.operations.read.succeeded, 2);

        stream
            .release(vec![seed_id, first_id, second_id])
            .await
            .unwrap();
        log.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn cancelled_admitted_read_still_poisons_the_root_on_checksum_corruption() {
        use std::io::{Seek, SeekFrom, Write};

        let directory = TempDir::new().unwrap();
        let runtime = Arc::new(GatedRuntime::default());
        let log = Log::open(config(&directory).with_runtime(runtime.clone()))
            .await
            .unwrap();
        let mut health_watch = log.watch_health();
        let stream = log.stream(StreamId::new(34));
        let marker = b"corrupt-cancelled-read-payload";
        stream
            .append(Record::new(Bytes::from_static(marker)))
            .await
            .unwrap();

        let seg_path = std::fs::read_dir(directory.path().join("segments"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .next()
            .expect("active segment file exists");
        let raw = std::fs::read(&seg_path).unwrap();
        let offset = raw
            .windows(marker.len())
            .position(|window| window == marker)
            .expect("payload marker exists in segment");
        {
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .open(&seg_path)
                .unwrap();
            file.seek(SeekFrom::Start(offset as u64)).unwrap();
            file.write_all(&[0xff]).unwrap();
            file.sync_data().unwrap();
        }

        runtime.block_next_storage_job();
        let read_stream = stream.clone();
        let read_task =
            tokio::spawn(async move { read_stream.read(ReadLimits::new(4, 1024)).await });
        tokio::time::timeout(Duration::from_secs(5), async {
            while !runtime.gate.entered.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("read storage job did not park at the gate");

        read_task.abort();
        assert!(read_task.await.unwrap_err().is_cancelled());
        runtime.unblock_storage();

        let poisoned = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let current = health_watch.current();
                if current.state == RootState::Poisoned {
                    break current;
                }
                health_watch.changed().await.expect("health channel open");
            }
        })
        .await
        .expect("cancelled corrupted read did not poison root health");
        let failure = poisoned.failure.expect("poisoned root records failure");
        assert_eq!(failure.operation, OperationKind::Read);
        assert_eq!(failure.error_kind, crate::ErrorKind::Corruption);

        log.shutdown().await.unwrap();
        assert_eq!(log.stats().pressure.active_storage_jobs, 0);
    }

    #[tokio::test]
    async fn shutdown_waits_for_parked_read_and_drops_published_segment_files() {
        let directory = TempDir::new().unwrap();
        let runtime = Arc::new(GatedRuntime::default());
        let log = Log::open(config(&directory).with_runtime(runtime.clone()))
            .await
            .unwrap();
        let stream = log.stream(StreamId::new(35));
        let id = stream
            .append(Record::new(Bytes::from_static(b"parked-read-seed")))
            .await
            .unwrap();

        let weak_file = {
            let published = log.shared.read_published();
            let segment = published
                .segments
                .values()
                .next()
                .expect("published segment exists");
            Arc::downgrade(&segment.file)
        };
        assert!(weak_file.upgrade().is_some());

        runtime.block_next_storage_job();
        let read_stream = stream.clone();
        let parked_read =
            tokio::spawn(async move { read_stream.read(ReadLimits::new(4, 1024)).await });
        tokio::time::timeout(Duration::from_secs(5), async {
            while !runtime.gate.entered.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("read storage job did not park at the gate");
        assert_eq!(log.stats().pressure.active_storage_jobs, 1);

        let mut shutdown = Box::pin(log.shutdown());
        for _ in 0..16 {
            tokio::select! {
                biased;
                result = &mut shutdown => panic!("shutdown completed while read was still parked: {result:?}"),
                () = tokio::task::yield_now() => {}
            }
        }
        assert_eq!(log.health().state, RootState::ShuttingDown);
        assert!(matches!(
            Log::open(config(&directory)).await,
            Err(Error::RootInUse { .. })
        ));

        runtime.unblock_storage();
        let snapshot = parked_read.await.unwrap().unwrap();
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].id, id);
        drop(snapshot);

        tokio::time::timeout(Duration::from_secs(5), shutdown)
            .await
            .expect("shutdown did not finish after parked read drained")
            .unwrap();
        assert_eq!(log.stats().pressure.active_storage_jobs, 0);
        assert_eq!(log.health().state, RootState::Closed);
        assert!(
            weak_file.upgrade().is_none(),
            "closed Log/Stream handles still retained an open segment file"
        );
        assert_eq!(log.stats().storage.pending_records, 1);
        assert_eq!(stream.stats().pending_records, 1);

        let reopened = Log::open(config(&directory)).await.unwrap();
        reopened
            .stream(StreamId::new(35))
            .release(vec![id])
            .await
            .unwrap();
        reopened.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn aborted_reactor_during_first_append_releases_segment_file_on_shutdown() {
        let directory = TempDir::new().unwrap();
        let runtime = Arc::new(GatedRuntime::default());
        let log = Log::open(config(&directory).with_runtime(runtime.clone()))
            .await
            .unwrap();
        let stream = log.stream(StreamId::new(36));

        runtime.block_next_storage_job();
        let append_stream = stream.clone();
        let first_append = tokio::spawn(async move {
            append_stream
                .append(Record::new(Bytes::from_static(b"first-append-after-abort")))
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while !runtime.gate.entered.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("first append worker did not park at the gate");
        assert_eq!(log.stats().pressure.active_storage_jobs, 1);

        runtime.abort_reactor().await;
        assert_eq!(log.health().state, RootState::Poisoned);
        assert!(matches!(
            stream
                .append(Record::new(Bytes::from_static(b"after-loss")))
                .await,
            Err(Error::Poisoned)
        ));
        assert!(matches!(
            stream.read(ReadLimits::new(4, 1024)).await,
            Err(Error::Poisoned)
        ));

        let mut shutdown = Box::pin(log.shutdown());
        for _ in 0..16 {
            tokio::select! {
                biased;
                result = &mut shutdown => panic!("shutdown completed while append worker was still parked: {result:?}"),
                () = tokio::task::yield_now() => {}
            }
        }
        assert_eq!(log.stats().pressure.active_storage_jobs, 1);

        runtime.unblock_storage();
        assert!(matches!(first_append.await.unwrap(), Err(Error::Poisoned)));

        tokio::time::timeout(Duration::from_secs(5), shutdown)
            .await
            .expect("shutdown did not finish after aborted-reactor append worker drained")
            .unwrap();
        assert_eq!(log.health().state, RootState::Closed);
        assert_eq!(log.stats().pressure.active_storage_jobs, 0);
        assert!(
            log.shared.read_published().segments.is_empty(),
            "closed Log still retained a published segment file after aborted reactor worker finished"
        );
        #[cfg(target_os = "linux")]
        {
            let canonical_root = directory.path().canonicalize().unwrap();
            let open_root_fds = std::fs::read_dir("/proc/self/fd")
                .unwrap()
                .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
                .filter(|target| target.starts_with(&canonical_root))
                .collect::<Vec<_>>();
            assert!(
                open_root_fds.is_empty(),
                "closed Log kept open root file descriptors: {open_root_fds:?}"
            );
        }

        // Keep `log` and `stream` alive while reopening, draining, and unlinking the segment.
        let reopened = Log::open(config(&directory)).await.unwrap();
        let reopened_stream = reopened.stream(StreamId::new(36));
        let recovered = reopened_stream
            .read(ReadLimits::new(4, 1024))
            .await
            .unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(
            recovered[0].payload,
            Bytes::from_static(b"first-append-after-abort")
        );
        reopened_stream
            .release(vec![recovered[0].id])
            .await
            .unwrap();
        reopened.reclaim().await.unwrap();
        reopened.shutdown().await.unwrap();

        assert_eq!(log.health().state, RootState::Closed);
        assert_eq!(stream.stats().pending_records, 1);
    }

    #[tokio::test]
    async fn shutdown_drains_queued_mutations_before_closing_published_index() {
        let directory = TempDir::new().unwrap();
        let runtime = Arc::new(HeldRuntime::default());
        let log = Log::open(config(&directory).with_runtime(runtime.clone()))
            .await
            .unwrap();
        let stream_id = StreamId::new(37);
        let stream = log.stream(stream_id);

        let append_stream = stream.clone();
        let evict_stream = stream.clone();
        let append = tokio::spawn(async move {
            append_stream
                .append(Record::new(Bytes::from_static(b"queued-before-shutdown")))
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while log.stats().pressure.queue_depth != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("append did not enter held queue");

        let evict = tokio::spawn(async move { evict_stream.evict_oldest(1).await });
        tokio::time::timeout(Duration::from_secs(5), async {
            while log.stats().pressure.queue_depth != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("evict_oldest did not enter held queue");

        // Initiate shutdown (`lifecycle = SHUTTING_DOWN`) BEFORE starting the reactor so
        // both queued commands execute while `lifecycle != RUNNING`.
        let shutdown_log = log.clone();
        let shutdown = tokio::spawn(async move { shutdown_log.shutdown().await });
        tokio::time::timeout(Duration::from_secs(5), async {
            while log.health().state != RootState::ShuttingDown {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("shutdown did not enter ShuttingDown state");

        runtime.start_reactor();
        let id = append.await.unwrap().unwrap();
        let report = evict.await.unwrap().unwrap();
        shutdown.await.unwrap().unwrap();

        assert_eq!(report.records, 1);
        assert_eq!(log.stats().storage.pending_records, 0);
        assert_eq!(stream.stats().pending_records, 0);
        assert_eq!(stream.stats().evicted_records, 1);
        assert!(log.shared.read_published().segments.is_empty());

        let reopened = Log::open(config(&directory)).await.unwrap();
        assert_eq!(reopened.stream(stream_id).stats().pending_records, 0);
        reopened.stream(stream_id).release(vec![id]).await.unwrap();
        reopened.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn queued_release_behind_parked_append_persists_across_shutdown() {
        let directory = TempDir::new().unwrap();
        let runtime = Arc::new(GatedRuntime::default());
        let log = Log::open(config(&directory).with_runtime(runtime.clone()))
            .await
            .unwrap();
        let stream_id = StreamId::new(38);
        let stream = log.stream(stream_id);

        let id_a = stream
            .append(Record::new(Bytes::from_static(b"record-a")))
            .await
            .unwrap();

        runtime.block_next_storage_job();
        let append_stream = stream.clone();
        let append_b = tokio::spawn(async move {
            append_stream
                .append(Record::new(Bytes::from_static(b"record-b")))
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while !runtime.gate.entered.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("append B did not park at the gate");

        let release_stream = stream.clone();
        let release_a = tokio::spawn(async move { release_stream.release(vec![id_a]).await });
        tokio::time::timeout(Duration::from_secs(5), async {
            while log.stats().pressure.admitted_commands < 3 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("release A was not admitted behind parked append B");

        let shutdown_log = log.clone();
        let shutdown = tokio::spawn(async move { shutdown_log.shutdown().await });
        tokio::time::timeout(Duration::from_secs(5), async {
            while log.health().state != RootState::ShuttingDown {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("shutdown did not enter ShuttingDown state");

        runtime.unblock_storage();
        let id_b = append_b.await.unwrap().unwrap();
        release_a.await.unwrap().unwrap();
        shutdown.await.unwrap().unwrap();

        let reopened = Log::open(config(&directory)).await.unwrap();
        let reopened_stream = reopened.stream(stream_id);
        let pending = reopened_stream
            .read(ReadLimits::new(8, 1024))
            .await
            .unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, id_b);
        assert_eq!(pending[0].payload, Bytes::from_static(b"record-b"));
        reopened_stream.release(vec![id_b]).await.unwrap();
        reopened.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn read_racing_shutdown_and_reactor_abort_at_admission_does_not_deadlock() {
        // Case 1: ordinary shutdown racing the second read-admission check.
        {
            let directory = TempDir::new().unwrap();
            let log = Log::open(config(&directory)).await.unwrap();
            let stream = log.stream(StreamId::new(39));
            let id = stream
                .append(Record::new(Bytes::from_static(b"admission-race")))
                .await
                .unwrap();

            let admission_gate = Arc::new(BlockingGate::default());
            admission_gate.blocked.store(true, Ordering::Release);
            *log.shared.read_admission_gate.lock().unwrap() = Some(admission_gate.clone());

            let read_stream = stream.clone();
            let read_task = tokio::task::spawn_blocking(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(read_stream.read(ReadLimits::new(4, 1024)))
            });
            tokio::time::timeout(Duration::from_secs(5), async {
                while !admission_gate.entered.load(Ordering::Acquire) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("read did not pause at second admission check");

            let shutdown_log = log.clone();
            let shutdown = tokio::spawn(async move { shutdown_log.shutdown().await });
            tokio::time::timeout(Duration::from_secs(5), async {
                while log.health().state != RootState::ShuttingDown {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("shutdown did not enter ShuttingDown state");

            admission_gate.blocked.store(false, Ordering::Release);
            admission_gate.ready.notify_all();

            let read_result = tokio::time::timeout(Duration::from_secs(5), read_task)
                .await
                .expect("rejected read deadlocked on published RwLock")
                .unwrap();
            assert!(matches!(read_result, Err(Error::Closed)));
            tokio::time::timeout(Duration::from_secs(5), shutdown)
                .await
                .expect("shutdown deadlocked after rejected read")
                .unwrap()
                .unwrap();
            assert!(log.shared.read_published().segments.is_empty());

            let reopened = Log::open(config(&directory)).await.unwrap();
            reopened
                .stream(StreamId::new(39))
                .release(vec![id])
                .await
                .unwrap();
            reopened.shutdown().await.unwrap();
        }

        // Case 2: reactor abort (`reactor_finished = true`) racing the second read-admission check,
        // where `drop(job_activity)` runs last-worker `close_published_files` on the reader thread.
        {
            let directory = TempDir::new().unwrap();
            let runtime = Arc::new(GatedRuntime::default());
            let log = Log::open(config(&directory).with_runtime(runtime.clone()))
                .await
                .unwrap();
            let stream = log.stream(StreamId::new(40));
            let id = stream
                .append(Record::new(Bytes::from_static(b"abort-admission-race")))
                .await
                .unwrap();

            let admission_gate = Arc::new(BlockingGate::default());
            admission_gate.blocked.store(true, Ordering::Release);
            *log.shared.read_admission_gate.lock().unwrap() = Some(admission_gate.clone());

            let read_stream = stream.clone();
            let read_task = tokio::task::spawn_blocking(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(read_stream.read(ReadLimits::new(4, 1024)))
            });
            tokio::time::timeout(Duration::from_secs(5), async {
                while !admission_gate.entered.load(Ordering::Acquire) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("read did not pause at second admission check");

            runtime.abort_reactor().await;
            let shutdown_log = log.clone();
            let shutdown = tokio::spawn(async move { shutdown_log.shutdown().await });

            admission_gate.blocked.store(false, Ordering::Release);
            admission_gate.ready.notify_all();

            let read_result = tokio::time::timeout(Duration::from_secs(5), read_task)
                .await
                .expect("rejected read deadlocked on published RwLock after reactor abort")
                .unwrap();
            assert!(matches!(read_result, Err(Error::Poisoned)));
            tokio::time::timeout(Duration::from_secs(5), shutdown)
                .await
                .expect("shutdown deadlocked after reactor abort and rejected read")
                .unwrap()
                .unwrap();
            assert!(log.shared.read_published().segments.is_empty());

            let reopened = Log::open(config(&directory)).await.unwrap();
            reopened
                .stream(StreamId::new(40))
                .release(vec![id])
                .await
                .unwrap();
            reopened.shutdown().await.unwrap();
        }
    }

    #[test]
    fn append_group_selection_uses_the_remaining_segment_prefix() {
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

        let next = vec![
            AppendUnit {
                stream_id: StreamId::new(29),
                records: vec![Record::new(Bytes::from(vec![1_u8; 22]))],
            },
            AppendUnit {
                stream_id: StreamId::new(30),
                records: vec![Record::new(Bytes::from(vec![2_u8; 22]))],
            },
        ];
        assert!(matches!(
            execute_append_job(&mut storage, next, Capacity::Unbounded),
            AppendJob::Complete { selected: 1, .. }
        ));
        assert_eq!(storage.stream_stats(StreamId::new(29)).pending_records, 2);
        assert_eq!(storage.stream_stats(StreamId::new(30)).pending_records, 0);

        assert!(matches!(
            execute_append_job(
                &mut storage,
                vec![AppendUnit {
                    stream_id: StreamId::new(30),
                    records: vec![Record::new(Bytes::from(vec![2_u8; 22]))],
                }],
                Capacity::Unbounded,
            ),
            AppendJob::Complete { selected: 1, .. }
        ));
        assert_eq!(storage.stream_stats(StreamId::new(30)).pending_records, 1);
    }

    #[test]
    fn bounded_prefix_selection_uses_logarithmic_capacity_checks() {
        for expected in 1..=64 {
            let mut checks = 0;
            let selected = select_largest_admissible_prefix(64, |prefix| {
                checks += 1;
                Ok(if prefix <= expected {
                    CapacityCheck::Admit
                } else {
                    CapacityCheck::Wait {
                        needed_bytes: 1,
                        available_bytes: 0,
                    }
                })
            })
            .unwrap();
            assert_eq!(selected, (Some(expected), CapacityCheck::Admit));
            assert!(checks <= 8, "used {checks} checks for prefix {expected}");
        }

        let wait = CapacityCheck::Wait {
            needed_bytes: 2,
            available_bytes: 1,
        };
        let mut checks = 0;
        let selected = select_largest_admissible_prefix(64, |_| {
            checks += 1;
            Ok(wait)
        })
        .unwrap();
        assert_eq!(selected, (None, wait));
        assert_eq!(checks, 1);
    }
}
