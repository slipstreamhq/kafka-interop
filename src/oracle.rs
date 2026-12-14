//! Independent C `librdkafka` differential oracle (synchronous `BaseProducer` / `BaseConsumer`,
//! zero Tokio runtime required).

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use rdkafka::{
    ClientContext, Message as _, Offset, TopicPartitionList,
    consumer::{BaseConsumer, CommitMode, Consumer as _},
    message::{Header, Headers as _, OwnedHeaders},
    producer::{BaseProducer, BaseRecord, DeliveryResult, Producer as _, ProducerContext},
    util::Timeout,
};

use crate::config::HarnessConfig;

/// Owned record produced to or consumed from the `librdkafka` oracle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OracleRecord {
    /// Partition index.
    pub partition: i32,
    /// Offset assigned by the broker.
    pub offset: i64,
    /// Optional record key (`None` = null key, `Some(vec![])` = empty key).
    pub key: Option<Vec<u8>>,
    /// Optional record payload (`None` = tombstone, `Some(vec![])` = empty payload).
    pub value: Option<Vec<u8>>,
    /// Optional millisecond epoch timestamp.
    pub timestamp_ms: Option<i64>,
    /// Ordered record headers `(key, optional_value)`.
    pub headers: Vec<(String, Option<Vec<u8>>)>,
}

/// Record specification to produce via [`produce_batch`].
#[derive(Clone, Debug)]
pub struct OracleWrite {
    /// Target partition (`None` lets `librdkafka`'s configured partitioner choose).
    pub partition: Option<i32>,
    /// Optional record key.
    pub key: Option<Vec<u8>>,
    /// Optional record value (`None` produces a tombstone).
    pub value: Option<Vec<u8>>,
    /// Optional explicit millisecond epoch timestamp.
    pub timestamp_ms: Option<i64>,
    /// Ordered headers to attach.
    pub headers: Vec<(String, Option<Vec<u8>>)>,
}

/// Queries the broker's partition count for `topic` using `librdkafka`.
pub fn oracle_partition_count(cfg: &HarnessConfig, topic: &str) -> Result<i32, String> {
    let mut rd = cfg.build_rdkafka_base();
    rd.set("group.id", "rdkafka-meta-probe");
    let consumer: BaseConsumer = rd
        .create()
        .map_err(|err| format!("rdkafka create consumer: {err}"))?;
    let meta = consumer
        .fetch_metadata(Some(topic), Timeout::After(Duration::from_secs(10)))
        .map_err(|err| format!("rdkafka fetch_metadata({topic}): {err}"))?;
    let t = meta
        .topics()
        .iter()
        .find(|t| t.name() == topic)
        .ok_or_else(|| format!("rdkafka metadata missing topic `{topic}`"))?;
    Ok(t.partitions().len() as i32)
}

/// Queries `(low_watermark, high_watermark)` for `(topic, partition)` using `librdkafka`.
pub fn oracle_watermarks(
    cfg: &HarnessConfig,
    topic: &str,
    partition: i32,
) -> Result<(i64, i64), String> {
    let mut rd = cfg.build_rdkafka_base();
    rd.set("group.id", "rdkafka-wm-probe");
    let consumer: BaseConsumer = rd
        .create()
        .map_err(|err| format!("rdkafka create consumer: {err}"))?;
    consumer
        .fetch_watermarks(topic, partition, Timeout::After(Duration::from_secs(10)))
        .map_err(|err| format!("rdkafka fetch_watermarks({topic}[{partition}]): {err}"))
}

struct DeliveryTracker {
    acked: Arc<AtomicUsize>,
    first_err: Arc<Mutex<Option<String>>>,
}

impl ClientContext for DeliveryTracker {}

impl ProducerContext for DeliveryTracker {
    type DeliveryOpaque = ();

    fn delivery(&self, result: &DeliveryResult<'_>, _opaque: Self::DeliveryOpaque) {
        match result {
            Ok(_) => {
                self.acked.fetch_add(1, Ordering::Relaxed);
            }
            Err((err, _)) => {
                if let Ok(mut guard) = self.first_err.lock()
                    && guard.is_none()
                {
                    *guard = Some(err.to_string());
                }
            }
        }
    }
}

/// Produces a batch of [`OracleWrite`] records using `librdkafka` with the requested
/// compression codec (`none`, `gzip`, `snappy`, `lz4`, `zstd`) and optional partitioner name
/// (`consistent_random` or `murmur2_random`), strictly verifying every delivery callback.
pub fn oracle_produce_batch(
    cfg: &HarnessConfig,
    topic: &str,
    compression: &str,
    partitioner: Option<&str>,
    writes: &[OracleWrite],
) -> Result<(), String> {
    let mut rd = cfg.build_rdkafka_base();
    rd.set("compression.codec", compression);
    rd.set("enable.idempotence", "true");
    rd.set("acks", "all");
    rd.set("linger.ms", "5");
    rd.set("request.timeout.ms", "5000");
    rd.set("socket.timeout.ms", "5000");
    rd.set("message.timeout.ms", "25000");
    if let Some(p) = partitioner {
        rd.set("partitioner", p);
    }

    let acked = Arc::new(AtomicUsize::new(0));
    let first_err = Arc::new(Mutex::new(None));
    let ctx = DeliveryTracker {
        acked: Arc::clone(&acked),
        first_err: Arc::clone(&first_err),
    };

    let producer: BaseProducer<DeliveryTracker> = rd
        .create_with_context(ctx)
        .map_err(|err| format!("rdkafka create producer ({compression}): {err}"))?;

    for w in writes {
        let mut rec: BaseRecord<'_, [u8], [u8]> = BaseRecord::to(topic);
        if let Some(part) = w.partition {
            rec = rec.partition(part);
        }
        if let Some(ref k) = w.key {
            rec = rec.key(k.as_slice());
        }
        if let Some(ref v) = w.value {
            rec = rec.payload(v.as_slice());
        }
        if let Some(ts) = w.timestamp_ms {
            rec = rec.timestamp(ts);
        }
        if !w.headers.is_empty() {
            let mut hdrs = OwnedHeaders::new_with_capacity(w.headers.len());
            for (hk, hv) in &w.headers {
                hdrs = hdrs.insert(Header {
                    key: hk.as_str(),
                    value: hv.as_deref(),
                });
            }
            rec = rec.headers(hdrs);
        }

        let mut pending = rec;
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            match producer.send(pending) {
                Ok(()) => break,
                Err((
                    rdkafka::error::KafkaError::MessageProduction(
                        rdkafka::types::RDKafkaErrorCode::QueueFull,
                    ),
                    returned,
                )) => {
                    if Instant::now() >= deadline {
                        return Err(String::from("rdkafka producer queue remained full"));
                    }
                    producer.poll(Duration::from_millis(10));
                    pending = returned;
                }
                Err((err, _)) => return Err(format!("rdkafka send failed: {err}")),
            }
        }
    }

    producer
        .flush(Timeout::After(Duration::from_secs(25)))
        .map_err(|err| format!("rdkafka flush failed: {err}"))?;
    producer.poll(Duration::ZERO);

    if let Ok(guard) = first_err.lock()
        && let Some(ref err) = *guard
    {
        return Err(format!("rdkafka delivery callback failed ({compression}): {err}"));
    }
    let delivered = acked.load(Ordering::Relaxed);
    if delivered != writes.len() {
        return Err(format!(
            "rdkafka delivered {delivered}/{} records ({compression})",
            writes.len()
        ));
    }
    Ok(())
}

/// Runs a `librdkafka` transactional sequence: commit `first`, abort `aborted`, commit `second`.
pub fn oracle_produce_transactional_sequence(
    cfg: &HarnessConfig,
    topic: &str,
    txn_id: &str,
    first: &[OracleWrite],
    aborted: &[OracleWrite],
    second: &[OracleWrite],
) -> Result<(), String> {
    let mut rd = cfg.build_rdkafka_base();
    rd.set("transactional.id", txn_id);
    rd.set("enable.idempotence", "true");
    rd.set("acks", "all");
    rd.set("transaction.timeout.ms", "15000");

    let producer: BaseProducer = rd
        .create()
        .map_err(|err| format!("rdkafka create txn producer: {err}"))?;
    let timeout = Timeout::After(Duration::from_secs(15));
    producer
        .init_transactions(timeout)
        .map_err(|err| format!("rdkafka init_transactions: {err}"))?;

    let send_all = |items: &[OracleWrite]| -> Result<(), String> {
        for w in items {
            let mut rec: BaseRecord<'_, [u8], [u8]> = BaseRecord::to(topic);
            if let Some(p) = w.partition {
                rec = rec.partition(p);
            }
            if let Some(ref k) = w.key {
                rec = rec.key(k.as_slice());
            }
            if let Some(ref v) = w.value {
                rec = rec.payload(v.as_slice());
            }
            producer
                .send(rec)
                .map_err(|(err, _)| format!("rdkafka txn send: {err}"))?;
        }
        producer
            .flush(timeout)
            .map_err(|err| format!("rdkafka txn flush: {err}"))
    };

    producer
        .begin_transaction()
        .map_err(|err| format!("rdkafka begin_txn 1: {err}"))?;
    send_all(first)?;
    producer
        .commit_transaction(timeout)
        .map_err(|err| format!("rdkafka commit_txn 1: {err}"))?;

    producer
        .begin_transaction()
        .map_err(|err| format!("rdkafka begin_txn 2: {err}"))?;
    send_all(aborted)?;
    producer
        .abort_transaction(timeout)
        .map_err(|err| format!("rdkafka abort_txn 2: {err}"))?;

    producer
        .begin_transaction()
        .map_err(|err| format!("rdkafka begin_txn 3: {err}"))?;
    send_all(second)?;
    producer
        .commit_transaction(timeout)
        .map_err(|err| format!("rdkafka commit_txn 3: {err}"))?;

    Ok(())
}

/// Consumes `expected_count` records from all `partitions` of `topic` from the beginning using
/// `librdkafka`, configured with the requested `isolation_level` (`read_committed` or
/// `read_uncommitted`).
pub fn oracle_consume_all(
    cfg: &HarnessConfig,
    topic: &str,
    partitions: i32,
    expected_count: usize,
    isolation_level: &str,
    timeout: Duration,
) -> Result<Vec<OracleRecord>, String> {
    let mut rd = cfg.build_rdkafka_base();
    rd.set("group.id", format!("rdkafka-oracle-{}", std::process::id()));
    rd.set("enable.auto.commit", "false");
    rd.set("isolation.level", isolation_level);
    rd.set("auto.offset.reset", "earliest");

    let consumer: BaseConsumer = rd
        .create()
        .map_err(|err| format!("rdkafka create consumer: {err}"))?;

    let mut tpl = TopicPartitionList::new();
    for p in 0..partitions {
        tpl.add_partition_offset(topic, p, Offset::Beginning)
            .map_err(|err| format!("rdkafka add_partition_offset: {err}"))?;
    }
    consumer
        .assign(&tpl)
        .map_err(|err| format!("rdkafka assign: {err}"))?;

    let mut out = Vec::with_capacity(expected_count);
    let deadline = Instant::now() + timeout;
    while out.len() < expected_count && Instant::now() < deadline {
        match consumer.poll(Duration::from_millis(50)) {
            None => {}
            Some(Err(rdkafka::error::KafkaError::MessageConsumption(
                rdkafka::types::RDKafkaErrorCode::BrokerTransportFailure
                | rdkafka::types::RDKafkaErrorCode::AllBrokersDown
                | rdkafka::types::RDKafkaErrorCode::UnknownTopicOrPartition
                | rdkafka::types::RDKafkaErrorCode::NotLeaderForPartition,
            ))) => {}
            Some(Err(err)) => return Err(format!("rdkafka poll error: {err}")),
            Some(Ok(msg)) => {
                let mut headers = Vec::new();
                if let Some(h) = msg.headers() {
                    for i in 0..h.count() {
                        let hdr = h.get(i);
                        headers.push((hdr.key.to_owned(), hdr.value.map(<[u8]>::to_vec)));
                    }
                }
                out.push(OracleRecord {
                    partition: msg.partition(),
                    offset: msg.offset(),
                    key: msg.key().map(<[u8]>::to_vec),
                    value: msg.payload().map(<[u8]>::to_vec),
                    timestamp_ms: msg.timestamp().to_millis(),
                    headers,
                });
            }
        }
    }
    Ok(out)
}

/// Queries `offsets_for_times` using `librdkafka` for differential comparison.
pub fn oracle_offsets_for_times(
    cfg: &HarnessConfig,
    topic: &str,
    partition: i32,
    timestamp_ms: i64,
) -> Result<Option<i64>, String> {
    let mut rd = cfg.build_rdkafka_base();
    rd.set("group.id", "rdkafka-oft-probe");
    let consumer: BaseConsumer = rd
        .create()
        .map_err(|err| format!("rdkafka create consumer: {err}"))?;
    let mut last_err = String::new();
    for _ in 0..5 {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(topic, partition, Offset::Offset(timestamp_ms))
            .map_err(|err| format!("rdkafka tpl: {err}"))?;
        match consumer.offsets_for_times(tpl, Timeout::After(Duration::from_secs(10))) {
            Ok(res) => {
                let elem = res
                    .find_partition(topic, partition)
                    .ok_or_else(|| String::from("rdkafka offsets_for_times missing partition"))?;
                return Ok(match elem.offset() {
                    Offset::Offset(o) => Some(o),
                    _ => None,
                });
            }
            Err(err) => {
                last_err = format!("rdkafka offsets_for_times: {err}");
                thread::sleep(Duration::from_millis(200));
            }
        }
    }
    Err(last_err)
}

/// Snapshot of a background `librdkafka` consumer-group member participating alongside
/// `glommio-kafka` in a mixed-client consumer group.
#[derive(Clone, Debug, Default)]
pub struct OracleGroupReport {
    /// Currently assigned partition set.
    pub assigned: BTreeSet<i32>,
    /// Records consumed as `(partition, offset, key, value)`.
    pub consumed: Vec<(i32, i64, Vec<u8>, Vec<u8>)>,
    /// Committed offset per partition (`partition -> next_offset`).
    pub committed: BTreeMap<i32, i64>,
    /// Fatal error encountered by the oracle thread, if any.
    pub error: Option<String>,
}

/// Background thread handle running a live `librdkafka` group member.
pub struct OracleGroupMember {
    stop: Arc<AtomicBool>,
    commit_now: Arc<AtomicBool>,
    state: Arc<std::sync::Mutex<OracleGroupReport>>,
    thread: Option<JoinHandle<()>>,
}

impl OracleGroupMember {
    /// Spawns a live `librdkafka` consumer subscribed to `topic` in `group_id` using `assignor`
    /// (`range` or `cooperative-sticky`).
    pub fn spawn(
        cfg: &HarnessConfig,
        group_id: &str,
        topic: &str,
        assignor: &str,
    ) -> Result<Self, String> {
        let mut rd = cfg.build_rdkafka_base();
        rd.set("group.id", group_id);
        rd.set("client.id", "rdkafka-mixed-group-member");
        rd.set("partition.assignment.strategy", assignor);
        rd.set("enable.auto.commit", "false");
        rd.set("auto.offset.reset", "earliest");
        rd.set("session.timeout.ms", "15000");
        rd.set("heartbeat.interval.ms", "1500");

        let consumer: BaseConsumer = rd
            .create()
            .map_err(|err| format!("rdkafka group consumer create: {err}"))?;
        Self::spawn_with_consumer(consumer, topic)
    }

    /// Spawns a live `librdkafka` KIP-848 (`group.protocol=consumer`) group member subscribed to
    /// `topic` in `group_id` using optional `remote_assignor` (`uniform` or `range`).
    pub fn spawn_kip848(
        cfg: &HarnessConfig,
        group_id: &str,
        topic: &str,
        remote_assignor: Option<&str>,
    ) -> Result<Self, String> {
        let mut rd = cfg.build_rdkafka_base();
        rd.set("group.id", group_id);
        rd.set("client.id", "rdkafka-kip848-member");
        rd.set("group.protocol", "consumer");
        if let Some(assignor) = remote_assignor {
            rd.set("group.remote.assignor", assignor);
        }
        rd.set("enable.auto.commit", "false");
        rd.set("auto.offset.reset", "earliest");

        let consumer: BaseConsumer = rd
            .create()
            .map_err(|err| format!("rdkafka kip848 consumer create: {err}"))?;
        Self::spawn_with_consumer(consumer, topic)
    }

    fn spawn_with_consumer(consumer: BaseConsumer, topic: &str) -> Result<Self, String> {
        consumer
            .subscribe(&[topic])
            .map_err(|err| format!("rdkafka subscribe: {err}"))?;

        let stop = Arc::new(AtomicBool::new(false));
        let commit_now = Arc::new(AtomicBool::new(false));
        let state = Arc::new(std::sync::Mutex::new(OracleGroupReport::default()));

        let t_stop = Arc::clone(&stop);
        let t_commit = Arc::clone(&commit_now);
        let t_state = Arc::clone(&state);

        let thread = thread::spawn(move || {
            while !t_stop.load(Ordering::Relaxed) {
                match consumer.poll(Duration::from_millis(50)) {
                    None => {}
                    Some(Err(rdkafka::error::KafkaError::MessageConsumption(
                        rdkafka::types::RDKafkaErrorCode::BrokerTransportFailure
                        | rdkafka::types::RDKafkaErrorCode::AllBrokersDown
                        | rdkafka::types::RDKafkaErrorCode::UnknownTopicOrPartition
                        | rdkafka::types::RDKafkaErrorCode::NotLeaderForPartition,
                    ))) => {}
                    Some(Err(err)) => {
                        if let Ok(mut guard) = t_state.lock() {
                            guard.error = Some(format!("rdkafka group poll error: {err}"));
                        }
                    }
                    Some(Ok(msg)) => {
                        let k = msg.key().map(<[u8]>::to_vec).unwrap_or_default();
                        let v = msg.payload().map(<[u8]>::to_vec).unwrap_or_default();
                        let p = msg.partition();
                        let off = msg.offset();
                        if let Ok(mut guard) = t_state.lock() {
                            guard.consumed.push((p, off, k, v));
                            guard.committed.insert(p, off + 1);
                        }
                    }
                }

                if let Ok(tpl) = consumer.assignment() {
                    let set: BTreeSet<i32> = tpl.elements().iter().map(|e| e.partition()).collect();
                    if let Ok(mut guard) = t_state.lock() {
                        guard.assigned = set;
                    }
                }

                if t_commit.swap(false, Ordering::AcqRel)
                    && let Err(err) = consumer.commit_consumer_state(CommitMode::Sync)
                {
                    let transient = matches!(
                        err,
                        rdkafka::error::KafkaError::ConsumerCommit(
                            rdkafka::types::RDKafkaErrorCode::IllegalGeneration
                                | rdkafka::types::RDKafkaErrorCode::RebalanceInProgress
                                | rdkafka::types::RDKafkaErrorCode::NoOffset
                        )
                    );
                    if !transient
                        && let Ok(mut guard) = t_state.lock()
                    {
                        guard.error = Some(format!("rdkafka commit error: {err}"));
                    }
                }
            }
            let _ = consumer.commit_consumer_state(CommitMode::Sync);
            consumer.unsubscribe();
            drop(consumer);
        });

        Ok(Self {
            stop,
            commit_now,
            state,
            thread: Some(thread),
        })
    }

    /// Requests a synchronous offset commit on the `librdkafka` member thread.
    pub fn request_commit(&self) {
        self.commit_now.store(true, Ordering::Release);
    }

    /// Returns a snapshot of the member's assignment and consumed records.
    #[must_use]
    pub fn snapshot(&self) -> OracleGroupReport {
        self.state
            .lock()
            .map(|s| s.clone())
            .unwrap_or_default()
    }

    /// Cleanly commits offsets, leaves the group, and joins the worker thread.
    pub fn close(mut self) -> OracleGroupReport {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
        self.snapshot()
    }
}

impl Drop for OracleGroupMember {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}
