//! In-process multi-threaded TCP chaos proxy and Kafka wire-frame interceptor.
//!
//! Sits between `glommio-kafka` and a live broker to inject deterministic transport and
//! protocol faults:
//! - Byte-level response fragmentation (plaintext and TLS),
//! - Pre-append mid-flight TCP disconnect/reset (plaintext and TLS),
//! - Post-append TCP drop *after* the live broker has persisted and ACKed a `Produce` batch
//!   (forcing real broker-side `DUPLICATE_SEQUENCE_NUMBER` / idempotent deduplication),
//! - Synthetic Kafka wire `ProduceResponse` error injection (`NOT_LEADER_OR_FOLLOWER`,
//!   `CORRUPT_MESSAGE`) and non-zero `throttle_time_ms` mutation,
//! - Live `FetchResponse` `RecordBatch` wire CRC corruption.

use std::{
    collections::{BTreeMap, VecDeque},
    io::{Read as _, Write as _},
    net::{Shutdown, SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use bytes::{Bytes, BytesMut};
use kafka_protocol::{
    messages::{
        ApiKey, FetchResponse, ProduceRequest, ProduceResponse, RequestHeader, ResponseHeader,
        produce_response::{PartitionProduceResponse, TopicProduceResponse},
    },
    protocol::{Decodable as _, Encodable as _},
};

/// Fault injection behavior applied by [`ChaosProxy`].
#[derive(Clone, Copy, Debug)]
pub enum ProxyMode {
    /// Transparent bidirectional forwarding with wire-header inspection.
    Passthrough,
    /// Splits broker-to-client responses into tiny chunks of at most `max_chunk` bytes.
    Fragment {
        /// Maximum bytes written per socket `write` back to the client.
        max_chunk: usize,
        /// Optional pause between chunks.
        chunk_delay: Duration,
    },
    /// Forcibly closes the connection once `trigger_after_writes` client socket writes have
    /// been observed, then allows reconnects to pass cleanly (works over both plaintext and TLS).
    DropOnceAfterClientWrites {
        /// Number of client writes forwarded before dropping the socket once.
        trigger_after_writes: usize,
    },
    /// Lets the `trigger_on_produce_nth` `Produce` request reach the broker in full, waits for
    /// the broker's real `ProduceResponse` confirming log persistence (`error_code == 0`), and
    /// then forcibly drops the TCP socket before returning the ACK to the client.
    DropAfterBrokerProduceAck {
        /// 1-based index of the `Produce` request whose broker ACK is dropped.
        trigger_on_produce_nth: usize,
    },
    /// Intercepts the `trigger_on_produce_nth` `Produce` request *before* forwarding to the
    /// broker and synthesizes a wire-encoded `ProduceResponse` carrying `error_code` for every
    /// requested topic/partition.
    InjectProduceErrorOnce {
        /// 1-based index of the `Produce` request to reject synthetically.
        trigger_on_produce_nth: usize,
        /// Kafka broker error code to synthesize (e.g. `6` = `NOT_LEADER_OR_FOLLOWER`, `2` = `CORRUPT_MESSAGE`).
        error_code: i16,
    },
    /// Lets the `trigger_on_produce_nth` `Produce` reach the broker, then mutates its real
    /// `ProduceResponse` to report a non-zero `throttle_time_ms` before forwarding to the client.
    InjectProduceThrottleOnce {
        /// 1-based index of the `Produce` response to tag with `throttle_time_ms`.
        trigger_on_produce_nth: usize,
        /// Synthetic throttle duration in milliseconds written into `ProduceResponse.throttle_time_ms`.
        throttle_time_ms: i32,
    },
    /// Lets `Fetch` reach the broker, then flips one byte in the first non-empty `RecordBatch`
    /// payload of a `FetchResponse` once so the client's CRC32C verifier must reject it.
    CorruptNextFetchBatchOnce,
}

impl ProxyMode {
    const fn needs_kafka_frame_engine(self) -> bool {
        matches!(
            self,
            Self::DropAfterBrokerProduceAck { .. }
                | Self::InjectProduceErrorOnce { .. }
                | Self::InjectProduceThrottleOnce { .. }
                | Self::CorruptNextFetchBatchOnce
        )
    }
}

/// Wire telemetry recorded by [`ChaosProxy`].
#[derive(Clone, Debug, Default)]
pub struct ProxyStats {
    /// Total client TCP connections accepted by the proxy.
    pub connections_accepted: usize,
    /// Total mid-flight pre-append connection drops injected.
    pub drops_injected: usize,
    /// Total post-append broker-ACK drops injected (`ProduceResponse` arrived with code 0 before drop).
    pub post_append_drops: usize,
    /// Total `ProduceResponse` partitions observed returning `DUPLICATE_SEQUENCE_NUMBER (46)`.
    pub duplicate_sequence_acks: usize,
    /// Total synthetic `ProduceResponse` error frames injected.
    pub synthetic_errors_injected: usize,
    /// Total `ProduceResponse` frames mutated with non-zero `throttle_time_ms`.
    pub throttles_injected: usize,
    /// Total `FetchResponse` record batches corrupted on the wire.
    pub fetch_corruptions_injected: usize,
    /// Total bytes forwarded client -> broker.
    pub client_to_broker_bytes: u64,
    /// Total bytes forwarded broker -> client.
    pub broker_to_client_bytes: u64,
    /// Plaintext Kafka `(api_key, api_version) -> frame count` observed on the wire.
    pub kafka_requests: BTreeMap<(i16, i16), usize>,
}

struct ProxyShared {
    upstream: String,
    mode: Mutex<ProxyMode>,
    parse_kafka_headers: bool,
    stop: AtomicBool,
    fault_fired: AtomicBool,
    client_writes: AtomicUsize,
    produce_seen: AtomicUsize,
    stats: Mutex<ProxyStats>,
}

/// Running TCP chaos proxy that shuts down cleanly on [`Drop`].
pub struct ChaosProxy {
    local_addr: SocketAddr,
    shared: Arc<ProxyShared>,
    accept_thread: Option<JoinHandle<()>>,
}

impl ChaosProxy {
    /// Starts a chaos proxy listening on `bind_addr` (for example `127.0.0.1:0` or a fixed
    /// broker-advertised address) and forwarding to `upstream`.
    pub fn start(
        bind_addr: &str,
        upstream: impl Into<String>,
        mode: ProxyMode,
        parse_kafka_headers: bool,
    ) -> std::io::Result<Self> {
        let listener = TcpListener::bind(bind_addr)?;
        listener.set_nonblocking(true)?;
        let local_addr = listener.local_addr()?;

        let shared = Arc::new(ProxyShared {
            upstream: upstream.into(),
            mode: Mutex::new(mode),
            parse_kafka_headers,
            stop: AtomicBool::new(false),
            fault_fired: AtomicBool::new(false),
            client_writes: AtomicUsize::new(0),
            produce_seen: AtomicUsize::new(0),
            stats: Mutex::new(ProxyStats::default()),
        });

        let accept_shared = Arc::clone(&shared);
        let accept_thread = thread::spawn(move || {
            let mut workers: Vec<JoinHandle<()>> = Vec::new();
            while !accept_shared.stop.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((client, _)) => {
                        let _ = client.set_nodelay(true);
                        let _ = client.set_nonblocking(false);
                        if let Ok(mut s) = accept_shared.stats.lock() {
                            s.connections_accepted += 1;
                        }
                        let conn_shared = Arc::clone(&accept_shared);
                        workers.push(thread::spawn(move || {
                            handle_connection(client, conn_shared);
                        }));
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
            for w in workers {
                let _ = w.join();
            }
        });

        Ok(Self {
            local_addr,
            shared,
            accept_thread: Some(accept_thread),
        })
    }

    /// Returns the proxy's loopback `host:port` string (`127.0.0.1:<port>`).
    #[must_use]
    pub fn addr_string(&self) -> String {
        self.local_addr.to_string()
    }

    /// Returns the TCP port bound by this proxy.
    #[must_use]
    pub fn local_port(&self) -> u16 {
        self.local_addr.port()
    }

    /// Arms a one-shot connection drop after `delta` additional client socket writes beyond
    /// the writes observed so far. Useful for triggering a mid-stream drop *after* TLS and SASL
    /// handshakes have completed.
    pub fn arm_drop_after_more_writes(&self, delta: usize) {
        let current = self.shared.client_writes.load(Ordering::Acquire);
        self.shared.fault_fired.store(false, Ordering::Release);
        if let Ok(mut mode) = self.shared.mode.lock() {
            *mode = ProxyMode::DropOnceAfterClientWrites {
                trigger_after_writes: current.saturating_add(delta.max(1)),
            };
        }
    }

    /// Returns a snapshot of recorded wire statistics.
    #[must_use]
    pub fn stats(&self) -> ProxyStats {
        self.shared
            .stats
            .lock()
            .map(|s| s.clone())
            .unwrap_or_default()
    }
}

impl Drop for ChaosProxy {
    fn drop(&mut self) {
        self.shared.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }
    }
}

fn handle_connection(client: TcpStream, shared: Arc<ProxyShared>) {
    let mode = shared
        .mode
        .lock()
        .map(|m| *m)
        .unwrap_or(ProxyMode::Passthrough);
    if mode.needs_kafka_frame_engine() {
        handle_kafka_framed_connection(client, shared, mode);
    } else {
        handle_raw_stream_connection(client, shared);
    }
}

fn handle_raw_stream_connection(client: TcpStream, shared: Arc<ProxyShared>) {
    let Ok(broker) = TcpStream::connect(&shared.upstream) else {
        return;
    };
    let _ = broker.set_nodelay(true);
    let _ = client.set_read_timeout(Some(Duration::from_millis(200)));
    let _ = broker.set_read_timeout(Some(Duration::from_millis(200)));

    let Ok(mut c_read) = client.try_clone() else {
        return;
    };
    let Ok(mut c_write) = client.try_clone() else {
        return;
    };
    let Ok(mut b_read) = broker.try_clone() else {
        return;
    };
    let Ok(mut b_write) = broker.try_clone() else {
        return;
    };

    let conn_closed = Arc::new(AtomicBool::new(false));
    let c2b_closed = Arc::clone(&conn_closed);
    let c2b_shared = Arc::clone(&shared);

    let c2b = thread::spawn(move || {
        let mut buf = [0u8; 16 * 1024];
        let mut frame_buf: Vec<u8> = Vec::new();
        while !c2b_shared.stop.load(Ordering::Relaxed) && !c2b_closed.load(Ordering::Relaxed) {
            match c_read.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    let writes = c2b_shared.client_writes.fetch_add(1, Ordering::Relaxed) + 1;
                    if c2b_shared.parse_kafka_headers {
                        frame_buf.extend_from_slice(&buf[..n]);
                        sniff_kafka_frames(&mut frame_buf, &c2b_shared);
                    }
                    if let Ok(mut s) = c2b_shared.stats.lock() {
                        s.client_to_broker_bytes += n as u64;
                    }

                    let mode = c2b_shared
                        .mode
                        .lock()
                        .map(|m| *m)
                        .unwrap_or(ProxyMode::Passthrough);
                    if let ProxyMode::DropOnceAfterClientWrites {
                        trigger_after_writes,
                    } = mode
                        && writes >= trigger_after_writes
                        && !c2b_shared.fault_fired.swap(true, Ordering::AcqRel)
                    {
                        if let Ok(mut s) = c2b_shared.stats.lock() {
                            s.drops_injected += 1;
                        }
                        let _ = b_write.write_all(&buf[..n.min(8)]);
                        let _ = b_write.shutdown(Shutdown::Both);
                        let _ = c_read.shutdown(Shutdown::Both);
                        c2b_closed.store(true, Ordering::Relaxed);
                        break;
                    }

                    if b_write.write_all(&buf[..n]).is_err() {
                        break;
                    }
                }
                Err(err)
                    if matches!(
                        err.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    continue;
                }
                Err(_) => break,
            }
        }
        c2b_closed.store(true, Ordering::Relaxed);
        let _ = b_write.shutdown(Shutdown::Write);
    });

    let mut buf = [0u8; 16 * 1024];
    while !shared.stop.load(Ordering::Relaxed) && !conn_closed.load(Ordering::Relaxed) {
        match b_read.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                if let Ok(mut s) = shared.stats.lock() {
                    s.broker_to_client_bytes += n as u64;
                }
                let mode = shared
                    .mode
                    .lock()
                    .map(|m| *m)
                    .unwrap_or(ProxyMode::Passthrough);
                match mode {
                    ProxyMode::Fragment {
                        max_chunk,
                        chunk_delay,
                    } => {
                        let step = max_chunk.max(1);
                        let mut off = 0usize;
                        while off < n {
                            let end = (off + step).min(n);
                            if c_write.write_all(&buf[off..end]).is_err() {
                                conn_closed.store(true, Ordering::Relaxed);
                                break;
                            }
                            let _ = c_write.flush();
                            if !chunk_delay.is_zero() {
                                thread::sleep(chunk_delay);
                            }
                            off = end;
                        }
                    }
                    _ => {
                        if c_write.write_all(&buf[..n]).is_err() {
                            break;
                        }
                    }
                }
            }
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                continue;
            }
            Err(_) => break,
        }
    }

    conn_closed.store(true, Ordering::Relaxed);
    let _ = c_write.shutdown(Shutdown::Both);
    let _ = b_read.shutdown(Shutdown::Both);
    let _ = c2b.join();
}

#[derive(Clone, Copy, Debug)]
struct InFlightReq {
    api_key: i16,
    api_version: i16,
    produce_seq: usize,
}

fn read_exact_or_stop(
    stream: &mut TcpStream,
    buf: &mut [u8],
    stop: &AtomicBool,
    closed: &AtomicBool,
) -> std::io::Result<bool> {
    let mut off = 0usize;
    while off < buf.len() {
        if stop.load(Ordering::Relaxed) || closed.load(Ordering::Relaxed) {
            return Ok(false);
        }
        match stream.read(&mut buf[off..]) {
            Ok(0) => return Ok(false),
            Ok(n) => off += n,
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                continue;
            }
            Err(err) => return Err(err),
        }
    }
    Ok(true)
}

fn read_kafka_frame(
    stream: &mut TcpStream,
    stop: &AtomicBool,
    closed: &AtomicBool,
) -> std::io::Result<Option<Vec<u8>>> {
    let mut len_bytes = [0u8; 4];
    if !read_exact_or_stop(stream, &mut len_bytes, stop, closed)? {
        return Ok(None);
    }
    let frame_len = i32::from_be_bytes(len_bytes);
    if !(4..=64 * 1024 * 1024).contains(&frame_len) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid kafka frame length {frame_len}"),
        ));
    }
    let mut body = vec![0u8; frame_len as usize];
    if !read_exact_or_stop(stream, &mut body, stop, closed)? {
        return Ok(None);
    }
    Ok(Some(body))
}

fn write_kafka_frame(stream: &mut TcpStream, body: &[u8]) -> std::io::Result<()> {
    let len = i32::try_from(body.len()).map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "kafka frame too large")
    })?;
    stream.write_all(&len.to_be_bytes())?;
    stream.write_all(body)?;
    stream.flush()
}

fn build_synthetic_produce_error_frame(
    req_body: &[u8],
    api_version: i16,
    error_code: i16,
) -> Option<Vec<u8>> {
    let mut cursor = Bytes::copy_from_slice(req_body);
    let hdr_ver = ApiKey::Produce.request_header_version(api_version);
    let req_hdr = RequestHeader::decode(&mut cursor, hdr_ver).ok()?;
    let req = ProduceRequest::decode(&mut cursor, api_version).ok()?;

    let mut resp = ProduceResponse::default();
    resp.responses = req
        .topic_data
        .iter()
        .map(|t| {
            let mut tr = TopicProduceResponse::default();
            tr.name = t.name.clone();
            tr.partition_responses = t
                .partition_data
                .iter()
                .map(|p| {
                    let mut pr = PartitionProduceResponse::default();
                    pr.index = p.index;
                    pr.error_code = error_code;
                    pr.base_offset = -1;
                    pr
                })
                .collect();
            tr
        })
        .collect();

    let mut resp_hdr = ResponseHeader::default();
    resp_hdr.correlation_id = req_hdr.correlation_id;
    let mut out = BytesMut::new();
    resp_hdr
        .encode(&mut out, ApiKey::Produce.response_header_version(api_version))
        .ok()?;
    resp.encode(&mut out, api_version).ok()?;
    Some(out.to_vec())
}

fn decode_produce_response(resp_body: &[u8], api_version: i16) -> Option<(ResponseHeader, ProduceResponse)> {
    let mut cursor = Bytes::copy_from_slice(resp_body);
    let hdr_ver = ApiKey::Produce.response_header_version(api_version);
    let hdr = ResponseHeader::decode(&mut cursor, hdr_ver).ok()?;
    let resp = ProduceResponse::decode(&mut cursor, api_version).ok()?;
    Some((hdr, resp))
}

fn encode_produce_response(
    hdr: &ResponseHeader,
    resp: &ProduceResponse,
    api_version: i16,
) -> Option<Vec<u8>> {
    let mut out = BytesMut::new();
    hdr.encode(&mut out, ApiKey::Produce.response_header_version(api_version))
        .ok()?;
    resp.encode(&mut out, api_version).ok()?;
    Some(out.to_vec())
}

fn corrupt_fetch_response_batch(resp_body: &[u8], api_version: i16) -> Option<Vec<u8>> {
    let mut cursor = Bytes::copy_from_slice(resp_body);
    let hdr_ver = ApiKey::Fetch.response_header_version(api_version);
    let hdr = ResponseHeader::decode(&mut cursor, hdr_ver).ok()?;
    let mut resp = FetchResponse::decode(&mut cursor, api_version).ok()?;

    let mut mutated = false;
    for topic in &mut resp.responses {
        for part in &mut topic.partitions {
            if let Some(ref rec_bytes) = part.records
                && rec_bytes.len() > 24
            {
                let mut raw = rec_bytes.to_vec();
                let last = raw.len() - 1;
                raw[last] ^= 0x5A;
                part.records = Some(Bytes::from(raw));
                mutated = true;
                break;
            }
        }
        if mutated {
            break;
        }
    }
    if !mutated {
        return None;
    }

    let mut out = BytesMut::new();
    hdr.encode(&mut out, hdr_ver).ok()?;
    resp.encode(&mut out, api_version).ok()?;
    Some(out.to_vec())
}

fn handle_kafka_framed_connection(client: TcpStream, shared: Arc<ProxyShared>, mode: ProxyMode) {
    let Ok(broker) = TcpStream::connect(&shared.upstream) else {
        return;
    };
    let _ = broker.set_nodelay(true);
    let _ = client.set_read_timeout(Some(Duration::from_millis(100)));
    let _ = broker.set_read_timeout(Some(Duration::from_millis(100)));

    let Ok(mut c_read) = client.try_clone() else {
        return;
    };
    let Ok(c_write_raw) = client.try_clone() else {
        return;
    };
    let Ok(mut b_read) = broker.try_clone() else {
        return;
    };
    let Ok(mut b_write) = broker.try_clone() else {
        return;
    };

    let c_write = Arc::new(Mutex::new(c_write_raw));
    let in_flight: Arc<Mutex<VecDeque<InFlightReq>>> = Arc::new(Mutex::new(VecDeque::new()));
    let conn_closed = Arc::new(AtomicBool::new(false));

    let c2b_closed = Arc::clone(&conn_closed);
    let c2b_shared = Arc::clone(&shared);
    let c2b_flight = Arc::clone(&in_flight);
    let c2b_cwrite = Arc::clone(&c_write);

    let c2b = thread::spawn(move || {
        while !c2b_shared.stop.load(Ordering::Relaxed) && !c2b_closed.load(Ordering::Relaxed) {
            let body = match read_kafka_frame(&mut c_read, &c2b_shared.stop, &c2b_closed) {
                Ok(Some(b)) => b,
                _ => break,
            };
            if body.len() < 8 {
                break;
            }
            let api_key = i16::from_be_bytes([body[0], body[1]]);
            let api_version = i16::from_be_bytes([body[2], body[3]]);

            if let Ok(mut s) = c2b_shared.stats.lock() {
                s.client_to_broker_bytes += (body.len() + 4) as u64;
                *s.kafka_requests.entry((api_key, api_version)).or_insert(0) += 1;
            }

            let produce_seq = if api_key == ApiKey::Produce as i16 {
                c2b_shared.produce_seen.fetch_add(1, Ordering::AcqRel) + 1
            } else {
                0
            };

            if let ProxyMode::InjectProduceErrorOnce {
                trigger_on_produce_nth,
                error_code,
            } = mode
                && api_key == ApiKey::Produce as i16
                && produce_seq >= trigger_on_produce_nth
                && !c2b_shared.fault_fired.swap(true, Ordering::AcqRel)
            {
                let wait_until = Instant::now() + Duration::from_secs(5);
                while Instant::now() < wait_until && !c2b_closed.load(Ordering::Relaxed) {
                    let empty = c2b_flight.lock().map(|q| q.is_empty()).unwrap_or(true);
                    if empty {
                        break;
                    }
                    thread::sleep(Duration::from_millis(2));
                }
                if let Some(synth) = build_synthetic_produce_error_frame(&body, api_version, error_code) {
                    if let Ok(mut cw) = c2b_cwrite.lock()
                        && write_kafka_frame(&mut cw, &synth).is_ok()
                        && let Ok(mut s) = c2b_shared.stats.lock()
                    {
                        s.synthetic_errors_injected += 1;
                        s.broker_to_client_bytes += (synth.len() + 4) as u64;
                    }
                    continue;
                }
            }

            if let Ok(mut q) = c2b_flight.lock() {
                q.push_back(InFlightReq {
                    api_key,
                    api_version,
                    produce_seq,
                });
            }
            if write_kafka_frame(&mut b_write, &body).is_err() {
                break;
            }
        }
        c2b_closed.store(true, Ordering::Relaxed);
        let _ = b_write.shutdown(Shutdown::Write);
    });

    while !shared.stop.load(Ordering::Relaxed) && !conn_closed.load(Ordering::Relaxed) {
        let body = match read_kafka_frame(&mut b_read, &shared.stop, &conn_closed) {
            Ok(Some(b)) => b,
            _ => break,
        };
        let req_meta = in_flight.lock().ok().and_then(|mut q| q.pop_front());

        if let Some(meta) = req_meta
            && meta.api_key == ApiKey::Produce as i16
            && let Some((hdr, mut prod_resp)) = decode_produce_response(&body, meta.api_version)
        {
            let mut all_ok = !prod_resp.responses.is_empty();
            let mut dup_count = 0usize;
            for t in &prod_resp.responses {
                for p in &t.partition_responses {
                    if p.error_code != 0 {
                        all_ok = false;
                    }
                    if p.error_code == 46 {
                        dup_count += 1;
                    }
                }
            }
            if dup_count > 0
                && let Ok(mut s) = shared.stats.lock()
            {
                s.duplicate_sequence_acks += dup_count;
            }

            if let ProxyMode::DropAfterBrokerProduceAck {
                trigger_on_produce_nth,
            } = mode
                && all_ok
                && meta.produce_seq >= trigger_on_produce_nth
                && !shared.fault_fired.swap(true, Ordering::AcqRel)
            {
                if let Ok(mut s) = shared.stats.lock() {
                    s.post_append_drops += 1;
                }
                conn_closed.store(true, Ordering::Relaxed);
                if let Ok(cw) = c_write.lock() {
                    let _ = cw.shutdown(Shutdown::Both);
                }
                let _ = b_read.shutdown(Shutdown::Both);
                break;
            }

            if let ProxyMode::InjectProduceThrottleOnce {
                trigger_on_produce_nth,
                throttle_time_ms,
            } = mode
                && meta.produce_seq >= trigger_on_produce_nth
                && !shared.fault_fired.swap(true, Ordering::AcqRel)
            {
                prod_resp.throttle_time_ms = throttle_time_ms;
                if let Some(mutated) = encode_produce_response(&hdr, &prod_resp, meta.api_version) {
                    if let Ok(mut s) = shared.stats.lock() {
                        s.throttles_injected += 1;
                        s.broker_to_client_bytes += (mutated.len() + 4) as u64;
                    }
                    if let Ok(mut cw) = c_write.lock()
                        && write_kafka_frame(&mut cw, &mutated).is_err()
                    {
                        break;
                    }
                    continue;
                }
            }
        }

        if let Some(meta) = req_meta
            && meta.api_key == ApiKey::Fetch as i16
            && matches!(mode, ProxyMode::CorruptNextFetchBatchOnce)
            && !shared.fault_fired.load(Ordering::Acquire)
            && let Some(corrupted) = corrupt_fetch_response_batch(&body, meta.api_version)
            && !shared.fault_fired.swap(true, Ordering::AcqRel)
        {
            if let Ok(mut s) = shared.stats.lock() {
                s.fetch_corruptions_injected += 1;
                s.broker_to_client_bytes += (corrupted.len() + 4) as u64;
            }
            if let Ok(mut cw) = c_write.lock()
                && write_kafka_frame(&mut cw, &corrupted).is_err()
            {
                break;
            }
            continue;
        }

        if let Ok(mut s) = shared.stats.lock() {
            s.broker_to_client_bytes += (body.len() + 4) as u64;
        }
        if let Ok(mut cw) = c_write.lock()
            && write_kafka_frame(&mut cw, &body).is_err()
        {
            break;
        }
    }

    conn_closed.store(true, Ordering::Relaxed);
    if let Ok(cw) = c_write.lock() {
        let _ = cw.shutdown(Shutdown::Both);
    }
    let _ = b_read.shutdown(Shutdown::Both);
    let _ = c2b.join();
}

fn sniff_kafka_frames(buf: &mut Vec<u8>, shared: &ProxyShared) {
    loop {
        if buf.len() < 4 {
            return;
        }
        let frame_len = i32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
        if !(4..=64 * 1024 * 1024).contains(&frame_len) {
            buf.clear();
            return;
        }
        let total = 4 + frame_len as usize;
        if buf.len() < total {
            return;
        }
        let api_key = i16::from_be_bytes([buf[4], buf[5]]);
        let api_version = i16::from_be_bytes([buf[6], buf[7]]);
        if let Ok(mut s) = shared.stats.lock() {
            *s.kafka_requests.entry((api_key, api_version)).or_insert(0) += 1;
        }
        buf.drain(..total);
    }
}
