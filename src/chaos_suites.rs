//! Kafka-wire-aware chaos suites (`25..=26`): live post-append TCP drops verifying real
//! broker-side idempotent deduplication, synthetic `NOT_LEADER_OR_FOLLOWER` / `CORRUPT_MESSAGE`
//! / `THROTTLE_TIME_MS` wire injection, and `FetchResponse` CRC32C corruption detection.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use barnabas_client::{Admin, Consumer, Producer};
use bytes::Bytes;
use glommio_kafka::{
    CompressionCodec, Credentials, EARLIEST, Error, IsolationLevel, NewTopic, Partitioner,
    ProducerRecord, Transport,
};

use crate::{
    config::HarnessConfig,
    oracle::oracle_consume_all,
    proxy::{ChaosProxy, ProxyMode},
    suites::SuiteOutcome,
};

fn unique_name(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("gkhx-{prefix}-{nanos}")
}

async fn connect_admin<T: Transport + Clone>(
    transport: T,
    brokers: &[String],
    client_id: &str,
    creds: Option<Credentials>,
) -> Result<Admin<T>, String> {
    Admin::connect_with_credentials(transport, brokers, client_id, creds)
        .await
        .map_err(|e| format!("Admin::connect({client_id}): {e}"))
}

async fn create_topic_wait<T: Transport + Clone>(
    admin: &mut Admin<T>,
    topic: &str,
    partitions: i32,
) -> Result<(), String> {
    admin
        .create_topics(&[NewTopic::new(topic, partitions, 1)])
        .await
        .map_err(|e| format!("create_topics({topic}, p={partitions}): {e}"))?;
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Ok(c) = admin.cluster().partition_count(topic).await
            && c == partitions
        {
            return Ok(());
        }
        glommio::timer::sleep(Duration::from_millis(50)).await;
    }
    Err(format!("timed out waiting for `{topic}` metadata"))
}

async fn build_producer<T: Transport + Clone>(
    transport: T,
    brokers: &[String],
    client_id: &str,
    creds: Option<Credentials>,
) -> Result<Producer<T>, String> {
    let mut b = Producer::builder(transport)
        .bootstrap(brokers.to_vec())
        .client_id(client_id)
        .compression(CompressionCodec::None)
        .partitioner(Partitioner::Crc32)
        .max_in_flight(5);
    if let Some(c) = creds {
        b = b.credentials(c);
    }
    b.build()
        .await
        .map_err(|e| format!("Producer::build({client_id}): {e}"))
}

async fn build_consumer<T: Transport + Clone>(
    transport: T,
    brokers: &[String],
    client_id: &str,
    creds: Option<Credentials>,
) -> Result<Consumer<T>, String> {
    let mut b = Consumer::builder(transport)
        .bootstrap(brokers.to_vec())
        .client_id(client_id)
        .isolation(IsolationLevel::ReadUncommitted)
        .max_wait(Duration::from_millis(100));
    if let Some(c) = creds {
        b = b.credentials(c);
    }
    b.build()
        .await
        .map_err(|e| format!("Consumer::build({client_id}): {e}"))
}

async fn run_one<F, Fut>(name: &str, filter: Option<&str>, f: F) -> (String, SuiteOutcome)
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = SuiteOutcome>,
{
    if let Some(sub) = filter
        && !name.contains(sub)
    {
        return (
            name.to_owned(),
            SuiteOutcome::Skip(format!("filtered out by `--filter {sub}`")),
        );
    }
    let started = Instant::now();
    let outcome = f().await;
    let ms = started.elapsed().as_millis();
    match &outcome {
        SuiteOutcome::Pass(detail) => println!("  [PASS] {name:<44} ({ms:>5} ms) {detail}"),
        SuiteOutcome::Skip(detail) => println!("  [SKIP] {name:<44} ({ms:>5} ms) {detail}"),
        SuiteOutcome::Fail(detail) => println!("  [FAIL] {name:<44} ({ms:>5} ms) {detail}"),
    }
    (name.to_owned(), outcome)
}

/// Runs Gap #2 Kafka-wire-aware chaos suites (`25..=26`).
pub async fn run_wire_chaos_suites<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> Vec<(String, SuiteOutcome)> {
    let f = cfg.filter.as_deref();
    vec![
        run_one("25_chaos_post_append_drop_idempotent_dedup", f, || {
            suite_25_post_append_drop_dedup(cfg, transport.clone())
        })
        .await,
        run_one("26_chaos_synthetic_kafka_errors_and_crc", f, || {
            suite_26_synthetic_errors_and_crc(cfg, transport.clone())
        })
        .await,
    ]
}

async fn suite_25_post_append_drop_dedup<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    if cfg.skip_chaos || cfg.security.uses_tls() {
        return SuiteOutcome::Skip(String::from(
            "plaintext Kafka-frame interception only (TLS chaos runs in suites 13..=14)",
        ));
    }
    let bind_addr = cfg.chaos_listen.as_deref().unwrap_or("127.0.0.1:0");
    let upstream = cfg
        .chaos_upstream
        .clone()
        .unwrap_or_else(|| cfg.brokers[0].clone());

    let proxy = match ChaosProxy::start(
        bind_addr,
        upstream,
        ProxyMode::DropAfterBrokerProduceAck {
            trigger_on_produce_nth: 5,
        },
        true,
    ) {
        Ok(p) => p,
        Err(e) => return SuiteOutcome::Fail(format!("start post-append drop proxy: {e}")),
    };

    let topic = unique_name("postdrop");
    let mut direct_admin =
        match connect_admin(transport.clone(), &cfg.brokers, "gkh-25-adm", cfg.credentials()).await {
            Ok(a) => a,
            Err(e) => return SuiteOutcome::Fail(e),
        };
    if let Err(e) = create_topic_wait(&mut direct_admin, &topic, 1).await {
        return SuiteOutcome::Fail(e);
    }

    let proxy_brokers = vec![proxy.addr_string()];
    let res = async {
        let mut prod =
            build_producer(transport.clone(), &proxy_brokers, "gkh-25-prod", cfg.credentials())
                .await?;

        for i in 0..20usize {
            prod.send(
                &topic,
                0,
                &[ProducerRecord::new(
                    Some(Bytes::from(format!("pa-{i:02}"))),
                    Some(Bytes::from(format!("val-{i:02}"))),
                )],
            )
            .await
            .map_err(|e| format!("send({i}) across post-append drop failed: {e}"))?;
        }

        let stats = proxy.stats();
        if stats.post_append_drops != 1 {
            return Err(format!(
                "expected exactly 1 post-append broker-ACK drop, got {}",
                stats.post_append_drops
            ));
        }

        let got = oracle_consume_all(
            cfg,
            &topic,
            1,
            20,
            "read_uncommitted",
            Duration::from_secs(12),
        )?;
        let vals: Vec<String> = got
            .iter()
            .filter_map(|r| r.value.as_ref().map(|v| String::from_utf8_lossy(v).into_owned()))
            .collect();
        let expected: Vec<String> = (0..20).map(|i| format!("val-{i:02}")).collect();
        if vals != expected {
            return Err(format!(
                "post-append drop broke idempotent dedup: got len={} (expected 20 exact ordered), vals={vals:?}",
                vals.len()
            ));
        }

        Ok::<String, String>(format!(
            "20/20 exact ordered (0 dup, 0 lost) after broker-persisted ACK drop (post_drops={}, dup_seq_46_acks={}, conns={})",
            stats.post_append_drops, stats.duplicate_sequence_acks, stats.connections_accepted
        ))
    }
    .await;

    let _ = direct_admin.delete_topics(&[topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_26_synthetic_errors_and_crc<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    if cfg.skip_chaos || cfg.security.uses_tls() {
        return SuiteOutcome::Skip(String::from(
            "plaintext Kafka-frame interception only (TLS chaos runs in suites 13..=14)",
        ));
    }
    let bind_addr = cfg.chaos_listen.as_deref().unwrap_or("127.0.0.1:0");
    let upstream = cfg
        .chaos_upstream
        .clone()
        .unwrap_or_else(|| cfg.brokers[0].clone());

    let mut direct_admin =
        match connect_admin(transport.clone(), &cfg.brokers, "gkh-26-adm", cfg.credentials()).await {
            Ok(a) => a,
            Err(e) => return SuiteOutcome::Fail(e),
        };

    let t_nl = unique_name("syn-nl");
    let t_cm = unique_name("syn-cm");
    let t_th = unique_name("syn-th");
    for t in [&t_nl, &t_cm, &t_th] {
        if let Err(e) = create_topic_wait(&mut direct_admin, t, 1).await {
            let _ = direct_admin
                .delete_topics(&[t_nl.clone(), t_cm.clone(), t_th.clone()])
                .await;
            return SuiteOutcome::Fail(e);
        }
    }

    let res = async {
        let meta_refreshes_nl = {
            let proxy = ChaosProxy::start(
                bind_addr,
                upstream.clone(),
                ProxyMode::InjectProduceErrorOnce {
                    trigger_on_produce_nth: 3,
                    error_code: 6,
                },
                true,
            )
            .map_err(|e| format!("start NOT_LEADER proxy: {e}"))?;
            let pb = vec![proxy.addr_string()];
            let mut prod =
                build_producer(transport.clone(), &pb, "gkh-26-nl", cfg.credentials()).await?;
            for i in 0..8usize {
                prod.send(
                    &t_nl,
                    0,
                    &[ProducerRecord::new(None, Some(Bytes::from(format!("nl-{i}"))))],
                )
                .await
                .map_err(|e| format!("NOT_LEADER send({i}): {e}"))?;
            }
            let stats = proxy.stats();
            if stats.synthetic_errors_injected != 1 {
                return Err(format!(
                    "expected 1 injected NOT_LEADER error, got {}",
                    stats.synthetic_errors_injected
                ));
            }
            let meta_count: usize = stats
                .kafka_requests
                .iter()
                .filter(|((k, _), _)| *k == 3)
                .map(|(_, v)| *v)
                .sum();
            if meta_count < 2 {
                return Err(format!(
                    "producer did not refresh Metadata after synthetic NOT_LEADER (Metadata count={meta_count})"
                ));
            }
            drop(prod);
            drop(proxy);
            let got = oracle_consume_all(cfg, &t_nl, 1, 8, "read_uncommitted", Duration::from_secs(10))?;
            let vals: Vec<String> = got
                .iter()
                .filter_map(|r| r.value.as_ref().map(|v| String::from_utf8_lossy(v).into_owned()))
                .collect();
            let expected: Vec<String> = (0..8).map(|i| format!("nl-{i}")).collect();
            if vals != expected {
                return Err(format!("NOT_LEADER records mismatch: {vals:?}"));
            }
            meta_count
        };

        {
            let proxy = ChaosProxy::start(
                bind_addr,
                upstream.clone(),
                ProxyMode::InjectProduceErrorOnce {
                    trigger_on_produce_nth: 2,
                    error_code: 2,
                },
                true,
            )
            .map_err(|e| format!("start CORRUPT_MESSAGE proxy: {e}"))?;
            let pb = vec![proxy.addr_string()];
            let mut prod =
                build_producer(transport.clone(), &pb, "gkh-26-cm", cfg.credentials()).await?;
            for i in 0..6usize {
                prod.send(
                    &t_cm,
                    0,
                    &[ProducerRecord::new(None, Some(Bytes::from(format!("cm-{i}"))))],
                )
                .await
                .map_err(|e| format!("CORRUPT_MESSAGE(2) send({i}): {e}"))?;
            }
            let stats = proxy.stats();
            if stats.synthetic_errors_injected != 1 {
                return Err(format!(
                    "expected 1 injected CORRUPT_MESSAGE(2), got {}",
                    stats.synthetic_errors_injected
                ));
            }
            drop(prod);
            drop(proxy);
            let got = oracle_consume_all(cfg, &t_cm, 1, 6, "read_uncommitted", Duration::from_secs(10))?;
            let vals: Vec<String> = got
                .iter()
                .filter_map(|r| r.value.as_ref().map(|v| String::from_utf8_lossy(v).into_owned()))
                .collect();
            let expected: Vec<String> = (0..6).map(|i| format!("cm-{i}")).collect();
            if vals != expected {
                return Err(format!("CORRUPT_MESSAGE(2) records mismatch: {vals:?}"));
            }
        }

        {
            let proxy = ChaosProxy::start(
                bind_addr,
                upstream.clone(),
                ProxyMode::InjectProduceThrottleOnce {
                    trigger_on_produce_nth: 2,
                    throttle_time_ms: 120,
                },
                true,
            )
            .map_err(|e| format!("start throttle proxy: {e}"))?;
            let pb = vec![proxy.addr_string()];
            let mut prod =
                build_producer(transport.clone(), &pb, "gkh-26-th", cfg.credentials()).await?;
            for i in 0..5usize {
                prod.send(
                    &t_th,
                    0,
                    &[ProducerRecord::new(None, Some(Bytes::from(format!("th-{i}"))))],
                )
                .await
                .map_err(|e| format!("throttled send({i}): {e}"))?;
            }
            let stats = proxy.stats();
            if stats.throttles_injected != 1 {
                return Err(format!(
                    "expected 1 injected throttle_time_ms=120, got {}",
                    stats.throttles_injected
                ));
            }
            drop(prod);
            drop(proxy);
        }

        {
            let proxy = ChaosProxy::start(
                bind_addr,
                upstream,
                ProxyMode::CorruptNextFetchBatchOnce,
                true,
            )
            .map_err(|e| format!("start fetch-CRC proxy: {e}"))?;
            let pb = vec![proxy.addr_string()];
            let mut cons =
                build_consumer(transport.clone(), &pb, "gkh-26-crc", cfg.credentials()).await?;
            cons.set_prefetch(false);
            cons.assign(&t_th, 0, EARLIEST)
                .await
                .map_err(|e| format!("crc assign: {e}"))?;

            let mut caught_crc = false;
            let deadline_err = Instant::now() + Duration::from_secs(10);
            while Instant::now() < deadline_err {
                match cons.poll().await {
                    Err(Error::Core(_)) => {
                        caught_crc = true;
                        break;
                    }
                    Ok(v) if v.is_empty() => continue,
                    Ok(v) => {
                        return Err(format!(
                            "corrupted Fetch batch was accepted silently instead of failing CRC check (got {} batches)",
                            v.len()
                        ));
                    }
                    Err(e) => {
                        return Err(format!(
                            "expected Error::Core(Codec/CRC) on corrupted Fetch batch, got {e}"
                        ));
                    }
                }
            }
            if !caught_crc {
                return Err(String::from("timed out waiting for corrupted Fetch batch"));
            }
            if cons.position_of(&t_th, 0) != Some(0) {
                return Err(format!(
                    "consumer advanced position past corrupted batch: {:?}",
                    cons.position_of(&t_th, 0)
                ));
            }
            let stats = proxy.stats();
            if stats.fetch_corruptions_injected != 1 {
                return Err(format!(
                    "expected 1 Fetch CRC corruption injected, got {}",
                    stats.fetch_corruptions_injected
                ));
            }

            let mut recovered = Vec::new();
            let deadline_rec = Instant::now() + Duration::from_secs(10);
            while recovered.len() < 5 && Instant::now() < deadline_rec {
                for g in cons.poll().await.map_err(|e| format!("post-CRC recovery poll: {e}"))? {
                    for r in g.iter() {
                        recovered.push(String::from_utf8_lossy(r.value_bytes().unwrap_or(&[])).into_owned());
                    }
                }
            }
            let expected: Vec<String> = (0..5).map(|i| format!("th-{i}")).collect();
            if recovered != expected {
                return Err(format!(
                    "post-CRC recovery mismatch: got {recovered:?}, expected {expected:?}"
                ));
            }
        }

        Ok::<String, String>(format!(
            "NOT_LEADER(6) refreshed Metadata({meta_refreshes_nl}) 8/8; CORRUPT_MESSAGE(2) retried 6/6; THROTTLE(120ms) 5/5; Fetch wire CRC flip caught (pos stayed 0) & recovered 5/5"
        ))
    }
    .await;

    let _ = direct_admin.delete_topics(&[t_nl, t_cm, t_th]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}
