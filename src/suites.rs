//! 16 differential (`librdkafka` oracle), protocol, transactional, mixed-consumer-group,
//! TCP chaos-proxy, multi-core, and security test suites generic over `glommio_kafka::Transport`.

use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    io::{Read as _, Write as _},
    net::TcpListener,
    path::Path,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use barnabas_client::{Admin, Consumer, Producer};
use bytes::Bytes;
use glommio::{LocalExecutorPoolBuilder, PoolPlacement};
use glommio_kafka::{
    AwsCredentials, AwsCredentialsBackend, AwsMskIamConfig, AwsMskIamSource, CompressionCodec,
    CooperativeStickyAssignor, Credentials, EARLIEST, Error, Glommio, IsolationLevel, MskIamConfig,
    NewTopic, OidcConfig, OidcTokenSource, Partitioner, ProducerRecord, RangeAssignor,
    RebalanceListener, TopicPartition, Transport,
    tls::{
        GlommioTls, RootCertStore,
        rustls::{ServerConfig as RustlsServerConfig, ServerConnection, StreamOwned},
        rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject as _},
    },
};

use crate::{
    config::{HarnessConfig, SuiteProfile},
    oracle::{
        OracleGroupMember, OracleWrite, oracle_consume_all, oracle_offsets_for_times,
        oracle_partition_count, oracle_produce_batch, oracle_produce_transactional_sequence,
    },
    proxy::{ChaosProxy, ProxyMode},
};

/// Outcome of a single harness suite.
#[derive(Clone, Debug)]
pub enum SuiteOutcome {
    /// Suite passed all assertions.
    Pass(String),
    /// Suite skipped because the target configuration does not apply.
    Skip(String),
    /// Suite failed an assertion or hit an unexpected error.
    Fail(String),
}

fn unique_name(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("gkh-{prefix}-{nanos}")
}

async fn connect_admin<T: Transport + Clone>(
    transport: T,
    brokers: &[String],
    client_id: &str,
    creds: Option<Credentials>,
) -> Result<Admin<T>, String> {
    Admin::connect_with_credentials(transport, brokers, client_id, creds)
        .await
        .map_err(|err| format!("Admin::connect({client_id}) failed: {err}"))
}

async fn build_producer<T: Transport + Clone>(
    transport: T,
    brokers: &[String],
    client_id: &str,
    creds: Option<Credentials>,
    compression: CompressionCodec,
    partitioner: Partitioner,
    transactional_id: Option<String>,
) -> Result<Producer<T>, String> {
    let mut builder = Producer::builder(transport)
        .bootstrap(brokers.to_vec())
        .client_id(client_id)
        .compression(compression)
        .partitioner(partitioner)
        .max_in_flight(5);
    if let Some(c) = creds {
        builder = builder.credentials(c);
    }
    if let Some(tid) = transactional_id {
        builder = builder.transactional_id(tid);
    }
    builder
        .build()
        .await
        .map_err(|err| format!("Producer::build({client_id}) failed: {err}"))
}

async fn build_consumer<T: Transport + Clone>(
    transport: T,
    brokers: &[String],
    client_id: &str,
    creds: Option<Credentials>,
    isolation: IsolationLevel,
) -> Result<Consumer<T>, String> {
    let mut builder = Consumer::builder(transport)
        .bootstrap(brokers.to_vec())
        .client_id(client_id)
        .isolation(isolation)
        .max_wait(Duration::from_millis(100));
    if let Some(c) = creds {
        builder = builder.credentials(c);
    }
    builder
        .build()
        .await
        .map_err(|err| format!("Consumer::build({client_id}) failed: {err}"))
}

async fn create_topic_wait<T: Transport + Clone>(
    admin: &mut Admin<T>,
    topic: &str,
    partitions: i32,
) -> Result<(), String> {
    admin
        .create_topics(&[NewTopic::new(topic, partitions, 1)])
        .await
        .map_err(|err| format!("create_topics({topic}, p={partitions}) failed: {err}"))?;
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Ok(count) = admin.cluster().partition_count(topic).await
            && count == partitions
        {
            return Ok(());
        }
        glommio::timer::sleep(Duration::from_millis(50)).await;
    }
    Err(format!(
        "timed out waiting for topic `{topic}` metadata (p={partitions})"
    ))
}

async fn run_one<F, Fut>(
    name: &str,
    filter: Option<&str>,
    f: F,
) -> (String, SuiteOutcome)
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

/// Runs single-broker suites selected by `cfg.profile` (`Core`, `Security`, or `All`).
pub async fn run_all_suites<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> Vec<(String, SuiteOutcome)> {
    let f = cfg.filter.as_deref();
    let security_only = cfg.profile == SuiteProfile::Security;
    let mut out = Vec::new();

    out.push(
        run_one("01_admin_lifecycle_and_oracle_metadata", f, || {
            suite_01_admin_lifecycle(cfg, transport.clone())
        })
        .await,
    );
    out.push(
        run_one("02_oracle_codecs_glommio_to_rdkafka", f, || {
            suite_02_codecs_glommio_to_rdkafka(cfg, transport.clone())
        })
        .await,
    );
    out.push(
        run_one("03_oracle_codecs_headers_rdkafka_to_glommio", f, || {
            suite_03_codecs_headers_rdkafka_to_glommio(cfg, transport.clone())
        })
        .await,
    );
    if !security_only {
        out.push(
            run_one("04_oracle_partitioner_crc32_and_murmur2", f, || {
                suite_04_partitioner_parity(cfg, transport.clone())
            })
            .await,
        );
    }
    out.push(
        run_one("05_large_payloads_and_pipelined_batches", f, || {
            suite_05_large_and_pipelined(cfg, transport.clone())
        })
        .await,
    );
    if !security_only {
        out.push(
            run_one("06_consumer_offsets_seek_pause_and_lag", f, || {
                suite_06_offsets_seek_pause_lag(cfg, transport.clone())
            })
            .await,
        );
    }
    out.push(
        run_one("07_oracle_txns_glommio_to_rdkafka", f, || {
            suite_07_txns_glommio_to_rdkafka(cfg, transport.clone())
        })
        .await,
    );
    if !security_only {
        out.push(
            run_one("08_oracle_txns_rdkafka_to_glommio", f, || {
                suite_08_txns_rdkafka_to_glommio(cfg, transport.clone())
            })
            .await,
        );
        out.push(
            run_one("09_transactional_zombie_fencing", f, || {
                suite_09_zombie_fencing(cfg, transport.clone())
            })
            .await,
        );
    }
    out.push(
        run_one("10_eos_consume_transform_produce_kip447", f, || {
            suite_10_eos_kip447(cfg, transport.clone())
        })
        .await,
    );
    if !security_only {
        out.push(
            run_one("11_consumer_group_rebalance_glommio_solo", f, || {
                suite_11_group_rebalance_solo(cfg, transport.clone())
            })
            .await,
        );
    }
    out.push(
        run_one("12_oracle_mixed_group_range_and_sticky", f, || {
            suite_12_mixed_group_oracle(cfg, transport.clone())
        })
        .await,
    );
    if !cfg.skip_chaos {
        out.push(
            run_one("13_chaos_proxy_1byte_fragmentation", f, || {
                suite_13_chaos_fragmentation(cfg, transport.clone())
            })
            .await,
        );
        out.push(
            run_one("14_chaos_proxy_mid_flight_tcp_reset", f, || {
                suite_14_chaos_tcp_reset(cfg, transport.clone())
            })
            .await,
        );
    }
    out.push(
        run_one("15_multi_core_glommio_shard_isolation", f, || {
            suite_15_multi_core_isolation(cfg)
        })
        .await,
    );
    out.push(
        run_one("16_security_negative_checks", f, || {
            suite_16_security_negatives(cfg)
        })
        .await,
    );
    out
}

async fn suite_01_admin_lifecycle<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let topic = unique_name("admin");
    let mut admin = match connect_admin(transport.clone(), &cfg.brokers, "gkh-admin", cfg.credentials()).await {
        Ok(a) => a,
        Err(e) => return SuiteOutcome::Fail(e),
    };

    let brokers_info = match admin.describe_cluster().await {
        Ok(b) if !b.is_empty() => b,
        Ok(_) => return SuiteOutcome::Fail(String::from("describe_cluster returned 0 brokers")),
        Err(e) => return SuiteOutcome::Fail(format!("describe_cluster failed: {e}")),
    };

    let res = async {
        admin
            .create_topics(&[NewTopic::new(&topic, 4, 1).with_config("retention.ms", "600000")])
            .await
            .map_err(|e| format!("create_topics: {e}"))?;

        let dup = admin.create_topics(&[NewTopic::new(&topic, 4, 1)]).await;
        match dup {
            Err(Error::Broker { code: 36, .. }) => {}
            other => {
                return Err(format!(
                    "duplicate create_topics expected code 36 (TOPIC_ALREADY_EXISTS), got {other:?}"
                ));
            }
        }

        let cfg_map = admin
            .describe_topic_config(&topic)
            .await
            .map_err(|e| format!("describe_topic_config: {e}"))?;
        if cfg_map.get("retention.ms").and_then(|v| v.as_deref()) != Some("600000") {
            return Err(format!(
                "retention.ms mismatch: {:?}",
                cfg_map.get("retention.ms")
            ));
        }

        admin
            .create_partitions(&topic, 6)
            .await
            .map_err(|e| format!("create_partitions(4->6): {e}"))?;

        let mut oracle_p = 0i32;
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Ok(p) = oracle_partition_count(cfg, &topic)
                && p == 6
            {
                oracle_p = p;
                break;
            }
            glommio::timer::sleep(Duration::from_millis(100)).await;
        }
        if oracle_p != 6 {
            return Err(format!(
                "librdkafka oracle saw {oracle_p} partitions after expand, expected 6"
            ));
        }

        let mut prod = build_producer(
            transport.clone(),
            &cfg.brokers,
            "gkh-admin-prod",
            cfg.credentials(),
            CompressionCodec::None,
            Partitioner::Crc32,
            None,
        )
        .await?;
        let recs: Vec<ProducerRecord> = (0..5)
            .map(|i| ProducerRecord::new(None, Some(Bytes::from(format!("del-{i}")))))
            .collect();
        prod.send(&topic, 0, &recs)
            .await
            .map_err(|e| format!("seed send for delete_records: {e}"))?;

        let tp0 = TopicPartition::new(&topic, 0);
        let low = admin
            .delete_records(&[(tp0.clone(), 3)])
            .await
            .map_err(|e| format!("delete_records(p=0, before=3): {e}"))?;
        if low.get(&tp0).copied() != Some(3) {
            return Err(format!("delete_records returned low watermark {low:?}, expected 3"));
        }

        let mut cons = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-admin-cons",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        let beg = cons
            .beginning_offsets(std::slice::from_ref(&tp0))
            .await
            .map_err(|e| format!("beginning_offsets: {e}"))?;
        if beg.get(&tp0).copied() != Some(3) {
            return Err(format!("beginning_offsets after delete_records={beg:?}, expected 3"));
        }

        Ok::<String, String>(format!(
            "brokers={}, config=600000ms, expand 4->6 verified by rdkafka, delete_records low=3",
            brokers_info.len()
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic]).await;
    match res {
        Ok(msg) => SuiteOutcome::Pass(msg),
        Err(msg) => SuiteOutcome::Fail(msg),
    }
}

async fn suite_02_codecs_glommio_to_rdkafka<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let topic = unique_name("g2rd");
    let mut admin = match connect_admin(transport.clone(), &cfg.brokers, "gkh-c2-adm", cfg.credentials()).await {
        Ok(a) => a,
        Err(e) => return SuiteOutcome::Fail(e),
    };
    if let Err(e) = create_topic_wait(&mut admin, &topic, 1).await {
        return SuiteOutcome::Fail(e);
    }

    let codecs = [
        ("none", CompressionCodec::None),
        ("gzip", CompressionCodec::Gzip),
        ("snappy", CompressionCodec::Snappy),
        ("lz4", CompressionCodec::Lz4),
        ("zstd", CompressionCodec::Zstd),
    ];

    type HeaderSpec = Vec<(String, Option<Vec<u8>>)>;
    type CodecRecordSpec = (Option<Vec<u8>>, Option<Vec<u8>>, i64, HeaderSpec);

    let res = async {
        let mut expected: Vec<CodecRecordSpec> = Vec::new();
        let base_ts: i64 = 1_735_000_000_000;

        for (idx, (label, codec)) in codecs.iter().enumerate() {
            let mut prod = build_producer(
                transport.clone(),
                &cfg.brokers,
                &format!("gkh-c2-{label}"),
                cfg.credentials(),
                *codec,
                Partitioner::Crc32,
                None,
            )
            .await?;

            let ts0 = base_ts + (idx as i64) * 1000;
            let rich_headers: HeaderSpec = vec![
                (String::from("dup"), Some(b"v1".to_vec())),
                (String::from("dup"), Some(b"v2".to_vec())),
                (String::from("null-h"), None),
                (String::from("empty-h"), Some(Vec::new())),
                (String::from("trace"), Some("café-🚀".as_bytes().to_vec())),
            ];
            let batch_specs: Vec<CodecRecordSpec> = vec![
                (
                    Some(format!("utf8-🚀-{label}").into_bytes()),
                    Some(format!("payload-{label}-{}", "A".repeat(256)).into_bytes()),
                    ts0,
                    rich_headers,
                ),
                (Some(Vec::new()), Some(Vec::new()), ts0 + 1, Vec::new()),
                (
                    None,
                    Some(vec![0u8, 1, 2, 254, 255]),
                    ts0 + 2,
                    vec![(String::from("codec"), Some(label.as_bytes().to_vec()))],
                ),
                (
                    Some(format!("tombstone-{label}").into_bytes()),
                    None,
                    ts0 + 3,
                    vec![(String::from("tombstone"), None)],
                ),
            ];

            let recs: Vec<ProducerRecord> = batch_specs
                .iter()
                .map(|(k, v, ts, hdrs)| {
                    ProducerRecord::new(k.clone().map(Bytes::from), v.clone().map(Bytes::from))
                        .with_timestamp(*ts)
                        .with_headers(
                            hdrs.iter()
                                .map(|(hk, hv)| (Bytes::from(hk.clone()), hv.clone().map(Bytes::from))),
                        )
                })
                .collect();
            prod.send(&topic, 0, &recs)
                .await
                .map_err(|e| format!("send({label}): {e}"))?;
            expected.extend(batch_specs);
        }

        let got = oracle_consume_all(
            cfg,
            &topic,
            1,
            expected.len(),
            "read_uncommitted",
            Duration::from_secs(15),
        )?;
        if got.len() != expected.len() {
            return Err(format!(
                "rdkafka consumed {} records, expected {}",
                got.len(),
                expected.len()
            ));
        }

        for (i, (rec, (ek, ev, ets, ehdrs))) in got.iter().zip(expected.iter()).enumerate() {
            if rec.key != *ek
                || rec.value != *ev
                || rec.timestamp_ms != Some(*ets)
                || rec.headers != *ehdrs
            {
                return Err(format!(
                    "record {i} mismatch: got (k={:?}, v={:?}, ts={:?}, hdrs={:?}) != expected (k={ek:?}, v={ev:?}, ts={ets}, hdrs={ehdrs:?})",
                    rec.key, rec.value, rec.timestamp_ms, rec.headers
                ));
            }
        }

        Ok::<String, String>(format!(
            "5 codecs x 4 edge records + dup/null/empty/UTF-8 headers = {} verified by librdkafka",
            expected.len()
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_03_codecs_headers_rdkafka_to_glommio<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let topic = unique_name("rd2g");
    let mut admin = match connect_admin(transport.clone(), &cfg.brokers, "gkh-c3-adm", cfg.credentials()).await {
        Ok(a) => a,
        Err(e) => return SuiteOutcome::Fail(e),
    };
    if let Err(e) = create_topic_wait(&mut admin, &topic, 1).await {
        return SuiteOutcome::Fail(e);
    }

    let codecs = ["none", "gzip", "snappy", "lz4", "zstd"];

    let res = async {
        let mut expected: Vec<OracleWrite> = Vec::new();
        let base_ts: i64 = 1_736_000_000_000;

        for (idx, codec) in codecs.iter().enumerate() {
            let ts = base_ts + (idx as i64) * 1000;
            let batch = vec![
                OracleWrite {
                    partition: Some(0),
                    key: Some(format!("rd-key-{codec}-日本語").into_bytes()),
                    value: Some(format!("rd-val-{codec}-{}", "Z".repeat(300)).into_bytes()),
                    timestamp_ms: Some(ts),
                    headers: vec![
                        (String::from("x-codec"), Some(codec.as_bytes().to_vec())),
                        (String::from("x-dup"), Some(b"first".to_vec())),
                        (String::from("x-dup"), Some(b"second".to_vec())),
                        (String::from("x-null"), None),
                        (String::from("x-empty"), Some(Vec::new())),
                    ],
                },
                OracleWrite {
                    partition: Some(0),
                    key: Some(format!("rd-tomb-{codec}").into_bytes()),
                    value: None,
                    timestamp_ms: Some(ts + 1),
                    headers: vec![(String::from("tomb"), Some(b"1".to_vec()))],
                },
                OracleWrite {
                    partition: Some(0),
                    key: Some(Vec::new()),
                    value: Some(Vec::new()),
                    timestamp_ms: Some(ts + 2),
                    headers: Vec::new(),
                },
            ];
            oracle_produce_batch(cfg, &topic, codec, None, &batch)?;
            expected.extend(batch);
        }

        let mut cons = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-c3-cons",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        cons.assign(&topic, 0, EARLIEST)
            .await
            .map_err(|e| format!("assign: {e}"))?;

        let mut got = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(15);
        while got.len() < expected.len() && Instant::now() < deadline {
            for group in cons.poll().await.map_err(|e| format!("poll: {e}"))? {
                for rec in group.iter() {
                    let hdrs = rec
                        .headers()
                        .map_err(|e| format!("decode headers: {e}"))?
                        .into_iter()
                        .map(|(k, v)| {
                            (
                                String::from_utf8_lossy(&k).into_owned(),
                                v.map(|b| b.to_vec()),
                            )
                        })
                        .collect::<Vec<_>>();
                    got.push((
                        rec.key_bytes().map(<[u8]>::to_vec),
                        rec.value_bytes().map(<[u8]>::to_vec),
                        rec.timestamp(),
                        hdrs,
                    ));
                }
            }
        }

        if got.len() != expected.len() {
            return Err(format!(
                "glommio-kafka consumed {} records, expected {}",
                got.len(),
                expected.len()
            ));
        }

        for (i, ((gk, gv, gts, gh), exp)) in got.iter().zip(expected.iter()).enumerate() {
            if *gk != exp.key
                || *gv != exp.value
                || Some(*gts) != exp.timestamp_ms
                || *gh != exp.headers
            {
                return Err(format!(
                    "record {i} mismatch:\n  got:      k={gk:?} v={gv:?} ts={gts} hdrs={gh:?}\n  expected: k={:?} v={:?} ts={:?} hdrs={:?}",
                    exp.key, exp.value, exp.timestamp_ms, exp.headers
                ));
            }
        }

        Ok::<String, String>(format!(
            "5 rdkafka codecs + dup/null/empty headers + tombstones ({} recs) decoded byte-exact by glommio-kafka",
            expected.len()
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_04_partitioner_parity<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let partitions = 11i32;
    let topic_crc = unique_name("part-crc");
    let topic_m2 = unique_name("part-m2");

    let mut admin = match connect_admin(transport.clone(), &cfg.brokers, "gkh-p4-adm", cfg.credentials()).await {
        Ok(a) => a,
        Err(e) => return SuiteOutcome::Fail(e),
    };
    if let Err(e) = create_topic_wait(&mut admin, &topic_crc, partitions).await {
        return SuiteOutcome::Fail(e);
    }
    if let Err(e) = create_topic_wait(&mut admin, &topic_m2, partitions).await {
        let _ = admin.delete_topics(&[topic_crc]).await;
        return SuiteOutcome::Fail(e);
    }

    let keys: Vec<Vec<u8>> = (0..200usize)
        .map(|i| match i % 5 {
            0 => format!("TICKER-{i}").into_bytes(),
            1 => format!("日本語-🔑-{i:04}").into_bytes(),
            2 => (0..((i % 63) + 1)).map(|b| (b.wrapping_mul(37) ^ i) as u8).collect(),
            3 => vec![b'a'; (i % 17) + 1],
            _ => format!("user/{i}/shard/event").into_bytes(),
        })
        .collect();

    let res = async {
        for (topic, glommio_part, rd_part_name) in [
            (&topic_crc, Partitioner::Crc32, "consistent_random"),
            (&topic_m2, Partitioner::Murmur2, "murmur2_random"),
        ] {
            let writes: Vec<OracleWrite> = keys
                .iter()
                .enumerate()
                .map(|(i, k)| OracleWrite {
                    partition: None,
                    key: Some(k.clone()),
                    value: Some(format!("{i}").into_bytes()),
                    timestamp_ms: None,
                    headers: Vec::new(),
                })
                .collect();
            oracle_produce_batch(cfg, topic, "none", Some(rd_part_name), &writes)?;

            let consumed = oracle_consume_all(
                cfg,
                topic,
                partitions,
                keys.len(),
                "read_uncommitted",
                Duration::from_secs(15),
            )?;
            if consumed.len() != keys.len() {
                return Err(format!(
                    "{rd_part_name}: oracle consumed {}, expected {}",
                    consumed.len(),
                    keys.len()
                ));
            }
            let mut oracle_map: BTreeMap<Vec<u8>, i32> = BTreeMap::new();
            for rec in consumed {
                if let Some(k) = rec.key {
                    oracle_map.insert(k, rec.partition);
                }
            }

            let mut prod = build_producer(
                transport.clone(),
                &cfg.brokers,
                &format!("gkh-p4-{rd_part_name}"),
                cfg.credentials(),
                CompressionCodec::None,
                glommio_part,
                None,
            )
            .await?;

            let mut mismatches = 0usize;
            for k in &keys {
                let actual = prod
                    .partition_for(topic, Some(k.as_slice()))
                    .await
                    .map_err(|e| format!("partition_for: {e}"))?;
                let expected = *oracle_map
                    .get(k)
                    .ok_or_else(|| String::from("key missing from oracle map"))?;
                if actual != expected {
                    mismatches += 1;
                }
            }
            if mismatches > 0 {
                return Err(format!(
                    "{glommio_part:?} vs librdkafka `{rd_part_name}` had {mismatches}/{} mismatches on {partitions} partitions",
                    keys.len()
                ));
            }
        }

        Ok::<String, String>(format!(
            "200/200 Crc32==consistent_random & 200/200 Murmur2==murmur2_random on {partitions} partitions"
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic_crc, topic_m2]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_05_large_and_pipelined<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let topic = unique_name("pipe");
    let partitions = 4i32;
    let mut admin = match connect_admin(transport.clone(), &cfg.brokers, "gkh-p5-adm", cfg.credentials()).await {
        Ok(a) => a,
        Err(e) => return SuiteOutcome::Fail(e),
    };
    if let Err(e) = create_topic_wait(&mut admin, &topic, partitions).await {
        return SuiteOutcome::Fail(e);
    }

    let res = async {
        let mut prod = build_producer(
            transport.clone(),
            &cfg.brokers,
            "gkh-p5-prod",
            cfg.credentials(),
            CompressionCodec::Lz4,
            Partitioner::Crc32,
            None,
        )
        .await?;
        prod.set_linger(Duration::from_millis(5));
        prod.set_batch_size(16 * 1024);

        let large_payload: Vec<u8> = (0..512 * 1024usize)
            .map(|i| ((i.wrapping_mul(73)) ^ (i >> 9)) as u8)
            .collect();
        prod.send(
            &topic,
            0,
            &[ProducerRecord::new(
                Some(Bytes::from_static(b"large-512k")),
                Some(Bytes::from(large_payload.clone())),
            )],
        )
        .await
        .map_err(|e| format!("send 512KiB: {e}"))?;

        let pipelined_count = 400usize;
        for i in 0..pipelined_count {
            let key = format!("seq-key-{}", i % 8);
            let val = format!("seq-val-{i:04}");
            prod.produce(
                &topic,
                ProducerRecord::new(Some(Bytes::from(key)), Some(Bytes::from(val))),
            )
            .await
            .map_err(|e| format!("produce({i}): {e}"))?;
        }
        prod.flush().await.map_err(|e| format!("flush: {e}"))?;

        let total_expected = 1 + pipelined_count;
        let got = oracle_consume_all(
            cfg,
            &topic,
            partitions,
            total_expected,
            "read_uncommitted",
            Duration::from_secs(15),
        )?;
        if got.len() != total_expected {
            return Err(format!(
                "oracle read {} records, expected {total_expected}",
                got.len()
            ));
        }

        let mut found_large = false;
        let mut per_key_seq: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        for rec in got {
            if rec.key.as_deref() == Some(b"large-512k") {
                if rec.value.as_deref() != Some(large_payload.as_slice()) {
                    return Err(String::from("512 KiB payload corruption detected by librdkafka"));
                }
                found_large = true;
            } else if let (Some(k), Some(v)) = (rec.key, rec.value) {
                let ks = String::from_utf8_lossy(&k).into_owned();
                let vs = String::from_utf8_lossy(&v);
                let num: usize = vs
                    .strip_prefix("seq-val-")
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| format!("unexpected val `{vs}`"))?;
                per_key_seq.entry(ks).or_default().push(num);
            }
        }
        if !found_large {
            return Err(String::from("512 KiB record missing"));
        }
        for (k, seqs) in &per_key_seq {
            if seqs.len() != pipelined_count / 8 {
                return Err(format!("key {k} got {} records, expected {}", seqs.len(), pipelined_count / 8));
            }
            for win in seqs.windows(2) {
                if win[0] >= win[1] {
                    return Err(format!("out-of-order delivery for key {k}: {win:?}"));
                }
            }
        }

        Ok::<String, String>(format!(
            "512 KiB payload + {pipelined_count} pipelined/lingered records verified strictly ordered by librdkafka"
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_06_offsets_seek_pause_lag<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let topic = unique_name("offs");
    let mut admin = match connect_admin(transport.clone(), &cfg.brokers, "gkh-c6-adm", cfg.credentials()).await {
        Ok(a) => a,
        Err(e) => return SuiteOutcome::Fail(e),
    };
    if let Err(e) = create_topic_wait(&mut admin, &topic, 2).await {
        return SuiteOutcome::Fail(e);
    }

    let res = async {
        let base_ts: i64 = 1_737_000_000_000;
        let mut prod = build_producer(
            transport.clone(),
            &cfg.brokers,
            "gkh-c6-prod",
            cfg.credentials(),
            CompressionCodec::None,
            Partitioner::Crc32,
            None,
        )
        .await?;

        for p in 0..2i32 {
            let recs: Vec<ProducerRecord> = (0..10i64)
                .map(|i| {
                    ProducerRecord::new(
                        Some(Bytes::from(format!("p{p}-{i}"))),
                        Some(Bytes::from(format!("v{p}-{i}"))),
                    )
                    .with_timestamp(base_ts + i * 1000)
                })
                .collect();
            prod.send(&topic, p, &recs)
                .await
                .map_err(|e| format!("send p{p}: {e}"))?;
        }

        let mut cons = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-c6-cons",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        let tp0 = TopicPartition::new(&topic, 0);
        let tp1 = TopicPartition::new(&topic, 1);

        let beg = cons
            .beginning_offsets(&[tp0.clone(), tp1.clone()])
            .await
            .map_err(|e| format!("beginning_offsets: {e}"))?;
        let end = cons
            .end_offsets(&[tp0.clone(), tp1.clone()])
            .await
            .map_err(|e| format!("end_offsets: {e}"))?;
        if beg.get(&tp0) != Some(&0) || end.get(&tp0) != Some(&10) || end.get(&tp1) != Some(&10) {
            return Err(format!("unexpected beg={beg:?} end={end:?}"));
        }

        let query_ts = base_ts + 5_500;
        let oft = cons
            .offsets_for_times(&[(tp0.clone(), query_ts)])
            .await
            .map_err(|e| format!("offsets_for_times: {e}"))?;
        let oracle_oft = oracle_offsets_for_times(cfg, &topic, 0, query_ts)?;
        if oft.get(&tp0).map(|(o, _)| *o) != oracle_oft || oracle_oft != Some(6) {
            return Err(format!(
                "offsets_for_times mismatch: glommio={oft:?}, librdkafka={oracle_oft:?}"
            ));
        }

        cons.assign(&topic, 0, EARLIEST)
            .await
            .map_err(|e| format!("assign p0: {e}"))?;
        cons.assign(&topic, 1, EARLIEST)
            .await
            .map_err(|e| format!("assign p1: {e}"))?;
        cons.pause(std::slice::from_ref(&tp1));

        let mut p0_seen = Vec::new();
        let mut p1_seen = 0usize;
        let deadline = Instant::now() + Duration::from_secs(10);
        while p0_seen.len() < 10 && Instant::now() < deadline {
            for g in cons.poll().await.map_err(|e| format!("poll paused: {e}"))? {
                if g.partition == 0 {
                    p0_seen.extend(g.iter().map(|r| r.offset()));
                } else {
                    p1_seen += g.len();
                }
            }
        }
        if p0_seen.len() != 10 || p1_seen != 0 {
            return Err(format!(
                "pause failed: p0_seen={}, p1_seen={p1_seen}",
                p0_seen.len()
            ));
        }

        cons.resume(std::slice::from_ref(&tp1));
        cons.seek_to(&topic, 0, 7);
        let mut p0_after_seek = Vec::new();
        let mut p1_after_resume = Vec::new();
        let deadline2 = Instant::now() + Duration::from_secs(10);
        while (p0_after_seek.len() < 3 || p1_after_resume.len() < 10) && Instant::now() < deadline2
        {
            for g in cons.poll().await.map_err(|e| format!("poll resumed: {e}"))? {
                if g.partition == 0 {
                    p0_after_seek.extend(g.iter().map(|r| r.offset()));
                } else {
                    p1_after_resume.extend(g.iter().map(|r| r.offset()));
                }
            }
        }
        if p0_after_seek != vec![7, 8, 9] || p1_after_resume.len() != 10 {
            return Err(format!(
                "seek/resume mismatch: p0={p0_after_seek:?}, p1_len={}",
                p1_after_resume.len()
            ));
        }

        let lag = cons.lag().await.map_err(|e| format!("lag: {e}"))?;
        if lag.get(&tp0) != Some(&0) || lag.get(&tp1) != Some(&0) {
            return Err(format!("expected 0 lag, got {lag:?}"));
        }

        Ok::<String, String>(String::from(
            "beginning/end/offsets_for_times==librdkafka(6), pause/resume, seek_to(7), lag==0",
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_07_txns_glommio_to_rdkafka<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let topic = unique_name("tx-g2r");
    let mut admin = match connect_admin(transport.clone(), &cfg.brokers, "gkh-t7-adm", cfg.credentials()).await {
        Ok(a) => a,
        Err(e) => return SuiteOutcome::Fail(e),
    };
    if let Err(e) = create_topic_wait(&mut admin, &topic, 2).await {
        return SuiteOutcome::Fail(e);
    }

    let res = async {
        let mut prod = build_producer(
            transport.clone(),
            &cfg.brokers,
            "gkh-t7-prod",
            cfg.credentials(),
            CompressionCodec::Snappy,
            Partitioner::Crc32,
            Some(unique_name("tid7")),
        )
        .await?;

        prod.begin_transaction().map_err(|e| format!("begin 1: {e}"))?;
        prod.send(
            &topic,
            0,
            &[ProducerRecord::new(None, Some(Bytes::from_static(b"c1-p0")))],
        )
        .await
        .map_err(|e| format!("send c1-p0: {e}"))?;
        prod.send(
            &topic,
            1,
            &[ProducerRecord::new(None, Some(Bytes::from_static(b"c1-p1")))],
        )
        .await
        .map_err(|e| format!("send c1-p1: {e}"))?;
        prod.commit_transaction().await.map_err(|e| format!("commit 1: {e}"))?;

        prod.begin_transaction().map_err(|e| format!("begin 2: {e}"))?;
        prod.send(
            &topic,
            0,
            &[ProducerRecord::new(None, Some(Bytes::from_static(b"aborted-p0")))],
        )
        .await
        .map_err(|e| format!("send aborted-p0: {e}"))?;
        prod.send(
            &topic,
            1,
            &[ProducerRecord::new(None, Some(Bytes::from_static(b"aborted-p1")))],
        )
        .await
        .map_err(|e| format!("send aborted-p1: {e}"))?;
        prod.abort_transaction().await.map_err(|e| format!("abort 2: {e}"))?;

        prod.begin_transaction().map_err(|e| format!("begin 3: {e}"))?;
        prod.send(
            &topic,
            0,
            &[ProducerRecord::new(None, Some(Bytes::from_static(b"c2-p0")))],
        )
        .await
        .map_err(|e| format!("send c2-p0: {e}"))?;
        prod.commit_transaction().await.map_err(|e| format!("commit 3: {e}"))?;

        let committed = oracle_consume_all(
            cfg,
            &topic,
            2,
            3,
            "read_committed",
            Duration::from_secs(15),
        )?;
        let committed_vals: BTreeSet<String> = committed
            .iter()
            .filter_map(|r| r.value.as_ref().map(|v| String::from_utf8_lossy(v).into_owned()))
            .collect();
        let want_committed: BTreeSet<String> = ["c1-p0", "c1-p1", "c2-p0"]
            .into_iter()
            .map(ToOwned::to_owned)
            .collect();
        if committed_vals != want_committed {
            return Err(format!(
                "librdkafka read_committed saw {committed_vals:?}, expected {want_committed:?}"
            ));
        }

        let uncommitted = oracle_consume_all(
            cfg,
            &topic,
            2,
            5,
            "read_uncommitted",
            Duration::from_secs(15),
        )?;
        let uncommitted_vals: BTreeSet<String> = uncommitted
            .iter()
            .filter_map(|r| r.value.as_ref().map(|v| String::from_utf8_lossy(v).into_owned()))
            .collect();
        if !uncommitted_vals.contains("aborted-p0") || !uncommitted_vals.contains("aborted-p1") {
            return Err(format!(
                "librdkafka read_uncommitted did not observe aborted records: {uncommitted_vals:?}"
            ));
        }

        Ok::<String, String>(String::from(
            "librdkafka read_committed saw exact 3 committed (0 aborted); read_uncommitted saw all 5",
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_08_txns_rdkafka_to_glommio<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let topic = unique_name("tx-r2g");
    let mut admin = match connect_admin(transport.clone(), &cfg.brokers, "gkh-t8-adm", cfg.credentials()).await {
        Ok(a) => a,
        Err(e) => return SuiteOutcome::Fail(e),
    };
    if let Err(e) = create_topic_wait(&mut admin, &topic, 1).await {
        return SuiteOutcome::Fail(e);
    }

    let res = async {
        let mk = |s: &str| OracleWrite {
            partition: Some(0),
            key: None,
            value: Some(s.as_bytes().to_vec()),
            timestamp_ms: None,
            headers: Vec::new(),
        };
        oracle_produce_transactional_sequence(
            cfg,
            &topic,
            &unique_name("rd-tid8"),
            &[mk("rd-commit-1")],
            &[mk("rd-abort-secret")],
            &[mk("rd-commit-2")],
        )?;

        let mut cons_rc = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-t8-rc",
            cfg.credentials(),
            IsolationLevel::ReadCommitted,
        )
        .await?;
        cons_rc
            .assign(&topic, 0, EARLIEST)
            .await
            .map_err(|e| format!("assign rc: {e}"))?;

        let mut rc_vals = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(12);
        while rc_vals.len() < 2 && Instant::now() < deadline {
            for g in cons_rc.poll().await.map_err(|e| format!("poll rc: {e}"))? {
                for r in g.iter() {
                    rc_vals.push(String::from_utf8_lossy(r.value_bytes().unwrap_or(&[])).into_owned());
                }
            }
        }
        if rc_vals != vec!["rd-commit-1", "rd-commit-2"] {
            return Err(format!(
                "glommio-kafka ReadCommitted saw {rc_vals:?}, expected [rd-commit-1, rd-commit-2]"
            ));
        }

        let mut cons_ru = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-t8-ru",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        cons_ru
            .assign(&topic, 0, EARLIEST)
            .await
            .map_err(|e| format!("assign ru: {e}"))?;
        let mut ru_vals = Vec::new();
        let deadline2 = Instant::now() + Duration::from_secs(12);
        while ru_vals.len() < 3 && Instant::now() < deadline2 {
            for g in cons_ru.poll().await.map_err(|e| format!("poll ru: {e}"))? {
                for r in g.iter() {
                    ru_vals.push(String::from_utf8_lossy(r.value_bytes().unwrap_or(&[])).into_owned());
                }
            }
        }
        if ru_vals != vec!["rd-commit-1", "rd-abort-secret", "rd-commit-2"] {
            return Err(format!(
                "glommio-kafka ReadUncommitted saw {ru_vals:?}, expected all 3"
            ));
        }

        Ok::<String, String>(String::from(
            "glommio-kafka filtered librdkafka aborted txn under ReadCommitted and saw it under ReadUncommitted",
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_09_zombie_fencing<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let topic = unique_name("fence");
    let mut admin = match connect_admin(transport.clone(), &cfg.brokers, "gkh-f9-adm", cfg.credentials()).await {
        Ok(a) => a,
        Err(e) => return SuiteOutcome::Fail(e),
    };
    if let Err(e) = create_topic_wait(&mut admin, &topic, 1).await {
        return SuiteOutcome::Fail(e);
    }

    let res = async {
        let tid = unique_name("tid-fence");
        let mut zombie = build_producer(
            transport.clone(),
            &cfg.brokers,
            "gkh-f9-zombie",
            cfg.credentials(),
            CompressionCodec::None,
            Partitioner::Crc32,
            Some(tid.clone()),
        )
        .await?;
        zombie.begin_transaction().map_err(|e| format!("zombie begin: {e}"))?;
        zombie
            .send(
                &topic,
                0,
                &[ProducerRecord::new(None, Some(Bytes::from_static(b"zombie-uncommitted")))],
            )
            .await
            .map_err(|e| format!("zombie send: {e}"))?;

        let mut owner = build_producer(
            transport.clone(),
            &cfg.brokers,
            "gkh-f9-owner",
            cfg.credentials(),
            CompressionCodec::None,
            Partitioner::Crc32,
            Some(tid),
        )
        .await?;
        owner.begin_transaction().map_err(|e| format!("owner begin: {e}"))?;
        owner
            .send(
                &topic,
                0,
                &[ProducerRecord::new(None, Some(Bytes::from_static(b"owner-committed")))],
            )
            .await
            .map_err(|e| format!("owner send: {e}"))?;
        owner.commit_transaction().await.map_err(|e| format!("owner commit: {e}"))?;

        let zombie_commit = zombie.commit_transaction().await;
        if zombie_commit.is_ok() {
            return Err(String::from("fenced zombie commit unexpectedly succeeded"));
        }

        let got = oracle_consume_all(
            cfg,
            &topic,
            1,
            1,
            "read_committed",
            Duration::from_secs(12),
        )?;
        let vals: Vec<String> = got
            .iter()
            .filter_map(|r| r.value.as_ref().map(|v| String::from_utf8_lossy(v).into_owned()))
            .collect();
        if vals != vec!["owner-committed"] {
            return Err(format!(
                "librdkafka read_committed saw {vals:?}, expected only [owner-committed]"
            ));
        }

        Ok::<String, String>(format!(
            "zombie commit fenced ({:?}); librdkafka read_committed saw only owner record",
            zombie_commit.unwrap_err()
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_10_eos_kip447<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let in_topic = unique_name("eos-in");
    let out_topic = unique_name("eos-out");
    let group_id = unique_name("eos-grp");

    let mut admin = match connect_admin(transport.clone(), &cfg.brokers, "gkh-e10-adm", cfg.credentials()).await {
        Ok(a) => a,
        Err(e) => return SuiteOutcome::Fail(e),
    };
    if let Err(e) = create_topic_wait(&mut admin, &in_topic, 1).await {
        return SuiteOutcome::Fail(e);
    }
    if let Err(e) = create_topic_wait(&mut admin, &out_topic, 1).await {
        let _ = admin.delete_topics(&[in_topic]).await;
        return SuiteOutcome::Fail(e);
    }

    let res = async {
        oracle_produce_batch(
            cfg,
            &in_topic,
            "none",
            None,
            &[
                OracleWrite {
                    partition: Some(0),
                    key: Some(b"k1".to_vec()),
                    value: Some(b"msg-1".to_vec()),
                    timestamp_ms: None,
                    headers: Vec::new(),
                },
                OracleWrite {
                    partition: Some(0),
                    key: Some(b"k2".to_vec()),
                    value: Some(b"msg-2".to_vec()),
                    timestamp_ms: None,
                    headers: Vec::new(),
                },
            ],
        )?;

        let mut cons = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-e10-cons",
            cfg.credentials(),
            IsolationLevel::ReadCommitted,
        )
        .await?;
        cons.set_group_timeouts(Duration::from_secs(10), Duration::from_secs(10));
        cons.subscribe(
            &group_id,
            vec![in_topic.clone()],
            Box::new(RangeAssignor),
            EARLIEST,
        )
        .await
        .map_err(|e| format!("subscribe: {e}"))?;

        let mut seen = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(15);
        while seen.len() < 2 && Instant::now() < deadline {
            for g in cons.poll().await.map_err(|e| format!("poll: {e}"))? {
                for r in g.iter() {
                    seen.push((
                        r.offset(),
                        String::from_utf8_lossy(r.value_bytes().unwrap_or(&[])).into_owned(),
                    ));
                }
            }
        }
        if seen.len() != 2 {
            return Err(format!("expected 2 input records, got {seen:?}"));
        }
        let meta = cons
            .group_metadata()
            .ok_or_else(|| String::from("consumer missing group_metadata after join"))?;

        let mut prod = build_producer(
            transport.clone(),
            &cfg.brokers,
            "gkh-e10-prod",
            cfg.credentials(),
            CompressionCodec::None,
            Partitioner::Crc32,
            Some(unique_name("eos-tid")),
        )
        .await?;

        let tp0 = TopicPartition::new(&in_topic, 0);
        let mut offsets = BTreeMap::new();
        offsets.insert(tp0.clone(), 2i64);

        prod.begin_transaction().map_err(|e| format!("begin abort: {e}"))?;
        prod.send(
            &out_topic,
            0,
            &[ProducerRecord::new(None, Some(Bytes::from_static(b"aborted-transform")))],
        )
        .await
        .map_err(|e| format!("send abort: {e}"))?;
        prod.send_offsets_to_transaction(&offsets, &meta)
            .await
            .map_err(|e| format!("send_offsets_to_transaction (abort): {e}"))?;
        prod.abort_transaction().await.map_err(|e| format!("abort_txn: {e}"))?;

        let committed_after_abort = cons
            .committed(std::slice::from_ref(&tp0))
            .await
            .map_err(|e| format!("committed after abort: {e}"))?;
        if committed_after_abort.contains_key(&tp0) {
            return Err(format!(
                "aborted TxnOffsetCommit leaked offset: {committed_after_abort:?}"
            ));
        }

        prod.begin_transaction().map_err(|e| format!("begin commit: {e}"))?;
        let out_recs: Vec<ProducerRecord> = seen
            .iter()
            .map(|(_, v)| ProducerRecord::new(None, Some(Bytes::from(format!("tx:{v}")))))
            .collect();
        prod.send(&out_topic, 0, &out_recs)
            .await
            .map_err(|e| format!("send commit: {e}"))?;
        prod.send_offsets_to_transaction(&offsets, &meta)
            .await
            .map_err(|e| format!("send_offsets_to_transaction (commit): {e}"))?;
        prod.commit_transaction().await.map_err(|e| format!("commit_txn: {e}"))?;

        let committed_after_commit = cons
            .committed(std::slice::from_ref(&tp0))
            .await
            .map_err(|e| format!("committed after commit: {e}"))?;
        if committed_after_commit.get(&tp0).copied() != Some(2) {
            return Err(format!(
                "expected committed offset 2 after EOS commit, got {committed_after_commit:?}"
            ));
        }

        let out_got = oracle_consume_all(
            cfg,
            &out_topic,
            1,
            2,
            "read_committed",
            Duration::from_secs(12),
        )?;
        let out_vals: Vec<String> = out_got
            .iter()
            .filter_map(|r| r.value.as_ref().map(|v| String::from_utf8_lossy(v).into_owned()))
            .collect();
        if out_vals != vec!["tx:msg-1", "tx:msg-2"] {
            return Err(format!("librdkafka read_committed EOS output={out_vals:?}"));
        }
        let _ = cons.unsubscribe().await;

        Ok::<String, String>(String::from(
            "aborted TxnOffsetCommit invisible, committed TxnOffsetCommit==2, librdkafka read_committed exact",
        ))
    }
    .await;

    let _ = admin.delete_topics(&[in_topic, out_topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

struct RecordingListener {
    events: Rc<RefCell<Vec<String>>>,
}

impl RebalanceListener for RecordingListener {
    fn on_revoked(&mut self, partitions: &[TopicPartition]) {
        self.events
            .borrow_mut()
            .push(format!("revoked:{}", partitions.len()));
    }
    fn on_assigned(&mut self, partitions: &[TopicPartition]) {
        self.events
            .borrow_mut()
            .push(format!("assigned:{}", partitions.len()));
    }
}

async fn suite_11_group_rebalance_solo<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let topic = unique_name("grp-solo");
    let group_id = unique_name("grp-s11");
    let partitions = 6i32;

    let mut admin = match connect_admin(transport.clone(), &cfg.brokers, "gkh-g11-adm", cfg.credentials()).await {
        Ok(a) => a,
        Err(e) => return SuiteOutcome::Fail(e),
    };
    if let Err(e) = create_topic_wait(&mut admin, &topic, partitions).await {
        return SuiteOutcome::Fail(e);
    }

    let res = async {
        let mut c1 = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-g11-c1",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        let mut c2 = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-g11-c2",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;

        let c1_events = Rc::new(RefCell::new(Vec::new()));
        c1.set_rebalance_listener(Box::new(RecordingListener {
            events: Rc::clone(&c1_events),
        }));
        c1.set_group_timeouts(Duration::from_secs(6), Duration::from_secs(6));
        c2.set_group_timeouts(Duration::from_secs(6), Duration::from_secs(6));

        c1.subscribe(
            &group_id,
            vec![topic.clone()],
            Box::new(CooperativeStickyAssignor),
            EARLIEST,
        )
        .await
        .map_err(|e| format!("c1 subscribe: {e}"))?;
        c2.subscribe(
            &group_id,
            vec![topic.clone()],
            Box::new(CooperativeStickyAssignor),
            EARLIEST,
        )
        .await
        .map_err(|e| format!("c2 subscribe: {e}"))?;

        let mut c1_set = BTreeSet::new();
        let mut c2_set = BTreeSet::new();
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            let h1 = glommio::spawn_local(async move {
                let res = c1.poll().await;
                (c1, res)
            });
            let h2 = glommio::spawn_local(async move {
                let res = c2.poll().await;
                (c2, res)
            });
            let (nc1, r1) = h1.await;
            let (nc2, r2) = h2.await;
            c1 = nc1;
            c2 = nc2;
            r1.map_err(|e| format!("c1 poll join: {e}"))?;
            r2.map_err(|e| format!("c2 poll join: {e}"))?;

            c1_set = c1.assignments().map(|(_, p)| p).collect();
            c2_set = c2.assignments().map(|(_, p)| p).collect();
            let union: BTreeSet<i32> = c1_set.union(&c2_set).copied().collect();
            if !c1_set.is_empty()
                && !c2_set.is_empty()
                && c1_set.is_disjoint(&c2_set)
                && union.len() == partitions as usize
            {
                break;
            }
        }
        if c1_set.is_empty() || c2_set.is_empty() || !c1_set.is_disjoint(&c2_set) {
            return Err(format!(
                "group did not stabilize disjointly: c1={c1_set:?}, c2={c2_set:?}"
            ));
        }

        let batch: Vec<OracleWrite> = (0..60)
            .map(|i| OracleWrite {
                partition: Some(i % partitions),
                key: Some(format!("g11-{i}").into_bytes()),
                value: Some(format!("v-{i}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        oracle_produce_batch(cfg, &topic, "none", None, &batch)?;

        let mut seen = BTreeSet::new();
        let deadline2 = Instant::now() + Duration::from_secs(15);
        while seen.len() < 60 && Instant::now() < deadline2 {
            let h1 = glommio::spawn_local(async move {
                let res = c1.poll().await;
                (c1, res)
            });
            let h2 = glommio::spawn_local(async move {
                let res = c2.poll().await;
                (c2, res)
            });
            let (nc1, r1) = h1.await;
            let (nc2, r2) = h2.await;
            c1 = nc1;
            c2 = nc2;
            for g in r1.map_err(|e| format!("c1 poll data: {e}"))? {
                for r in g.iter() {
                    seen.insert(String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned());
                }
            }
            for g in r2.map_err(|e| format!("c2 poll data: {e}"))? {
                for r in g.iter() {
                    seen.insert(String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned());
                }
            }
        }
        if seen.len() != 60 {
            return Err(format!("solo group consumed {}/60 records", seen.len()));
        }
        c1.commit().await.map_err(|e| format!("c1 commit: {e}"))?;
        c2.commit().await.map_err(|e| format!("c2 commit: {e}"))?;
        c2.unsubscribe().await.map_err(|e| format!("c2 unsubscribe: {e}"))?;
        drop(c2);

        let deadline3 = Instant::now() + Duration::from_secs(20);
        while c1.assignments().count() < partitions as usize && Instant::now() < deadline3 {
            let _ = c1.poll().await.map_err(|e| format!("c1 poll rebalance: {e}"))?;
        }
        if c1.assignments().count() != partitions as usize {
            return Err(format!(
                "c1 failed to inherit all {partitions} partitions after c2 leave: {:?}",
                c1.assignments().collect::<Vec<_>>()
            ));
        }

        let batch2: Vec<OracleWrite> = (60..72)
            .map(|i| OracleWrite {
                partition: Some(i % partitions),
                key: Some(format!("g11-{i}").into_bytes()),
                value: Some(format!("v-{i}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        oracle_produce_batch(cfg, &topic, "none", None, &batch2)?;

        let mut seen2 = BTreeSet::new();
        let deadline4 = Instant::now() + Duration::from_secs(12);
        while seen2.len() < 12 && Instant::now() < deadline4 {
            for g in c1.poll().await.map_err(|e| format!("c1 poll post-rebalance: {e}"))? {
                for r in g.iter() {
                    seen2.insert(String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned());
                }
            }
        }
        let _ = c1.unsubscribe().await;
        if seen2.len() != 12 {
            return Err(format!(
                "post-rebalance c1 consumed {}/12 new records (expected resume from committed)",
                seen2.len()
            ));
        }
        if c1_events.borrow().is_empty() {
            return Err(String::from("RebalanceListener recorded 0 callbacks"));
        }

        Ok::<String, String>(format!(
            "cooperative-sticky split {:?}+{:?} -> leave -> 6/6 inherited, 72/72 records, callbacks={:?}",
            c1_set,
            c2_set,
            c1_events.borrow()
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn run_mixed_group_for_assignor<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
    assignor_name: &str,
    use_sticky: bool,
) -> Result<String, String> {
    let topic = unique_name(&format!("mix-{}", if use_sticky { "stk" } else { "rng" }));
    let group_id = unique_name(&format!("mixg-{}", if use_sticky { "stk" } else { "rng" }));
    let partitions = 6i32;

    let mut admin = connect_admin(transport.clone(), &cfg.brokers, "gkh-m12-adm", cfg.credentials()).await?;
    create_topic_wait(&mut admin, &topic, partitions).await?;

    let res = async {
        let mut gk = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-m12-glommio",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        gk.set_group_timeouts(Duration::from_secs(15), Duration::from_secs(15));
        if use_sticky {
            gk.subscribe(
                &group_id,
                vec![topic.clone()],
                Box::new(CooperativeStickyAssignor),
                EARLIEST,
            )
            .await
            .map_err(|e| format!("gk subscribe({assignor_name}): {e}"))?;
        } else {
            gk.subscribe(
                &group_id,
                vec![topic.clone()],
                Box::new(RangeAssignor),
                EARLIEST,
            )
            .await
            .map_err(|e| format!("gk subscribe({assignor_name}): {e}"))?;
        }

        let rd = OracleGroupMember::spawn(cfg, &group_id, &topic, assignor_name)?;

        let mut gk_set = BTreeSet::new();
        let mut rd_set = BTreeSet::new();
        let deadline = Instant::now() + Duration::from_secs(25);
        while Instant::now() < deadline {
            let _ = gk.poll().await.map_err(|e| format!("gk join poll: {e}"))?;
            gk_set = gk.assignments().map(|(_, p)| p).collect();
            let snap = rd.snapshot();
            if let Some(err) = snap.error {
                return Err(err);
            }
            rd_set = snap.assigned;
            let union: BTreeSet<i32> = gk_set.union(&rd_set).copied().collect();
            if !gk_set.is_empty()
                && !rd_set.is_empty()
                && gk_set.is_disjoint(&rd_set)
                && union.len() == partitions as usize
            {
                break;
            }
        }
        let union: BTreeSet<i32> = gk_set.union(&rd_set).copied().collect();
        if gk_set.is_empty()
            || rd_set.is_empty()
            || !gk_set.is_disjoint(&rd_set)
            || union.len() != partitions as usize
        {
            return Err(format!(
                "mixed group ({assignor_name}) failed to converge: glommio={gk_set:?}, rdkafka={rd_set:?}"
            ));
        }

        let batch: Vec<OracleWrite> = (0..60)
            .map(|i| OracleWrite {
                partition: Some(i % partitions),
                key: Some(format!("mix-{i:03}").into_bytes()),
                value: Some(format!("val-{i:03}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        oracle_produce_batch(cfg, &topic, "none", None, &batch)?;

        let mut gk_keys = BTreeSet::new();
        let deadline2 = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline2 {
            for g in gk.poll().await.map_err(|e| format!("gk data poll: {e}"))? {
                for r in g.iter() {
                    gk_keys.insert(String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned());
                }
            }
            let snap = rd.snapshot();
            let rd_keys: BTreeSet<String> = snap
                .consumed
                .iter()
                .map(|(_, _, k, _)| String::from_utf8_lossy(k).into_owned())
                .collect();
            if gk_keys.len() + rd_keys.len() >= 60 {
                break;
            }
        }
        gk.commit().await.map_err(|e| format!("gk commit: {e}"))?;
        rd.request_commit();
        glommio::timer::sleep(Duration::from_millis(300)).await;
        let final_rd = rd.close();
        if let Some(err) = final_rd.error {
            return Err(err);
        }
        let rd_keys: BTreeSet<String> = final_rd
            .consumed
            .iter()
            .map(|(_, _, k, _)| String::from_utf8_lossy(k).into_owned())
            .collect();
        let combined: BTreeSet<String> = gk_keys.union(&rd_keys).cloned().collect();
        if combined.len() != 60 || !gk_keys.is_disjoint(&rd_keys) {
            return Err(format!(
                "mixed group ({assignor_name}) record partition mismatch: gk={}, rd={}, union={}",
                gk_keys.len(),
                rd_keys.len(),
                combined.len()
            ));
        }

        let deadline3 = Instant::now() + Duration::from_secs(20);
        while gk.assignments().count() < partitions as usize && Instant::now() < deadline3 {
            let _ = gk.poll().await.map_err(|e| format!("gk takeover poll: {e}"))?;
        }
        if gk.assignments().count() != partitions as usize {
            return Err(format!(
                "mixed group ({assignor_name}): glommio did not take over all 6 partitions after librdkafka left: {:?}",
                gk.assignments().collect::<Vec<_>>()
            ));
        }

        let batch2: Vec<OracleWrite> = (60..72)
            .map(|i| OracleWrite {
                partition: Some(i % partitions),
                key: Some(format!("mix-{i:03}").into_bytes()),
                value: Some(format!("val-{i:03}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        oracle_produce_batch(cfg, &topic, "none", None, &batch2)?;

        let mut post_keys = BTreeSet::new();
        let deadline4 = Instant::now() + Duration::from_secs(12);
        while post_keys.len() < 12 && Instant::now() < deadline4 {
            for g in gk.poll().await.map_err(|e| format!("gk post-takeover poll: {e}"))? {
                for r in g.iter() {
                    post_keys.insert(String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned());
                }
            }
        }
        let _ = gk.unsubscribe().await;
        if post_keys.len() != 12 {
            return Err(format!(
                "mixed group ({assignor_name}): post-takeover glommio saw {}/12 new records (got {post_keys:?})",
                post_keys.len()
            ));
        }

        Ok(format!(
            "{assignor_name}(gk={:?}+rd={:?}, 60/60 disjoint + 12/12 handoff)",
            gk_set, rd_set
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic]).await;
    res
}

async fn suite_12_mixed_group_oracle<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let range_res = match run_mixed_group_for_assignor(cfg, transport.clone(), "range", false).await
    {
        Ok(s) => s,
        Err(e) => return SuiteOutcome::Fail(e),
    };
    let sticky_res =
        match run_mixed_group_for_assignor(cfg, transport, "cooperative-sticky", true).await {
            Ok(s) => s,
            Err(e) => return SuiteOutcome::Fail(e),
        };
    SuiteOutcome::Pass(format!("{range_res}; {sticky_res}"))
}

async fn suite_13_chaos_fragmentation<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    if cfg.skip_chaos {
        return SuiteOutcome::Skip(String::from("skipped via --skip-chaos"));
    }
    let bind_addr = cfg.chaos_listen.as_deref().unwrap_or("127.0.0.1:0");
    let upstream = cfg
        .chaos_upstream
        .clone()
        .unwrap_or_else(|| cfg.brokers[0].clone());
    let proxy = match ChaosProxy::start(
        bind_addr,
        upstream,
        ProxyMode::Fragment {
            max_chunk: 7,
            chunk_delay: Duration::ZERO,
        },
        !cfg.security.uses_tls(),
    ) {
        Ok(p) => p,
        Err(e) => return SuiteOutcome::Fail(format!("start chaos proxy: {e}")),
    };

    let topic = unique_name("frag");
    let mut direct_admin =
        match connect_admin(transport.clone(), &cfg.brokers, "gkh-c13-adm", cfg.credentials()).await {
            Ok(a) => a,
            Err(e) => return SuiteOutcome::Fail(e),
        };
    if let Err(e) = create_topic_wait(&mut direct_admin, &topic, 1).await {
        return SuiteOutcome::Fail(e);
    }

    let proxy_addr = if cfg.security.uses_tls() {
        format!("localhost:{}", proxy.local_port())
    } else {
        proxy.addr_string()
    };
    let proxy_brokers = vec![proxy_addr];
    let res = async {
        let mut prod = build_producer(
            transport.clone(),
            &proxy_brokers,
            "gkh-c13-prod",
            cfg.credentials(),
            CompressionCodec::Zstd,
            Partitioner::Crc32,
            None,
        )
        .await?;
        let recs: Vec<ProducerRecord> = (0..25)
            .map(|i| {
                ProducerRecord::new(
                    Some(Bytes::from(format!("frag-k-{i}"))),
                    Some(Bytes::from(format!("frag-v-{i}-{}", "X".repeat(64)))),
                )
            })
            .collect();
        prod.send(&topic, 0, &recs)
            .await
            .map_err(|e| format!("fragmented send: {e}"))?;

        let mut cons = build_consumer(
            transport.clone(),
            &proxy_brokers,
            "gkh-c13-cons",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        cons.assign(&topic, 0, EARLIEST)
            .await
            .map_err(|e| format!("fragmented assign: {e}"))?;

        let mut count = 0usize;
        let deadline = Instant::now() + Duration::from_secs(15);
        while count < 25 && Instant::now() < deadline {
            for g in cons.poll().await.map_err(|e| format!("fragmented poll: {e}"))? {
                count += g.len();
            }
        }
        if count != 25 {
            return Err(format!("fragmented consumer read {count}/25 records"));
        }

        let stats = proxy.stats();
        let api_keys: BTreeSet<i16> = stats.kafka_requests.keys().map(|(k, _)| *k).collect();
        Ok::<String, String>(format!(
            "25/25 Zstd records over 7-byte TCP chunks (conns={}, rx={}B, sniffed_apis={api_keys:?})",
            stats.connections_accepted, stats.broker_to_client_bytes
        ))
    }
    .await;

    let _ = direct_admin.delete_topics(&[topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_14_chaos_tcp_reset<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    if cfg.skip_chaos {
        return SuiteOutcome::Skip(String::from("skipped via --skip-chaos"));
    }
    let bind_addr = cfg.chaos_listen.as_deref().unwrap_or("127.0.0.1:0");
    let upstream = cfg
        .chaos_upstream
        .clone()
        .unwrap_or_else(|| cfg.brokers[0].clone());
    let proxy = match ChaosProxy::start(
        bind_addr,
        upstream,
        ProxyMode::Passthrough,
        !cfg.security.uses_tls(),
    ) {
        Ok(p) => p,
        Err(e) => return SuiteOutcome::Fail(format!("start drop proxy: {e}")),
    };

    let topic = unique_name("drop");
    let mut direct_admin =
        match connect_admin(transport.clone(), &cfg.brokers, "gkh-c14-adm", cfg.credentials()).await {
            Ok(a) => a,
            Err(e) => return SuiteOutcome::Fail(e),
        };
    if let Err(e) = create_topic_wait(&mut direct_admin, &topic, 1).await {
        return SuiteOutcome::Fail(e);
    }

    let proxy_addr = if cfg.security.uses_tls() {
        format!("localhost:{}", proxy.local_port())
    } else {
        proxy.addr_string()
    };
    let proxy_brokers = vec![proxy_addr];
    let res = async {
        let mut prod = build_producer(
            transport.clone(),
            &proxy_brokers,
            "gkh-c14-prod",
            cfg.credentials(),
            CompressionCodec::None,
            Partitioner::Crc32,
            None,
        )
        .await?;

        for i in 0..20usize {
            if i == 5 {
                proxy.arm_drop_after_more_writes(2);
            }
            prod.send(
                &topic,
                0,
                &[ProducerRecord::new(
                    Some(Bytes::from(format!("drop-{i:02}"))),
                    Some(Bytes::from(format!("payload-{i:02}"))),
                )],
            )
            .await
            .map_err(|e| format!("send({i}) after mid-flight TCP drop failed: {e}"))?;
        }

        let stats = proxy.stats();
        if stats.drops_injected != 1 {
            return Err(format!(
                "expected 1 injected mid-flight TCP drop, got {}",
                stats.drops_injected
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
        let expected: Vec<String> = (0..20).map(|i| format!("payload-{i:02}")).collect();
        if vals != expected {
            return Err(format!(
                "mid-flight drop left missing/duplicate records: got len={}, expected 20",
                vals.len()
            ));
        }

        Ok::<String, String>(format!(
            "20/20 exact idempotent records (0 dup, 0 lost) across {} injected mid-flight TCP drop(s) (conns={})",
            stats.drops_injected, stats.connections_accepted
        ))
    }
    .await;

    let _ = direct_admin.delete_topics(&[topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_15_multi_core_isolation(cfg: &HarnessConfig) -> SuiteOutcome {
    let topic = unique_name("multicore");
    let res = if cfg.security.uses_tls() {
        let tls = match cfg.build_glommio_tls() {
            Ok(t) => t,
            Err(e) => return SuiteOutcome::Fail(e),
        };
        run_multi_core_inner(cfg, tls, &topic).await
    } else {
        run_multi_core_inner(cfg, Glommio, &topic).await
    };
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn run_multi_core_inner<T: Transport + Clone + Send + Sync>(
    cfg: &HarnessConfig,
    transport: T,
    topic: &str,
) -> Result<String, String> {
    let mut admin = connect_admin(transport.clone(), &cfg.brokers, "gkh-m15-adm", cfg.credentials()).await?;
    create_topic_wait(&mut admin, topic, 2).await?;

    let cfg_arc = Arc::new(cfg.clone());
    let topic_arc = Arc::new(topic.to_owned());
    let next_part = Arc::new(std::sync::atomic::AtomicI32::new(0));
    let pool_res = std::thread::spawn(move || {
        let handles = LocalExecutorPoolBuilder::new(PoolPlacement::Unbound(2))
            .on_all_shards(move || {
                let cfg = Arc::clone(&cfg_arc);
                let topic = Arc::clone(&topic_arc);
                let part = next_part.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let t = transport.clone();
                async move {
                    let mut prod = build_producer(
                        t.clone(),
                        &cfg.brokers,
                        &format!("gkh-m15-p-{part}"),
                        cfg.credentials(),
                        CompressionCodec::Lz4,
                        Partitioner::Crc32,
                        None,
                    )
                    .await?;
                    let recs: Vec<ProducerRecord> = (0..25)
                        .map(|i| {
                            ProducerRecord::new(
                                Some(Bytes::from(format!("s{part}-{i}"))),
                                Some(Bytes::from(format!("v{part}-{i}"))),
                            )
                        })
                        .collect();
                    prod.send(&topic, part, &recs)
                        .await
                        .map_err(|e| format!("shard {part} send: {e}"))?;

                    let mut cons = build_consumer(
                        t,
                        &cfg.brokers,
                        &format!("gkh-m15-c-{part}"),
                        cfg.credentials(),
                        IsolationLevel::ReadUncommitted,
                    )
                    .await?;
                    cons.assign(&topic, part, EARLIEST)
                        .await
                        .map_err(|e| format!("shard {part} assign: {e}"))?;
                    let mut count = 0usize;
                    let deadline = Instant::now() + Duration::from_secs(12);
                    while count < 25 && Instant::now() < deadline {
                        for g in cons.poll().await.map_err(|e| format!("shard {part} poll: {e}"))? {
                            count += g.len();
                        }
                    }
                    if count != 25 {
                        return Err(format!("shard {part} read {count}/25"));
                    }
                    Ok::<usize, String>(count)
                }
            })
            .map_err(|e| format!("spawn 2-shard pool: {e}"))?;

        let mut total = 0usize;
        for h in handles.join_all() {
            let inner = h.map_err(|e| format!("shard panic: {e}"))??;
            total += inner;
        }
        Ok::<usize, String>(total)
    })
    .join()
    .map_err(|_| String::from("pool helper thread panicked"))?;

    let _ = admin.delete_topics(&[topic.to_owned()]).await;
    let total = pool_res?;
    Ok(format!(
        "2 independent Glommio io_uring cores produced & consumed {total}/50 records cleanly"
    ))
}

async fn suite_16_security_negatives(cfg: &HarnessConfig) -> SuiteOutcome {
    let mut checked = Vec::new();

    if cfg.security.uses_tls() {
        let wrong_tls = GlommioTls::with_roots(RootCertStore::empty());
        let err = Admin::connect_with_credentials(
            wrong_tls,
            &cfg.brokers,
            "gkh-bad-ca",
            cfg.credentials(),
        )
        .await;
        if err.is_ok() {
            return SuiteOutcome::Fail(String::from(
                "GlommioTls with empty root store unexpectedly accepted server certificate",
            ));
        }
        checked.push("empty-CA rejected");
    }

    if let Some(mech) = cfg.sasl_mechanism {
        let bad_creds = match mech {
            glommio_kafka::SaslMechanism::Plain => Credentials::plain("wrong-user", "wrong-pass"),
            glommio_kafka::SaslMechanism::ScramSha256 => {
                Credentials::scram_sha256("wrong-user", "wrong-pass")
            }
            glommio_kafka::SaslMechanism::ScramSha512 => {
                Credentials::scram_sha512("wrong-user", "wrong-pass")
            }
            glommio_kafka::SaslMechanism::OAuthBearer => {
                Credentials::oauthbearer(crate::config::encode_unsecured_jwt(
                    "oauthuser",
                    "kafka",
                    1,
                    2,
                ))
            }
            glommio_kafka::SaslMechanism::Gssapi => {
                Credentials::plain("wrong-user", "wrong-pass")
            }
        };
        let bad_res = if cfg.security.uses_tls() {
            let tls = match cfg.build_glommio_tls() {
                Ok(t) => t,
                Err(e) => return SuiteOutcome::Fail(e),
            };
            Admin::connect_with_credentials(tls, &cfg.brokers, "gkh-bad-sasl", Some(bad_creds))
                .await
                .err()
        } else {
            Admin::connect_with_credentials(Glommio, &cfg.brokers, "gkh-bad-sasl", Some(bad_creds))
                .await
                .err()
        };
        match bad_res {
            Some(Error::Sasl(_) | Error::Broker { .. } | Error::Io(_)) => {
                checked.push("bad SASL creds rejected");
            }
            other => {
                return SuiteOutcome::Fail(format!(
                    "bad SASL credentials expected auth error, got {other:?}"
                ));
            }
        }
    }

    let plain_on_cleartext = Admin::connect_with_credentials(
        Glommio,
        &cfg.brokers,
        "gkh-plain-cleartext",
        Some(Credentials::plain("alice", "secret")),
    )
    .await;
    if !matches!(plain_on_cleartext, Err(Error::Sasl(_))) {
        return SuiteOutcome::Fail(format!(
            "SASL/PLAIN on plaintext Glommio must fail with Error::Sasl, got {:?}",
            plain_on_cleartext.err()
        ));
    }
    checked.push("PLAIN-on-plaintext refused");

    let oauth_on_cleartext = Admin::connect_with_credentials(
        Glommio,
        &cfg.brokers,
        "gkh-oauth-cleartext",
        Some(Credentials::oauthbearer(crate::config::encode_unsecured_jwt(
            "oauthuser",
            "kafka",
            1,
            u64::from(u32::MAX),
        ))),
    )
    .await;
    if !matches!(oauth_on_cleartext, Err(Error::Sasl(_))) {
        return SuiteOutcome::Fail(format!(
            "SASL/OAUTHBEARER on plaintext Glommio must fail with Error::Sasl, got {:?}",
            oauth_on_cleartext.err()
        ));
    }
    checked.push("OAUTHBEARER-on-plaintext refused");

    let aws_msk_on_cleartext = Admin::connect_with_credentials(
        Glommio,
        &cfg.brokers,
        "gkh-mskiam-cleartext",
        Some(Credentials::aws_msk_iam(
            MskIamConfig::new("us-east-1"),
            AwsCredentials::new("AKIAEXAMPLEKEYID", "example-secret-key"),
        )),
    )
    .await;
    if !matches!(aws_msk_on_cleartext, Err(Error::Sasl(_))) {
        return SuiteOutcome::Fail(format!(
            "AWS_MSK_IAM on plaintext Glommio must fail with Error::Sasl, got {:?}",
            aws_msk_on_cleartext.err()
        ));
    }
    checked.push("AWS_MSK_IAM-on-plaintext refused");

    if cfg.sasl_mechanism == Some(glommio_kafka::SaslMechanism::OAuthBearer) && cfg.security.uses_tls() {
        let tls = match cfg.build_glommio_tls() {
            Ok(t) => t,
            Err(e) => return SuiteOutcome::Fail(e),
        };
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let wrong_scope = Credentials::oauthbearer(crate::config::encode_unsecured_jwt(
            "oauthuser",
            "wrong-scope",
            now,
            now + 300,
        ));
        let err = Admin::connect_with_credentials(
            tls.clone(),
            &cfg.brokers,
            "gkh-oauth-wrong-scope",
            Some(wrong_scope),
        )
        .await
        .err();
        match err {
            Some(Error::Sasl(msg)) if msg.contains("insufficient_scope") || msg.contains("rejected") => {
                checked.push("OAUTHBEARER wrong-scope RFC 7628 JSON rejected");
            }
            other => {
                return SuiteOutcome::Fail(format!(
                    "OAUTHBEARER wrong-scope expected Error::Sasl RFC 7628 challenge rejection, got {other:?}"
                ));
            }
        }

        let msk_err = Admin::connect_with_credentials(
            tls.clone(),
            &cfg.brokers,
            "gkh-mskiam-tls-wire",
            Some(Credentials::aws_msk_iam(
                MskIamConfig::new("us-east-1"),
                AwsCredentials::new("AKIAEXAMPLEKEYID", "example-secret-key"),
            )),
        )
        .await
        .err();
        match msk_err {
            Some(Error::Sasl(_)) => {
                checked.push("AWS_MSK_IAM SigV4 live TLS framing verified");
            }
            other => {
                return SuiteOutcome::Fail(format!(
                    "AWS_MSK_IAM over live OAUTHBEARER TLS expected Error::Sasl rejection from non-MSK broker, got {other:?}"
                ));
            }
        }

        if let (Some(ca_path), Some(cert_path), Some(key_path)) = (
            cfg.tls_ca.as_deref(),
            cfg.oidc_server_cert.as_deref(),
            cfg.oidc_server_key.as_deref(),
        ) {
            let ca_pem = match std::fs::read(ca_path) {
                Ok(b) => b,
                Err(e) => return SuiteOutcome::Fail(format!("read CA PEM for OIDC: {e}")),
            };
            let idp = match LoopbackOidcServer::start(cert_path, key_path) {
                Ok(s) => s,
                Err(e) => return SuiteOutcome::Fail(e),
            };
            let endpoint = format!("https://127.0.0.1:{}/oauth/token", idp.port());
            let oidc_cfg = OidcConfig::new(endpoint, "kafka-client", "kafka-secret")
                .with_scope("kafka")
                .with_ca_pem(ca_pem.clone())
                .with_refresh_ratio_percent(25)
                .with_min_refresh_interval(Duration::from_millis(250));
            let source = match OidcTokenSource::connect(oidc_cfg).await {
                Ok(s) => s,
                Err(e) => {
                    return SuiteOutcome::Fail(format!(
                        "OidcTokenSource::connect against live HTTPS IdP failed: {e}"
                    ));
                }
            };
            let guard = source.spawn_refresh_loop();
            let mut adm1 = match Admin::connect_with_credentials(
                tls.clone(),
                &cfg.brokers,
                "gkh-oidc-live-1",
                Some(source.credentials()),
            )
            .await
            {
                Ok(a) => a,
                Err(e) => {
                    guard.stop().await;
                    return SuiteOutcome::Fail(format!(
                        "Kafka auth with live OIDC token #1 failed: {e}"
                    ));
                }
            };
            if let Err(e) = adm1.describe_cluster().await {
                guard.stop().await;
                return SuiteOutcome::Fail(format!("describe_cluster with OIDC token #1: {e}"));
            }
            drop(adm1);

            let deadline = Instant::now() + Duration::from_secs(6);
            while source.token_fetches() < 2 && Instant::now() < deadline {
                glommio::timer::sleep(Duration::from_millis(50)).await;
            }
            if source.token_fetches() < 2 {
                guard.stop().await;
                return SuiteOutcome::Fail(format!(
                    "OidcTokenSource background refresh did not rotate token (fetches={})",
                    source.token_fetches()
                ));
            }
            let mut adm2 = match Admin::connect_with_credentials(
                tls.clone(),
                &cfg.brokers,
                "gkh-oidc-live-2",
                Some(source.credentials()),
            )
            .await
            {
                Ok(a) => a,
                Err(e) => {
                    guard.stop().await;
                    return SuiteOutcome::Fail(format!(
                        "Kafka auth with rotated live OIDC token #2 failed: {e}"
                    ));
                }
            };
            if let Err(e) = adm2.describe_cluster().await {
                guard.stop().await;
                return SuiteOutcome::Fail(format!("describe_cluster with OIDC token #2: {e}"));
            }
            guard.stop().await;

            let aws_cfg = AwsMskIamConfig::new(
                MskIamConfig::new("us-east-1"),
                AwsCredentialsBackend::ContainerFull {
                    full_uri: format!("https://127.0.0.1:{}/aws/v1/credentials", idp.port()),
                    auth_token_file: None,
                    auth_token: Some(String::from("Bearer pod-id-live-tok")),
                },
            )
            .with_ca_pem(ca_pem);
            let aws_source = match AwsMskIamSource::connect(aws_cfg).await {
                Ok(s) => s,
                Err(e) => {
                    return SuiteOutcome::Fail(format!(
                        "AwsMskIamSource::connect against live HTTPS Pod Identity endpoint failed: {e}"
                    ));
                }
            };
            let aws_wire_err = Admin::connect_with_credentials(
                tls,
                &cfg.brokers,
                "gkh-aws-source-live",
                Some(aws_source.credentials()),
            )
            .await
            .err();
            if !matches!(aws_wire_err, Some(Error::Sasl(_))) {
                return SuiteOutcome::Fail(format!(
                    "AwsMskIamSource live TLS OAUTHBEARER check expected Error::Sasl, got {aws_wire_err:?}"
                ));
            }

            drop(idp);
            checked.push("live HTTPS OIDC + AWS Pod Identity client_credentials/rotation verified");
        }
    }

    SuiteOutcome::Pass(checked.join(", "))
}

struct LoopbackOidcServer {
    port: u16,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl LoopbackOidcServer {
    fn start(cert_path: &Path, key_path: &Path) -> Result<Self, String> {
        let cert_bytes = std::fs::read(cert_path)
            .map_err(|e| format!("read OIDC server cert `{}`: {e}", cert_path.display()))?;
        let mut chain = Vec::new();
        for item in CertificateDer::pem_slice_iter(&cert_bytes) {
            chain.push(item.map_err(|e| format!("parse OIDC server cert PEM: {e}"))?);
        }
        let key_bytes = std::fs::read(key_path)
            .map_err(|e| format!("read OIDC server key `{}`: {e}", key_path.display()))?;
        let key = PrivateKeyDer::from_pem_slice(&key_bytes)
            .map_err(|e| format!("parse OIDC server key PEM: {e}"))?;

        let provider = Arc::new(glommio_kafka::tls::rustls::crypto::aws_lc_rs::default_provider());
        let mut server_cfg = RustlsServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| format!("OIDC TLS versions: {e}"))?
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .map_err(|e| format!("OIDC server single cert: {e}"))?;
        server_cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
        let server_cfg = Arc::new(server_cfg);

        let listener = TcpListener::bind("127.0.0.1:0")
            .map_err(|e| format!("bind loopback OIDC listener: {e}"))?;
        let port = listener
            .local_addr()
            .map_err(|e| format!("OIDC listener local_addr: {e}"))?
            .port();
        listener
            .set_nonblocking(true)
            .map_err(|e| format!("OIDC listener set_nonblocking: {e}"))?;

        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let issued = Arc::new(AtomicUsize::new(0));
        let handle = std::thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((tcp, _)) => {
                        let _ = tcp.set_nonblocking(false);
                        let _ = tcp.set_read_timeout(Some(Duration::from_secs(5)));
                        let _ = tcp.set_write_timeout(Some(Duration::from_secs(5)));
                        let Ok(conn) = ServerConnection::new(Arc::clone(&server_cfg)) else {
                            continue;
                        };
                        let mut tls = StreamOwned::new(conn, tcp);
                        handle_oidc_http_request(&mut tls, &issued);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
        });

        Ok(Self {
            port,
            stop,
            handle: Some(handle),
        })
    }

    const fn port(&self) -> u16 {
        self.port
    }
}

impl Drop for LoopbackOidcServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn handle_oidc_http_request(
    tls: &mut StreamOwned<ServerConnection, std::net::TcpStream>,
    issued: &AtomicUsize,
) {
    let mut buf = Vec::with_capacity(2048);
    let mut chunk = [0u8; 1024];
    let mut header_end = None;
    while header_end.is_none() && buf.len() < 16_384 {
        let Ok(n) = tls.read(&mut chunk) else {
            return;
        };
        if n == 0 {
            return;
        }
        buf.extend_from_slice(&chunk[..n]);
        header_end = buf.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
    }
    let Some(hdr_end) = header_end else {
        return;
    };

    let headers_str = String::from_utf8_lossy(&buf[..hdr_end]).into_owned();
    let content_len = headers_str
        .lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            if k.trim().eq_ignore_ascii_case("content-length") {
                v.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0)
        .min(65_536);

    while buf.len() < hdr_end + content_len {
        let Ok(n) = tls.read(&mut chunk) else {
            return;
        };
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }

    let req_line = headers_str.lines().next().unwrap_or("");
    let has_basic = headers_str
        .lines()
        .any(|l| l.to_ascii_lowercase().starts_with("authorization: basic "));
    let body = String::from_utf8_lossy(&buf[hdr_end..buf.len().min(hdr_end + content_len)]);

    let (status, json) = if req_line.starts_with("POST /oauth/token ")
        && has_basic
        && body.contains("grant_type=client_credentials")
        && body.contains("scope=kafka")
    {
        let seq = issued.fetch_add(1, Ordering::SeqCst) + 1;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let jwt = crate::config::encode_unsecured_jwt(
            &format!("oidc-live-{seq}"),
            "kafka",
            now,
            now + 120,
        );
        (
            "200 OK",
            format!(r#"{{"access_token":"{jwt}","token_type":"Bearer","expires_in":2}}"#),
        )
    } else if req_line.starts_with("GET /aws/v1/credentials ")
        && headers_str
            .lines()
            .any(|l| l.eq_ignore_ascii_case("authorization: bearer pod-id-live-tok"))
    {
        let seq = issued.fetch_add(1, Ordering::SeqCst) + 1;
        (
            "200 OK",
            format!(
                r#"{{"AccessKeyId":"ASIALIVE{seq}","SecretAccessKey":"live-secret-{seq}","Token":"live-sts-{seq}","Expiration":"2099-01-01T00:00:00Z"}}"#
            ),
        )
    } else {
        ("400 Bad Request", String::from(r#"{"error":"invalid_request"}"#))
    };

    let resp = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{json}",
        json.len()
    );
    let _ = tls.write_all(resp.as_bytes());
    let _ = tls.flush();
    tls.conn.send_close_notify();
    let _ = tls.flush();
}
