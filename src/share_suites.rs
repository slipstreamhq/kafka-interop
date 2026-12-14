//! Live Apache Kafka 4.1+ KIP-932 Share Groups (Queues for Kafka) interop suites (`36..=37`):
//! point-to-point competing-consumer fan-out on a 1-partition topic with concurrent in-flight
//! acquisitions, plus explicit `Accept`, `Release` (redelivery with incremented `delivery_count`),
//! `Reject` (poison-pill archival), and implicit-ack `close()` verification.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use barnabas_client::{Admin, Producer, ShareConsumer};
use bytes::Bytes;
use glommio_kafka::{AcknowledgeType, Credentials, NewTopic, ProducerRecord, Transport};

use crate::{config::HarnessConfig, suites::SuiteOutcome};

fn unique_name(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("gkh932-{prefix}-{nanos}")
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

async fn build_share_consumer<T: Transport + Clone>(
    transport: T,
    cfg: &HarnessConfig,
    client_id: &str,
    group_id: &str,
    topic: &str,
    max_records: i32,
    explicit_ack: bool,
) -> Result<ShareConsumer<T>, String> {
    let mut b = ShareConsumer::builder(transport)
        .bootstrap(cfg.brokers.clone())
        .client_id(client_id)
        .group_id(group_id)
        .max_wait(Duration::from_millis(200))
        .max_records(max_records)
        .batch_size(max_records)
        .explicit_acknowledgement(explicit_ack)
        .subscribe([topic.to_owned()]);
    if let Some(c) = cfg.credentials() {
        b = b.credentials(c);
    }
    b.build()
        .await
        .map_err(|e| format!("ShareConsumer::build({client_id}): {e}"))
}

async fn wait_joined_and_initialized<T: Transport + Clone>(
    consumer: &mut ShareConsumer<T>,
    label: &str,
) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        let _ = consumer
            .poll()
            .await
            .map_err(|e| format!("{label} initial poll: {e}"))?;
        if consumer.assignments().count() == 1 {
            let _ = consumer
                .poll()
                .await
                .map_err(|e| format!("{label} share-partition init poll: {e}"))?;
            return Ok(());
        }
        glommio::timer::sleep(Duration::from_millis(100)).await;
    }
    Err(format!("{label} did not receive share group assignment within 15s"))
}

async fn produce_queue_batches<T: Transport + Clone>(
    transport: T,
    cfg: &HarnessConfig,
    topic: &str,
    batches: &[Vec<ProducerRecord>],
) -> Result<(), String> {
    let mut pb = Producer::builder(transport)
        .bootstrap(cfg.brokers.clone())
        .client_id("share-suite-producer");
    if let Some(c) = cfg.credentials() {
        pb = pb.credentials(c);
    }
    let mut producer = pb.build().await.map_err(|e| format!("Producer::build: {e}"))?;
    for batch in batches {
        producer
            .send(topic, 0, batch)
            .await
            .map_err(|e| format!("Producer::send: {e}"))?;
        producer
            .flush()
            .await
            .map_err(|e| format!("Producer::flush: {e}"))?;
    }
    Ok(())
}

/// Runs all live Apache Kafka 4.1+ KIP-932 Share Group suites (`36..=37`).
pub async fn run_share_suites<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> Vec<(String, SuiteOutcome)> {
    let mut results = Vec::new();
    let should_run = |name: &str| {
        cfg.filter
            .as_deref()
            .is_none_or(|f| name.contains(f))
    };

    if should_run("36_kip932_competing_consumers_and_accept") {
        let name = "36_kip932_competing_consumers_and_accept";
        let start = Instant::now();
        let outcome = match suite_36_competing_consumers(cfg, transport.clone()).await {
            Ok(detail) => SuiteOutcome::Pass(detail),
            Err(err) => SuiteOutcome::Fail(err),
        };
        report(name, start, &outcome);
        results.push((name.to_owned(), outcome));
    }

    if should_run("37_kip932_release_redelivery_and_reject_poison_pill") {
        let name = "37_kip932_release_redelivery_and_reject_poison_pill";
        let start = Instant::now();
        let outcome = match suite_37_release_and_reject(cfg, transport).await {
            Ok(detail) => SuiteOutcome::Pass(detail),
            Err(err) => SuiteOutcome::Fail(err),
        };
        report(name, start, &outcome);
        results.push((name.to_owned(), outcome));
    }

    results
}

fn report(name: &str, start: Instant, outcome: &SuiteOutcome) {
    let ms = start.elapsed().as_millis();
    match outcome {
        SuiteOutcome::Pass(d) => println!("  [PASS] {name} ({ms} ms) - {d}"),
        SuiteOutcome::Skip(d) => println!("  [SKIP] {name} ({ms} ms) - {d}"),
        SuiteOutcome::Fail(e) => eprintln!("  [FAIL] {name} ({ms} ms) - {e}"),
    }
}

async fn suite_36_competing_consumers<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> Result<String, String> {
    let topic = unique_name("competing");
    let group = unique_name("sg-competing");
    let mut admin = connect_admin(transport.clone(), &cfg.brokers, "share36-admin", cfg.credentials()).await?;
    create_topic_wait(&mut admin, &topic, 1).await?;

    let mut c1 = build_share_consumer(
        transport.clone(),
        cfg,
        "share36-c1",
        &group,
        &topic,
        4,
        true,
    )
    .await?;
    let mut c2 = build_share_consumer(
        transport.clone(),
        cfg,
        "share36-c2",
        &group,
        &topic,
        4,
        true,
    )
    .await?;

    if !c1.supports_share_groups() || !c2.supports_share_groups() {
        return Err(String::from("broker does not advertise KIP-932 Share Group APIs"));
    }

    wait_joined_and_initialized(&mut c1, "c1").await?;
    wait_joined_and_initialized(&mut c2, "c2").await?;

    const TOTAL: usize = 20;
    let batches: Vec<Vec<ProducerRecord>> = (0..TOTAL)
        .map(|i| {
            ProducerRecord::new(
                Some(Bytes::from(format!("k-{i:02}"))),
                Some(Bytes::from(format!("v-{i:02}"))),
            )
            .with_header(Bytes::from_static(b"x-queue-seq"), Some(Bytes::from(i.to_string())))
        })
        .collect::<Vec<_>>()
        .chunks(2)
        .map(|chunk| chunk.to_vec())
        .collect();
    produce_queue_batches(transport.clone(), cfg, &topic, &batches).await?;

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut first_c1 = Vec::new();
    while first_c1.is_empty() && Instant::now() < deadline {
        first_c1 = c1.poll().await.map_err(|e| format!("c1 first poll: {e}"))?;
    }
    if first_c1.is_empty() {
        return Err(String::from("c1 did not acquire initial batch from 1-partition queue"));
    }

    let mut first_c2 = Vec::new();
    while first_c2.is_empty() && Instant::now() < deadline {
        first_c2 = c2.poll().await.map_err(|e| format!("c2 concurrent poll: {e}"))?;
    }
    if first_c2.is_empty() {
        return Err(String::from(
            "c2 failed to acquire concurrent disjoint batch while c1 held locks on partition 0",
        ));
    }

    let c1_initial_offsets: BTreeSet<i64> = first_c1.iter().map(|r| r.offset).collect();
    let c2_initial_offsets: BTreeSet<i64> = first_c2.iter().map(|r| r.offset).collect();
    if !c1_initial_offsets.is_disjoint(&c2_initial_offsets) {
        return Err(format!(
            "competing consumers acquired overlapping offsets: c1={c1_initial_offsets:?}, c2={c2_initial_offsets:?}"
        ));
    }

    let mut seen: BTreeMap<i64, usize> = BTreeMap::new();
    let mut c1_total = 0usize;
    let mut c2_total = 0usize;

    validate_and_ack_36(&topic, &mut c1, first_c1, &mut seen, &mut c1_total)?;
    validate_and_ack_36(&topic, &mut c2, first_c2, &mut seen, &mut c2_total)?;

    let drain_deadline = Instant::now() + Duration::from_secs(15);
    while seen.len() < TOTAL && Instant::now() < drain_deadline {
        let b1 = c1.poll().await.map_err(|e| format!("c1 poll: {e}"))?;
        validate_and_ack_36(&topic, &mut c1, b1, &mut seen, &mut c1_total)?;
        if seen.len() >= TOTAL {
            break;
        }
        let b2 = c2.poll().await.map_err(|e| format!("c2 poll: {e}"))?;
        validate_and_ack_36(&topic, &mut c2, b2, &mut seen, &mut c2_total)?;
    }

    let r1 = c1.commit_sync().await.map_err(|e| format!("c1 commit_sync: {e}"))?;
    let r2 = c2.commit_sync().await.map_err(|e| format!("c2 commit_sync: {e}"))?;
    if r1.values().any(|&code| code != 0) || r2.values().any(|&code| code != 0) {
        return Err(format!("non-zero ShareAcknowledge error codes: c1={r1:?}, c2={r2:?}"));
    }

    let duplicates: Vec<i64> = seen
        .iter()
        .filter(|&(_, count)| *count > 1)
        .map(|(&off, _)| off)
        .collect();
    if seen.len() != TOTAL || !duplicates.is_empty() {
        return Err(format!(
            "expected exact {TOTAL} unique records with 0 duplicates, got {} unique, dups={duplicates:?}",
            seen.len()
        ));
    }

    let extra1 = c1.poll().await.map_err(|e| format!("c1 post-drain poll: {e}"))?;
    let extra2 = c2.poll().await.map_err(|e| format!("c2 post-drain poll: {e}"))?;
    if !extra1.is_empty() || !extra2.is_empty() {
        return Err(format!(
            "expected empty queue after Accept, got c1={}, c2={}",
            extra1.len(),
            extra2.len()
        ));
    }

    c1.close().await.map_err(|e| format!("c1 close: {e}"))?;
    c2.close().await.map_err(|e| format!("c2 close: {e}"))?;

    Ok(format!(
        "1-partition queue fan-out: c1={c1_total}, c2={c2_total}, concurrent disjoint batches=({}, {}), total={TOTAL}/{TOTAL}, 0 dups, headers verified",
        c1_initial_offsets.len(),
        c2_initial_offsets.len()
    ))
}

fn validate_and_ack_36<T: Transport + Clone>(
    topic: &str,
    consumer: &mut ShareConsumer<T>,
    batch: Vec<glommio_kafka::ShareRecord>,
    seen: &mut BTreeMap<i64, usize>,
    counter: &mut usize,
) -> Result<(), String> {
    for rec in batch {
        if rec.topic != topic || rec.partition != 0 {
            return Err(format!(
                "unexpected record topic/partition: {}/{}",
                rec.topic, rec.partition
            ));
        }
        if rec.delivery_count != 1 {
            return Err(format!(
                "expected delivery_count=1 for offset {}, got {}",
                rec.offset, rec.delivery_count
            ));
        }
        let expected_idx = usize::try_from(rec.offset)
            .map_err(|_| format!("negative offset {}", rec.offset))?;
        let expected_key = format!("k-{expected_idx:02}");
        let expected_val = format!("v-{expected_idx:02}");
        if rec.key.as_deref() != Some(expected_key.as_bytes())
            || rec.value.as_deref() != Some(expected_val.as_bytes())
        {
            return Err(format!("payload mismatch at offset {}", rec.offset));
        }
        let expected_hdr = (
            Bytes::from_static(b"x-queue-seq"),
            Some(Bytes::from(expected_idx.to_string())),
        );
        if rec.headers != vec![expected_hdr] {
            return Err(format!(
                "KIP-82 header mismatch at offset {}: {:?}",
                rec.offset, rec.headers
            ));
        }
        *seen.entry(rec.offset).or_insert(0) += 1;
        *counter += 1;
        consumer.acknowledge(&rec.topic, rec.partition, rec.offset, AcknowledgeType::Accept);
    }
    Ok(())
}

async fn suite_37_release_and_reject<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> Result<String, String> {
    let topic = unique_name("ack-modes");
    let group = unique_name("sg-ack-modes");
    let mut admin = connect_admin(transport.clone(), &cfg.brokers, "share37-admin", cfg.credentials()).await?;
    create_topic_wait(&mut admin, &topic, 1).await?;

    let mut c1 = build_share_consumer(
        transport.clone(),
        cfg,
        "share37-c1",
        &group,
        &topic,
        10,
        true,
    )
    .await?;
    wait_joined_and_initialized(&mut c1, "c1").await?;

    produce_queue_batches(
        transport.clone(),
        cfg,
        &topic,
        &[vec![
            ProducerRecord::new(Some(Bytes::from_static(b"ok")), Some(Bytes::from_static(b"payload-ok"))),
            ProducerRecord::new(Some(Bytes::from_static(b"retry")), Some(Bytes::from_static(b"payload-retry"))),
            ProducerRecord::new(Some(Bytes::from_static(b"poison")), Some(Bytes::from_static(b"payload-poison"))),
        ]],
    )
    .await?;

    let mut acquired = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    while acquired.len() < 3 && Instant::now() < deadline {
        acquired.extend(c1.poll().await.map_err(|e| format!("c1 initial poll: {e}"))?);
    }
    if acquired.len() != 3 {
        return Err(format!("expected 3 acquired records, got {}", acquired.len()));
    }

    let mut retry_offset = None;
    for rec in &acquired {
        if rec.delivery_count != 1 {
            return Err(format!(
                "expected delivery_count=1 on initial acquire at offset {}, got {}",
                rec.offset, rec.delivery_count
            ));
        }
        match rec.key.as_deref() {
            Some(b"ok") => c1.acknowledge(&rec.topic, rec.partition, rec.offset, AcknowledgeType::Accept),
            Some(b"retry") => {
                retry_offset = Some(rec.offset);
                c1.acknowledge(&rec.topic, rec.partition, rec.offset, AcknowledgeType::Release);
            }
            Some(b"poison") => c1.acknowledge(&rec.topic, rec.partition, rec.offset, AcknowledgeType::Reject),
            other => return Err(format!("unexpected record key: {other:?}")),
        }
    }
    let retry_offset = retry_offset.ok_or_else(|| String::from("missing retry record"))?;

    let ack_res = c1.commit_sync().await.map_err(|e| format!("c1 commit_sync(Accept/Release/Reject): {e}"))?;
    if ack_res.is_empty() || ack_res.values().any(|&code| code != 0) {
        return Err(format!("explicit ShareAcknowledge failed: {ack_res:?}"));
    }

    let mut redelivered = Vec::new();
    let redeliver_deadline = Instant::now() + Duration::from_secs(15);
    while redelivered.is_empty() && Instant::now() < redeliver_deadline {
        redelivered = c1.poll().await.map_err(|e| format!("c1 redelivery poll: {e}"))?;
    }
    if redelivered.len() != 1 {
        return Err(format!(
            "expected ONLY 1 redelivered record (retry), got {}: {:?}",
            redelivered.len(),
            redelivered.iter().map(|r| (r.offset, r.delivery_count)).collect::<Vec<_>>()
        ));
    }
    let retry_rec = &redelivered[0];
    if retry_rec.offset != retry_offset
        || retry_rec.key.as_deref() != Some(b"retry")
        || retry_rec.delivery_count != 2
    {
        return Err(format!(
            "redelivered record mismatch: expected offset={retry_offset}, key=retry, delivery_count=2; got offset={}, key={:?}, delivery_count={}",
            retry_rec.offset, retry_rec.key, retry_rec.delivery_count
        ));
    }

    c1.acknowledge(&retry_rec.topic, retry_rec.partition, retry_rec.offset, AcknowledgeType::Accept);
    let final_ack = c1.commit_sync().await.map_err(|e| format!("c1 final Accept commit_sync: {e}"))?;
    if final_ack.is_empty() || final_ack.values().any(|&code| code != 0) {
        return Err(format!("final Accept ShareAcknowledge failed: {final_ack:?}"));
    }

    let after = c1.poll().await.map_err(|e| format!("c1 post-accept poll: {e}"))?;
    if !after.is_empty() {
        return Err(format!(
            "expected 0 records after Accept+Reject archival, got {}",
            after.len()
        ));
    }
    c1.close().await.map_err(|e| format!("c1 close: {e}"))?;

    let mut c_imp = build_share_consumer(
        transport.clone(),
        cfg,
        "share37-implicit",
        &group,
        &topic,
        10,
        false,
    )
    .await?;
    wait_joined_and_initialized(&mut c_imp, "c_imp").await?;
    produce_queue_batches(
        transport.clone(),
        cfg,
        &topic,
        &[vec![ProducerRecord::new(
            Some(Bytes::from_static(b"implicit")),
            Some(Bytes::from_static(b"payload-implicit")),
        )]],
    )
    .await?;

    let mut imp_recs = Vec::new();
    let imp_deadline = Instant::now() + Duration::from_secs(15);
    while imp_recs.is_empty() && Instant::now() < imp_deadline {
        imp_recs = c_imp.poll().await.map_err(|e| format!("c_imp poll: {e}"))?;
    }
    if imp_recs.len() != 1 || imp_recs[0].key.as_deref() != Some(b"implicit") {
        return Err(format!("implicit consumer expected `implicit` record, got {:?}", imp_recs));
    }
    c_imp.close().await.map_err(|e| format!("c_imp close: {e}"))?;

    let mut c_verify = build_share_consumer(
        transport,
        cfg,
        "share37-verify",
        &group,
        &topic,
        10,
        true,
    )
    .await?;
    wait_joined_and_initialized(&mut c_verify, "c_verify").await?;
    let leftover = c_verify.poll().await.map_err(|e| format!("c_verify poll: {e}"))?;
    c_verify.close().await.map_err(|e| format!("c_verify close: {e}"))?;
    if !leftover.is_empty() {
        return Err(format!(
            "expected 0 records after implicit-ack close(), got {}",
            leftover.len()
        ));
    }

    Ok(String::from(
        "Accept + Release(redelivered delivery_count=2) + Reject(archived) + implicit-ack close() OK",
    ))
}
