//! Live Apache Kafka 4.0+ KIP-848 next-generation consumer group suites (`28..=31`):
//! solo cooperative rebalance + live partition expansion, mixed `glommio-kafka` +
//! `librdkafka 2.12.1` (`group.protocol=consumer`) groups, KIP-848 static membership +
//! EOS `TxnOffsetCommit`, and `UNSUPPORTED_ASSIGNOR` + `rack_id` verification.

use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    rc::Rc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use barnabas_client::{Admin, Consumer, Producer};
use bytes::Bytes;
use glommio_kafka::{
    Credentials, EARLIEST, Error, IsolationLevel, NewTopic, RebalanceListener, TelemetryMetric,
    TelemetryPushOutcome, TelemetryReporter, TopicPartition, Transport,
};
use kafka_protocol::messages::PushTelemetryRequest;

use crate::{
    config::HarnessConfig,
    oracle::{OracleGroupMember, OracleWrite, oracle_produce_batch},
    suites::SuiteOutcome,
};

fn unique_name(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("gkh848-{prefix}-{nanos}")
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

async fn build_consumer<T: Transport + Clone>(
    transport: T,
    brokers: &[String],
    client_id: &str,
    creds: Option<Credentials>,
    instance_id: Option<&str>,
    rack_id: Option<&str>,
) -> Result<Consumer<T>, String> {
    let mut b = Consumer::builder(transport)
        .bootstrap(brokers.to_vec())
        .client_id(client_id)
        .isolation(IsolationLevel::ReadCommitted)
        .max_wait(Duration::from_millis(100));
    if let Some(c) = creds {
        b = b.credentials(c);
    }
    if let Some(id) = instance_id {
        b = b.group_instance_id(id);
    }
    if let Some(rack) = rack_id {
        b = b.rack_id(rack);
    }
    b.build()
        .await
        .map_err(|e| format!("Consumer::build({client_id}): {e}"))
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

#[derive(Clone, Debug, PartialEq, Eq)]
enum RebalEvent {
    Assigned(Vec<i32>),
    Revoked(Vec<i32>),
}

struct RecordingListener {
    events: Rc<RefCell<Vec<RebalEvent>>>,
}

impl RebalanceListener for RecordingListener {
    fn on_revoked(&mut self, partitions: &[TopicPartition]) {
        let mut ps: Vec<i32> = partitions.iter().map(|tp| tp.partition).collect();
        ps.sort_unstable();
        self.events.borrow_mut().push(RebalEvent::Revoked(ps));
    }

    fn on_assigned(&mut self, partitions: &[TopicPartition]) {
        let mut ps: Vec<i32> = partitions.iter().map(|tp| tp.partition).collect();
        ps.sort_unstable();
        self.events.borrow_mut().push(RebalEvent::Assigned(ps));
    }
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

/// Runs live Apache Kafka 4.0+ KIP-848 consumer group suites (`28..=31`).
pub async fn run_kip848_suites<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> Vec<(String, SuiteOutcome)> {
    let f = cfg.filter.as_deref();
    vec![
        run_one("28_kip848_solo_rebalance_and_expansion", f, || {
            suite_28_solo_rebalance_and_expansion(cfg, transport.clone())
        })
        .await,
        run_one("29_kip848_oracle_mixed_group_rdkafka", f, || {
            suite_29_mixed_group_rdkafka(cfg, transport.clone())
        })
        .await,
        run_one("30_kip848_static_membership_and_eos_kip447", f, || {
            suite_30_static_membership_and_eos(cfg, transport.clone())
        })
        .await,
        run_one("31_kip848_unsupported_assignor_and_rack_id", f, || {
            suite_31_unsupported_assignor_and_rack_id(cfg, transport.clone())
        })
        .await,
        run_one("34_kip714_client_telemetry_live", f, || {
            suite_34_kip714_client_telemetry_live(cfg, transport.clone())
        })
        .await,
    ]
}

async fn suite_28_solo_rebalance_and_expansion<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let topic = unique_name("solo");
    let group_id = unique_name("solog");
    let mut admin =
        match connect_admin(transport.clone(), &cfg.brokers, "gkh-28-adm", cfg.credentials()).await {
            Ok(a) => a,
            Err(e) => return SuiteOutcome::Fail(e),
        };
    if let Err(e) = create_topic_wait(&mut admin, &topic, 4).await {
        return SuiteOutcome::Fail(e);
    }

    let res = async {
        let mut c1 = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-28-c1",
            cfg.credentials(),
            None,
            None,
        )
        .await?;
        if !c1.supports_kip848() {
            return Err(String::from("broker did not advertise KIP-848 ConsumerGroupHeartbeat"));
        }
        let c1_events = Rc::new(RefCell::new(Vec::<RebalEvent>::new()));
        c1.set_rebalance_listener(Box::new(RecordingListener {
            events: Rc::clone(&c1_events),
        }));
        c1.subscribe_consumer_group(&group_id, vec![topic.clone()], Some(String::from("uniform")), EARLIEST)
            .await
            .map_err(|e| format!("c1 subscribe_consumer_group: {e}"))?;

        let mut c2 = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-28-c2",
            cfg.credentials(),
            None,
            None,
        )
        .await?;
        c2.subscribe_consumer_group(&group_id, vec![topic.clone()], Some(String::from("uniform")), EARLIEST)
            .await
            .map_err(|e| format!("c2 subscribe_consumer_group: {e}"))?;

        let c1_assigns = Rc::new(RefCell::new(BTreeSet::<i32>::new()));
        let c2_assigns = Rc::new(RefCell::new(BTreeSet::<i32>::new()));
        let c1_keys = Rc::new(RefCell::new(BTreeSet::<String>::new()));
        let c2_keys = Rc::new(RefCell::new(BTreeSet::<String>::new()));
        let stop_phase1 = Rc::new(Cell::new(false));
        let stop_c2 = Rc::new(Cell::new(false));

        let p1_stop = Rc::clone(&stop_phase1);
        let p1_a = Rc::clone(&c1_assigns);
        let p1_k = Rc::clone(&c1_keys);
        let t1 = glommio::spawn_local(async move {
            while !p1_stop.get() {
                for g in c1.poll().await.map_err(|e| format!("c1 poll: {e}"))? {
                    for r in g.iter() {
                        p1_k.borrow_mut().insert(
                            String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned(),
                        );
                    }
                }
                *p1_a.borrow_mut() = c1.assignments().map(|(_, p)| p).collect();
                glommio::timer::sleep(Duration::from_millis(25)).await;
            }
            Ok::<Consumer<T>, String>(c1)
        });

        let p2_stop = Rc::clone(&stop_c2);
        let p2_a = Rc::clone(&c2_assigns);
        let p2_k = Rc::clone(&c2_keys);
        let t2 = glommio::spawn_local(async move {
            while !p2_stop.get() {
                for g in c2.poll().await.map_err(|e| format!("c2 poll: {e}"))? {
                    for r in g.iter() {
                        p2_k.borrow_mut().insert(
                            String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned(),
                        );
                    }
                }
                *p2_a.borrow_mut() = c2.assignments().map(|(_, p)| p).collect();
                glommio::timer::sleep(Duration::from_millis(25)).await;
            }
            c2.commit().await.map_err(|e| format!("c2 commit: {e}"))?;
            c2.unsubscribe()
                .await
                .map_err(|e| format!("c2 unsubscribe: {e}"))?;
            Ok::<(), String>(())
        });

        let deadline1 = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline1 {
            let a1 = c1_assigns.borrow().clone();
            let a2 = c2_assigns.borrow().clone();
            let union: BTreeSet<i32> = a1.union(&a2).copied().collect();
            if a1.len() == 2 && a2.len() == 2 && a1.is_disjoint(&a2) && union.len() == 4 {
                break;
            }
            glommio::timer::sleep(Duration::from_millis(50)).await;
        }
        let split1 = (c1_assigns.borrow().clone(), c2_assigns.borrow().clone());
        if split1.0.len() != 2 || split1.1.len() != 2 || !split1.0.is_disjoint(&split1.1) {
            stop_phase1.set(true);
            stop_c2.set(true);
            let _ = t1.await;
            let _ = t2.await;
            return Err(format!("KIP-848 2-member split did not converge 2+2: {split1:?}"));
        }

        let batch1: Vec<OracleWrite> = (0..40)
            .map(|i| OracleWrite {
                partition: Some(i % 4),
                key: Some(format!("k848-{i:02}").into_bytes()),
                value: Some(format!("v848-{i:02}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        oracle_produce_batch(cfg, &topic, "none", None, &batch1)?;

        let deadline2 = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline2 {
            let k1 = c1_keys.borrow().len();
            let k2 = c2_keys.borrow().len();
            if k1 + k2 >= 40 {
                break;
            }
            glommio::timer::sleep(Duration::from_millis(50)).await;
        }
        let k1_set = c1_keys.borrow().clone();
        let k2_set = c2_keys.borrow().clone();
        let combined1: BTreeSet<String> = k1_set.union(&k2_set).cloned().collect();
        if combined1.len() != 40 || !k1_set.is_disjoint(&k2_set) {
            stop_phase1.set(true);
            stop_c2.set(true);
            let _ = t1.await;
            let _ = t2.await;
            return Err(format!(
                "KIP-848 initial consume mismatch: c1={}, c2={}, union={}",
                k1_set.len(),
                k2_set.len(),
                combined1.len()
            ));
        }

        admin
            .create_partitions(&topic, 6)
            .await
            .map_err(|e| format!("expand 4->6: {e}"))?;

        let deadline_exp = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline_exp {
            let a1 = c1_assigns.borrow().clone();
            let a2 = c2_assigns.borrow().clone();
            let union: BTreeSet<i32> = a1.union(&a2).copied().collect();
            if a1.len() == 3 && a2.len() == 3 && a1.is_disjoint(&a2) && union.len() == 6 {
                break;
            }
            glommio::timer::sleep(Duration::from_millis(50)).await;
        }
        let split_exp = (c1_assigns.borrow().clone(), c2_assigns.borrow().clone());
        if split_exp.0.len() != 3 || split_exp.1.len() != 3 || !split_exp.0.is_disjoint(&split_exp.1) {
            stop_phase1.set(true);
            stop_c2.set(true);
            let _ = t1.await;
            let _ = t2.await;
            return Err(format!(
                "KIP-848 live expansion 4->6 did not rebalance to 3+3: {split_exp:?}"
            ));
        }

        stop_c2.set(true);
        t2.await?;

        let deadline_takeover = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline_takeover {
            if c1_assigns.borrow().len() == 6 {
                break;
            }
            glommio::timer::sleep(Duration::from_millis(50)).await;
        }
        stop_phase1.set(true);
        let mut c1 = t1.await?;
        if c1.assignments().count() != 6 {
            let _ = c1.unsubscribe().await;
            return Err(format!(
                "c1 did not inherit all 6 partitions after c2 KIP-848 leave: {:?}",
                c1.assignments().collect::<Vec<_>>()
            ));
        }
        c1.commit().await.map_err(|e| format!("c1 commit: {e}"))?;

        let batch2: Vec<OracleWrite> = (40..52)
            .map(|i| OracleWrite {
                partition: Some(i % 6),
                key: Some(format!("k848-p2-{i:02}").into_bytes()),
                value: Some(format!("v848-p2-{i:02}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        oracle_produce_batch(cfg, &topic, "none", None, &batch2)?;

        let mut seen2 = BTreeSet::new();
        let deadline3 = Instant::now() + Duration::from_secs(12);
        while seen2.len() < 12 && Instant::now() < deadline3 {
            for g in c1.poll().await.map_err(|e| format!("c1 post-leave poll: {e}"))? {
                for r in g.iter() {
                    seen2.insert(String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned());
                }
            }
        }
        c1.unsubscribe()
            .await
            .map_err(|e| format!("c1 unsubscribe: {e}"))?;
        if seen2.len() != 12 {
            return Err(format!("c1 read {}/12 post-leave records", seen2.len()));
        }

        Ok::<String, String>(format!(
            "uniform 2+2 ({:?}+{:?}) -> live expand 4->6 (3+3) -> leave -> 6/6 inherited, 52/52 records, listener_events={}",
            split1.0,
            split1.1,
            c1_events.borrow().len()
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn run_mixed_kip848<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
    assignor: &str,
) -> Result<String, String> {
    let topic = unique_name(&format!("mix-{assignor}"));
    let group_id = unique_name(&format!("mixg-{assignor}"));
    let partitions = 6i32;

    let mut admin =
        connect_admin(transport.clone(), &cfg.brokers, "gkh-29-adm", cfg.credentials()).await?;
    create_topic_wait(&mut admin, &topic, partitions).await?;

    let res = async {
        let mut gk = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-29-glommio",
            cfg.credentials(),
            None,
            None,
        )
        .await?;
        gk.subscribe_consumer_group(&group_id, vec![topic.clone()], Some(assignor.to_owned()), EARLIEST)
            .await
            .map_err(|e| format!("gk subscribe_consumer_group({assignor}): {e}"))?;

        let rd = OracleGroupMember::spawn_kip848(cfg, &group_id, &topic, Some(assignor))?;

        let mut gk_set = BTreeSet::new();
        let mut rd_set = BTreeSet::new();
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            let _ = gk.poll().await.map_err(|e| format!("gk join poll: {e}"))?;
            gk_set = gk.assignments().map(|(_, p)| p).collect();
            let snap = rd.snapshot();
            if let Some(err) = snap.error {
                return Err(err);
            }
            rd_set = snap.assigned;
            let union: BTreeSet<i32> = gk_set.union(&rd_set).copied().collect();
            if gk_set.len() == 3
                && rd_set.len() == 3
                && gk_set.is_disjoint(&rd_set)
                && union.len() == partitions as usize
            {
                break;
            }
            glommio::timer::sleep(Duration::from_millis(50)).await;
        }
        let union: BTreeSet<i32> = gk_set.union(&rd_set).copied().collect();
        if gk_set.len() != 3 || rd_set.len() != 3 || !gk_set.is_disjoint(&rd_set) || union.len() != 6
        {
            return Err(format!(
                "KIP-848 mixed ({assignor}) failed 3+3 split: gk={gk_set:?}, rd={rd_set:?}"
            ));
        }

        let batch1: Vec<OracleWrite> = (0..60)
            .map(|i| OracleWrite {
                partition: Some(i % partitions),
                key: Some(format!("m848-{i:03}").into_bytes()),
                value: Some(format!("v848-{i:03}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        oracle_produce_batch(cfg, &topic, "none", None, &batch1)?;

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
                "KIP-848 mixed ({assignor}) record mismatch: gk={}, rd={}, union={}",
                gk_keys.len(),
                rd_keys.len(),
                combined.len()
            ));
        }

        let deadline3 = Instant::now() + Duration::from_secs(15);
        while gk.assignments().count() < partitions as usize && Instant::now() < deadline3 {
            let _ = gk.poll().await.map_err(|e| format!("gk takeover poll: {e}"))?;
            glommio::timer::sleep(Duration::from_millis(50)).await;
        }
        if gk.assignments().count() != partitions as usize {
            return Err(format!(
                "KIP-848 mixed ({assignor}): glommio did not take over 6/6 after librdkafka leave: {:?}",
                gk.assignments().collect::<Vec<_>>()
            ));
        }

        let batch2: Vec<OracleWrite> = (60..72)
            .map(|i| OracleWrite {
                partition: Some(i % partitions),
                key: Some(format!("m848-{i:03}").into_bytes()),
                value: Some(format!("v848-{i:03}").into_bytes()),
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
                "KIP-848 mixed ({assignor}): glommio saw {}/12 post-takeover records",
                post_keys.len()
            ));
        }

        Ok(format!(
            "{assignor}(gk={gk_set:?}+rd={rd_set:?}, 60/60 + 12/12 handoff)"
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic]).await;
    res
}

async fn suite_29_mixed_group_rdkafka<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let uniform = match run_mixed_kip848(cfg, transport.clone(), "uniform").await {
        Ok(s) => s,
        Err(e) => return SuiteOutcome::Fail(e),
    };
    let range = match run_mixed_kip848(cfg, transport, "range").await {
        Ok(s) => s,
        Err(e) => return SuiteOutcome::Fail(e),
    };
    SuiteOutcome::Pass(format!("{uniform}; {range}"))
}

async fn suite_30_static_membership_and_eos<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let topic = unique_name("static-eos");
    let group_id = unique_name("staticg");
    let instance_id = "kip848-static-w1";
    let partitions = 4i32;

    let mut admin =
        match connect_admin(transport.clone(), &cfg.brokers, "gkh-30-adm", cfg.credentials()).await {
            Ok(a) => a,
            Err(e) => return SuiteOutcome::Fail(e),
        };
    if let Err(e) = create_topic_wait(&mut admin, &topic, partitions).await {
        return SuiteOutcome::Fail(e);
    }

    let res = async {
        let batch1: Vec<OracleWrite> = (0..20)
            .map(|i| OracleWrite {
                partition: Some(i % partitions),
                key: Some(format!("s848-{i:02}").into_bytes()),
                value: Some(format!("v848-{i:02}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        oracle_produce_batch(cfg, &topic, "none", None, &batch1)?;

        let mut c1 = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-30-c1",
            cfg.credentials(),
            Some(instance_id),
            Some("rack-a"),
        )
        .await?;
        c1.subscribe_consumer_group(&group_id, vec![topic.clone()], Some(String::from("uniform")), EARLIEST)
            .await
            .map_err(|e| format!("c1 subscribe_consumer_group: {e}"))?;

        let mut seen1 = BTreeSet::new();
        let deadline1 = Instant::now() + Duration::from_secs(15);
        while (c1.assignments().count() < partitions as usize || seen1.len() < 20)
            && Instant::now() < deadline1
        {
            for g in c1.poll().await.map_err(|e| format!("c1 poll: {e}"))? {
                for r in g.iter() {
                    seen1.insert(String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned());
                }
            }
        }
        if seen1.len() != 20 {
            return Err(format!("c1 consumed {}/20 initial records", seen1.len()));
        }
        let meta1 = c1
            .group_metadata()
            .ok_or_else(|| String::from("c1 missing KIP-848 group_metadata"))?;
        if meta1.group_instance_id() != Some(instance_id) {
            return Err(format!(
                "c1 group_instance_id = {:?}, expected Some({instance_id:?})",
                meta1.group_instance_id()
            ));
        }

        let txn_id = unique_name("txn848");
        let mut pb = Producer::builder(transport.clone())
            .bootstrap(cfg.brokers.clone())
            .client_id("gkh-30-txp")
            .transactional_id(&txn_id);
        if let Some(c) = cfg.credentials() {
            pb = pb.credentials(c);
        }
        let mut txp = pb
            .build()
            .await
            .map_err(|e| format!("build txn producer: {e}"))?;
        txp.begin_transaction()
            .map_err(|e| format!("begin_transaction: {e}"))?;
        txp.send_offsets_to_transaction(&c1.positions(), &meta1)
            .await
            .map_err(|e| format!("KIP-848 TxnOffsetCommit v4: {e}"))?;
        txp.commit_transaction()
            .await
            .map_err(|e| format!("commit_transaction: {e}"))?;

        let mut c2 = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-30-c2-dup",
            cfg.credentials(),
            Some(instance_id),
            None,
        )
        .await?;
        c2.subscribe_consumer_group(&group_id, vec![topic.clone()], Some(String::from("uniform")), EARLIEST)
            .await
            .map_err(|e| format!("c2 subscribe_consumer_group: {e}"))?;
        let dup_outcome = c2.heartbeat().await;
        let conflict_detail = match dup_outcome {
            Err(Error::Broker { code: 111, .. }) => {
                c1.heartbeat()
                    .await
                    .map_err(|e| format!("c1 must stay healthy after c2 got 111: {e}"))?;
                String::from("duplicate static rejected with UNRELEASED_INSTANCE_ID(111)")
            }
            Ok(_) => {
                match c1.heartbeat().await {
                    Err(Error::Broker { code: 82 | 110 | 111, .. }) => {
                        let _ = c2.unsubscribe().await;
                        String::from("duplicate static replaced old instance cleanly")
                    }
                    other => {
                        return Err(format!(
                            "duplicate static joined without fencing c1: c1 heartbeat={other:?}"
                        ));
                    }
                }
            }
            Err(e) => {
                return Err(format!(
                    "duplicate static expected UNRELEASED_INSTANCE_ID(111) or takeover, got {e:?}"
                ));
            }
        };

        c1.unsubscribe()
            .await
            .map_err(|e| format!("c1 unsubscribe: {e}"))?;

        let batch2: Vec<OracleWrite> = (20..28)
            .map(|i| OracleWrite {
                partition: Some(i % partitions),
                key: Some(format!("s848-p2-{i:02}").into_bytes()),
                value: Some(format!("v848-p2-{i:02}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        oracle_produce_batch(cfg, &topic, "none", None, &batch2)?;

        let mut c3 = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-30-c3",
            cfg.credentials(),
            Some(instance_id),
            None,
        )
        .await?;
        c3.subscribe_consumer_group(&group_id, vec![topic.clone()], Some(String::from("uniform")), EARLIEST)
            .await
            .map_err(|e| format!("c3 subscribe_consumer_group: {e}"))?;

        let mut seen3 = BTreeSet::new();
        let deadline3 = Instant::now() + Duration::from_secs(12);
        while seen3.len() < 8 && Instant::now() < deadline3 {
            for g in c3.poll().await.map_err(|e| format!("c3 poll: {e}"))? {
                for r in g.iter() {
                    seen3.insert(String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned());
                }
            }
        }
        c3.unsubscribe()
            .await
            .map_err(|e| format!("c3 unsubscribe: {e}"))?;
        if seen3.len() != 8 || seen3.iter().any(|k| !k.starts_with("s848-p2-")) {
            return Err(format!(
                "c3 expected exact 8 post-EOS records via OffsetFetch v9, got {seen3:?}"
            ));
        }

        Ok::<String, String>(format!(
            "EOS TxnOffsetCommit v4 + OffsetFetch v9 exact (20+8 records); {conflict_detail}"
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_31_unsupported_assignor_and_rack_id<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let topic = unique_name("neg");
    let group_id = unique_name("negg");
    let mut admin =
        match connect_admin(transport.clone(), &cfg.brokers, "gkh-31-adm", cfg.credentials()).await {
            Ok(a) => a,
            Err(e) => return SuiteOutcome::Fail(e),
        };
    if let Err(e) = create_topic_wait(&mut admin, &topic, 2).await {
        return SuiteOutcome::Fail(e);
    }

    let res = async {
        let mut bad = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-31-bad",
            cfg.credentials(),
            None,
            None,
        )
        .await?;
        bad.subscribe_consumer_group(
            &group_id,
            vec![topic.clone()],
            Some(String::from("no-such-assignor-xyz")),
            EARLIEST,
        )
        .await
        .map_err(|e| format!("bad subscribe: {e}"))?;
        match bad.heartbeat().await {
            Err(Error::Broker { code: 112, .. }) => {}
            other => {
                return Err(format!(
                    "expected UNSUPPORTED_ASSIGNOR (112), got {other:?}"
                ));
            }
        }

        let mut good = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-31-rack",
            cfg.credentials(),
            None,
            Some("rack-az1"),
        )
        .await?;
        good.subscribe_consumer_group(&unique_name("rackg"), vec![topic.clone()], None, EARLIEST)
            .await
            .map_err(|e| format!("rack subscribe: {e}"))?;
        let deadline = Instant::now() + Duration::from_secs(10);
        while good.assignments().count() < 2 && Instant::now() < deadline {
            let _ = good.poll().await.map_err(|e| format!("rack poll: {e}"))?;
        }
        if good.assignments().count() != 2 {
            return Err(format!(
                "rack consumer expected 2 partitions, got {}",
                good.assignments().count()
            ));
        }
        good.unsubscribe()
            .await
            .map_err(|e| format!("rack unsubscribe: {e}"))?;

        Ok::<String, String>(String::from(
            "bogus assignor rejected with UNSUPPORTED_ASSIGNOR(112); default assignor + rack_id(rack-az1) assigned 2/2",
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_34_kip714_client_telemetry_live<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let mut admin =
        match connect_admin(transport, &cfg.brokers, "gkh-34-tel", cfg.credentials()).await {
            Ok(a) => a,
            Err(e) => return SuiteOutcome::Fail(e),
        };
    if !admin.cluster().supports_telemetry() {
        return SuiteOutcome::Fail(String::from(
            "Apache Kafka 4.0 did not advertise KIP-714 GetTelemetrySubscriptions / PushTelemetry",
        ));
    }

    let id1 = match admin.client_instance_id().await {
        Ok(id) => id,
        Err(e) => return SuiteOutcome::Fail(format!("client_instance_id #1: {e}")),
    };
    if id1.is_nil() {
        return SuiteOutcome::Fail(String::from("broker returned nil client_instance_id"));
    }
    let id2 = match admin.client_instance_id().await {
        Ok(id) => id,
        Err(e) => return SuiteOutcome::Fail(format!("client_instance_id #2: {e}")),
    };
    if id1 != id2 {
        return SuiteOutcome::Fail(format!("cached client_instance_id drifted: {id1} != {id2}"));
    }

    let mut reporter = TelemetryReporter::new("gkh-34-tel")
        .with_resource_attribute("service.name", "glommio-kafka-interop");
    let sub = match reporter.sync_subscription(admin.cluster()).await {
        Ok(s) => s,
        Err(e) => return SuiteOutcome::Fail(format!("sync_subscription: {e}")),
    };
    if sub.client_instance_id.is_nil() {
        return SuiteOutcome::Fail(String::from("TelemetrySubscription returned nil UUID"));
    }

    let mut raw_push = PushTelemetryRequest::default();
    raw_push.client_instance_id = id1;
    raw_push.subscription_id = sub.subscription_id.wrapping_add(12_345);
    raw_push.terminating = false;
    raw_push.compression_type = 0;
    raw_push.metrics = Bytes::from_static(&[0x0A, 0x00]);
    let raw_resp = match admin.cluster().push_telemetry(&raw_push).await {
        Ok(r) => r,
        Err(e) => return SuiteOutcome::Fail(format!("raw PushTelemetry wire RPC failed: {e}")),
    };
    if raw_resp.error_code != 117 {
        return SuiteOutcome::Fail(format!(
            "expected UNKNOWN_SUBSCRIPTION_ID(117) for bogus subscription_id, got {}",
            raw_resp.error_code
        ));
    }

    let sample = vec![
        TelemetryMetric::counter("org.apache.kafka.producer.record.send.total", 42.0)
            .with_unit("{record}")
            .with_attribute("topic", "orders"),
        TelemetryMetric::gauge("org.apache.kafka.consumer.records.lag.max", 0.0),
    ];
    let push_outcome = match reporter.push_if_due(admin.cluster(), &sample).await {
        Ok(o) => o,
        Err(e) => return SuiteOutcome::Fail(format!("push_if_due: {e}")),
    };
    let (codec, bytes_sent) = match push_outcome {
        TelemetryPushOutcome::Pushed {
            compression_type,
            bytes_sent,
        } => (compression_type, bytes_sent),
        other => {
            return SuiteOutcome::Fail(format!(
                "expected active KIP-714 Pushed outcome on Kafka 4.0, got {other:?}"
            ));
        }
    };

    let throttled = match reporter.push(admin.cluster(), &sample, false).await {
        Ok(o) => o,
        Err(e) => return SuiteOutcome::Fail(format!("immediate push throttle check: {e}")),
    };
    if !matches!(throttled, TelemetryPushOutcome::Throttled { .. }) {
        return SuiteOutcome::Fail(format!(
            "expected live Kafka 4.0 THROTTLING_QUOTA_EXCEEDED(89) on back-to-back push, got {throttled:?}"
        ));
    }

    let sample2 = vec![
        TelemetryMetric::counter("org.apache.kafka.producer.record.send.total", 88.0)
            .with_unit("{record}")
            .with_attribute("topic", "orders"),
        TelemetryMetric::gauge("org.apache.kafka.consumer.records.lag.max", 1.0),
    ];
    let term_outcome = match reporter.terminate(admin.cluster(), &sample2).await {
        Ok(o) => o,
        Err(e) => return SuiteOutcome::Fail(format!("terminate PushTelemetry: {e}")),
    };
    if !matches!(term_outcome, TelemetryPushOutcome::Pushed { .. }) {
        return SuiteOutcome::Fail(format!(
            "expected terminating PushTelemetry Pushed outcome, got {term_outcome:?}"
        ));
    }

    SuiteOutcome::Pass(format!(
        "API 71/72 live: UUID={id1}, sub_id={}, bogus->117, pushed {bytes_sent}B (codec={codec}), back-to-back->Throttled(89), terminating=true->OK",
        sub.subscription_id
    ))
}
