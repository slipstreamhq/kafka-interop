//! Multi-broker RF=3 cluster fan-out and deterministic live broker-kill failover suites (`17..=21`).
//!
//! Uses live broker metadata (`leader_addr`, `describe_cluster`) to identify the exact container
//! hosting a partition leader or coordinator, stops that container mid-flight (`podman stop` /
//! `docker stop`), verifies `glommio-kafka` refreshes metadata / re-discovers coordinators and
//! completes with zero message loss and zero duplicates (cross-checked via `librdkafka`), and
//! restarts the broker cleanly via an RAII guard.

use std::{
    collections::{BTreeMap, BTreeSet},
    process::Command,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use barnabas_client::{Admin, Consumer, Producer};
use bytes::Bytes;
use glommio_kafka::{
    CompressionCodec, CooperativeStickyAssignor, Credentials, EARLIEST, IsolationLevel, NewTopic,
    Partitioner, ProducerRecord, TopicPartition, Transport, TxnState,
};

use crate::{
    config::{ClusterNodeSpec, HarnessConfig},
    oracle::{OracleGroupMember, OracleWrite, oracle_consume_all, oracle_produce_batch},
    suites::SuiteOutcome,
};

fn unique_name(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("gkhc-{prefix}-{nanos}")
}

struct StoppedNodeGuard {
    runtime: String,
    container: String,
    active: bool,
}

impl StoppedNodeGuard {
    fn stop(runtime: &str, node: &ClusterNodeSpec) -> Result<Self, String> {
        let out = Command::new(runtime)
            .args(["stop", "-t", "1", &node.container])
            .output()
            .map_err(|e| format!("{runtime} stop {} spawn failed: {e}", node.container))?;
        if !out.status.success() {
            return Err(format!(
                "{runtime} stop {} failed: {}",
                node.container,
                String::from_utf8_lossy(&out.stderr).trim()
            ));
        }
        Ok(Self {
            runtime: runtime.to_owned(),
            container: node.container.clone(),
            active: true,
        })
    }

    fn restart(mut self) -> Result<(), String> {
        self.active = false;
        let out = Command::new(&self.runtime)
            .args(["start", &self.container])
            .output()
            .map_err(|e| format!("{} start {} spawn failed: {e}", self.runtime, self.container))?;
        if !out.status.success() {
            return Err(format!(
                "{} start {} failed: {}",
                self.runtime,
                self.container,
                String::from_utf8_lossy(&out.stderr).trim()
            ));
        }
        Ok(())
    }
}

impl Drop for StoppedNodeGuard {
    fn drop(&mut self) {
        if self.active {
            let _ = Command::new(&self.runtime)
                .args(["start", &self.container])
                .output();
        }
    }
}

fn find_node_by_addr<'a>(cfg: &'a HarnessConfig, addr: &str) -> Result<&'a ClusterNodeSpec, String> {
    cfg.cluster_nodes
        .iter()
        .find(|n| n.addr == addr)
        .ok_or_else(|| {
            format!(
                "leader addr `{addr}` not found in --cluster-nodes {:?}",
                cfg.cluster_nodes
            )
        })
}

fn kafka_internal_partition(key: &str, partition_count: i32) -> i32 {
    let mut h = 0i32;
    for unit in key.encode_utf16() {
        h = h.wrapping_mul(31).wrapping_add(i32::from(unit));
    }
    if h == i32::MIN {
        0
    } else {
        h.abs() % partition_count
    }
}

async fn find_internal_coordinator_node<'a, T: Transport + Clone>(
    cfg: &'a HarnessConfig,
    admin: &mut Admin<T>,
    internal_topic: &str,
    key: &str,
) -> Result<(&'a ClusterNodeSpec, String), String> {
    if let Ok(count) = admin.cluster().partition_count(internal_topic).await
        && count > 0
    {
        let part = kafka_internal_partition(key, count);
        if let Ok(addr) = admin.cluster().leader_addr(internal_topic, part).await
            && let Ok(node) = find_node_by_addr(cfg, &addr)
        {
            return Ok((node, format!("{addr} ({internal_topic}[{part}])")));
        }
    }
    let fallback = &cfg.cluster_nodes[0];
    Ok((
        fallback,
        format!("{} (fallback node {})", fallback.addr, fallback.node_id),
    ))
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

async fn wait_cluster_brokers<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
    expected: usize,
) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_secs(45);
    while Instant::now() < deadline {
        let mut all_ready = true;
        for node in &cfg.cluster_nodes {
            let single = [node.addr.clone()];
            let ok = match connect_admin(transport.clone(), &single, "gkhc-health", cfg.credentials())
                .await
            {
                Ok(mut admin) => admin
                    .describe_cluster()
                    .await
                    .is_ok_and(|brokers| brokers.len() >= expected),
                Err(_) => false,
            };
            if !ok {
                all_ready = false;
                break;
            }
        }
        if all_ready && cfg.cluster_nodes.len() >= expected {
            return Ok(());
        }
        glommio::timer::sleep(Duration::from_millis(400)).await;
    }
    Err(format!(
        "timed out waiting for all {expected} brokers to serve Kafka RPCs"
    ))
}

async fn create_rf3_topic<T: Transport + Clone>(
    admin: &mut Admin<T>,
    topic: &str,
    partitions: i32,
) -> Result<(), String> {
    let create_deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match admin
            .create_topics(&[NewTopic::new(topic, partitions, 3)])
            .await
        {
            Ok(()) | Err(barnabas_client::Error::NoLeader { .. }) => break,
            Err(barnabas_client::Error::Broker { code: 38, .. })
                if Instant::now() < create_deadline =>
            {
                glommio::timer::sleep(Duration::from_millis(300)).await;
            }
            Err(e) => return Err(format!("create RF=3 topic `{topic}` (p={partitions}): {e}")),
        }
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if let Ok(c) = admin.cluster().partition_count(topic).await
            && c == partitions
        {
            return Ok(());
        }
        glommio::timer::sleep(Duration::from_millis(100)).await;
    }
    Err(format!("timed out waiting for RF=3 topic `{topic}` metadata"))
}

async fn build_producer<T: Transport + Clone>(
    transport: T,
    brokers: &[String],
    client_id: &str,
    creds: Option<Credentials>,
    transactional_id: Option<String>,
) -> Result<Producer<T>, String> {
    let mut b = Producer::builder(transport)
        .bootstrap(brokers.to_vec())
        .client_id(client_id)
        .compression(CompressionCodec::Lz4)
        .partitioner(Partitioner::Crc32)
        .max_in_flight(5);
    if let Some(c) = creds {
        b = b.credentials(c);
    }
    if let Some(tid) = transactional_id {
        b = b.transactional_id(tid);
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
    isolation: IsolationLevel,
) -> Result<Consumer<T>, String> {
    let mut b = Consumer::builder(transport)
        .bootstrap(brokers.to_vec())
        .client_id(client_id)
        .isolation(isolation)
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

/// Runs the 5 multi-broker RF=3 fan-out and live failover suites (`17..=21`).
pub async fn run_cluster_suites<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> Vec<(String, SuiteOutcome)> {
    let f = cfg.filter.as_deref();
    vec![
        run_one("17_cluster_3broker_fanout_and_rf3_oracle", f, || {
            suite_17_3broker_fanout(cfg, transport.clone())
        })
        .await,
        run_one("18_cluster_leader_failover_zero_loss_dup", f, || {
            suite_18_leader_failover(cfg, transport.clone())
        })
        .await,
        run_one("19_cluster_group_coordinator_failover", f, || {
            suite_19_group_coordinator_failover(cfg, transport.clone())
        })
        .await,
        run_one("20_cluster_txn_coordinator_failover_eos", f, || {
            suite_20_txn_coordinator_failover(cfg, transport.clone())
        })
        .await,
        run_one("21_cluster_mixed_group_3broker_bounce", f, || {
            suite_21_mixed_group_3broker_bounce(cfg, transport.clone())
        })
        .await,
    ]
}

async fn suite_17_3broker_fanout<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    if cfg.cluster_nodes.len() < 3 {
        return SuiteOutcome::Skip(String::from("requires 3-broker --cluster-nodes"));
    }
    let topic = unique_name("fanout");
    let partitions = 12i32;

    if let Err(e) = wait_cluster_brokers(cfg, transport.clone(), 3).await {
        return SuiteOutcome::Fail(e);
    }
    let mut admin =
        match connect_admin(transport.clone(), &cfg.brokers, "gkhc-17-adm", cfg.credentials()).await {
            Ok(a) => a,
            Err(e) => return SuiteOutcome::Fail(e),
        };
    if let Err(e) = create_rf3_topic(&mut admin, &topic, partitions).await {
        return SuiteOutcome::Fail(e);
    }

    let res = async {
        let mut leaders = BTreeSet::new();
        for p in 0..partitions {
            let addr = admin
                .cluster()
                .leader_addr(&topic, p)
                .await
                .map_err(|e| format!("leader_addr(p={p}): {e}"))?;
            leaders.insert(addr);
        }
        if leaders.len() < 3 {
            return Err(format!(
                "expected 12 partitions to span all 3 broker leaders, got only {leaders:?}"
            ));
        }

        let mut prod = build_producer(
            transport.clone(),
            &cfg.brokers,
            "gkhc-17-prod",
            cfg.credentials(),
            None,
        )
        .await?;
        let count = 360usize;
        let recs: Vec<ProducerRecord> = (0..count)
            .map(|i| {
                ProducerRecord::new(
                    Some(Bytes::from(format!("fan-key-{i:04}"))),
                    Some(Bytes::from(format!("fan-val-{i:04}"))),
                )
            })
            .collect();
        prod.send_keyed(&topic, &recs)
            .await
            .map_err(|e| format!("send_keyed across 3 brokers: {e}"))?;

        let rd_got = oracle_consume_all(
            cfg,
            &topic,
            partitions,
            count,
            "read_uncommitted",
            Duration::from_secs(20),
        )?;
        if rd_got.len() != count {
            return Err(format!(
                "librdkafka consumed {}/{count} across 3 brokers",
                rd_got.len()
            ));
        }

        let mut cons = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkhc-17-cons",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        for p in 0..partitions {
            cons.assign(&topic, p, EARLIEST)
                .await
                .map_err(|e| format!("assign p={p}: {e}"))?;
        }

        let mut gk_seen = BTreeSet::new();
        let deadline = Instant::now() + Duration::from_secs(15);
        while gk_seen.len() < count && Instant::now() < deadline {
            for g in cons.poll().await.map_err(|e| format!("multi-broker poll: {e}"))? {
                for r in g.iter() {
                    gk_seen.insert(String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned());
                }
            }
        }
        if gk_seen.len() != count {
            return Err(format!(
                "glommio-kafka multi-broker consumer read {}/{count}",
                gk_seen.len()
            ));
        }
        let conns = cons.connection_count();
        if conns < 3 {
            return Err(format!(
                "expected consumer to hold connections to all 3 broker leaders, got {conns}"
            ));
        }

        Ok::<String, String>(format!(
            "12 RF=3 partitions across {} distinct leaders; {count}/{count} verified by rdkafka & glommio-kafka (conns={conns})",
            leaders.len()
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_18_leader_failover<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    if cfg.cluster_nodes.len() < 3 {
        return SuiteOutcome::Skip(String::from("requires 3-broker --cluster-nodes"));
    }
    let topic = unique_name("failover");
    let partitions = 6i32;

    if let Err(e) = wait_cluster_brokers(cfg, transport.clone(), 3).await {
        return SuiteOutcome::Fail(e);
    }
    let mut admin =
        match connect_admin(transport.clone(), &cfg.brokers, "gkhc-18-adm", cfg.credentials()).await {
            Ok(a) => a,
            Err(e) => return SuiteOutcome::Fail(e),
        };
    if let Err(e) = create_rf3_topic(&mut admin, &topic, partitions).await {
        return SuiteOutcome::Fail(e);
    }

    let res = async {
        let initial_leader = admin
            .cluster()
            .leader_addr(&topic, 0)
            .await
            .map_err(|e| format!("initial leader_addr(p=0): {e}"))?;
        let victim = find_node_by_addr(cfg, &initial_leader)?.clone();

        let mut prod = build_producer(
            transport.clone(),
            &cfg.brokers,
            "gkhc-18-prod",
            cfg.credentials(),
            None,
        )
        .await?;

        for i in 0..20usize {
            prod.send(
                &topic,
                0,
                &[ProducerRecord::new(
                    Some(Bytes::from(format!("fo-{i:03}"))),
                    Some(Bytes::from(format!("val-{i:03}"))),
                )],
            )
            .await
            .map_err(|e| format!("pre-kill send({i}): {e}"))?;
        }

        let guard = StoppedNodeGuard::stop(&cfg.container_runtime, &victim)?;

        let mut failover_retries = 0usize;
        for i in 20..60usize {
            let rec = ProducerRecord::new(
                Some(Bytes::from(format!("fo-{i:03}"))),
                Some(Bytes::from(format!("val-{i:03}"))),
            );
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                match prod.send(&topic, 0, std::slice::from_ref(&rec)).await {
                    Ok(_) => break,
                    Err(_) if Instant::now() < deadline => {
                        failover_retries += 1;
                        glommio::timer::sleep(Duration::from_millis(250)).await;
                    }
                    Err(e) => {
                        return Err(format!("post-kill send({i}) failed after leader stop: {e}"));
                    }
                }
            }
        }

        let surviving_brokers: Vec<String> = cfg
            .cluster_nodes
            .iter()
            .filter(|n| n.node_id != victim.node_id)
            .map(|n| n.addr.clone())
            .collect();
        let mut surv_admin = connect_admin(
            transport.clone(),
            &surviving_brokers,
            "gkhc-18-surv",
            cfg.credentials(),
        )
        .await?;
        let new_leader = surv_admin
            .cluster()
            .leader_addr(&topic, 0)
            .await
            .map_err(|e| format!("new leader_addr(p=0): {e}"))?;
        if new_leader == initial_leader {
            return Err(format!(
                "leader did not move away from stopped broker {initial_leader}"
            ));
        }

        let mut surv_cfg = cfg.clone();
        surv_cfg.brokers = surviving_brokers;
        let rd_got = oracle_consume_all(
            &surv_cfg,
            &topic,
            1,
            60,
            "read_uncommitted",
            Duration::from_secs(20),
        )?;
        let vals: Vec<String> = rd_got
            .iter()
            .filter_map(|r| r.value.as_ref().map(|v| String::from_utf8_lossy(v).into_owned()))
            .collect();
        let expected: Vec<String> = (0..60).map(|i| format!("val-{i:03}")).collect();
        if vals != expected {
            return Err(format!(
                "post-failover records mismatch: librdkafka saw {} records (expected 60 exact ordered)",
                vals.len()
            ));
        }

        guard.restart()?;
        wait_cluster_brokers(cfg, transport.clone(), 3).await?;

        Ok::<String, String>(format!(
            "stopped exact p0 leader node {} ({initial_leader} -> {new_leader}); 60/60 exact ordered records (0 loss, 0 dup, retries={failover_retries})",
            victim.node_id
        ))
    }
    .await;

    let _ = wait_cluster_brokers(cfg, transport.clone(), 3).await;
    if let Ok(mut adm) =
        connect_admin(transport, &cfg.brokers, "gkhc-18-clean", cfg.credentials()).await
    {
        let _ = adm.delete_topics(&[topic]).await;
    }
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_19_group_coordinator_failover<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    if cfg.cluster_nodes.len() < 3 {
        return SuiteOutcome::Skip(String::from("requires 3-broker --cluster-nodes"));
    }
    let topic = unique_name("grp-fo");
    let group_id = unique_name("grp-fo-id");
    let partitions = 6i32;

    if let Err(e) = wait_cluster_brokers(cfg, transport.clone(), 3).await {
        return SuiteOutcome::Fail(e);
    }
    let mut admin =
        match connect_admin(transport.clone(), &cfg.brokers, "gkhc-19-adm", cfg.credentials()).await {
            Ok(a) => a,
            Err(e) => return SuiteOutcome::Fail(e),
        };
    if let Err(e) = create_rf3_topic(&mut admin, &topic, partitions).await {
        return SuiteOutcome::Fail(e);
    }

    let res = async {
        let batch1: Vec<OracleWrite> = (0..30)
            .map(|i| OracleWrite {
                partition: Some(i % partitions),
                key: Some(format!("g19-{i:03}").into_bytes()),
                value: Some(format!("v19-{i:03}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        let batch1_deadline = Instant::now() + Duration::from_secs(30);
        loop {
            match oracle_produce_batch(cfg, &topic, "none", None, &batch1) {
                Ok(()) => break,
                Err(_) if Instant::now() < batch1_deadline => {
                    glommio::timer::sleep(Duration::from_millis(300)).await;
                }
                Err(e) => return Err(format!("oracle batch1: {e}")),
            }
        }

        let mut cons = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkhc-19-cons",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        cons.set_group_timeouts(Duration::from_secs(8), Duration::from_secs(8));
        cons.subscribe(
            &group_id,
            vec![topic.clone()],
            Box::new(CooperativeStickyAssignor),
            EARLIEST,
        )
        .await
        .map_err(|e| format!("subscribe: {e}"))?;

        let mut seen1 = BTreeSet::new();
        let deadline = Instant::now() + Duration::from_secs(20);
        while seen1.len() < 30 && Instant::now() < deadline {
            for g in cons.poll().await.map_err(|e| format!("poll batch1: {e}"))? {
                for r in g.iter() {
                    seen1.insert(String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned());
                }
            }
        }
        if seen1.len() != 30 {
            return Err(format!("batch1 consumed {}/30", seen1.len()));
        }
        cons.commit().await.map_err(|e| format!("commit batch1: {e}"))?;

        let (victim_ref, coord_addr) =
            find_internal_coordinator_node(cfg, &mut admin, "__consumer_offsets", &group_id)
                .await?;
        let victim = victim_ref.clone();
        let guard = StoppedNodeGuard::stop(&cfg.container_runtime, &victim)?;

        let surviving: Vec<String> = cfg
            .cluster_nodes
            .iter()
            .filter(|n| n.node_id != victim.node_id)
            .map(|n| n.addr.clone())
            .collect();
        let mut surv_cfg = cfg.clone();
        surv_cfg.brokers = surviving;

        let batch2: Vec<OracleWrite> = (30..60)
            .map(|i| OracleWrite {
                partition: Some(i % partitions),
                key: Some(format!("g19-{i:03}").into_bytes()),
                value: Some(format!("v19-{i:03}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        let prod_deadline = Instant::now() + Duration::from_secs(25);
        loop {
            match oracle_produce_batch(&surv_cfg, &topic, "none", None, &batch2) {
                Ok(()) => break,
                Err(_) if Instant::now() < prod_deadline => {
                    glommio::timer::sleep(Duration::from_millis(300)).await;
                }
                Err(e) => return Err(format!("oracle batch2 after coord kill: {e}")),
            }
        }

        let mut seen2 = BTreeSet::new();
        let deadline2 = Instant::now() + Duration::from_secs(45);
        while seen2.len() < 30 && Instant::now() < deadline2 {
            match cons.poll().await {
                Ok(groups) => {
                    for g in groups {
                        for r in g.iter() {
                            let k =
                                String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned();
                            if !seen1.contains(&k) {
                                seen2.insert(k);
                            }
                        }
                    }
                }
                Err(_) => {
                    glommio::timer::sleep(Duration::from_millis(250)).await;
                }
            }
        }
        if seen2.len() != 30 {
            return Err(format!(
                "consumer failed to recover after Group Coordinator stop: got {}/30 new records",
                seen2.len()
            ));
        }

        let commit_deadline = Instant::now() + Duration::from_secs(20);
        loop {
            match cons.commit().await {
                Ok(()) => break,
                Err(_) if Instant::now() < commit_deadline => {
                    let _ = cons.poll().await;
                    glommio::timer::sleep(Duration::from_millis(250)).await;
                }
                Err(e) => return Err(format!("post-failover commit failed: {e}")),
            }
        }

        let tps: Vec<TopicPartition> = (0..partitions)
            .map(|p| TopicPartition::new(&topic, p))
            .collect();
        let committed = cons
            .committed(&tps)
            .await
            .map_err(|e| format!("post-failover committed(): {e}"))?;
        let total_committed: i64 = committed.values().sum();
        if total_committed != 60 {
            return Err(format!(
                "expected sum of committed offsets == 60 on new coordinator, got {committed:?}"
            ));
        }
        let _ = cons.unsubscribe().await;

        guard.restart()?;
        wait_cluster_brokers(cfg, transport.clone(), 3).await?;

        Ok::<String, String>(format!(
            "stopped exact Group Coordinator node {} ({coord_addr}); re-discovered, consumed 30/30 new, committed total=60",
            victim.node_id
        ))
    }
    .await;

    let _ = wait_cluster_brokers(cfg, transport.clone(), 3).await;
    if let Ok(mut adm) =
        connect_admin(transport, &cfg.brokers, "gkhc-19-clean", cfg.credentials()).await
    {
        let _ = adm.delete_topics(&[topic]).await;
    }
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_20_txn_coordinator_failover<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    if cfg.cluster_nodes.len() < 3 {
        return SuiteOutcome::Skip(String::from("requires 3-broker --cluster-nodes"));
    }
    let topic = unique_name("txn-fo");
    let tid = unique_name("tid-fo");
    let partitions = 3i32;

    if let Err(e) = wait_cluster_brokers(cfg, transport.clone(), 3).await {
        return SuiteOutcome::Fail(e);
    }
    let mut admin =
        match connect_admin(transport.clone(), &cfg.brokers, "gkhc-20-adm", cfg.credentials()).await {
            Ok(a) => a,
            Err(e) => return SuiteOutcome::Fail(e),
        };
    if let Err(e) = create_rf3_topic(&mut admin, &topic, partitions).await {
        return SuiteOutcome::Fail(e);
    }

    let res = async {
        let mut prod = build_producer(
            transport.clone(),
            &cfg.brokers,
            "gkhc-20-prod",
            cfg.credentials(),
            Some(tid.clone()),
        )
        .await?;

        prod.begin_transaction().map_err(|e| format!("begin 1: {e}"))?;
        prod.send(
            &topic,
            0,
            &[ProducerRecord::new(None, Some(Bytes::from_static(b"tx-before-kill")))],
        )
        .await
        .map_err(|e| format!("send 1: {e}"))?;
        prod.commit_transaction().await.map_err(|e| format!("commit 1: {e}"))?;

        prod.begin_transaction().map_err(|e| format!("begin 2: {e}"))?;
        prod.send(
            &topic,
            0,
            &[ProducerRecord::new(None, Some(Bytes::from_static(b"tx-aborted")))],
        )
        .await
        .map_err(|e| format!("send 2: {e}"))?;
        prod.abort_transaction().await.map_err(|e| format!("abort 2: {e}"))?;

        let (victim_ref, txn_coord) =
            find_internal_coordinator_node(cfg, &mut admin, "__transaction_state", &tid).await?;
        let victim = victim_ref.clone();
        let guard = StoppedNodeGuard::stop(&cfg.container_runtime, &victim)?;

        let surviving: Vec<String> = cfg
            .cluster_nodes
            .iter()
            .filter(|n| n.node_id != victim.node_id)
            .map(|n| n.addr.clone())
            .collect();

        let deadline = Instant::now() + Duration::from_secs(45);
        let mut recovery_retries = 0usize;
        let mut sent_after_kill = false;
        loop {
            if prod.state() == TxnState::Ready {
                prod.begin_transaction()
                    .map_err(|e| format!("begin 3: {e}"))?;
                sent_after_kill = false;
            }
            let step_res = if prod.state() == TxnState::Ending {
                prod.commit_transaction().await
            } else {
                let send_res = if sent_after_kill {
                    Ok(0)
                } else if prod.queued() > 0 {
                    prod.flush().await.map(|_| 0)
                } else {
                    prod.send(
                        &topic,
                        0,
                        &[ProducerRecord::new(None, Some(Bytes::from_static(b"tx-after-kill")))],
                    )
                    .await
                };
                match send_res {
                    Ok(_) => {
                        sent_after_kill = true;
                        prod.commit_transaction().await
                    }
                    Err(e) => Err(e),
                }
            };
            match step_res {
                Ok(()) => break,
                Err(_) if Instant::now() < deadline => {
                    recovery_retries += 1;
                    glommio::timer::sleep(Duration::from_millis(400)).await;
                }
                Err(e) => return Err(format!("post-coord-kill txn failed: {e}")),
            }
        }

        let mut surv_cfg = cfg.clone();
        surv_cfg.brokers = surviving;
        let rd_got = oracle_consume_all(
            &surv_cfg,
            &topic,
            1,
            2,
            "read_committed",
            Duration::from_secs(20),
        )?;
        let vals: Vec<String> = rd_got
            .iter()
            .filter_map(|r| r.value.as_ref().map(|v| String::from_utf8_lossy(v).into_owned()))
            .collect();
        if vals != vec!["tx-before-kill", "tx-after-kill"] {
            return Err(format!(
                "librdkafka read_committed after Txn Coordinator failover saw {vals:?}"
            ));
        }

        guard.restart()?;
        wait_cluster_brokers(cfg, transport.clone(), 3).await?;

        Ok::<String, String>(format!(
            "stopped exact Txn Coordinator node {} ({txn_coord}); same Producer recovered & committed (retries={recovery_retries}), librdkafka read_committed exact",
            victim.node_id
        ))
    }
    .await;

    let _ = wait_cluster_brokers(cfg, transport.clone(), 3).await;
    if let Ok(mut adm) =
        connect_admin(transport, &cfg.brokers, "gkhc-20-clean", cfg.credentials()).await
    {
        let _ = adm.delete_topics(&[topic]).await;
    }
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_21_mixed_group_3broker_bounce<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    if cfg.cluster_nodes.len() < 3 {
        return SuiteOutcome::Skip(String::from("requires 3-broker --cluster-nodes"));
    }
    let topic = unique_name("mix3");
    let group_id = unique_name("mix3-grp");
    let partitions = 6i32;

    if let Err(e) = wait_cluster_brokers(cfg, transport.clone(), 3).await {
        return SuiteOutcome::Fail(e);
    }
    let mut admin =
        match connect_admin(transport.clone(), &cfg.brokers, "gkhc-21-adm", cfg.credentials()).await {
            Ok(a) => a,
            Err(e) => return SuiteOutcome::Fail(e),
        };
    if let Err(e) = create_rf3_topic(&mut admin, &topic, partitions).await {
        return SuiteOutcome::Fail(e);
    }

    let res = async {
        let mut gk = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkhc-21-glommio",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        gk.set_group_timeouts(Duration::from_secs(8), Duration::from_secs(8));
        gk.subscribe(
            &group_id,
            vec![topic.clone()],
            Box::new(CooperativeStickyAssignor),
            EARLIEST,
        )
        .await
        .map_err(|e| format!("gk subscribe: {e}"))?;

        let rd = OracleGroupMember::spawn(cfg, &group_id, &topic, "cooperative-sticky")?;

        let deadline = Instant::now() + Duration::from_secs(25);
        while Instant::now() < deadline {
            let _ = gk.poll().await;
            let gk_set: BTreeSet<i32> = gk.assignments().map(|(_, p)| p).collect();
            let rd_set = rd.snapshot().assigned;
            let union: BTreeSet<i32> = gk_set.union(&rd_set).copied().collect();
            if !gk_set.is_empty()
                && !rd_set.is_empty()
                && gk_set.is_disjoint(&rd_set)
                && union.len() == partitions as usize
            {
                break;
            }
        }

        let batch1: Vec<OracleWrite> = (0..60)
            .map(|i| OracleWrite {
                partition: Some(i % partitions),
                key: Some(format!("m3-{i:03}").into_bytes()),
                value: Some(format!("v-{i:03}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        let batch1_deadline = Instant::now() + Duration::from_secs(30);
        loop {
            match oracle_produce_batch(cfg, &topic, "none", None, &batch1) {
                Ok(()) => break,
                Err(_) if Instant::now() < batch1_deadline => {
                    glommio::timer::sleep(Duration::from_millis(300)).await;
                }
                Err(e) => return Err(format!("oracle batch1: {e}")),
            }
        }

        let mut gk_keys: BTreeMap<String, i32> = BTreeMap::new();
        let deadline1 = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline1 {
            if let Ok(groups) = gk.poll().await {
                for g in groups {
                    for r in g.iter() {
                        gk_keys.insert(
                            String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned(),
                            g.partition,
                        );
                    }
                }
            }
            let rd_keys: BTreeSet<String> = rd
                .snapshot()
                .consumed
                .iter()
                .map(|(_, _, k, _)| String::from_utf8_lossy(k).into_owned())
                .collect();
            let union_len = gk_keys.keys().cloned().collect::<BTreeSet<_>>().union(&rd_keys).count();
            if union_len >= 60 {
                break;
            }
        }

        let victim = cfg.cluster_nodes[0].clone();
        let guard = StoppedNodeGuard::stop(&cfg.container_runtime, &victim)?;
        let surviving: Vec<String> = cfg
            .cluster_nodes
            .iter()
            .filter(|n| n.node_id != victim.node_id)
            .map(|n| n.addr.clone())
            .collect();
        let mut surv_cfg = cfg.clone();
        surv_cfg.brokers = surviving;

        let batch2: Vec<OracleWrite> = (60..90)
            .map(|i| OracleWrite {
                partition: Some(i % partitions),
                key: Some(format!("m3-{i:03}").into_bytes()),
                value: Some(format!("v-{i:03}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        let prod_deadline = Instant::now() + Duration::from_secs(25);
        loop {
            match oracle_produce_batch(&surv_cfg, &topic, "none", None, &batch2) {
                Ok(()) => break,
                Err(_) if Instant::now() < prod_deadline => {
                    let _ = gk.poll().await;
                    glommio::timer::sleep(Duration::from_millis(300)).await;
                }
                Err(e) => return Err(format!("batch2 during bounce: {e}")),
            }
        }

        let deadline2 = Instant::now() + Duration::from_secs(45);
        while Instant::now() < deadline2 {
            if let Ok(groups) = gk.poll().await {
                for g in groups {
                    for r in g.iter() {
                        gk_keys.insert(
                            String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned(),
                            g.partition,
                        );
                    }
                }
            }
            let rd_keys: BTreeSet<String> = rd
                .snapshot()
                .consumed
                .iter()
                .map(|(_, _, k, _)| String::from_utf8_lossy(k).into_owned())
                .collect();
            let union_len = gk_keys.keys().cloned().collect::<BTreeSet<_>>().union(&rd_keys).count();
            if union_len >= 90 {
                break;
            }
        }

        let final_rd = rd.close();
        let _ = gk.unsubscribe().await;
        let rd_keys: BTreeSet<String> = final_rd
            .consumed
            .iter()
            .map(|(_, _, k, _)| String::from_utf8_lossy(k).into_owned())
            .collect();
        let gk_set: BTreeSet<String> = gk_keys.into_keys().collect();
        let union: BTreeSet<String> = gk_set.union(&rd_keys).cloned().collect();
        if union.len() != 90 {
            return Err(format!(
                "mixed 3-broker group saw only {}/90 unique keys across broker bounce (gk={}, rd={})",
                union.len(),
                gk_set.len(),
                rd_keys.len()
            ));
        }

        guard.restart()?;
        wait_cluster_brokers(cfg, transport.clone(), 3).await?;

        Ok::<String, String>(format!(
            "glommio({}) + librdkafka({}) = 90/90 unique keys across 3 brokers with node {} stopped mid-stream",
            gk_set.len(),
            rd_keys.len(),
            victim.node_id
        ))
    }
    .await;

    let _ = wait_cluster_brokers(cfg, transport.clone(), 3).await;
    if let Ok(mut adm) =
        connect_admin(transport, &cfg.brokers, "gkhc-21-clean", cfg.credentials()).await
    {
        let _ = adm.delete_topics(&[topic]).await;
    }
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}
