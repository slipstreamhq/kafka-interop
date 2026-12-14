//! Consumer & group edge-case suites (`22..=24`): auto-commit, `RebalanceListener` ordering,
//! `OFFSET_OUT_OF_RANGE` & `DeleteRecords` watermark seek recovery, and mixed/solo `RoundRobin`
//! + eager `Sticky` assignors.

use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    rc::Rc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use barnabas_client::{Admin, Consumer, Producer};
use glommio_kafka::{
    CooperativeStickyAssignor, Credentials, EARLIEST, Error, IsolationLevel, LATEST, NewTopic,
    RangeAssignor, RebalanceListener, RoundRobinAssignor, StickyAssignor, TopicPartition,
    Transport,
};

use crate::{
    config::HarnessConfig,
    oracle::{OracleGroupMember, OracleWrite, oracle_produce_batch, oracle_watermarks},
    suites::SuiteOutcome,
};

fn unique_name(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("gkhe-{prefix}-{nanos}")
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

/// Runs consumer/group edge-case suites (`22..=24`, `27`).
pub async fn run_edge_suites<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> Vec<(String, SuiteOutcome)> {
    let f = cfg.filter.as_deref();
    vec![
        run_one("22_consumer_autocommit_and_rebalance_listener", f, || {
            suite_22_autocommit_and_listener(cfg, transport.clone())
        })
        .await,
        run_one("23_offset_out_of_range_and_delete_watermark", f, || {
            suite_23_out_of_range_and_delete_watermark(cfg, transport.clone())
        })
        .await,
        run_one("24_oracle_mixed_roundrobin_and_sticky_assign", f, || {
            suite_24_mixed_roundrobin_and_sticky(cfg, transport.clone())
        })
        .await,
        run_one("27_kip345_static_group_membership_and_fencing", f, || {
            suite_27_kip345_static_membership_and_fencing(cfg, transport.clone())
        })
        .await,
    ]
}

async fn suite_22_autocommit_and_listener<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let topic_eager = unique_name("ac-eager");
    let group_eager = unique_name("ac-eg");
    let topic_coop = unique_name("ac-coop");
    let group_coop = unique_name("ac-cg");
    let partitions = 4i32;

    let mut admin =
        match connect_admin(transport.clone(), &cfg.brokers, "gkh-22-adm", cfg.credentials()).await {
            Ok(a) => a,
            Err(e) => return SuiteOutcome::Fail(e),
        };
    if let Err(e) = create_topic_wait(&mut admin, &topic_eager, partitions).await {
        return SuiteOutcome::Fail(e);
    }
    if let Err(e) = create_topic_wait(&mut admin, &topic_coop, partitions).await {
        let _ = admin.delete_topics(&[topic_eager]).await;
        return SuiteOutcome::Fail(e);
    }

    let res = async {
        let batch1: Vec<OracleWrite> = (0..40)
            .map(|i| OracleWrite {
                partition: Some(i % partitions),
                key: Some(format!("ac-{i:03}").into_bytes()),
                value: Some(format!("v-{i:03}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        oracle_produce_batch(cfg, &topic_eager, "none", None, &batch1)?;

        let events1 = Rc::new(RefCell::new(Vec::new()));
        let mut c1 = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-22-c1",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        c1.set_group_timeouts(Duration::from_secs(6), Duration::from_secs(6));
        c1.set_auto_commit(Some(Duration::from_millis(150)));
        c1.set_rebalance_listener(Box::new(RecordingListener {
            events: Rc::clone(&events1),
        }));
        c1.subscribe(
            &group_eager,
            vec![topic_eager.clone()],
            Box::new(RangeAssignor),
            EARLIEST,
        )
        .await
        .map_err(|e| format!("c1 subscribe eager: {e}"))?;

        let mut seen1 = BTreeSet::new();
        let deadline = Instant::now() + Duration::from_secs(15);
        while seen1.len() < 40 && Instant::now() < deadline {
            for g in c1.poll().await.map_err(|e| format!("c1 poll batch1: {e}"))? {
                for r in g.iter() {
                    seen1.insert(String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned());
                }
            }
        }
        if seen1.len() != 40 {
            return Err(format!("c1 batch1 consumed {}/40", seen1.len()));
        }

        glommio::timer::sleep(Duration::from_millis(220)).await;
        let _ = c1.poll().await.map_err(|e| format!("c1 auto-commit poll: {e}"))?;

        let tps: Vec<TopicPartition> = (0..partitions)
            .map(|p| TopicPartition::new(&topic_eager, p))
            .collect();
        let committed = c1
            .committed(&tps)
            .await
            .map_err(|e| format!("c1 committed after auto-commit: {e}"))?;
        let auto_sum: i64 = committed.values().sum();
        if auto_sum != 40 {
            return Err(format!(
                "auto-commit did not persist expected offsets sum=40, got {committed:?}"
            ));
        }

        let events2 = Rc::new(RefCell::new(Vec::new()));
        let mut c2 = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-22-c2",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        c2.set_group_timeouts(Duration::from_secs(6), Duration::from_secs(6));
        c2.set_rebalance_listener(Box::new(RecordingListener {
            events: Rc::clone(&events2),
        }));
        c2.subscribe(
            &group_eager,
            vec![topic_eager.clone()],
            Box::new(RangeAssignor),
            EARLIEST,
        )
        .await
        .map_err(|e| format!("c2 subscribe eager: {e}"))?;

        let stop_eager = Rc::new(Cell::new(false));
        let a1_shared = Rc::new(RefCell::new(BTreeSet::new()));
        let a2_shared = Rc::new(RefCell::new(BTreeSet::new()));

        let s1 = Rc::clone(&stop_eager);
        let a1s = Rc::clone(&a1_shared);
        let h1 = glommio::spawn_local(async move {
            while !s1.get() {
                c1.poll().await.map_err(|e| format!("c1 reb poll: {e}"))?;
                *a1s.borrow_mut() = c1.assignments().map(|(_, p)| p).collect();
                glommio::timer::sleep(Duration::from_millis(20)).await;
            }
            Ok::<Consumer<T>, String>(c1)
        });

        let s2 = Rc::clone(&stop_eager);
        let a2s = Rc::clone(&a2_shared);
        let h2 = glommio::spawn_local(async move {
            while !s2.get() {
                c2.poll().await.map_err(|e| format!("c2 reb poll: {e}"))?;
                *a2s.borrow_mut() = c2.assignments().map(|(_, p)| p).collect();
                glommio::timer::sleep(Duration::from_millis(20)).await;
            }
            Ok::<Consumer<T>, String>(c2)
        });

        let deadline_reb = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline_reb {
            let a1 = a1_shared.borrow().clone();
            let a2 = a2_shared.borrow().clone();
            if a1.len() == 2 && a2.len() == 2 && a1.is_disjoint(&a2) {
                break;
            }
            glommio::timer::sleep(Duration::from_millis(50)).await;
        }
        stop_eager.set(true);
        let mut c1 = h1.await?;
        let mut c2 = h2.await?;

        let a1: BTreeSet<i32> = c1.assignments().map(|(_, p)| p).collect();
        let a2: BTreeSet<i32> = c2.assignments().map(|(_, p)| p).collect();
        if a1.len() != 2 || a2.len() != 2 || !a1.is_disjoint(&a2) {
            return Err(format!(
                "eager rebalance failed to split 2+2: c1={a1:?}, c2={a2:?}"
            ));
        }

        let e1 = events1.borrow().clone();
        if e1.len() < 3 {
            return Err(format!(
                "expected at least [Assigned(0..4), Revoked(0..4), Assigned(2)] on c1, got {e1:?}"
            ));
        }
        if e1[0] != RebalEvent::Assigned(vec![0, 1, 2, 3]) {
            return Err(format!("eager c1 first event mismatch: {e1:?}"));
        }
        let rev_pos = e1
            .iter()
            .position(|ev| *ev == RebalEvent::Revoked(vec![0, 1, 2, 3]))
            .ok_or_else(|| format!("eager c1 never revoked full [0,1,2,3]: {e1:?}"))?;
        let second_assign_pos = e1
            .iter()
            .skip(1)
            .position(|ev| matches!(ev, RebalEvent::Assigned(ps) if ps.len() == 2))
            .map(|i| i + 1)
            .ok_or_else(|| format!("eager c1 missing post-rebalance 2-partition assignment: {e1:?}"))?;
        if rev_pos >= second_assign_pos {
            return Err(format!(
                "eager c1 RebalanceListener violated revoke-before-assign ordering: {e1:?}"
            ));
        }

        let batch2: Vec<OracleWrite> = (40..60)
            .map(|i| OracleWrite {
                partition: Some(i % partitions),
                key: Some(format!("ac-{i:03}").into_bytes()),
                value: Some(format!("v-{i:03}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        oracle_produce_batch(cfg, &topic_eager, "none", None, &batch2)?;

        let stop_b2 = Rc::new(Cell::new(false));
        let seen2_shared = Rc::new(RefCell::new(BTreeSet::new()));
        let seen1_rc = Rc::new(seen1);

        let sb1 = Rc::clone(&stop_b2);
        let k1 = Rc::clone(&seen2_shared);
        let s1_ref = Rc::clone(&seen1_rc);
        let hb1 = glommio::spawn_local(async move {
            while !sb1.get() {
                for g in c1.poll().await.map_err(|e| format!("c1 b2 poll: {e}"))? {
                    for r in g.iter() {
                        let k = String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned();
                        if s1_ref.contains(&k) {
                            return Err(format!(
                                "replayed auto-committed key `{k}` after eager rebalance"
                            ));
                        }
                        k1.borrow_mut().insert(k);
                    }
                }
                glommio::timer::sleep(Duration::from_millis(20)).await;
            }
            let _ = c1.unsubscribe().await;
            Ok::<(), String>(())
        });

        let sb2 = Rc::clone(&stop_b2);
        let k2 = Rc::clone(&seen2_shared);
        let s2_ref = Rc::clone(&seen1_rc);
        let hb2 = glommio::spawn_local(async move {
            while !sb2.get() {
                for g in c2.poll().await.map_err(|e| format!("c2 b2 poll: {e}"))? {
                    for r in g.iter() {
                        let k = String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned();
                        if s2_ref.contains(&k) {
                            return Err(format!(
                                "c2 replayed auto-committed key `{k}` after eager rebalance"
                            ));
                        }
                        k2.borrow_mut().insert(k);
                    }
                }
                glommio::timer::sleep(Duration::from_millis(20)).await;
            }
            let _ = c2.unsubscribe().await;
            Ok::<(), String>(())
        });

        let deadline_b2 = Instant::now() + Duration::from_secs(12);
        while seen2_shared.borrow().len() < 20 && Instant::now() < deadline_b2 {
            glommio::timer::sleep(Duration::from_millis(50)).await;
        }
        stop_b2.set(true);
        hb1.await?;
        hb2.await?;
        let seen2_len = seen2_shared.borrow().len();
        if seen2_len != 20 {
            return Err(format!("post-rebalance consumed {seen2_len}/20"));
        }

        let coop_events = Rc::new(RefCell::new(Vec::new()));
        let mut cc1 = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-22-cc1",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        cc1.set_group_timeouts(Duration::from_secs(6), Duration::from_secs(6));
        cc1.set_rebalance_listener(Box::new(RecordingListener {
            events: Rc::clone(&coop_events),
        }));
        cc1.subscribe(
            &group_coop,
            vec![topic_coop.clone()],
            Box::new(CooperativeStickyAssignor),
            EARLIEST,
        )
        .await
        .map_err(|e| format!("cc1 subscribe coop: {e}"))?;

        let deadline_c1 = Instant::now() + Duration::from_secs(15);
        while cc1.assignments().count() < 4 && Instant::now() < deadline_c1 {
            let _ = cc1.poll().await.map_err(|e| format!("cc1 initial poll: {e}"))?;
        }

        let mut cc2 = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-22-cc2",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        cc2.set_group_timeouts(Duration::from_secs(6), Duration::from_secs(6));
        cc2.subscribe(
            &group_coop,
            vec![topic_coop.clone()],
            Box::new(CooperativeStickyAssignor),
            EARLIEST,
        )
        .await
        .map_err(|e| format!("cc2 subscribe coop: {e}"))?;

        let stop_coop = Rc::new(Cell::new(false));
        let b1_shared = Rc::new(RefCell::new(BTreeSet::new()));
        let b2_shared = Rc::new(RefCell::new(BTreeSet::new()));

        let sc1 = Rc::clone(&stop_coop);
        let b1s = Rc::clone(&b1_shared);
        let hc1 = glommio::spawn_local(async move {
            while !sc1.get() {
                cc1.poll().await.map_err(|e| format!("cc1 reb poll: {e}"))?;
                *b1s.borrow_mut() = cc1.assignments().map(|(_, p)| p).collect();
                glommio::timer::sleep(Duration::from_millis(20)).await;
            }
            let _ = cc1.unsubscribe().await;
            Ok::<(), String>(())
        });

        let sc2 = Rc::clone(&stop_coop);
        let b2s = Rc::clone(&b2_shared);
        let hc2 = glommio::spawn_local(async move {
            while !sc2.get() {
                cc2.poll().await.map_err(|e| format!("cc2 reb poll: {e}"))?;
                *b2s.borrow_mut() = cc2.assignments().map(|(_, p)| p).collect();
                glommio::timer::sleep(Duration::from_millis(20)).await;
            }
            let _ = cc2.unsubscribe().await;
            Ok::<(), String>(())
        });

        let deadline_c2 = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline_c2 {
            let b1 = b1_shared.borrow().clone();
            let b2 = b2_shared.borrow().clone();
            if b1.len() == 2 && b2.len() == 2 && b1.is_disjoint(&b2) {
                break;
            }
            glommio::timer::sleep(Duration::from_millis(50)).await;
        }
        stop_coop.set(true);
        hc1.await?;
        hc2.await?;

        let ce = coop_events.borrow().clone();
        let partial_revoke = ce
            .iter()
            .any(|ev| matches!(ev, RebalEvent::Revoked(ps) if ps.len() == 2));
        let full_revoke = ce
            .iter()
            .any(|ev| matches!(ev, RebalEvent::Revoked(ps) if ps.len() == 4));
        if !partial_revoke || full_revoke {
            return Err(format!(
                "cooperative-sticky must revoke ONLY moved subset (len=2, never len=4), got {ce:?}"
            ));
        }

        Ok::<String, String>(format!(
            "auto-commit persisted 40/40 (0 replay); eager listener [Assigned(4)->Revoked(4)->Assigned(2)]; coop partial revoke only ({} events)",
            ce.len()
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic_eager, topic_coop]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_23_out_of_range_and_delete_watermark<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let topic = unique_name("oor-wm");
    let mut admin =
        match connect_admin(transport.clone(), &cfg.brokers, "gkh-23-adm", cfg.credentials()).await {
            Ok(a) => a,
            Err(e) => return SuiteOutcome::Fail(e),
        };
    if let Err(e) = create_topic_wait(&mut admin, &topic, 2).await {
        return SuiteOutcome::Fail(e);
    }

    let res = async {
        let mut writes = Vec::new();
        for p in 0..2i32 {
            for i in 0..15i32 {
                writes.push(OracleWrite {
                    partition: Some(p),
                    key: Some(format!("p{p}-{i:02}").into_bytes()),
                    value: Some(format!("v{p}-{i:02}").into_bytes()),
                    timestamp_ms: None,
                    headers: Vec::new(),
                });
            }
        }
        oracle_produce_batch(cfg, &topic, "none", None, &writes)?;

        let tp0 = TopicPartition::new(&topic, 0);
        let tp1 = TopicPartition::new(&topic, 1);
        let trimmed = admin
            .delete_records(&[(tp0.clone(), 10), (tp1.clone(), 7)])
            .await
            .map_err(|e| format!("delete_records(p0<10, p1<7): {e}"))?;
        if trimmed.get(&tp0) != Some(&10) || trimmed.get(&tp1) != Some(&7) {
            return Err(format!("delete_records low watermarks mismatch: {trimmed:?}"));
        }

        let mut cons = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-23-cons",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        let begs = cons
            .beginning_offsets(&[tp0.clone(), tp1.clone()])
            .await
            .map_err(|e| format!("beginning_offsets: {e}"))?;
        let ends = cons
            .end_offsets(&[tp0.clone(), tp1.clone()])
            .await
            .map_err(|e| format!("end_offsets: {e}"))?;
        let rd_wm0 = oracle_watermarks(cfg, &topic, 0)?;
        let rd_wm1 = oracle_watermarks(cfg, &topic, 1)?;
        if begs.get(&tp0) != Some(&rd_wm0.0)
            || ends.get(&tp0) != Some(&rd_wm0.1)
            || begs.get(&tp1) != Some(&rd_wm1.0)
            || ends.get(&tp1) != Some(&rd_wm1.1)
            || rd_wm0 != (10, 15)
            || rd_wm1 != (7, 15)
        {
            return Err(format!(
                "watermarks mismatch: glommio beg={begs:?} end={ends:?}, rdkafka p0={rd_wm0:?} p1={rd_wm1:?}"
            ));
        }

        cons.set_prefetch(false);
        cons.assign(&topic, 0, 0)
            .await
            .map_err(|e| format!("assign stale offset 0: {e}"))?;
        match cons.poll().await {
            Err(Error::Broker { code: 1, .. }) => {}
            other => {
                return Err(format!(
                    "expected OFFSET_OUT_OF_RANGE (code 1) fetching deleted offset 0, got {other:?}"
                ));
            }
        }

        cons.seek_to(&topic, 0, rd_wm0.0);
        let mut p0_offsets = Vec::new();
        let deadline0 = Instant::now() + Duration::from_secs(10);
        while p0_offsets.len() < 5 && Instant::now() < deadline0 {
            for g in cons.poll().await.map_err(|e| format!("p0 recovery poll: {e}"))? {
                for r in g.iter() {
                    p0_offsets.push(r.offset());
                }
            }
        }
        if p0_offsets != vec![10, 11, 12, 13, 14] {
            return Err(format!(
                "p0 post-seek offsets mismatch: got {p0_offsets:?}, expected 10..15"
            ));
        }

        cons.seek_to(&topic, 0, 9999);
        match cons.poll().await {
            Err(Error::Broker { code: 1, .. }) => {}
            other => {
                return Err(format!(
                    "expected OFFSET_OUT_OF_RANGE (code 1) fetching beyond-end offset 9999, got {other:?}"
                ));
            }
        }

        let latest0 = cons
            .list_offset(&topic, 0, LATEST)
            .await
            .map_err(|e| format!("list_offset LATEST: {e}"))?;
        if latest0 != 15 {
            return Err(format!("expected LATEST=15 on p0, got {latest0}"));
        }

        let mut cons1 = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-23-cons1",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        cons1
            .assign(&topic, 1, EARLIEST)
            .await
            .map_err(|e| format!("assign p1 EARLIEST: {e}"))?;
        if cons1.position_of(&topic, 1) != Some(7) {
            return Err(format!(
                "assign EARLIEST after delete_records should resolve to 7, got {:?}",
                cons1.position_of(&topic, 1)
            ));
        }
        let mut p1_offsets = Vec::new();
        let deadline1 = Instant::now() + Duration::from_secs(10);
        while p1_offsets.len() < 8 && Instant::now() < deadline1 {
            for g in cons1.poll().await.map_err(|e| format!("p1 poll: {e}"))? {
                for r in g.iter() {
                    p1_offsets.push(r.offset());
                }
            }
        }
        if p1_offsets != vec![7, 8, 9, 10, 11, 12, 13, 14] {
            return Err(format!(
                "p1 EARLIEST offsets mismatch: got {p1_offsets:?}, expected 7..15"
            ));
        }

        Ok::<String, String>(String::from(
            "DeleteRecords watermarks match rdkafka (p0=10..15, p1=7..15); stale-low & high OOR(1) caught & recovered; EARLIEST resolved to 7",
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_24_mixed_roundrobin_and_sticky<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let topic_rr = unique_name("mix-rr");
    let group_rr = unique_name("mixg-rr");
    let topic_stk = unique_name("solo-stk");
    let group_stk = unique_name("solog-stk");
    let partitions = 6i32;

    let mut admin =
        match connect_admin(transport.clone(), &cfg.brokers, "gkh-24-adm", cfg.credentials()).await {
            Ok(a) => a,
            Err(e) => return SuiteOutcome::Fail(e),
        };
    if let Err(e) = create_topic_wait(&mut admin, &topic_rr, partitions).await {
        return SuiteOutcome::Fail(e);
    }
    if let Err(e) = create_topic_wait(&mut admin, &topic_stk, partitions).await {
        let _ = admin.delete_topics(&[topic_rr]).await;
        return SuiteOutcome::Fail(e);
    }

    let res = async {
        let mut gk = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-24-gk-rr",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        gk.set_group_timeouts(Duration::from_secs(6), Duration::from_secs(6));
        gk.subscribe(
            &group_rr,
            vec![topic_rr.clone()],
            Box::new(RoundRobinAssignor),
            EARLIEST,
        )
        .await
        .map_err(|e| format!("gk subscribe roundrobin: {e}"))?;

        let rd = OracleGroupMember::spawn(cfg, &group_rr, &topic_rr, "roundrobin")?;

        let mut gk_set = BTreeSet::new();
        let mut rd_set = BTreeSet::new();
        let deadline = Instant::now() + Duration::from_secs(25);
        while Instant::now() < deadline {
            let _ = gk.poll().await.map_err(|e| format!("gk rr join poll: {e}"))?;
            gk_set = gk.assignments().map(|(_, p)| p).collect();
            let snap = rd.snapshot();
            if let Some(err) = snap.error {
                return Err(err);
            }
            rd_set = snap.assigned;
            let union: BTreeSet<i32> = gk_set.union(&rd_set).copied().collect();
            if gk_set.len() == 3 && rd_set.len() == 3 && gk_set.is_disjoint(&rd_set) && union.len() == 6 {
                break;
            }
        }
        if gk_set.len() != 3 || rd_set.len() != 3 || !gk_set.is_disjoint(&rd_set) {
            return Err(format!(
                "mixed roundrobin failed to split 3+3: gk={gk_set:?}, rd={rd_set:?}"
            ));
        }

        let batch1: Vec<OracleWrite> = (0..60)
            .map(|i| OracleWrite {
                partition: Some(i % partitions),
                key: Some(format!("rr-{i:03}").into_bytes()),
                value: Some(format!("v-{i:03}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        oracle_produce_batch(cfg, &topic_rr, "none", None, &batch1)?;

        let mut gk_keys = BTreeSet::new();
        let deadline_d1 = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline_d1 {
            for g in gk.poll().await.map_err(|e| format!("gk rr data poll: {e}"))? {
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
        gk.commit().await.map_err(|e| format!("gk rr commit: {e}"))?;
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
        let union: BTreeSet<String> = gk_keys.union(&rd_keys).cloned().collect();
        if union.len() != 60 || !gk_keys.is_disjoint(&rd_keys) {
            return Err(format!(
                "mixed roundrobin mismatch: gk={}, rd={}, union={}",
                gk_keys.len(),
                rd_keys.len(),
                union.len()
            ));
        }

        let deadline_takeover = Instant::now() + Duration::from_secs(20);
        while gk.assignments().count() < 6 && Instant::now() < deadline_takeover {
            let _ = gk.poll().await.map_err(|e| format!("gk rr takeover poll: {e}"))?;
        }
        if gk.assignments().count() != 6 {
            return Err(format!(
                "mixed roundrobin takeover incomplete: {:?}",
                gk.assignments().collect::<Vec<_>>()
            ));
        }
        let _ = gk.unsubscribe().await;

        let mut s1 = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-24-s1",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        s1.set_group_timeouts(Duration::from_secs(6), Duration::from_secs(6));
        s1.subscribe(
            &group_stk,
            vec![topic_stk.clone()],
            Box::new(StickyAssignor),
            EARLIEST,
        )
        .await
        .map_err(|e| format!("s1 subscribe sticky: {e}"))?;

        let mut s2 = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-24-s2",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        s2.set_group_timeouts(Duration::from_secs(6), Duration::from_secs(6));
        s2.subscribe(
            &group_stk,
            vec![topic_stk.clone()],
            Box::new(StickyAssignor),
            EARLIEST,
        )
        .await
        .map_err(|e| format!("s2 subscribe sticky: {e}"))?;

        let stop_s2 = Rc::new(Cell::new(false));
        let s1_map = Rc::new(RefCell::new(BTreeSet::new()));
        let s2_map = Rc::new(RefCell::new(BTreeSet::new()));

        let f1 = Rc::clone(&stop_s2);
        let m1 = Rc::clone(&s1_map);
        let hs1 = glommio::spawn_local(async move {
            while !f1.get() {
                s1.poll().await.map_err(|e| format!("s1 poll: {e}"))?;
                *m1.borrow_mut() = s1.assignments().map(|(_, p)| p).collect();
                glommio::timer::sleep(Duration::from_millis(20)).await;
            }
            Ok::<Consumer<T>, String>(s1)
        });
        let f2 = Rc::clone(&stop_s2);
        let m2 = Rc::clone(&s2_map);
        let hs2 = glommio::spawn_local(async move {
            while !f2.get() {
                s2.poll().await.map_err(|e| format!("s2 poll: {e}"))?;
                *m2.borrow_mut() = s2.assignments().map(|(_, p)| p).collect();
                glommio::timer::sleep(Duration::from_millis(20)).await;
            }
            Ok::<Consumer<T>, String>(s2)
        });

        let deadline_s = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline_s {
            let a = s1_map.borrow().clone();
            let b = s2_map.borrow().clone();
            if a.len() == 3 && b.len() == 3 && a.is_disjoint(&b) {
                break;
            }
            glommio::timer::sleep(Duration::from_millis(50)).await;
        }
        stop_s2.set(true);
        let mut s1 = hs1.await?;
        let mut s2 = hs2.await?;
        let s1_initial: BTreeSet<i32> = s1.assignments().map(|(_, p)| p).collect();
        let s2_initial: BTreeSet<i32> = s2.assignments().map(|(_, p)| p).collect();
        if s1_initial.len() != 3 || s2_initial.len() != 3 || !s1_initial.is_disjoint(&s2_initial) {
            return Err(format!(
                "eager sticky 2-member split failed: s1={s1_initial:?}, s2={s2_initial:?}"
            ));
        }

        let mut s3 = build_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-24-s3",
            cfg.credentials(),
            IsolationLevel::ReadUncommitted,
        )
        .await?;
        s3.set_group_timeouts(Duration::from_secs(6), Duration::from_secs(6));
        s3.subscribe(
            &group_stk,
            vec![topic_stk.clone()],
            Box::new(StickyAssignor),
            EARLIEST,
        )
        .await
        .map_err(|e| format!("s3 subscribe sticky: {e}"))?;

        let stop_s3 = Rc::new(Cell::new(false));
        let p1_map = Rc::new(RefCell::new(BTreeSet::new()));
        let p2_map = Rc::new(RefCell::new(BTreeSet::new()));
        let p3_map = Rc::new(RefCell::new(BTreeSet::new()));

        let g1 = Rc::clone(&stop_s3);
        let q1 = Rc::clone(&p1_map);
        let t1 = glommio::spawn_local(async move {
            while !g1.get() {
                s1.poll().await.map_err(|e| format!("s1 s3-reb poll: {e}"))?;
                *q1.borrow_mut() = s1.assignments().map(|(_, p)| p).collect();
                glommio::timer::sleep(Duration::from_millis(20)).await;
            }
            let _ = s1.unsubscribe().await;
            Ok::<(), String>(())
        });
        let g2 = Rc::clone(&stop_s3);
        let q2 = Rc::clone(&p2_map);
        let t2 = glommio::spawn_local(async move {
            while !g2.get() {
                s2.poll().await.map_err(|e| format!("s2 s3-reb poll: {e}"))?;
                *q2.borrow_mut() = s2.assignments().map(|(_, p)| p).collect();
                glommio::timer::sleep(Duration::from_millis(20)).await;
            }
            let _ = s2.unsubscribe().await;
            Ok::<(), String>(())
        });
        let g3 = Rc::clone(&stop_s3);
        let q3 = Rc::clone(&p3_map);
        let t3 = glommio::spawn_local(async move {
            while !g3.get() {
                s3.poll().await.map_err(|e| format!("s3 s3-reb poll: {e}"))?;
                *q3.borrow_mut() = s3.assignments().map(|(_, p)| p).collect();
                glommio::timer::sleep(Duration::from_millis(20)).await;
            }
            let _ = s3.unsubscribe().await;
            Ok::<(), String>(())
        });

        let deadline_s3 = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline_s3 {
            let a = p1_map.borrow().clone();
            let b = p2_map.borrow().clone();
            let c = p3_map.borrow().clone();
            let all: BTreeSet<i32> = a
                .union(&b)
                .copied()
                .collect::<BTreeSet<_>>()
                .union(&c)
                .copied()
                .collect();
            if a.len() == 2 && b.len() == 2 && c.len() == 2 && all.len() == 6 {
                break;
            }
            glommio::timer::sleep(Duration::from_millis(50)).await;
        }
        stop_s3.set(true);
        t1.await?;
        t2.await?;
        t3.await?;
        let s1_after = p1_map.borrow().clone();
        let s2_after = p2_map.borrow().clone();
        let s3_after = p3_map.borrow().clone();

        let kept_s1 = s1_initial.intersection(&s1_after).count();
        let kept_s2 = s2_initial.intersection(&s2_after).count();
        if s1_after.len() != 2 || s2_after.len() != 2 || s3_after.len() != 2 || kept_s1 != 2 || kept_s2 != 2 {
            return Err(format!(
                "eager sticky did not preserve stickiness (expected kept=2 each): s1 {s1_initial:?}->{s1_after:?}, s2 {s2_initial:?}->{s2_after:?}, s3={s3_after:?}"
            ));
        }

        Ok::<String, String>(format!(
            "roundrobin(gk={gk_set:?}+rd={rd_set:?}, 60/60 disjoint + takeover); sticky 2->3 members kept 2/2 each (minimal 2 moves)"
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic_rr, topic_stk]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn build_static_consumer<T: Transport + Clone>(
    transport: T,
    brokers: &[String],
    client_id: &str,
    creds: Option<Credentials>,
    instance_id: &str,
) -> Result<Consumer<T>, String> {
    let mut b = Consumer::builder(transport)
        .bootstrap(brokers.to_vec())
        .client_id(client_id)
        .group_instance_id(instance_id)
        .isolation(IsolationLevel::ReadCommitted)
        .max_wait(Duration::from_millis(100));
    if let Some(c) = creds {
        b = b.credentials(c);
    }
    b.build()
        .await
        .map_err(|e| format!("Consumer::build({client_id}, instance={instance_id}): {e}"))
}

async fn suite_27_kip345_static_membership_and_fencing<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let topic = unique_name("static");
    let group_id = unique_name("staticg");
    let instance_id = "static-worker-01";
    let partitions = 4i32;

    let mut admin = match connect_admin(transport.clone(), &cfg.brokers, "gkh-27-adm", cfg.credentials()).await {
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
                key: Some(format!("st1-{i:02}").into_bytes()),
                value: Some(format!("v1-{i:02}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        oracle_produce_batch(cfg, &topic, "none", None, &batch1)?;

        let mut c1 = build_static_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-27-c1",
            cfg.credentials(),
            instance_id,
        )
        .await?;
        c1.set_group_timeouts(Duration::from_secs(20), Duration::from_secs(20));
        c1.subscribe(
            &group_id,
            vec![topic.clone()],
            Box::new(CooperativeStickyAssignor),
            EARLIEST,
        )
        .await
        .map_err(|e| format!("c1 subscribe: {e}"))?;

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
            .ok_or_else(|| String::from("c1 missing stable group metadata"))?;
        if meta1.group_instance_id() != Some(instance_id) {
            return Err(format!(
                "c1 group_metadata.group_instance_id() = {:?}, expected Some({instance_id:?})",
                meta1.group_instance_id()
            ));
        }
        c1.commit().await.map_err(|e| format!("c1 commit: {e}"))?;
        drop(c1);

        let restart_start = Instant::now();
        let mut c2 = build_static_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-27-c2",
            cfg.credentials(),
            instance_id,
        )
        .await?;
        c2.set_group_timeouts(Duration::from_secs(20), Duration::from_secs(20));
        let c2_events = Rc::new(RefCell::new(Vec::<RebalEvent>::new()));
        c2.set_rebalance_listener(Box::new(RecordingListener {
            events: Rc::clone(&c2_events),
        }));
        c2.subscribe(
            &group_id,
            vec![topic.clone()],
            Box::new(CooperativeStickyAssignor),
            EARLIEST,
        )
        .await
        .map_err(|e| format!("c2 subscribe: {e}"))?;

        let deadline2 = Instant::now() + Duration::from_secs(10);
        while c2.assignments().count() < partitions as usize && Instant::now() < deadline2 {
            let _ = c2.poll().await.map_err(|e| format!("c2 rejoin poll: {e}"))?;
        }
        let takeover_ms = restart_start.elapsed().as_millis();
        if c2.assignments().count() != partitions as usize {
            return Err(format!(
                "c2 static rolling restart did not inherit all 4 partitions: {:?}",
                c2.assignments().collect::<Vec<_>>()
            ));
        }

        let batch2: Vec<OracleWrite> = (20..28)
            .map(|i| OracleWrite {
                partition: Some(i % partitions),
                key: Some(format!("st2-{i:02}").into_bytes()),
                value: Some(format!("v2-{i:02}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        oracle_produce_batch(cfg, &topic, "none", None, &batch2)?;

        let mut seen2 = BTreeSet::new();
        let deadline3 = Instant::now() + Duration::from_secs(12);
        while seen2.len() < 8 && Instant::now() < deadline3 {
            for g in c2.poll().await.map_err(|e| format!("c2 data poll: {e}"))? {
                for r in g.iter() {
                    seen2.insert(String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned());
                }
            }
        }
        if seen2.len() != 8 || seen2.iter().any(|k| !k.starts_with("st2-")) {
            return Err(format!(
                "c2 static restart expected 8 fresh st2-* records, got {seen2:?}"
            ));
        }
        c2.commit().await.map_err(|e| format!("c2 commit: {e}"))?;
        c2_events.borrow_mut().clear();

        let mut c3 = build_static_consumer(
            transport.clone(),
            &cfg.brokers,
            "gkh-27-c3",
            cfg.credentials(),
            instance_id,
        )
        .await?;
        c3.set_group_timeouts(Duration::from_secs(20), Duration::from_secs(20));
        c3.subscribe(
            &group_id,
            vec![topic.clone()],
            Box::new(CooperativeStickyAssignor),
            EARLIEST,
        )
        .await
        .map_err(|e| format!("c3 subscribe: {e}"))?;

        let deadline4 = Instant::now() + Duration::from_secs(12);
        while c3.assignments().count() < partitions as usize && Instant::now() < deadline4 {
            let _ = c3.poll().await.map_err(|e| format!("c3 fencing poll: {e}"))?;
        }
        if c3.assignments().count() != partitions as usize {
            return Err(String::from("c3 failed to take over static instance slot"));
        }

        let mut fenced = false;
        let deadline5 = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline5 {
            match c2.heartbeat().await {
                Err(Error::Broker { code: 82, .. }) => {
                    fenced = true;
                    break;
                }
                Ok(_) => glommio::timer::sleep(Duration::from_millis(100)).await,
                Err(e) => {
                    return Err(format!(
                        "zombie c2 expected FENCED_INSTANCE_ID (82), got {e:?}"
                    ));
                }
            }
        }
        if !fenced {
            return Err(String::from(
                "zombie c2 did not receive FENCED_INSTANCE_ID (82) after c3 took over static slot",
            ));
        }
        if c2.assignments().count() != 0 || c2.group_metadata().is_some() {
            return Err(format!(
                "fenced c2 retained assignments or metadata: assigns={}",
                c2.assignments().count()
            ));
        }
        if *c2_events.borrow() != vec![RebalEvent::Revoked(vec![0, 1, 2, 3])] {
            return Err(format!(
                "fenced c2 listener events mismatch: got {:?}, expected [Revoked([0, 1, 2, 3])]",
                c2_events.borrow()
            ));
        }

        match c2.heartbeat().await {
            Err(Error::Broker { code: 82, .. }) => {}
            other => {
                return Err(format!(
                    "sticky-fenced c2 second heartbeat expected code 82, got {other:?}"
                ));
            }
        }
        c3.heartbeat()
            .await
            .map_err(|e| format!("c3 must remain unfenced after zombie c2 retry: {e}"))?;

        let batch3: Vec<OracleWrite> = (28..32)
            .map(|i| OracleWrite {
                partition: Some(i % partitions),
                key: Some(format!("st3-{i:02}").into_bytes()),
                value: Some(format!("v3-{i:02}").into_bytes()),
                timestamp_ms: None,
                headers: Vec::new(),
            })
            .collect();
        oracle_produce_batch(cfg, &topic, "none", None, &batch3)?;

        let mut seen3 = BTreeSet::new();
        let deadline6 = Instant::now() + Duration::from_secs(12);
        while seen3.len() < 4 && Instant::now() < deadline6 {
            for g in c3.poll().await.map_err(|e| format!("c3 data poll: {e}"))? {
                for r in g.iter() {
                    seen3.insert(String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned());
                }
            }
        }
        if seen3.len() != 4 {
            return Err(format!("c3 read {}/4 records before EOS commit", seen3.len()));
        }
        let meta3 = c3
            .group_metadata()
            .ok_or_else(|| String::from("c3 missing stable group metadata"))?;
        if meta3.group_instance_id() != Some(instance_id) {
            return Err(format!(
                "c3 group_instance_id mismatch: {:?}",
                meta3.group_instance_id()
            ));
        }

        let txn_id = unique_name("txn-st");
        let mut pb = Producer::builder(transport.clone())
            .bootstrap(cfg.brokers.clone())
            .client_id("gkh-27-txp")
            .transactional_id(&txn_id);
        if let Some(c) = cfg.credentials() {
            pb = pb.credentials(c);
        }
        let mut txp = pb
            .build()
            .await
            .map_err(|e| format!("build transactional producer: {e}"))?;
        txp.begin_transaction()
            .map_err(|e| format!("begin_transaction: {e}"))?;
        txp.send_offsets_to_transaction(&c3.positions(), &meta3)
            .await
            .map_err(|e| format!("send_offsets_to_transaction(static): {e}"))?;
        txp.commit_transaction()
            .await
            .map_err(|e| format!("commit_transaction: {e}"))?;

        c3.unsubscribe()
            .await
            .map_err(|e| format!("c3 unsubscribe: {e}"))?;

        Ok::<String, String>(format!(
            "rolling restart ({takeover_ms} ms, 20+8 records); zombie FENCED_INSTANCE_ID(82) + single Revoked + sticky non-rejoin; EOS TxnOffsetCommit OK"
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}
