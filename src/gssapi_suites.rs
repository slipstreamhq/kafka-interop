//! Live pure-Rust Kerberos 5 `SASL/GSSAPI` suites (`32..=33`) against a real
//! MIT `krb5kdc` and live Apache Kafka 3.9 `SASL_SSL/GSSAPI` (Java JGSS).

use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use barnabas_client::{Admin, Consumer, Producer};
use bytes::Bytes;
use glommio_kafka::{
    CompressionCodec, CooperativeStickyAssignor, Credentials, EARLIEST, Error, GssapiConfig,
    IsolationLevel, NewTopic, ProducerRecord, TopicPartition, Transport,
};

use crate::{config::HarnessConfig, suites::SuiteOutcome};

fn unique_name(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("gkhgss-{prefix}-{nanos}")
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

/// Runs live MIT Kerberos 5 `SASL/GSSAPI` interoperability suites (`32..=33`).
pub async fn run_gssapi_suites<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> Vec<(String, SuiteOutcome)> {
    let f = cfg.filter.as_deref();
    vec![
        run_one("32_gssapi_keytab_lifecycle_and_eos", f, || {
            suite_32_keytab_lifecycle_and_eos(cfg, transport.clone())
        })
        .await,
        run_one("33_gssapi_ccache_password_and_negatives", f, || {
            suite_33_ccache_password_and_negatives(cfg, transport.clone())
        })
        .await,
    ]
}

async fn suite_32_keytab_lifecycle_and_eos<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let Some(creds) = cfg.credentials() else {
        return SuiteOutcome::Fail(String::from("GSSAPI credentials not configured"));
    };
    let topic = unique_name("kt");
    let out_topic = unique_name("kt-out");
    let group_id = unique_name("ktg");

    let mut admin = match Admin::connect_with_credentials(
        transport.clone(),
        &cfg.brokers,
        "gkh-32-adm",
        Some(creds.clone()),
    )
    .await
    {
        Ok(a) => a,
        Err(e) => return SuiteOutcome::Fail(format!("GSSAPI keytab Admin::connect: {e}")),
    };

    if let Err(e) = admin
        .create_topics(&[
            NewTopic::new(&topic, 2, 1),
            NewTopic::new(&out_topic, 1, 1),
        ])
        .await
    {
        return SuiteOutcome::Fail(format!("create_topics: {e}"));
    }

    let res = async {
        let mut prod = Producer::builder(transport.clone())
            .bootstrap(cfg.brokers.clone())
            .client_id("gkh-32-prod")
            .credentials(creds.clone())
            .compression(CompressionCodec::Lz4)
            .build()
            .await
            .map_err(|e| format!("GSSAPI Producer::build: {e}"))?;

        let recs: Vec<ProducerRecord> = (0..12)
            .map(|i| {
                ProducerRecord::new(
                    Some(Bytes::from(format!("gss-k-{i:02}"))),
                    Some(Bytes::from(format!("gss-v-{i:02}"))),
                )
                .with_header("auth", Some(Bytes::from_static(b"kerberos-v5")))
            })
            .collect();
        for (idx, r) in recs.iter().enumerate() {
            prod.send(&topic, (idx % 2) as i32, std::slice::from_ref(r))
                .await
                .map_err(|e| format!("send({idx}): {e}"))?;
        }

        let mut cons: Consumer<T> = Consumer::builder(transport.clone())
            .bootstrap(cfg.brokers.clone())
            .client_id("gkh-32-cons")
            .credentials(creds.clone())
            .isolation(IsolationLevel::ReadCommitted)
            .max_wait(Duration::from_millis(100))
            .build()
            .await
            .map_err(|e| format!("GSSAPI Consumer::build: {e}"))?;
        cons.subscribe(
            &group_id,
            vec![topic.clone()],
            Box::new(CooperativeStickyAssignor),
            EARLIEST,
        )
        .await
        .map_err(|e| format!("subscribe: {e}"))?;

        let mut seen = BTreeSet::new();
        let deadline = Instant::now() + Duration::from_secs(15);
        while seen.len() < 12 && Instant::now() < deadline {
            for g in cons.poll().await.map_err(|e| format!("poll: {e}"))? {
                for r in g.iter() {
                    let headers = r.headers().map_err(|e| format!("headers decode: {e}"))?;
                    let hval = headers
                        .iter()
                        .find(|(k, _)| k.as_ref() == b"auth")
                        .and_then(|(_, v)| v.as_deref());
                    if hval != Some(b"kerberos-v5".as_slice()) {
                        return Err(format!("header mismatch under GSSAPI: {hval:?}"));
                    }
                    seen.insert(String::from_utf8_lossy(r.key_bytes().unwrap_or(&[])).into_owned());
                }
            }
        }
        if seen.len() != 12 {
            return Err(format!("GSSAPI consumer read {}/12 records", seen.len()));
        }

        let meta = cons
            .group_metadata()
            .ok_or_else(|| String::from("missing group_metadata"))?;
        let mut txp = Producer::builder(transport.clone())
            .bootstrap(cfg.brokers.clone())
            .client_id("gkh-32-txp")
            .credentials(creds)
            .transactional_id(unique_name("txn"))
            .build()
            .await
            .map_err(|e| format!("GSSAPI txn Producer::build: {e}"))?;
        txp.begin_transaction()
            .map_err(|e| format!("begin_transaction: {e}"))?;
        txp.send(
            &out_topic,
            0,
            &[ProducerRecord::new(None, Some(Bytes::from_static(b"eos-gssapi-ok")))],
        )
        .await
        .map_err(|e| format!("txn send: {e}"))?;
        let offsets: BTreeMap<TopicPartition, i64> = cons.positions();
        txp.send_offsets_to_transaction(&offsets, &meta)
            .await
            .map_err(|e| format!("send_offsets_to_transaction: {e}"))?;
        txp.commit_transaction()
            .await
            .map_err(|e| format!("commit_transaction: {e}"))?;
        let _ = cons.unsubscribe().await;

        Ok::<String, String>(String::from(
            "MIT keytab -> AS/TGS -> RFC 4121 AP-REQ/AP-REP + Wrap -> Admin/Producer/Consumer/EOS 12/12 OK",
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic, out_topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}

async fn suite_33_ccache_password_and_negatives<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> SuiteOutcome {
    let Some(kdc) = cfg.krb5_kdc.as_deref() else {
        return SuiteOutcome::Fail(String::from("missing --krb5-kdc"));
    };
    let Some(principal) = cfg.sasl_user.as_deref() else {
        return SuiteOutcome::Fail(String::from("missing --sasl-user principal"));
    };
    let mut checked = Vec::new();

    if let Some(ccache_path) = cfg.krb5_ccache.as_ref() {
        let mut cc_cfg = GssapiConfig::ccache(Some(ccache_path.clone())).with_kdc(kdc);
        if let Some(conf) = cfg.krb5_conf.as_ref() {
            cc_cfg = cc_cfg.with_krb5_conf(conf);
        }
        let mut adm = match Admin::connect_with_credentials(
            transport.clone(),
            &cfg.brokers,
            "gkh-33-ccache",
            Some(Credentials::gssapi(cc_cfg)),
        )
        .await
        {
            Ok(a) => a,
            Err(e) => return SuiteOutcome::Fail(format!("MIT ccache GSSAPI auth failed: {e}")),
        };
        if let Err(e) = adm.describe_cluster().await {
            return SuiteOutcome::Fail(format!("ccache describe_cluster: {e}"));
        }
        checked.push("kinit FILE: ccache verified");
    }

    if let Some(password) = cfg.sasl_pass.as_deref() {
        let mut pw_cfg = GssapiConfig::password(principal, password).with_kdc(kdc);
        if let Some(conf) = cfg.krb5_conf.as_ref() {
            pw_cfg = pw_cfg.with_krb5_conf(conf);
        }
        let mut adm = match Admin::connect_with_credentials(
            transport.clone(),
            &cfg.brokers,
            "gkh-33-pw",
            Some(Credentials::gssapi(pw_cfg)),
        )
        .await
        {
            Ok(a) => a,
            Err(e) => {
                return SuiteOutcome::Fail(format!(
                    "password PA-ETYPE-INFO2 AS-REQ GSSAPI auth failed: {e}"
                ));
            }
        };
        if let Err(e) = adm.describe_cluster().await {
            return SuiteOutcome::Fail(format!("password describe_cluster: {e}"));
        }
        checked.push("password PA-ETYPE-INFO2 AS-REQ verified");
    }

    let bad_pw = GssapiConfig::password(principal, "definitely-wrong-password").with_kdc(kdc);
    let err_pw = Admin::connect_with_credentials(
        transport.clone(),
        &cfg.brokers,
        "gkh-33-badpw",
        Some(Credentials::gssapi(bad_pw)),
    )
    .await
    .err();
    if !matches!(err_pw, Some(Error::Sasl(_))) {
        return SuiteOutcome::Fail(format!(
            "wrong Kerberos password expected Error::Sasl, got {err_pw:?}"
        ));
    }
    checked.push("wrong password rejected");

    if let Some(kt_path) = cfg.krb5_keytab.as_ref() {
        let bad_spn = GssapiConfig::keytab(principal, kt_path)
            .with_kdc(kdc)
            .with_service_name("nonexistentservice");
        let err_spn = Admin::connect_with_credentials(
            transport,
            &cfg.brokers,
            "gkh-33-badspn",
            Some(Credentials::gssapi(bad_spn)),
        )
        .await
        .err();
        if !matches!(err_spn, Some(Error::Sasl(_))) {
            return SuiteOutcome::Fail(format!(
                "unknown service principal expected Error::Sasl, got {err_spn:?}"
            ));
        }
        checked.push("unknown SPN rejected");
    }

    SuiteOutcome::Pass(checked.join(", "))
}
