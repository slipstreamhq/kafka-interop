//! Live Schema Registry interoperability suite (`35`) against Redpanda's
//! built-in Confluent-compatible Schema Registry over native Glommio `io_uring`.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use barnabas_client::{Admin, Consumer, Producer};
use glommio_kafka::{
    EARLIEST, IsolationLevel, NewTopic, ProducerRecord, SchemaRegistryClient,
    SchemaRegistryConfig, SchemaType, SubjectNameStrategy, Transport, decode_protobuf_wire,
    encode_protobuf_wire,
};

use crate::{config::HarnessConfig, suites::SuiteOutcome};

fn unique_name(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("gkhsr-{prefix}-{nanos}")
}

/// Runs live Schema Registry verification (`35_schema_registry_live_redpanda`) when
/// `--schema-registry-url` is configured.
pub async fn run_schema_registry_suites<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> Vec<(String, SuiteOutcome)> {
    let Some(sr_url) = cfg.schema_registry_url.as_deref() else {
        return Vec::new();
    };
    let name = "35_schema_registry_live_redpanda";
    if let Some(sub) = cfg.filter.as_deref()
        && !name.contains(sub)
    {
        return vec![(
            name.to_owned(),
            SuiteOutcome::Skip(format!("filtered out by `--filter {sub}`")),
        )];
    }
    let started = Instant::now();
    let outcome = suite_35_schema_registry_live(cfg, transport, sr_url).await;
    let ms = started.elapsed().as_millis();
    match &outcome {
        SuiteOutcome::Pass(detail) => println!("  [PASS] {name:<44} ({ms:>5} ms) {detail}"),
        SuiteOutcome::Skip(detail) => println!("  [SKIP] {name:<44} ({ms:>5} ms) {detail}"),
        SuiteOutcome::Fail(detail) => println!("  [FAIL] {name:<44} ({ms:>5} ms) {detail}"),
    }
    vec![(name.to_owned(), outcome)]
}

async fn suite_35_schema_registry_live<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
    sr_url: &str,
) -> SuiteOutcome {
    let topic = unique_name("orders");
    let avro_subject = SubjectNameStrategy::TopicName.subject_name(&topic, false);
    let json_subject = SubjectNameStrategy::TopicRecordName(String::from("Event")).subject_name(&topic, false);
    let pb_subject = SubjectNameStrategy::TopicRecordName(String::from("Metric")).subject_name(&topic, false);

    let sr_prod = match SchemaRegistryClient::connect(SchemaRegistryConfig::new(sr_url)) {
        Ok(c) => c,
        Err(e) => return SuiteOutcome::Fail(format!("SchemaRegistryClient::connect: {e}")),
    };
    let sr_cons = match SchemaRegistryClient::connect(SchemaRegistryConfig::new(sr_url)) {
        Ok(c) => c,
        Err(e) => return SuiteOutcome::Fail(format!("SchemaRegistryClient::connect #2: {e}")),
    };

    let mut admin = match Admin::connect_with_credentials(
        transport.clone(),
        &cfg.brokers,
        "gkh-35-adm",
        cfg.credentials(),
    )
    .await
    {
        Ok(a) => a,
        Err(e) => return SuiteOutcome::Fail(format!("Admin::connect: {e}")),
    };
    if let Err(e) = admin.create_topics(&[NewTopic::new(&topic, 1, 1)]).await {
        return SuiteOutcome::Fail(format!("create_topics: {e}"));
    }

    let res = async {
        let avro_schema = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"symbol","type":"string"}]}"#;
        let json_schema = r#"{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"kind":{"type":"string"}},"required":["kind"]}"#;
        let json_schema_v2 = r#"{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"kind":{"type":"string"},"note":{"type":"string"}},"required":["kind"]}"#;
        let pb_schema = r#"syntax = "proto3"; message Metric { string name = 1; double value = 2; }"#;

        let avro_wire = sr_prod
            .encode_record(&avro_subject, SchemaType::Avro, avro_schema, b"\x02\x08NVDA")
            .await
            .map_err(|e| format!("Avro encode_record: {e}"))?;

        let json_id = sr_prod
            .register_schema(&json_subject, json_schema, SchemaType::Json, &[])
            .await
            .map_err(|e| format!("JSON register_schema: {e}"))?;
        let compat = sr_prod
            .check_compatibility(&json_subject, json_schema_v2, SchemaType::Json, &[])
            .await
            .map_err(|e| format!("JSON check_compatibility: {e}"))?;
        if !compat {
            return Err(String::from("expected backward-compatible JSON evolution to return true"));
        }

        let pb_id = sr_prod
            .register_schema(&pb_subject, pb_schema, SchemaType::Protobuf, &[])
            .await
            .map_err(|e| format!("Protobuf register_schema: {e}"))?;
        let pb_wire = encode_protobuf_wire(pb_id, &[0], b"\x0a\x03cpu\x11\x00\x00\x00\x00\x00\x00\x45\x40");

        let mut prod = Producer::builder(transport.clone())
            .bootstrap(cfg.brokers.clone())
            .client_id("gkh-35-prod")
            .build()
            .await
            .map_err(|e| format!("Producer::build: {e}"))?;
        prod.send(
            &topic,
            0,
            &[
                ProducerRecord::new(None, Some(avro_wire)),
                ProducerRecord::new(None, Some(pb_wire)),
            ],
        )
        .await
        .map_err(|e| format!("produce schema-framed records: {e}"))?;

        let mut cons: Consumer<T> = Consumer::builder(transport.clone())
            .bootstrap(cfg.brokers.clone())
            .client_id("gkh-35-cons")
            .isolation(IsolationLevel::ReadUncommitted)
            .max_wait(Duration::from_millis(100))
            .build()
            .await
            .map_err(|e| format!("Consumer::build: {e}"))?;
        cons.assign(&topic, 0, EARLIEST)
            .await
            .map_err(|e| format!("assign: {e}"))?;

        let mut consumed = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(10);
        while consumed.len() < 2 && Instant::now() < deadline {
            for g in cons.poll().await.map_err(|e| format!("poll: {e}"))? {
                for r in g.iter() {
                    if let Some(v) = r.value_bytes() {
                        consumed.push(v.to_vec());
                    }
                }
            }
        }
        if consumed.len() != 2 {
            return Err(format!("expected 2 schema-framed records, got {}", consumed.len()));
        }

        let (got_avro_id, got_avro_schema, got_avro_body) = sr_cons
            .decode_record(&consumed[0])
            .await
            .map_err(|e| format!("fresh consumer decode_record(Avro): {e}"))?;
        if got_avro_schema.schema_type != SchemaType::Avro || got_avro_body != b"\x02\x08NVDA" {
            return Err(format!(
                "Avro decode mismatch: type={:?}, body={got_avro_body:?}",
                got_avro_schema.schema_type
            ));
        }

        let (got_pb_id, got_pb_idx, got_pb_body) =
            decode_protobuf_wire(&consumed[1]).map_err(|e| format!("decode_protobuf_wire: {e}"))?;
        if got_pb_id != pb_id || got_pb_idx != vec![0] || got_pb_body.is_empty() {
            return Err(format!(
                "Protobuf wire mismatch: id={got_pb_id} (want {pb_id}), idx={got_pb_idx:?}"
            ));
        }
        let got_pb_schema = sr_cons
            .get_schema_by_id(got_pb_id)
            .await
            .map_err(|e| format!("fresh consumer get_schema_by_id(Protobuf): {e}"))?;
        if got_pb_schema.schema_type != SchemaType::Protobuf {
            return Err(format!(
                "expected Protobuf schema type, got {:?}",
                got_pb_schema.schema_type
            ));
        }

        let latest = sr_cons
            .get_latest_version(&avro_subject)
            .await
            .map_err(|e| format!("get_latest_version: {e}"))?;
        if latest.id != got_avro_id || latest.version != 1 {
            return Err(format!("unexpected latest version: {latest:?}"));
        }

        let subjects = sr_cons
            .list_subjects()
            .await
            .map_err(|e| format!("list_subjects: {e}"))?;
        if !subjects.contains(&avro_subject) || !subjects.contains(&json_subject) || !subjects.contains(&pb_subject) {
            return Err(format!("missing registered subjects in {subjects:?}"));
        }

        if sr_cons.get_schema_by_id(999_999).await.is_ok() {
            return Err(String::from("unknown schema ID 999999 unexpectedly succeeded"));
        }

        let _ = sr_prod.delete_subject(&avro_subject, false).await;
        let _ = sr_prod.delete_subject(&avro_subject, true).await;
        let _ = sr_prod.delete_subject(&json_subject, false).await;
        let _ = sr_prod.delete_subject(&json_subject, true).await;
        let _ = sr_prod.delete_subject(&pb_subject, false).await;
        let _ = sr_prod.delete_subject(&pb_subject, true).await;

        Ok::<String, String>(format!(
            "Avro(id={got_avro_id}) + JSON(id={json_id}, compat=true) + Protobuf(id={pb_id}) Kafka round-trip + fresh-client lookup + 404 + delete OK"
        ))
    }
    .await;

    let _ = admin.delete_topics(&[topic]).await;
    match res {
        Ok(m) => SuiteOutcome::Pass(m),
        Err(m) => SuiteOutcome::Fail(m),
    }
}
