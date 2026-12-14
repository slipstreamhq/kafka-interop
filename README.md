# `kafka-interop`

> [!WARNING]
> **NB: Beta software — use with caution.** This harness is in beta and under active development; CLI flags and target scripts may change without further notice.

Standalone Rust **Differential & Chaos Kafka Interoperability Harness** using **C `librdkafka`** (`rdkafka 0.37`, synchronous `BaseProducer`/`BaseConsumer`, zero Tokio) as an independent reference oracle, paired with a Kafka-wire-aware TCP chaos proxy, ephemeral MIT `krb5kdc`, live HTTPS OIDC/AWS Pod Identity servers, Redpanda Schema Registry, KIP-714 `ClientTelemetry` broker plugin, and surgical 3-broker RF=3 broker-kill failover across **three independent broker engines**:

- **Apache Kafka `3.9.0`, `4.0.0` (KIP-848 GA + KIP-714), & `4.1.0` (KIP-932 Share Groups)** (KRaft, JVM)
- **Redpanda `v24.2.7`** (Raft, C++/Seastar, + built-in Schema Registry)
- **Confluent Platform `cp-kafka:7.9.0`** (KRaft, JVM)

Keeping the `librdkafka` C/CMake oracle in its own standalone repository keeps [`glommio/glommio-kafka`](https://github.com/glommio/glommio-kafka) and [`slipstreamhq/barnabas`](https://github.com/slipstreamhq/barnabas) 100% pure Rust (`#![forbid(unsafe_code)]`, zero C/FFI).

---

## Coverage Matrix (**15 Targets / 37 Suites / 155 PASS / 30 ApiKeys**)

| Target Group | Profiles | Suites | What It Verifies Live |
|---|---|---:|---|
| `redpanda` | `core` + `security` | `23 + 11` | Plaintext + Chaos + Built-in Schema Registry (`35`), TLS 1.3 + `SCRAM-SHA-512` + TLS Chaos |
| `apache` | `core` + 4× `security` | `22 + 42` | Plaintext + Chaos, mTLS + Chaos, `SASL_SSL/PLAIN`, `SASL_SSL/OAUTHBEARER` (+ live HTTPS OIDC & AWS Pod Identity), `SASL_PLAINTEXT/SCRAM-SHA-256` |
| `apache-gssapi` | `gssapi` | `2` | Ephemeral MIT `krb5kdc` + Apache Kafka 3.9 `SASL_SSL/GSSAPI` (`slipstreamhq/krb5-gss` vs OpenJDK JGSS) |
| `apache40` | `kip848` | `5` | Apache Kafka 4.0 KIP-848 GA (`28..=31`, mixed `librdkafka 2.12.1`) + KIP-714 Client Telemetry (`34`) |
| `apache41` | `share` | `2` | Apache Kafka 4.1 KIP-932 Share Groups (`36..=37`: 1-partition competing consumers, `Accept`/`Release`/`Reject`, implicit-ack `close()`) |
| `confluent` | `core` + `security` | `22 + 11` | Confluent Platform `cp-kafka 7.9` Plaintext + Chaos + TLS 1.3 |
| `apache-cluster`, `redpanda-cluster`, `confluent-cluster` | `cluster` | `3 × 5` | 3-broker RF=3 (`min.isr=2`) fan-out and surgical live container-stop failover for exact partition leader, Group Coordinator, and Txn Coordinator |

---

## Quick Start

Requires `podman` (or `docker` via `CONTAINER_RUNTIME=docker`), `openssl`, `cmake`, and OpenSSL development headers (plus optional host MIT `krb5kdc`/`kdb5_util`/`kadmin.local` for `apache-gssapi`):

```bash
# Run the full 15-target striped matrix
./run.sh

# Run specific targets
KAFKA_INTEROP_TARGETS=apache-gssapi,apache40,apache41 ./run.sh
KAFKA_INTEROP_TARGETS=redpanda,apache ./run.sh

# Filter to specific suite(s)
KAFKA_INTEROP_TARGETS=redpanda KAFKA_INTEROP_FILTER=35_schema_registry ./run.sh

# Test an unpublished local glommio-kafka or barnabas checkout without editing Cargo.toml
LOCAL_GLOMMIO_KAFKA=../glommio-kafka KAFKA_INTEROP_TARGETS=apache41 ./run.sh
LOCAL_BARNABAS=../barnabas LOCAL_GLOMMIO_KAFKA=../glommio-kafka KAFKA_INTEROP_TARGETS=apache-gssapi ./run.sh
```

---

## License

Dual-licensed under either [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE) at your option.
