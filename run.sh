#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUNTIME="${CONTAINER_RUNTIME:-}"
if [[ -z "$RUNTIME" ]]; then
    if command -v podman >/dev/null 2>&1; then
        RUNTIME="podman"
    elif command -v docker >/dev/null 2>&1; then
        RUNTIME="docker"
    else
        echo "error: neither podman nor docker found in PATH" >&2
        exit 1
    fi
fi

APACHE_KAFKA_IMAGE="${APACHE_KAFKA_IMAGE:-docker.io/apache/kafka:3.9.0}"
APACHE_KAFKA_40_IMAGE="${APACHE_KAFKA_40_IMAGE:-docker.io/apache/kafka:4.0.0}"
APACHE_KAFKA_41_IMAGE="${APACHE_KAFKA_41_IMAGE:-docker.io/apache/kafka:4.1.0}"
REDPANDA_IMAGE="${REDPANDA_IMAGE:-docker.io/redpandadata/redpanda:v24.2.7}"
CONFLUENT_IMAGE="${CONFLUENT_IMAGE:-docker.io/confluentinc/cp-kafka:7.9.0}"

TARGETS="${KAFKA_INTEROP_TARGETS:-all}"
FILTER_ARGS=()
if [[ -n "${KAFKA_INTEROP_FILTER:-}" ]]; then
    FILTER_ARGS=(--filter "$KAFKA_INTEROP_FILTER")
fi

TMP_DIR="$(mktemp -d /tmp/glommio-kafka-interop.XXXXXX)"
CONTAINERS=()
NETWORKS=()
BG_PIDS=()

cleanup() {
    for pid in "${BG_PIDS[@]}"; do
        kill "$pid" >/dev/null 2>&1 || true
    done
    for cid in "${CONTAINERS[@]}"; do
        "$RUNTIME" rm -fv "$cid" >/dev/null 2>&1 || true
    done
    for net in "${NETWORKS[@]}"; do
        "$RUNTIME" network rm "$net" >/dev/null 2>&1 || true
    done
    rm -rf "$TMP_DIR"
}
trap cleanup EXIT

wait_log() {
    local cid="$1"
    local pattern="$2"
    local label="$3"
    local i
    for i in $(seq 1 200); do
        if "$RUNTIME" logs "$cid" 2>&1 | grep -q "$pattern"; then
            return 0
        fi
        if ! "$RUNTIME" ps -q --filter "name=^${cid}$" | grep -q .; then
            echo "error: $label exited prematurely:" >&2
            "$RUNTIME" logs "$cid" 2>&1 | tail -n 30 >&2
            return 1
        fi
        sleep 0.25
    done
    echo "error: timed out waiting for $label ($pattern)" >&2
    "$RUNTIME" logs "$cid" 2>&1 | tail -n 30 >&2
    return 1
}

echo "==> Building kafka-interop differential & chaos harness (librdkafka oracle)..."
PATCH_ARGS=()
if [[ -n "${LOCAL_GLOMMIO_KAFKA:-}" ]]; then
    ABS_GK="$(cd "$LOCAL_GLOMMIO_KAFKA" && pwd)"
    PATCH_ARGS+=(--config "patch.\"https://github.com/glommio/glommio-kafka\".glommio-kafka.path=\"$ABS_GK\"")
fi
if [[ -n "${LOCAL_BARNABAS:-}" ]]; then
    ABS_BN="$(cd "$LOCAL_BARNABAS" && pwd)"
    PATCH_ARGS+=(--config "patch.\"https://github.com/slipstreamhq/barnabas\".barnabas-core.path=\"$ABS_BN/barnabas-core\"")
    PATCH_ARGS+=(--config "patch.\"https://github.com/slipstreamhq/barnabas\".barnabas-client.path=\"$ABS_BN/barnabas-client\"")
fi
cargo build --manifest-path "$ROOT_DIR/Cargo.toml" "${PATCH_ARGS[@]}"
HARNESS="$ROOT_DIR/target/debug/kafka-interop"

echo "==> Generating ephemeral CA, broker, and mTLS client certificates..."
mkdir -p "$TMP_DIR/certs" "$TMP_DIR/conf"

cat >"$TMP_DIR/certs/ext.cnf" <<'EOF'
[v3_ca]
basicConstraints = critical,CA:TRUE
keyUsage = critical,keyCertSign,cRLSign
subjectKeyIdentifier = hash

[v3_srv]
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature,keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = DNS:localhost,IP:127.0.0.1

[v3_cli]
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature,keyEncipherment
extendedKeyUsage = clientAuth
EOF

openssl req -x509 -newkey rsa:2048 -nodes \
    -keyout "$TMP_DIR/certs/ca.key" -out "$TMP_DIR/certs/ca.crt" \
    -days 2 -subj "/CN=Glommio Kafka Test CA" \
    -config "$TMP_DIR/certs/ext.cnf" -extensions v3_ca >/dev/null 2>&1

openssl req -new -newkey rsa:2048 -nodes \
    -keyout "$TMP_DIR/certs/broker.key" -out "$TMP_DIR/certs/broker.csr" \
    -subj "/CN=localhost" >/dev/null 2>&1
openssl x509 -req -in "$TMP_DIR/certs/broker.csr" \
    -CA "$TMP_DIR/certs/ca.crt" -CAkey "$TMP_DIR/certs/ca.key" -CAcreateserial \
    -out "$TMP_DIR/certs/broker.crt" -days 2 \
    -extfile "$TMP_DIR/certs/ext.cnf" -extensions v3_srv >/dev/null 2>&1

openssl req -new -newkey rsa:2048 -nodes \
    -keyout "$TMP_DIR/certs/client.key" -out "$TMP_DIR/certs/client.csr" \
    -subj "/CN=glommio-mtls-client" >/dev/null 2>&1
openssl x509 -req -in "$TMP_DIR/certs/client.csr" \
    -CA "$TMP_DIR/certs/ca.crt" -CAkey "$TMP_DIR/certs/ca.key" -CAcreateserial \
    -out "$TMP_DIR/certs/client.crt" -days 2 \
    -extfile "$TMP_DIR/certs/ext.cnf" -extensions v3_cli >/dev/null 2>&1

cat "$TMP_DIR/certs/broker.key" "$TMP_DIR/certs/broker.crt" "$TMP_DIR/certs/ca.crt" \
    >"$TMP_DIR/certs/broker-keystore.pem"
chmod 0644 "$TMP_DIR/certs/"*

STATUS=0

should_run() {
    [[ "$TARGETS" == "all" || ",$TARGETS," == *",$1,"* ]]
}

if should_run "redpanda"; then
    RP_PLAIN="glommio-kafka-rp-plain-$$"
    RP_TLS="glommio-kafka-rp-tls-$$"

    echo "==> Starting Redpanda v24.2.7 (Plaintext + Chaos listener + Schema Registry, --profile core)..."
    "$RUNTIME" run -d --name "$RP_PLAIN" \
        -p 127.0.0.1:29192:9092 \
        -p 127.0.0.1:29199:9096 \
        -p 127.0.0.1:28081:8081 \
        "$REDPANDA_IMAGE" redpanda start \
            --smp 1 --memory 512M --overprovisioned \
            --kafka-addr internal://0.0.0.0:19092,plain://0.0.0.0:9092,chaos://0.0.0.0:9096 \
            --advertise-kafka-addr internal://127.0.0.1:19092,plain://127.0.0.1:29192,chaos://127.0.0.1:29196 \
            --pandaproxy-addr 0.0.0.0:8082 \
            --advertise-pandaproxy-addr 127.0.0.1:8082 \
            --schema-registry-addr 0.0.0.0:8081 >/dev/null
    CONTAINERS+=("$RP_PLAIN")

    wait_log "$RP_PLAIN" "Successfully started Redpanda" "Redpanda Plaintext"
    sleep 1

    "$HARNESS" \
        --name "Redpanda-24.2-Plaintext" \
        --profile core \
        --brokers "127.0.0.1:29192" \
        --security plaintext \
        --chaos-listen "127.0.0.1:29196" \
        --chaos-upstream "127.0.0.1:29199" \
        --schema-registry-url "http://127.0.0.1:28081" \
        "${FILTER_ARGS[@]}" || STATUS=1

    "$RUNTIME" rm -fv "$RP_PLAIN" >/dev/null 2>&1 || true

    echo "==> Starting Redpanda v24.2.7 (TLS 1.3 + SASL SCRAM-SHA-512 + TLS Chaos, --profile security)..."
    "$RUNTIME" run -d --name "$RP_TLS" \
        -p 127.0.0.1:29193:9093 \
        -p 127.0.0.1:29198:9097 \
        -p 127.0.0.1:29644:9644 \
        -v "$TMP_DIR/certs:/certs:ro,Z" \
        --entrypoint /usr/bin/rpk \
        "$REDPANDA_IMAGE" redpanda start \
            --mode dev-container --smp 1 --memory 512M --overprovisioned \
            --kafka-addr tls://0.0.0.0:9093,chaos_tls://0.0.0.0:9097 \
            --advertise-kafka-addr tls://localhost:29193,chaos_tls://localhost:29197 \
            --set redpanda.enable_sasl=true \
            --set 'redpanda.superusers=[rpadmin]' \
            --set 'redpanda.kafka_api_tls=[{name: tls, enabled: true, key_file: /certs/broker.key, cert_file: /certs/broker.crt, truststore_file: /certs/ca.crt, require_client_auth: false},{name: chaos_tls, enabled: true, key_file: /certs/broker.key, cert_file: /certs/broker.crt, truststore_file: /certs/ca.crt, require_client_auth: false}]' >/dev/null
    CONTAINERS+=("$RP_TLS")

    wait_log "$RP_TLS" "Successfully started Redpanda" "Redpanda TLS+SCRAM"
    sleep 1

    "$RUNTIME" exec "$RP_TLS" rpk security user create rpadmin -p rp-secret --mechanism scram-sha-512 \
        --api-urls 127.0.0.1:9644 >/dev/null
    sleep 1

    "$HARNESS" \
        --name "Redpanda-24.2-TLS-SCRAM512" \
        --profile security \
        --brokers "localhost:29193" \
        --security sasl_ssl \
        --tls-ca "$TMP_DIR/certs/ca.crt" \
        --sasl-mech scram-sha-512 \
        --sasl-user "rpadmin" \
        --sasl-pass "rp-secret" \
        --chaos-listen "127.0.0.1:29197" \
        --chaos-upstream "127.0.0.1:29198" \
        "${FILTER_ARGS[@]}" || STATUS=1

    "$RUNTIME" rm -fv "$RP_TLS" >/dev/null 2>&1 || true
fi

if should_run "apache"; then
    AK_NAME="glommio-kafka-apache-39-$$"
    echo "==> Starting Apache Kafka 3.9.0 KRaft (Plaintext + Chaos + mTLS + SASL_SSL/PLAIN + SASL_SSL/OAUTHBEARER + SASL_PLAINTEXT/SCRAM256)..."
    cat >"$TMP_DIR/conf/apache-server.properties" <<'EOF'
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9099
controller.listener.names=CONTROLLER
inter.broker.listener.name=INTERNAL
listeners=INTERNAL://127.0.0.1:19092,PLAINTEXT://0.0.0.0:9092,MTLS://0.0.0.0:9093,SASL_PLAIN_TLS://0.0.0.0:9094,SASL_SCRAM://0.0.0.0:9095,CHAOS://0.0.0.0:9096,CHAOS_MTLS://0.0.0.0:9097,CHAOS_SASL_TLS://0.0.0.0:9098,SASL_OAUTH_TLS://0.0.0.0:9100,CHAOS_OAUTH_TLS://0.0.0.0:9101,CONTROLLER://127.0.0.1:9099
advertised.listeners=INTERNAL://127.0.0.1:19092,PLAINTEXT://127.0.0.1:29092,MTLS://localhost:29093,SASL_PLAIN_TLS://localhost:29094,SASL_SCRAM://127.0.0.1:29095,CHAOS://127.0.0.1:29096,CHAOS_MTLS://localhost:29097,CHAOS_SASL_TLS://localhost:29098,SASL_OAUTH_TLS://localhost:29100,CHAOS_OAUTH_TLS://localhost:29101
listener.security.protocol.map=INTERNAL:PLAINTEXT,PLAINTEXT:PLAINTEXT,MTLS:SSL,SASL_PLAIN_TLS:SASL_SSL,SASL_SCRAM:SASL_PLAINTEXT,CHAOS:PLAINTEXT,CHAOS_MTLS:SSL,CHAOS_SASL_TLS:SASL_SSL,SASL_OAUTH_TLS:SASL_SSL,CHAOS_OAUTH_TLS:SASL_SSL,CONTROLLER:PLAINTEXT
sasl.enabled.mechanisms=PLAIN,SCRAM-SHA-256,OAUTHBEARER
listener.name.sasl_plain_tls.sasl.enabled.mechanisms=PLAIN
listener.name.sasl_plain_tls.plain.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="alice" password="alice-secret" user_alice="alice-secret";
listener.name.chaos_sasl_tls.sasl.enabled.mechanisms=PLAIN
listener.name.chaos_sasl_tls.plain.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="alice" password="alice-secret" user_alice="alice-secret";
listener.name.sasl_oauth_tls.sasl.enabled.mechanisms=OAUTHBEARER
listener.name.sasl_oauth_tls.oauthbearer.sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required unsecuredLoginStringClaim_sub="broker" unsecuredValidatorRequiredScope="kafka";
listener.name.sasl_oauth_tls.oauthbearer.sasl.login.callback.handler.class=org.apache.kafka.common.security.oauthbearer.internals.unsecured.OAuthBearerUnsecuredLoginCallbackHandler
listener.name.sasl_oauth_tls.oauthbearer.sasl.server.callback.handler.class=org.apache.kafka.common.security.oauthbearer.internals.unsecured.OAuthBearerUnsecuredValidatorCallbackHandler
listener.name.chaos_oauth_tls.sasl.enabled.mechanisms=OAUTHBEARER
listener.name.chaos_oauth_tls.oauthbearer.sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required unsecuredLoginStringClaim_sub="broker" unsecuredValidatorRequiredScope="kafka";
listener.name.chaos_oauth_tls.oauthbearer.sasl.login.callback.handler.class=org.apache.kafka.common.security.oauthbearer.internals.unsecured.OAuthBearerUnsecuredLoginCallbackHandler
listener.name.chaos_oauth_tls.oauthbearer.sasl.server.callback.handler.class=org.apache.kafka.common.security.oauthbearer.internals.unsecured.OAuthBearerUnsecuredValidatorCallbackHandler
listener.name.sasl_scram.sasl.enabled.mechanisms=SCRAM-SHA-256
listener.name.sasl_scram.scram-sha-256.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
ssl.keystore.type=PEM
ssl.keystore.location=/certs/broker-keystore.pem
ssl.truststore.type=PEM
ssl.truststore.location=/certs/ca.crt
listener.name.mtls.ssl.client.auth=required
listener.name.chaos_mtls.ssl.client.auth=required
listener.name.sasl_plain_tls.ssl.client.auth=none
listener.name.chaos_sasl_tls.ssl.client.auth=none
listener.name.sasl_oauth_tls.ssl.client.auth=none
listener.name.chaos_oauth_tls.ssl.client.auth=none
ssl.endpoint.identification.algorithm=
log.dirs=/tmp/kraft-logs
num.partitions=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=100
broker.session.timeout.ms=3000
broker.heartbeat.interval.ms=1000
replica.lag.time.max.ms=5000
auto.create.topics.enable=false
EOF
    chmod 0644 "$TMP_DIR/conf/apache-server.properties"

    "$RUNTIME" run -d --name "$AK_NAME" \
        -p 127.0.0.1:29092:9092 \
        -p 127.0.0.1:29093:9093 \
        -p 127.0.0.1:29094:9094 \
        -p 127.0.0.1:29095:9095 \
        -p 127.0.0.1:29099:9096 \
        -p 127.0.0.1:29107:9097 \
        -p 127.0.0.1:29108:9098 \
        -p 127.0.0.1:29100:9100 \
        -p 127.0.0.1:29111:9101 \
        -v "$TMP_DIR/certs:/certs:ro,Z" \
        -v "$TMP_DIR/conf/apache-server.properties:/etc/kafka/server.properties:ro,Z" \
        --entrypoint /bin/sh \
        "$APACHE_KAFKA_IMAGE" -c '
            CID="$(/opt/kafka/bin/kafka-storage.sh random-uuid)"
            /opt/kafka/bin/kafka-storage.sh format -t "$CID" -c /etc/kafka/server.properties \
                --add-scram "SCRAM-SHA-256=[name=scramuser,password=scram-secret]"
            exec /opt/kafka/bin/kafka-server-start.sh /etc/kafka/server.properties
        ' >/dev/null
    CONTAINERS+=("$AK_NAME")

    wait_log "$AK_NAME" "Kafka Server started" "Apache Kafka 3.9"
    sleep 1

    "$HARNESS" \
        --name "Apache-Kafka-3.9-Plaintext" \
        --profile core \
        --brokers "127.0.0.1:29092" \
        --security plaintext \
        --chaos-listen "127.0.0.1:29096" \
        --chaos-upstream "127.0.0.1:29099" \
        "${FILTER_ARGS[@]}" || STATUS=1

    "$HARNESS" \
        --name "Apache-Kafka-3.9-mTLS" \
        --profile security \
        --brokers "localhost:29093" \
        --security mtls \
        --tls-ca "$TMP_DIR/certs/ca.crt" \
        --tls-cert "$TMP_DIR/certs/client.crt" \
        --tls-key "$TMP_DIR/certs/client.key" \
        --chaos-listen "127.0.0.1:29097" \
        --chaos-upstream "127.0.0.1:29107" \
        "${FILTER_ARGS[@]}" || STATUS=1

    "$HARNESS" \
        --name "Apache-Kafka-3.9-SASL-PLAIN-TLS" \
        --profile security \
        --brokers "localhost:29094" \
        --security sasl_ssl \
        --tls-ca "$TMP_DIR/certs/ca.crt" \
        --sasl-mech plain \
        --sasl-user "alice" \
        --sasl-pass "alice-secret" \
        --chaos-listen "127.0.0.1:29098" \
        --chaos-upstream "127.0.0.1:29108" \
        "${FILTER_ARGS[@]}" || STATUS=1

    "$HARNESS" \
        --name "Apache-Kafka-3.9-SASL-OAUTHBEARER-TLS" \
        --profile security \
        --brokers "localhost:29100" \
        --security sasl_ssl \
        --tls-ca "$TMP_DIR/certs/ca.crt" \
        --oidc-server-cert "$TMP_DIR/certs/broker.crt" \
        --oidc-server-key "$TMP_DIR/certs/broker.key" \
        --sasl-mech oauthbearer \
        --sasl-user "oauthuser" \
        --sasl-pass "kafka" \
        --chaos-listen "127.0.0.1:29101" \
        --chaos-upstream "127.0.0.1:29111" \
        "${FILTER_ARGS[@]}" || STATUS=1

    "$HARNESS" \
        --name "Apache-Kafka-3.9-SASL-SCRAM256" \
        --profile security \
        --brokers "127.0.0.1:29095" \
        --security sasl_plaintext \
        --sasl-mech scram-sha-256 \
        --sasl-user "scramuser" \
        --sasl-pass "scram-secret" \
        --skip-chaos \
        "${FILTER_ARGS[@]}" || STATUS=1

    "$RUNTIME" rm -fv "$AK_NAME" >/dev/null 2>&1 || true
fi

if should_run "apache40"; then
    AK40_NAME="glommio-kafka-apache-40-$$"
    echo "==> Building minimal KIP-714 ClientTelemetry broker plugin for Apache Kafka 4.0.0..."
    mkdir -p "$TMP_DIR/telemetry/src/org/glommio" "$TMP_DIR/telemetry/classes"
    chmod 0777 "$TMP_DIR/telemetry" "$TMP_DIR/telemetry/classes"
    cat >"$TMP_DIR/telemetry/src/org/glommio/TestTelemetryReporter.java" <<'EOF'
package org.glommio;

import java.util.List;
import java.util.Map;
import org.apache.kafka.common.metrics.KafkaMetric;
import org.apache.kafka.common.metrics.MetricsReporter;
import org.apache.kafka.server.authorizer.AuthorizableRequestContext;
import org.apache.kafka.server.telemetry.ClientTelemetry;
import org.apache.kafka.server.telemetry.ClientTelemetryPayload;
import org.apache.kafka.server.telemetry.ClientTelemetryReceiver;

public class TestTelemetryReporter implements MetricsReporter, ClientTelemetry {
    @Override public void configure(Map<String, ?> configs) {}
    @Override public void init(List<KafkaMetric> metrics) {}
    @Override public void metricChange(KafkaMetric metric) {}
    @Override public void metricRemoval(KafkaMetric metric) {}
    @Override public void close() {}
    @Override
    public ClientTelemetryReceiver clientReceiver() {
        return new ClientTelemetryReceiver() {
            @Override
            public void exportMetrics(AuthorizableRequestContext ctx, ClientTelemetryPayload payload) {
                if (payload == null || payload.data() == null || payload.data().remaining() == 0) {
                    throw new IllegalArgumentException("empty KIP-714 OTLP payload");
                }
            }
        };
    }
}
EOF
    "$RUNTIME" run --rm --entrypoint /bin/sh \
        -v "$TMP_DIR/telemetry:/work:Z" \
        "$APACHE_KAFKA_40_IMAGE" -c 'cp /opt/kafka/libs/kafka-clients-*.jar /work/kafka-clients.jar' >/dev/null
    "$RUNTIME" run --rm \
        -v "$TMP_DIR/telemetry:/work:Z" \
        docker.io/library/eclipse-temurin:21-jdk /bin/sh -c '
            javac -cp /work/kafka-clients.jar -d /work/classes /work/src/org/glommio/TestTelemetryReporter.java &&
            jar cf /work/test-telemetry-plugin.jar -C /work/classes .
        ' >/dev/null
    chmod 0644 "$TMP_DIR/telemetry/test-telemetry-plugin.jar"

    echo "==> Starting Apache Kafka 4.0.0 KRaft (KIP-848 GA + KIP-714 Client Telemetry, --profile kip848)..."
    cat >"$TMP_DIR/conf/apache40-server.properties" <<'EOF'
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9099
controller.listener.names=CONTROLLER
inter.broker.listener.name=INTERNAL
listeners=INTERNAL://127.0.0.1:19092,PLAINTEXT://0.0.0.0:9092,CONTROLLER://127.0.0.1:9099
advertised.listeners=INTERNAL://127.0.0.1:19092,PLAINTEXT://127.0.0.1:29692
listener.security.protocol.map=INTERNAL:PLAINTEXT,PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs=/tmp/kraft-logs
num.partitions=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.coordinator.rebalance.protocols=classic,consumer
group.consumer.heartbeat.interval.ms=500
group.consumer.min.heartbeat.interval.ms=250
group.consumer.session.timeout.ms=10000
group.consumer.min.session.timeout.ms=5000
group.initial.rebalance.delay.ms=100
metric.reporters=org.glommio.TestTelemetryReporter
auto.create.topics.enable=false
EOF
    chmod 0644 "$TMP_DIR/conf/apache40-server.properties"

    "$RUNTIME" run -d --name "$AK40_NAME" \
        -p 127.0.0.1:29692:9092 \
        -v "$TMP_DIR/conf/apache40-server.properties:/etc/kafka/server.properties:ro,Z" \
        -v "$TMP_DIR/telemetry/test-telemetry-plugin.jar:/opt/kafka/libs/test-telemetry-plugin.jar:ro,Z" \
        --entrypoint /bin/sh \
        "$APACHE_KAFKA_40_IMAGE" -c '
            CID="$(/opt/kafka/bin/kafka-storage.sh random-uuid)"
            /opt/kafka/bin/kafka-storage.sh format -t "$CID" -c /etc/kafka/server.properties
            exec /opt/kafka/bin/kafka-server-start.sh /etc/kafka/server.properties
        ' >/dev/null
    CONTAINERS+=("$AK40_NAME")

    wait_log "$AK40_NAME" "Kafka Server started" "Apache Kafka 4.0"
    sleep 1

    "$RUNTIME" exec "$AK40_NAME" /opt/kafka/bin/kafka-client-metrics.sh \
        --bootstrap-server 127.0.0.1:19092 \
        --alter --name glommio-live-sub \
        --metrics org.apache.kafka. \
        --interval 1000 >/dev/null
    sleep 0.5

    "$HARNESS" \
        --name "Apache-Kafka-4.0-KIP848" \
        --profile kip848 \
        --brokers "127.0.0.1:29692" \
        --security plaintext \
        "${FILTER_ARGS[@]}" || STATUS=1

    "$RUNTIME" rm -fv "$AK40_NAME" >/dev/null 2>&1 || true
fi

if should_run "apache41"; then
    AK41_NAME="glommio-kafka-apache-41-$$"
    echo "==> Starting Apache Kafka 4.1.0 KRaft (KIP-932 Share Groups / Queues, --profile share)..."
    cat >"$TMP_DIR/conf/apache41-server.properties" <<'EOF'
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9099
controller.listener.names=CONTROLLER
inter.broker.listener.name=INTERNAL
listeners=INTERNAL://127.0.0.1:19092,PLAINTEXT://0.0.0.0:9092,CONTROLLER://127.0.0.1:9099
advertised.listeners=INTERNAL://127.0.0.1:19092,PLAINTEXT://127.0.0.1:29792
listener.security.protocol.map=INTERNAL:PLAINTEXT,PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs=/tmp/kraft-logs
num.partitions=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
share.coordinator.state.topic.replication.factor=1
share.coordinator.state.topic.min.isr=1
group.coordinator.rebalance.protocols=classic,consumer,share
group.share.heartbeat.interval.ms=500
group.share.min.heartbeat.interval.ms=250
group.share.session.timeout.ms=10000
group.share.min.session.timeout.ms=5000
group.share.record.lock.duration.ms=5000
group.share.min.record.lock.duration.ms=2000
unstable.api.versions.enable=true
group.initial.rebalance.delay.ms=100
auto.create.topics.enable=false
EOF
    chmod 0644 "$TMP_DIR/conf/apache41-server.properties"

    "$RUNTIME" run -d --name "$AK41_NAME" \
        -p 127.0.0.1:29792:9092 \
        -v "$TMP_DIR/conf/apache41-server.properties:/etc/kafka/server.properties:ro,Z" \
        --entrypoint /bin/sh \
        "$APACHE_KAFKA_41_IMAGE" -c '
            CID="$(/opt/kafka/bin/kafka-storage.sh random-uuid)"
            /opt/kafka/bin/kafka-storage.sh format -t "$CID" -c /etc/kafka/server.properties --feature share.version=1
            exec /opt/kafka/bin/kafka-server-start.sh /etc/kafka/server.properties
        ' >/dev/null
    CONTAINERS+=("$AK41_NAME")

    wait_log "$AK41_NAME" "Kafka Server started" "Apache Kafka 4.1"
    sleep 1

    "$HARNESS" \
        --name "Apache-Kafka-4.1-KIP932-ShareGroups" \
        --profile share \
        --brokers "127.0.0.1:29792" \
        --security plaintext \
        "${FILTER_ARGS[@]}" || STATUS=1

    "$RUNTIME" rm -fv "$AK41_NAME" >/dev/null 2>&1 || true
fi

if should_run "apache-gssapi"; then
    if ! command -v krb5kdc >/dev/null 2>&1 || ! command -v kdb5_util >/dev/null 2>&1 || ! command -v kadmin.local >/dev/null 2>&1; then
        echo "==> Skipping apache-gssapi (host MIT krb5kdc/kdb5_util/kadmin.local not installed)"
    else
        echo "==> Starting ephemeral MIT Kerberos 5 KDC (GLOMMIO.LOCAL on 127.0.0.1:28888) + Apache Kafka 3.9 SASL_SSL/GSSAPI..."
        mkdir -p "$TMP_DIR/krb5"
        cat >"$TMP_DIR/krb5/krb5.conf" <<EOF
[libdefaults]
    default_realm = GLOMMIO.LOCAL
    dns_lookup_realm = false
    dns_lookup_kdc = false
    rdns = false
    udp_preference_limit = 1
    ticket_lifetime = 1h
    forwardable = true

[realms]
    GLOMMIO.LOCAL = {
        kdc = 127.0.0.1:28888
        admin_server = 127.0.0.1:28889
    }

[domain_realm]
    .localhost = GLOMMIO.LOCAL
    localhost = GLOMMIO.LOCAL
EOF
        cat >"$TMP_DIR/krb5/kdc.conf" <<EOF
[kdcdefaults]
    kdc_listen = 127.0.0.1:28888
    kdc_tcp_listen = 127.0.0.1:28888

[realms]
    GLOMMIO.LOCAL = {
        database_name = $TMP_DIR/krb5/principal
        key_stash_file = $TMP_DIR/krb5/.k5.GLOMMIO.LOCAL
        acl_file = $TMP_DIR/krb5/kadm5.acl
        max_life = 1h 0m 0s
        max_renewable_life = 1d 0h 0m 0s
        supported_enctypes = aes256-cts-hmac-sha1-96:normal aes128-cts-hmac-sha1-96:normal
    }
EOF
        : >"$TMP_DIR/krb5/kadm5.acl"

        KRB5_CONFIG="$TMP_DIR/krb5/krb5.conf" KRB5_KDC_PROFILE="$TMP_DIR/krb5/kdc.conf" \
            kdb5_util -r GLOMMIO.LOCAL create -s -P master-secret >/dev/null 2>&1
        KRB5_CONFIG="$TMP_DIR/krb5/krb5.conf" KRB5_KDC_PROFILE="$TMP_DIR/krb5/kdc.conf" \
            kadmin.local -r GLOMMIO.LOCAL -q "addprinc -randkey kafka/localhost@GLOMMIO.LOCAL" >/dev/null 2>&1
        KRB5_CONFIG="$TMP_DIR/krb5/krb5.conf" KRB5_KDC_PROFILE="$TMP_DIR/krb5/kdc.conf" \
            kadmin.local -r GLOMMIO.LOCAL -q "ktadd -k $TMP_DIR/krb5/kafka.keytab kafka/localhost@GLOMMIO.LOCAL" >/dev/null 2>&1
        KRB5_CONFIG="$TMP_DIR/krb5/krb5.conf" KRB5_KDC_PROFILE="$TMP_DIR/krb5/kdc.conf" \
            kadmin.local -r GLOMMIO.LOCAL -q "addprinc -pw alice-krb-secret alice@GLOMMIO.LOCAL" >/dev/null 2>&1
        KRB5_CONFIG="$TMP_DIR/krb5/krb5.conf" KRB5_KDC_PROFILE="$TMP_DIR/krb5/kdc.conf" \
            kadmin.local -r GLOMMIO.LOCAL -q "ktadd -norandkey -k $TMP_DIR/krb5/alice.keytab alice@GLOMMIO.LOCAL" >/dev/null 2>&1
        chmod 0644 "$TMP_DIR/krb5/"*

        KRB5_CONFIG="$TMP_DIR/krb5/krb5.conf" KRB5_KDC_PROFILE="$TMP_DIR/krb5/kdc.conf" \
            krb5kdc -n -r GLOMMIO.LOCAL -p 28888 >"$TMP_DIR/krb5/kdc.log" 2>&1 &
        KDC_PID=$!
        BG_PIDS+=("$KDC_PID")
        sleep 0.5

        KRB5_CONFIG="$TMP_DIR/krb5/krb5.conf" \
            kinit -kt "$TMP_DIR/krb5/alice.keytab" -c "$TMP_DIR/krb5/alice.ccache" alice@GLOMMIO.LOCAL

        AK_GSS="glommio-kafka-apache-gssapi-$$"
        cat >"$TMP_DIR/conf/apache-gssapi.properties" <<'EOF'
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9099
controller.listener.names=CONTROLLER
inter.broker.listener.name=INTERNAL
listeners=INTERNAL://127.0.0.1:19092,SASL_GSSAPI_TLS://0.0.0.0:9102,CONTROLLER://127.0.0.1:9099
advertised.listeners=INTERNAL://127.0.0.1:19092,SASL_GSSAPI_TLS://localhost:29102
listener.security.protocol.map=INTERNAL:PLAINTEXT,SASL_GSSAPI_TLS:SASL_SSL,CONTROLLER:PLAINTEXT
sasl.enabled.mechanisms=GSSAPI
sasl.kerberos.service.name=kafka
listener.name.sasl_gssapi_tls.sasl.enabled.mechanisms=GSSAPI
listener.name.sasl_gssapi_tls.gssapi.sasl.jaas.config=com.sun.security.auth.module.Krb5LoginModule required useKeyTab=true storeKey=true isInitiator=false keyTab="/krb5/kafka.keytab" principal="kafka/localhost@GLOMMIO.LOCAL";
ssl.keystore.type=PEM
ssl.keystore.location=/certs/broker-keystore.pem
ssl.truststore.type=PEM
ssl.truststore.location=/certs/ca.crt
listener.name.sasl_gssapi_tls.ssl.client.auth=none
ssl.endpoint.identification.algorithm=
log.dirs=/tmp/kraft-logs
num.partitions=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=100
auto.create.topics.enable=false
EOF
        chmod 0644 "$TMP_DIR/conf/apache-gssapi.properties"

        "$RUNTIME" run -d --name "$AK_GSS" \
            -p 127.0.0.1:29102:9102 \
            -e "KAFKA_OPTS=-Djava.security.krb5.conf=/krb5/krb5.conf" \
            -v "$TMP_DIR/certs:/certs:ro,Z" \
            -v "$TMP_DIR/krb5:/krb5:ro,Z" \
            -v "$TMP_DIR/conf/apache-gssapi.properties:/etc/kafka/server.properties:ro,Z" \
            --entrypoint /bin/sh \
            "$APACHE_KAFKA_IMAGE" -c '
                CID="$(/opt/kafka/bin/kafka-storage.sh random-uuid)"
                /opt/kafka/bin/kafka-storage.sh format -t "$CID" -c /etc/kafka/server.properties
                exec /opt/kafka/bin/kafka-server-start.sh /etc/kafka/server.properties
            ' >/dev/null
        CONTAINERS+=("$AK_GSS")

        wait_log "$AK_GSS" "Kafka Server started" "Apache Kafka 3.9 GSSAPI"
        sleep 1

        "$HARNESS" \
            --name "Apache-Kafka-3.9-SASL-GSSAPI-TLS" \
            --profile gssapi \
            --brokers "localhost:29102" \
            --security sasl_ssl \
            --tls-ca "$TMP_DIR/certs/ca.crt" \
            --sasl-mech gssapi \
            --sasl-user "alice@GLOMMIO.LOCAL" \
            --sasl-pass "alice-krb-secret" \
            --krb5-kdc "127.0.0.1:28888" \
            --krb5-keytab "$TMP_DIR/krb5/alice.keytab" \
            --krb5-ccache "$TMP_DIR/krb5/alice.ccache" \
            --krb5-conf "$TMP_DIR/krb5/krb5.conf" \
            "${FILTER_ARGS[@]}" || STATUS=1

        "$RUNTIME" rm -fv "$AK_GSS" >/dev/null 2>&1 || true
        kill "$KDC_PID" >/dev/null 2>&1 || true
    fi
fi

if should_run "confluent"; then
    CP_NAME="glommio-kafka-confluent-79-$$"
    echo "==> Starting Confluent Platform cp-kafka 7.9.0 KRaft (Plaintext + Chaos + TLS)..."
    "$RUNTIME" run -d --name "$CP_NAME" \
        -p 127.0.0.1:29292:9092 \
        -p 127.0.0.1:29293:9093 \
        -p 127.0.0.1:29299:9096 \
        -p 127.0.0.1:29298:9097 \
        -v "$TMP_DIR/certs:/certs:ro,Z" \
        -e "CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk" \
        -e "KAFKA_NODE_ID=1" \
        -e "KAFKA_PROCESS_ROLES=broker,controller" \
        -e "KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9099" \
        -e "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER" \
        -e "KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL" \
        -e "KAFKA_LISTENERS=INTERNAL://127.0.0.1:19092,PLAINTEXT://0.0.0.0:9092,TLS://0.0.0.0:9093,CHAOS://0.0.0.0:9096,CHAOS_TLS://0.0.0.0:9097,CONTROLLER://127.0.0.1:9099" \
        -e "KAFKA_ADVERTISED_LISTENERS=INTERNAL://127.0.0.1:19092,PLAINTEXT://127.0.0.1:29292,TLS://localhost:29293,CHAOS://127.0.0.1:29296,CHAOS_TLS://localhost:29297" \
        -e "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=INTERNAL:PLAINTEXT,PLAINTEXT:PLAINTEXT,TLS:SSL,CHAOS:PLAINTEXT,CHAOS_TLS:SSL,CONTROLLER:PLAINTEXT" \
        -e "KAFKA_SSL_KEYSTORE_TYPE=PEM" \
        -e "KAFKA_SSL_KEYSTORE_LOCATION=/certs/broker-keystore.pem" \
        -e "KAFKA_SSL_TRUSTSTORE_TYPE=PEM" \
        -e "KAFKA_SSL_TRUSTSTORE_LOCATION=/certs/ca.crt" \
        -e "KAFKA_SSL_CLIENT_AUTH=none" \
        -e "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1" \
        -e "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1" \
        -e "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1" \
        -e "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=100" \
        -e "KAFKA_AUTO_CREATE_TOPICS_ENABLE=false" \
        "$CONFLUENT_IMAGE" >/dev/null
    CONTAINERS+=("$CP_NAME")

    wait_log "$CP_NAME" "Kafka Server started" "Confluent cp-kafka 7.9"
    sleep 1

    "$HARNESS" \
        --name "Confluent-CP-Kafka-7.9-Plaintext" \
        --profile core \
        --brokers "127.0.0.1:29292" \
        --security plaintext \
        --chaos-listen "127.0.0.1:29296" \
        --chaos-upstream "127.0.0.1:29299" \
        "${FILTER_ARGS[@]}" || STATUS=1

    "$HARNESS" \
        --name "Confluent-CP-Kafka-7.9-TLS" \
        --profile security \
        --brokers "localhost:29293" \
        --security tls \
        --tls-ca "$TMP_DIR/certs/ca.crt" \
        --chaos-listen "127.0.0.1:29297" \
        --chaos-upstream "127.0.0.1:29298" \
        "${FILTER_ARGS[@]}" || STATUS=1

    "$RUNTIME" rm -fv "$CP_NAME" >/dev/null 2>&1 || true
fi

if should_run "apache-cluster"; then
    AK_NET="glommio-kafka-ak3-net-$$"
    "$RUNTIME" network create "$AK_NET" >/dev/null
    NETWORKS+=("$AK_NET")
    AK_CID="MkU3OEVBNTcwNTJENDM2Qk"
    AK_NODES=()

    echo "==> Starting 3-broker Apache Kafka 3.9.0 KRaft RF=3 cluster..."
    for idx in 1 2 3; do
        port=$((29300 + idx))
        cname="glommio-kafka-ak3-n${idx}-$$"
        AK_NODES+=("$cname")
        cat >"$TMP_DIR/conf/ak3-n${idx}.properties" <<EOF
process.roles=broker,controller
node.id=${idx}
controller.quorum.voters=1@ak3-n1:9099,2@ak3-n2:9099,3@ak3-n3:9099
controller.listener.names=CONTROLLER
inter.broker.listener.name=INTERNAL
listeners=INTERNAL://0.0.0.0:19092,EXTERNAL://0.0.0.0:9092,CONTROLLER://ak3-n${idx}:9099
advertised.listeners=INTERNAL://ak3-n${idx}:19092,EXTERNAL://127.0.0.1:${port}
listener.security.protocol.map=INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs=/tmp/kraft-logs
num.partitions=1
default.replication.factor=3
min.insync.replicas=2
offsets.topic.replication.factor=3
offsets.topic.num.partitions=6
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
transaction.state.log.num.partitions=6
group.initial.rebalance.delay.ms=100
broker.session.timeout.ms=3000
broker.heartbeat.interval.ms=1000
replica.lag.time.max.ms=5000
auto.create.topics.enable=false
EOF
        chmod 0644 "$TMP_DIR/conf/ak3-n${idx}.properties"

        "$RUNTIME" run -d --name "$cname" --hostname "ak3-n${idx}" --network "$AK_NET" \
            -p "127.0.0.1:${port}:9092" \
            -e "KAFKA_OPTS=-Dsun.net.inetaddr.ttl=1 -Dsun.net.inetaddr.negative.ttl=1" \
            -v "$TMP_DIR/conf/ak3-n${idx}.properties:/etc/kafka/server.properties:ro,Z" \
            --entrypoint /bin/sh \
            "$APACHE_KAFKA_IMAGE" -c "
                if [ ! -f /tmp/kraft-logs/meta.properties ]; then
                    /opt/kafka/bin/kafka-storage.sh format -t '${AK_CID}' -c /etc/kafka/server.properties
                fi
                exec /opt/kafka/bin/kafka-server-start.sh /etc/kafka/server.properties
            " >/dev/null
        CONTAINERS+=("$cname")
    done

    for idx in 1 2 3; do
        wait_log "${AK_NODES[$((idx - 1))]}" "Kafka Server started" "Apache Kafka 3.9 Node ${idx}"
    done
    sleep 2

    "$HARNESS" \
        --name "Apache-Kafka-3.9-3Broker-RF3" \
        --profile cluster \
        --brokers "127.0.0.1:29301,127.0.0.1:29302,127.0.0.1:29303" \
        --security plaintext \
        --runtime "$RUNTIME" \
        --cluster-nodes "1=127.0.0.1:29301=${AK_NODES[0]},2=127.0.0.1:29302=${AK_NODES[1]},3=127.0.0.1:29303=${AK_NODES[2]}" \
        "${FILTER_ARGS[@]}" || STATUS=1

    for cname in "${AK_NODES[@]}"; do
        "$RUNTIME" rm -fv "$cname" >/dev/null 2>&1 || true
    done
    "$RUNTIME" network rm "$AK_NET" >/dev/null 2>&1 || true
fi

if should_run "redpanda-cluster"; then
    RP_NET="glommio-kafka-rp3-net-$$"
    "$RUNTIME" network create "$RP_NET" >/dev/null
    NETWORKS+=("$RP_NET")
    RP_NODES=()

    echo "==> Starting 3-broker Redpanda v24.2.7 Raft RF=3 cluster..."
    for idx in 1 2 3; do
        port=$((29400 + idx))
        cname="glommio-kafka-rp3-n${idx}-$$"
        RP_NODES+=("$cname")
        SEED_ARGS=()
        if [[ "$idx" -gt 1 ]]; then
            SEED_ARGS=(--seeds "rp3-n1:33145")
        fi
        "$RUNTIME" run -d --name "$cname" --hostname "rp3-n${idx}" --network "$RP_NET" \
            -p "127.0.0.1:${port}:9092" \
            --entrypoint /usr/bin/rpk \
            "$REDPANDA_IMAGE" redpanda start \
                --mode dev-container --smp 1 --memory 512M --overprovisioned \
                --node-id "$idx" \
                --rpc-addr "0.0.0.0:33145" \
                --advertise-rpc-addr "rp3-n${idx}:33145" \
                --kafka-addr "internal://0.0.0.0:19092,external://0.0.0.0:9092" \
                --advertise-kafka-addr "internal://rp3-n${idx}:19092,external://127.0.0.1:${port}" \
                --set redpanda.default_topic_replications=3 \
                --set redpanda.internal_topic_replication_factor=3 \
                --set redpanda.transaction_coordinator_replication=3 \
                "${SEED_ARGS[@]}" >/dev/null
        CONTAINERS+=("$cname")
    done

    for idx in 1 2 3; do
        wait_log "${RP_NODES[$((idx - 1))]}" "Successfully started Redpanda" "Redpanda 3-Node #${idx}"
    done
    sleep 3

    "$HARNESS" \
        --name "Redpanda-24.2-3Broker-RF3" \
        --profile cluster \
        --brokers "127.0.0.1:29401,127.0.0.1:29402,127.0.0.1:29403" \
        --security plaintext \
        --runtime "$RUNTIME" \
        --cluster-nodes "1=127.0.0.1:29401=${RP_NODES[0]},2=127.0.0.1:29402=${RP_NODES[1]},3=127.0.0.1:29403=${RP_NODES[2]}" \
        "${FILTER_ARGS[@]}" || STATUS=1

    for cname in "${RP_NODES[@]}"; do
        "$RUNTIME" rm -fv "$cname" >/dev/null 2>&1 || true
    done
    "$RUNTIME" network rm "$RP_NET" >/dev/null 2>&1 || true
fi

if should_run "confluent-cluster"; then
    CP_NET="glommio-kafka-cp3-net-$$"
    "$RUNTIME" network create "$CP_NET" >/dev/null
    NETWORKS+=("$CP_NET")
    CP_NODES=()

    echo "==> Starting 3-broker Confluent Platform cp-kafka 7.9.0 KRaft RF=3 cluster..."
    for idx in 1 2 3; do
        port=$((29500 + idx))
        cname="glommio-kafka-cp3-n${idx}-$$"
        CP_NODES+=("$cname")
        "$RUNTIME" run -d --name "$cname" --hostname "cp3-n${idx}" --network "$CP_NET" \
            -p "127.0.0.1:${port}:9092" \
            -e "CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk" \
            -e "KAFKA_OPTS=-Dsun.net.inetaddr.ttl=1 -Dsun.net.inetaddr.negative.ttl=1" \
            -e "KAFKA_NODE_ID=${idx}" \
            -e "KAFKA_PROCESS_ROLES=broker,controller" \
            -e "KAFKA_CONTROLLER_QUORUM_VOTERS=1@cp3-n1:9099,2@cp3-n2:9099,3@cp3-n3:9099" \
            -e "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER" \
            -e "KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL" \
            -e "KAFKA_LISTENERS=INTERNAL://0.0.0.0:19092,EXTERNAL://0.0.0.0:9092,CONTROLLER://cp3-n${idx}:9099" \
            -e "KAFKA_ADVERTISED_LISTENERS=INTERNAL://cp3-n${idx}:19092,EXTERNAL://127.0.0.1:${port}" \
            -e "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT" \
            -e "KAFKA_DEFAULT_REPLICATION_FACTOR=3" \
            -e "KAFKA_MIN_INSYNC_REPLICAS=2" \
            -e "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=3" \
            -e "KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS=6" \
            -e "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=3" \
            -e "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=2" \
            -e "KAFKA_TRANSACTION_STATE_LOG_NUM_PARTITIONS=6" \
            -e "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=100" \
            -e "KAFKA_BROKER_SESSION_TIMEOUT_MS=3000" \
            -e "KAFKA_BROKER_HEARTBEAT_INTERVAL_MS=1000" \
            -e "KAFKA_REPLICA_LAG_TIME_MAX_MS=5000" \
            -e "KAFKA_AUTO_CREATE_TOPICS_ENABLE=false" \
            "$CONFLUENT_IMAGE" >/dev/null
        CONTAINERS+=("$cname")
    done

    for idx in 1 2 3; do
        wait_log "${CP_NODES[$((idx - 1))]}" "Kafka Server started" "Confluent 7.9 Node ${idx}"
    done
    sleep 2

    "$HARNESS" \
        --name "Confluent-CP-Kafka-7.9-3Broker-RF3" \
        --profile cluster \
        --brokers "127.0.0.1:29501,127.0.0.1:29502,127.0.0.1:29503" \
        --security plaintext \
        --runtime "$RUNTIME" \
        --cluster-nodes "1=127.0.0.1:29501=${CP_NODES[0]},2=127.0.0.1:29502=${CP_NODES[1]},3=127.0.0.1:29503=${CP_NODES[2]}" \
        "${FILTER_ARGS[@]}" || STATUS=1

    for cname in "${CP_NODES[@]}"; do
        "$RUNTIME" rm -fv "$cname" >/dev/null 2>&1 || true
    done
    "$RUNTIME" network rm "$CP_NET" >/dev/null 2>&1 || true
fi

exit "$STATUS"
