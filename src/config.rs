//! CLI configuration, transport construction (`Glommio` plaintext vs `GlommioTls`), and
//! matching `librdkafka` `ClientConfig` setup for the differential Kafka harness.

use std::{
    env,
    path::{Path, PathBuf},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use glommio_kafka::{
    Credentials, GssapiConfig, OAuthToken, OAuthTokenProvider, SaslMechanism,
    tls::{
        GlommioTls, RootCertStore,
        rustls::ClientConfig as RustlsClientConfig,
        rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject as _},
    },
};

/// Security profile for a harness target run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SecurityMode {
    /// Cleartext TCP (`PLAINTEXT`).
    Plaintext,
    /// Encrypted TLS 1.3 / 1.2 without client auth (`SSL`).
    Tls,
    /// Mutual TLS (`SSL` with client certificate and private key).
    Mtls,
    /// SASL authentication over cleartext (`SASL_PLAINTEXT`, SCRAM only).
    SaslPlaintext,
    /// SASL authentication over TLS (`SASL_SSL`, PLAIN or SCRAM).
    SaslSsl,
}

impl SecurityMode {
    /// Parses a CLI `--security` value.
    pub fn parse(s: &str) -> Result<Self, String> {
        match s.to_ascii_lowercase().as_str() {
            "plaintext" => Ok(Self::Plaintext),
            "tls" | "ssl" => Ok(Self::Tls),
            "mtls" => Ok(Self::Mtls),
            "sasl_plaintext" | "sasl-plaintext" => Ok(Self::SaslPlaintext),
            "sasl_ssl" | "sasl-ssl" | "sasl_tls" | "sasl-tls" => Ok(Self::SaslSsl),
            other => Err(format!("unknown --security mode `{other}`")),
        }
    }

    /// Returns `true` if the broker listener uses TLS.
    #[must_use]
    pub const fn uses_tls(self) -> bool {
        matches!(self, Self::Tls | Self::Mtls | Self::SaslSsl)
    }

    /// Returns the `librdkafka` `security.protocol` string.
    #[must_use]
    pub const fn rdkafka_protocol(self) -> &'static str {
        match self {
            Self::Plaintext => "plaintext",
            Self::Tls | Self::Mtls => "ssl",
            Self::SaslPlaintext => "sasl_plaintext",
            Self::SaslSsl => "sasl_ssl",
        }
    }
}

/// Suite striping profile controlling which subsets run against a given target.
///
/// Using orthogonal profiles avoids full Cartesian explosion while preserving complete coverage:
/// - [`Self::Core`]: All 16 single-broker differential, oracle, mixed-group, and chaos suites.
/// - [`Self::Security`]: Transport/auth/TLS/SASL-sensitive subset (skips broker-agnostic hashing
///   duplication while exercising codecs, headers, pipelining, txns, mixed groups, multi-core,
///   and negative TLS/SASL checks).
/// - [`Self::Cluster`]: Multi-broker RF=3 fan-out and live broker-kill failover suites (`17..=21`).
/// - [`Self::All`]: Every single-broker and (when `--cluster-nodes` is supplied) multi-broker suite.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SuiteProfile {
    /// Run all single-broker suites (and cluster suites if `--cluster-nodes` is provided).
    All,
    /// Run all 16 single-broker differential + oracle + chaos suites.
    Core,
    /// Run the transport/security-sensitive single-broker subset.
    Security,
    /// Run only the 3-broker RF=3 fan-out & failover suites (`17..=21`).
    Cluster,
    /// Run live KIP-848 next-generation consumer group suites (`28..=31`, Kafka 4.0+).
    Kip848,
    /// Run live MIT Kerberos 5 `SASL/GSSAPI` suites (`32..=33`).
    Gssapi,
    /// Run live KIP-932 Share Group queue suites (`36..=37`, Apache Kafka 4.1+).
    Share,
}

impl SuiteProfile {
    /// Parses a CLI `--profile` value.
    pub fn parse(s: &str) -> Result<Self, String> {
        match s.to_ascii_lowercase().as_str() {
            "all" => Ok(Self::All),
            "core" => Ok(Self::Core),
            "security" => Ok(Self::Security),
            "cluster" => Ok(Self::Cluster),
            "kip848" => Ok(Self::Kip848),
            "gssapi" => Ok(Self::Gssapi),
            "share" => Ok(Self::Share),
            other => Err(format!(
                "unknown --profile `{other}` (expected all|core|security|cluster|kip848|gssapi|share)"
            )),
        }
    }
}

/// Mapping of one broker in a multi-broker cluster to its external address and container ID/name.
#[derive(Clone, Debug)]
pub struct ClusterNodeSpec {
    /// Kafka / Redpanda broker node ID.
    pub node_id: i32,
    /// External `host:port` advertised to host clients.
    pub addr: String,
    /// Container name or ID controlled via `podman`/`docker` for surgical failover tests.
    pub container: String,
}

/// Parsed CLI configuration for one live broker target.
#[derive(Clone, Debug)]
pub struct HarnessConfig {
    /// Human-readable target label (for example `Apache-Kafka-3.9-Plaintext`).
    pub name: String,
    /// Bootstrap broker `host:port` list.
    pub brokers: Vec<String>,
    /// Security mode (`plaintext`, `tls`, `mtls`, `sasl_plaintext`, `sasl_ssl`).
    pub security: SecurityMode,
    /// Suite striping profile (`all`, `core`, `security`, `cluster`).
    pub profile: SuiteProfile,
    /// Optional PEM root CA certificate path for TLS verification.
    pub tls_ca: Option<PathBuf>,
    /// Optional PEM client certificate path for mTLS.
    pub tls_cert: Option<PathBuf>,
    /// Optional PEM client private key path for mTLS.
    pub tls_key: Option<PathBuf>,
    /// Optional PEM server certificate path for launching an ephemeral loopback HTTPS OIDC IdP.
    pub oidc_server_cert: Option<PathBuf>,
    /// Optional PEM server private key path for launching an ephemeral loopback HTTPS OIDC IdP.
    pub oidc_server_key: Option<PathBuf>,
    /// Optional SASL mechanism (`plain`, `scram-sha-256`, `scram-sha-512`).
    pub sasl_mechanism: Option<SaslMechanism>,
    /// Optional SASL username.
    pub sasl_user: Option<String>,
    /// Optional SASL password.
    pub sasl_pass: Option<String>,
    /// Optional Kerberos KDC `host:port` for live `SASL/GSSAPI` tests.
    pub krb5_kdc: Option<String>,
    /// Optional MIT keytab path for live `SASL/GSSAPI` tests.
    pub krb5_keytab: Option<PathBuf>,
    /// Optional MIT `FILE:` ccache path for live `SASL/GSSAPI` tests.
    pub krb5_ccache: Option<PathBuf>,
    /// Optional `krb5.conf` path for live `SASL/GSSAPI` tests.
    pub krb5_conf: Option<PathBuf>,
    /// Optional live Schema Registry base URL (e.g. Redpanda `http://127.0.0.1:28081`).
    pub schema_registry_url: Option<String>,
    /// Skip TCP chaos-proxy suites (useful if advertised broker host differs from proxy host).
    pub skip_chaos: bool,
    /// Optional explicit proxy bind address (e.g. `127.0.0.1:29096`) matching a broker listener
    /// that advertises the proxy port so 100% of Produce/Fetch RPCs traverse the chaos proxy.
    pub chaos_listen: Option<String>,
    /// Optional explicit upstream broker address paired with `chaos_listen`.
    pub chaos_upstream: Option<String>,
    /// Multi-broker node specs (`node_id=host:port=container`) for surgical failover tests.
    pub cluster_nodes: Vec<ClusterNodeSpec>,
    /// Container CLI (`podman` or `docker`) used to stop/start broker containers during failover.
    pub container_runtime: String,
    /// Optional filter substring selecting specific suite names.
    pub filter: Option<String>,
}

impl HarnessConfig {
    /// Parses CLI arguments.
    pub fn parse() -> Result<Self, String> {
        let mut name = String::from("kafka");
        let mut brokers: Vec<String> = Vec::new();
        let mut security = SecurityMode::Plaintext;
        let mut profile = SuiteProfile::Core;
        let mut tls_ca: Option<PathBuf> = None;
        let mut tls_cert: Option<PathBuf> = None;
        let mut tls_key: Option<PathBuf> = None;
        let mut oidc_server_cert: Option<PathBuf> = None;
        let mut oidc_server_key: Option<PathBuf> = None;
        let mut sasl_mechanism: Option<SaslMechanism> = None;
        let mut sasl_user: Option<String> = None;
        let mut sasl_pass: Option<String> = None;
        let mut krb5_kdc: Option<String> = None;
        let mut krb5_keytab: Option<PathBuf> = None;
        let mut krb5_ccache: Option<PathBuf> = None;
        let mut krb5_conf: Option<PathBuf> = None;
        let mut schema_registry_url: Option<String> = None;
        let mut skip_chaos = false;
        let mut chaos_listen: Option<String> = None;
        let mut chaos_upstream: Option<String> = None;
        let mut cluster_nodes: Vec<ClusterNodeSpec> = Vec::new();
        let mut container_runtime = String::from("podman");
        let mut filter: Option<String> = None;

        let mut args = env::args().skip(1);
        while let Some(flag) = args.next() {
            if flag == "--skip-chaos" {
                skip_chaos = true;
                continue;
            }
            let val = args
                .next()
                .ok_or_else(|| format!("missing value for flag `{flag}`"))?;
            match flag.as_str() {
                "--name" => name = val,
                "--brokers" => {
                    brokers = val
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToOwned::to_owned)
                        .collect();
                }
                "--security" => security = SecurityMode::parse(&val)?,
                "--profile" => profile = SuiteProfile::parse(&val)?,
                "--tls-ca" => tls_ca = Some(PathBuf::from(val)),
                "--tls-cert" => tls_cert = Some(PathBuf::from(val)),
                "--tls-key" => tls_key = Some(PathBuf::from(val)),
                "--oidc-server-cert" => oidc_server_cert = Some(PathBuf::from(val)),
                "--oidc-server-key" => oidc_server_key = Some(PathBuf::from(val)),
                "--sasl-mech" => {
                    sasl_mechanism = Some(match val.to_ascii_lowercase().as_str() {
                        "plain" => SaslMechanism::Plain,
                        "scram-sha-256" | "scram256" => SaslMechanism::ScramSha256,
                        "scram-sha-512" | "scram512" => SaslMechanism::ScramSha512,
                        "oauthbearer" | "oauth" => SaslMechanism::OAuthBearer,
                        "gssapi" | "kerberos" | "krb5" => SaslMechanism::Gssapi,
                        other => return Err(format!("unknown --sasl-mech `{other}`")),
                    });
                }
                "--sasl-user" => sasl_user = Some(val),
                "--sasl-pass" => sasl_pass = Some(val),
                "--krb5-kdc" => krb5_kdc = Some(val),
                "--krb5-keytab" => krb5_keytab = Some(PathBuf::from(val)),
                "--krb5-ccache" => krb5_ccache = Some(PathBuf::from(val)),
                "--krb5-conf" => krb5_conf = Some(PathBuf::from(val)),
                "--schema-registry-url" => schema_registry_url = Some(val),
                "--chaos-listen" => chaos_listen = Some(val),
                "--chaos-upstream" => chaos_upstream = Some(val),
                "--cluster-nodes" => {
                    for entry in val.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                        let parts: Vec<&str> = entry.split('=').collect();
                        if parts.len() != 3 {
                            return Err(format!(
                                "--cluster-nodes entry `{entry}` must be `node_id=host:port=container`"
                            ));
                        }
                        let node_id: i32 = parts[0]
                            .parse()
                            .map_err(|e| format!("invalid node_id `{}`: {e}", parts[0]))?;
                        cluster_nodes.push(ClusterNodeSpec {
                            node_id,
                            addr: parts[1].to_owned(),
                            container: parts[2].to_owned(),
                        });
                    }
                }
                "--runtime" => container_runtime = val,
                "--filter" => filter = Some(val),
                other => return Err(format!("unknown flag `{other}`")),
            }
        }

        if brokers.is_empty() {
            return Err(String::from(
                "usage: glommio-kafka-interop-harness --name <label> --brokers <host:port,...> [--security plaintext|tls|mtls|sasl_plaintext|sasl_ssl] [--tls-ca <pem>] [--tls-cert <pem>] [--tls-key <pem>] [--sasl-mech plain|scram-sha-256|scram-sha-512] [--sasl-user <u>] [--sasl-pass <p>] [--skip-chaos] [--filter <substr>]",
            ));
        }

        Ok(Self {
            name,
            brokers,
            security,
            profile,
            tls_ca,
            tls_cert,
            tls_key,
            oidc_server_cert,
            oidc_server_key,
            sasl_mechanism,
            sasl_user,
            sasl_pass,
            krb5_kdc,
            krb5_keytab,
            krb5_ccache,
            krb5_conf,
            schema_registry_url,
            skip_chaos,
            chaos_listen,
            chaos_upstream,
            cluster_nodes,
            container_runtime,
            filter,
        })
    }

    /// Returns `glommio-kafka` SASL [`Credentials`] if configured.
    #[must_use]
    pub fn credentials(&self) -> Option<Credentials> {
        let mech = self.sasl_mechanism?;
        if mech == SaslMechanism::OAuthBearer {
            let sub = self
                .sasl_user
                .clone()
                .unwrap_or_else(|| String::from("oauthuser"));
            let scope = self
                .sasl_pass
                .clone()
                .unwrap_or_else(|| String::from("kafka"));
            let provider: OAuthTokenProvider = Arc::new(move || {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_secs())
                    .unwrap_or(0);
                let jwt = encode_unsecured_jwt(&sub, &scope, now, now + 300);
                Ok(OAuthToken::new(jwt))
            });
            return Some(Credentials::oauthbearer_provider(provider));
        }
        if mech == SaslMechanism::Gssapi {
            let principal = self.sasl_user.as_deref()?;
            let mut gss = if let Some(ref kt) = self.krb5_keytab {
                GssapiConfig::keytab(principal, kt)
            } else if let Some(ref cc) = self.krb5_ccache {
                GssapiConfig::ccache(Some(cc.clone())).with_principal(principal)
            } else {
                GssapiConfig::password(principal, self.sasl_pass.as_deref()?)
            };
            if let Some(ref kdc) = self.krb5_kdc {
                gss = gss.with_kdc(kdc);
            }
            if let Some(ref conf) = self.krb5_conf {
                gss = gss.with_krb5_conf(conf);
            }
            return Some(Credentials::gssapi(gss));
        }
        let user = self.sasl_user.as_deref()?;
        let pass = self.sasl_pass.as_deref()?;
        Some(match mech {
            SaslMechanism::Plain => Credentials::plain(user, pass),
            SaslMechanism::ScramSha256 => Credentials::scram_sha256(user, pass),
            SaslMechanism::ScramSha512 => Credentials::scram_sha512(user, pass),
            SaslMechanism::OAuthBearer | SaslMechanism::Gssapi => unreachable!(),
        })
    }

    /// Builds a [`GlommioTls`] transport matching `--tls-ca` and optional mTLS `--tls-cert`/`--tls-key`.
    pub fn build_glommio_tls(&self) -> Result<GlommioTls, String> {
        let mut roots = RootCertStore::empty();
        if let Some(ca_path) = &self.tls_ca {
            let certs = load_pem_certs(ca_path)?;
            for cert in certs {
                roots
                    .add(cert)
                    .map_err(|err| format!("add root CA cert failed: {err}"))?;
            }
        } else {
            return Ok(GlommioTls::new());
        }

        let provider = Arc::new(glommio_kafka::tls::rustls::crypto::aws_lc_rs::default_provider());
        let builder = RustlsClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|err| format!("TLS protocol versions failed: {err}"))?
            .with_root_certificates(roots);

        let client_cfg = match (&self.tls_cert, &self.tls_key) {
            (Some(cert_path), Some(key_path)) => {
                let chain = load_pem_certs(cert_path)?;
                let key_bytes = std::fs::read(key_path)
                    .map_err(|err| format!("read client key `{}`: {err}", key_path.display()))?;
                let key = PrivateKeyDer::from_pem_slice(&key_bytes)
                    .map_err(|err| format!("parse client key PEM: {err}"))?;
                builder
                    .with_client_auth_cert(chain, key)
                    .map_err(|err| format!("configure mTLS client cert failed: {err}"))?
            }
            _ => builder.with_no_client_auth(),
        };

        Ok(GlommioTls::from_config(Arc::new(client_cfg)))
    }

    /// Builds a base [`rdkafka::ClientConfig`] configured with the exact same broker list,
    /// TLS roots/client-identity, and SASL credentials as `glommio-kafka`.
    #[must_use]
    pub fn build_rdkafka_base(&self) -> rdkafka::ClientConfig {
        let mut cfg = rdkafka::ClientConfig::new();
        cfg.set("bootstrap.servers", self.brokers.join(","));
        cfg.set("security.protocol", self.security.rdkafka_protocol());
        cfg.set("socket.timeout.ms", "10000");
        cfg.set("metadata.request.timeout.ms", "10000");

        if let Some(ca) = &self.tls_ca {
            cfg.set("ssl.ca.location", ca.to_string_lossy().as_ref());
        }
        if let Some(cert) = &self.tls_cert {
            cfg.set("ssl.certificate.location", cert.to_string_lossy().as_ref());
        }
        if let Some(key) = &self.tls_key {
            cfg.set("ssl.key.location", key.to_string_lossy().as_ref());
        }
        if let Some(mech) = self.sasl_mechanism {
            cfg.set("sasl.mechanisms", mech.as_str());
            match mech {
                SaslMechanism::OAuthBearer => {
                    let sub = self.sasl_user.as_deref().unwrap_or("oauthuser");
                    let scope = self.sasl_pass.as_deref().unwrap_or("kafka");
                    cfg.set("enable.sasl.oauthbearer.unsecure.jwt", "true");
                    cfg.set(
                        "sasl.oauthbearer.config",
                        format!("principal={sub} scope={scope}"),
                    );
                }
                _ => {
                    if let (Some(user), Some(pass)) = (&self.sasl_user, &self.sasl_pass) {
                        cfg.set("sasl.username", user);
                        cfg.set("sasl.password", pass);
                    }
                }
            }
        }
        cfg
    }
}

/// Encodes an unsecured RFC 7519 JWT (`alg=none`) accepted by Apache Kafka's built-in
/// `OAuthBearerUnsecuredValidatorCallbackHandler`.
#[must_use]
pub fn encode_unsecured_jwt(sub: &str, scope: &str, iat_secs: u64, exp_secs: u64) -> String {
    let header = base64url_nopad(br#"{"alg":"none"}"#);
    let payload_json = format!(
        r#"{{"sub":"{sub}","scope":"{scope}","iat":{iat_secs},"exp":{exp_secs}}}"#
    );
    let payload = base64url_nopad(payload_json.as_bytes());
    format!("{header}.{payload}.")
}

fn base64url_nopad(data: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b0 = chunk[0];
        let b1 = *chunk.get(1).unwrap_or(&0);
        let b2 = *chunk.get(2).unwrap_or(&0);
        let n = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 63) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 63) as usize] as char);
        }
    }
    out
}

fn load_pem_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, String> {
    let bytes =
        std::fs::read(path).map_err(|err| format!("read PEM `{}` failed: {err}", path.display()))?;
    let mut certs = Vec::new();
    for item in CertificateDer::pem_slice_iter(&bytes) {
        let cert = item.map_err(|err| format!("parse PEM `{}` failed: {err}", path.display()))?;
        certs.push(cert);
    }
    if certs.is_empty() {
        return Err(format!("no certificates found in `{}`", path.display()));
    }
    Ok(certs)
}
