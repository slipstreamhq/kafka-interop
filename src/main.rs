//! Isolated Rust differential & chaos Kafka interoperability harness using `librdkafka` as
//! an independent C reference oracle.

mod chaos_suites;
mod cluster_suites;
mod config;
mod edge_suites;
mod gssapi_suites;
mod kip848_suites;
mod oracle;
mod proxy;
mod schema_registry_suites;
mod share_suites;
mod suites;

use glommio::LocalExecutor;
use glommio_kafka::{Glommio, Transport};

use crate::{
    config::{HarnessConfig, SuiteProfile},
    suites::SuiteOutcome,
};

async fn dispatch<T: Transport + Clone>(
    cfg: &HarnessConfig,
    transport: T,
) -> Vec<(String, SuiteOutcome)> {
    let mut outcomes = Vec::new();
    match cfg.profile {
        SuiteProfile::Core => {
            outcomes.extend(suites::run_all_suites(cfg, transport.clone()).await);
            outcomes.extend(edge_suites::run_edge_suites(cfg, transport.clone()).await);
            outcomes.extend(chaos_suites::run_wire_chaos_suites(cfg, transport.clone()).await);
            outcomes.extend(
                schema_registry_suites::run_schema_registry_suites(cfg, transport).await,
            );
        }
        SuiteProfile::Security => {
            outcomes.extend(suites::run_all_suites(cfg, transport).await);
        }
        SuiteProfile::Cluster => {
            outcomes.extend(cluster_suites::run_cluster_suites(cfg, transport).await);
        }
        SuiteProfile::Kip848 => {
            outcomes.extend(kip848_suites::run_kip848_suites(cfg, transport).await);
        }
        SuiteProfile::Gssapi => {
            outcomes.extend(gssapi_suites::run_gssapi_suites(cfg, transport).await);
        }
        SuiteProfile::Share => {
            outcomes.extend(share_suites::run_share_suites(cfg, transport).await);
        }
        SuiteProfile::All => {
            outcomes.extend(suites::run_all_suites(cfg, transport.clone()).await);
            outcomes.extend(edge_suites::run_edge_suites(cfg, transport.clone()).await);
            outcomes.extend(chaos_suites::run_wire_chaos_suites(cfg, transport.clone()).await);
            if !cfg.cluster_nodes.is_empty() {
                outcomes.extend(cluster_suites::run_cluster_suites(cfg, transport).await);
            }
        }
    }
    outcomes
}

fn main() {
    let cfg = match HarnessConfig::parse() {
        Ok(c) => c,
        Err(msg) => {
            eprintln!("error: {msg}");
            std::process::exit(2);
        }
    };

    println!(
        "=== glommio-kafka Differential & Chaos Interop: {} (profile={:?}, brokers={}, security={:?}, sasl={:?}) ===",
        cfg.name,
        cfg.profile,
        cfg.brokers.join(","),
        cfg.security,
        cfg.sasl_mechanism
    );

    let failures = LocalExecutor::default().run(async move {
        let outcomes = if cfg.security.uses_tls() {
            let tls = match cfg.build_glommio_tls() {
                Ok(t) => t,
                Err(err) => {
                    eprintln!("  [FAIL] tls_init: {err}");
                    return 1usize;
                }
            };
            dispatch(&cfg, tls).await
        } else {
            dispatch(&cfg, Glommio).await
        };

        let mut passed = 0usize;
        let mut skipped = 0usize;
        let mut failed = 0usize;
        for (_, o) in outcomes {
            match o {
                SuiteOutcome::Pass(_) => passed += 1,
                SuiteOutcome::Skip(_) => skipped += 1,
                SuiteOutcome::Fail(_) => failed += 1,
            }
        }
        println!(
            "--- {}: {passed} passed, {skipped} skipped, {failed} failed ---",
            cfg.name
        );
        failed
    });

    if failures > 0 {
        std::process::exit(1);
    }
}
