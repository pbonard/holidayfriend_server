//! The kafka cluster's clients, over mTLS with the kafka-user and cluster ca the reflector copies to this namespace
pub mod consumer;
pub mod consumer_group;
pub mod producer;

use std::{collections::HashMap, fs};

use crate::required_env;

/// holidayfriend-server's tasks, each record says which in its "taskType" header. my-infra's
/// k8s/bootstrap/kafka-topics.yaml
pub const TOPIC: &str = "holidayfriend";
/// The header that says which task a record of TOPIC is
pub const TASK_TYPE_HEADER: &str = "taskType";
/// A post report, keyed by the post's id
pub const REPORT_POST_TASK: &str = "report-post";
pub const REPORT_INVITE_TASK: &str = "report-invite";
pub const REPORT_PROFILE_TASK: &str = "report-profile";
pub const BAN_TASK: &str = "ban";

/// What the vector service (backend/vector) indexes, each record says which in its "taskType" header: a changed post,
/// "index-post", or INDEX_PROFILE_TASK, both from the cdc-job, or crate::taste::USER_TASTE_TASK. its own topic, so
/// an embedding doesn't hold up the reports
pub const VECTOR_TOPIC: &str = "holidayfriend.vector";
/// A saved profile, an outbox row keyed by the user's id: the vector service reads the profile as it is then and
/// embeds it as the user's slot 0 taste
pub const INDEX_PROFILE_TASK: &str = "index-profile";

/// The settings every client has: the broker, and the PEM files of the cluster ca and the user's certificate.
/// the crate reads a keystore file as the certificate and the key together, strimzi gives them apart, so they go
/// inline instead
fn client_props(client_id: &str) -> HashMap<String, String> {
    let read = |name: &str| {
        let path = required_env(name);
        fs::read_to_string(&path).unwrap_or_else(|err| {
            tracing::error!(error = %err, name, path, "fail to read kafka file");
            std::process::exit(1);
        })
    };
    HashMap::from([
        ("bootstrap.servers".into(), required_env("KAFKA_ADDRESS")),
        ("client.id".into(), client_id.into()),
        ("security.protocol".into(), "SSL".into()),
        ("ssl.truststore.type".into(), "PEM".into()),
        (
            "ssl.truststore.location".into(),
            required_env("KAFKA_CA_CERT_PATH"),
        ),
        ("ssl.keystore.type".into(), "PEM".into()),
        (
            "ssl.keystore.certificate.chain".into(),
            read("KAFKA_USER_CERT_PATH"),
        ),
        ("ssl.keystore.key".into(), read("KAFKA_USER_KEY_PATH")),
    ])
}
