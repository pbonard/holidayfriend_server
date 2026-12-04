use mysql_async::{Transaction, params, prelude::Queryable};
use uuid::Uuid;

use crate::{
    kafka,
    taste::{self, Target, TasteEvent},
};

const AUTH_TOPIC: &str = "auth";

/// Sends the payload to the kafka topic once the transaction commits, and never if it rolls back: the cdc-job of
/// my-server streams the rows inserted into outbox to their topic. the row is deleted in the same transaction,
/// the cdc-job reads the insert from the binlog and skips the delete, so the table stays empty.
/// to_user_id is the shard key: the row is on the shard of what the transaction changes, like the invite
pub async fn publish(
    tx: &mut Transaction<'_>,
    id: Uuid,
    to_user_id: Uuid,
    topic: &str,
    task_type: Option<&str>,
    payload: &str,
) -> mysql_async::Result<()> {
    let id = id.as_bytes().to_vec();
    let to_user_id = to_user_id.as_bytes().to_vec();
    tx.exec_drop(
        r"-- sql
    INSERT INTO outbox (id, to_user_id, topic, task_type, payload)
    VALUES (:id, :to_user_id, :topic, :task_type, :payload)",
        params! {
            "id" => &id,
            "to_user_id" => &to_user_id,
            topic,
            task_type,
            payload,
        },
    )
    .await?;
    tx.exec_drop(
        r"-- sql
    -- id is the primary key. to_user_id is for vtgate: it routes by it, without it the delete goes to every shard
    -- and the transaction is no longer one shard's
    DELETE FROM outbox WHERE to_user_id = :to_user_id AND id = :id",
        params! {
            "id" => &id,
            "to_user_id" => &to_user_id,
        },
    )
    .await
}

pub async fn publish_ban(tx: &mut Transaction<'_>, member_id: Uuid) -> mysql_async::Result<()> {
    publish(
        tx,
        member_id,
        member_id,
        AUTH_TOPIC,
        Some(kafka::BAN_TASK),
        "",
    )
    .await
}

/// Asks the vector service to embed the user's profile as their slot 0 taste. keyed by the user, so their saves are
/// indexed in order, and without a payload: the profile is read as it is when it's indexed, so a late retry doesn't
/// put back an older one
pub async fn publish_index_profile(
    tx: &mut Transaction<'_>,
    user_id: Uuid,
) -> mysql_async::Result<()> {
    publish(
        tx,
        user_id,
        user_id,
        kafka::VECTOR_TOPIC,
        Some(kafka::INDEX_PROFILE_TASK),
        "",
    )
    .await
}

/// Asks the vector service to move the user's behavioral tastes toward the target, as what they did with it says.
/// keyed by the user, so their events are applied in order. shard_id is the id whose shard the transaction is on:
/// the row goes there, so it stays one shard's transaction
pub async fn publish_user_taste(
    tx: &mut Transaction<'_>,
    user_id: Uuid,
    shard_id: Uuid,
    target: Target,
    event: TasteEvent,
) -> mysql_async::Result<()> {
    publish(
        tx,
        user_id,
        shard_id,
        kafka::VECTOR_TOPIC,
        Some(taste::USER_TASTE_TASK),
        &taste::payload(Uuid::now_v7(), target, event),
    )
    .await
}
