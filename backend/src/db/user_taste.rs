use jiff::Timestamp;
use mysql_async::{Conn, Transaction, params, prelude::Queryable};
use uuid::Uuid;

use crate::{
    id,
    taste::{MAX_BEHAVIORAL_SLOT, Taste},
};

/// The numbers of a taste vector, bge-m3's: the vector column is as many little-endian f32s
pub const DIMENSION: usize = 1024;

/// Adds the user's vector of the slot, or replaces it. vector has DIMENSION numbers
pub async fn upsert(
    conn: &mut impl Queryable,
    user_id: Uuid,
    slot: u8,
    vector: &[f32],
    weight: f32,
) -> mysql_async::Result<()> {
    conn.exec_drop(
        r"-- sql
    INSERT INTO user_taste (user_id, slot, vector, weight)
    VALUES (:user_id, :slot, :vector, :weight)
    ON DUPLICATE KEY UPDATE
        vector = VALUES(vector),
        weight = VALUES(weight),
        updated_at = CURRENT_TIMESTAMP(6)",
        params! {
            "user_id" => user_id.as_bytes().to_vec(),
            slot,
            "vector" => to_bytes(vector),
            weight,
        },
    )
    .await
}

/// How long an applied event's id is kept: a replay comes within minutes, after a rebalance or from the retry job
const EVENT_RETENTION_DAYS: u32 = 7;

/// Marks the user's event applied, in the transaction that applies it. false when it was already: a replay, of a
/// record whose kafka offset wasn't committed after the transaction was
pub async fn mark_event(
    tx: &mut Transaction<'_>,
    user_id: Uuid,
    event_id: Uuid,
) -> mysql_async::Result<bool> {
    tx.exec_drop(
        r"-- sql
    INSERT IGNORE INTO user_taste_event (user_id, event_id) VALUES (:user_id, :event_id)",
        params! {
            "user_id" => user_id.as_bytes().to_vec(),
            "event_id" => event_id.as_bytes().to_vec(),
        },
    )
    .await?;
    Ok(tx.affected_rows() > 0)
}

/// The user's events older than EVENT_RETENTION_DAYS go, as one of theirs is applied: no job to clean them up, and
/// only their own rows on their shard. how old by the event id, a v7 is time ordered: a range of the primary key
pub async fn delete_old_events(tx: &mut Transaction<'_>, user_id: Uuid) -> mysql_async::Result<()> {
    tx.exec_drop(
        r"-- sql
    DELETE FROM user_taste_event WHERE user_id = :user_id AND event_id < :cutoff",
        params! {
            "user_id" => user_id.as_bytes().to_vec(),
            "cutoff" => id::v7_days_before(Timestamp::now(), EVENT_RETENTION_DAYS).as_bytes().to_vec(),
        },
    )
    .await
}

/// The vector of the user's slot, none when it isn't there
pub async fn select_vector(
    conn: &mut impl Queryable,
    user_id: Uuid,
    slot: u8,
) -> mysql_async::Result<Option<Vec<f32>>> {
    let vector: Option<Vec<u8>> = conn
        .exec_first(
            r"-- sql
    SELECT vector FROM user_taste WHERE user_id = :user_id AND slot = :slot",
            params! {
                "user_id" => user_id.as_bytes().to_vec(),
                slot,
            },
        )
        .await?;
    Ok(vector.as_deref().map(from_bytes))
}

/// The user's behavioral tastes, locked until the transaction ends: another of their events waits for this one's
/// to be saved. the age by the database's clock, the one that wrote updated_at
pub async fn select_behavioral_for_update(
    tx: &mut Transaction<'_>,
    user_id: Uuid,
) -> mysql_async::Result<Vec<Taste>> {
    tx.exec_map(
        r"-- sql
    SELECT slot, vector, weight, TIMESTAMPDIFF(MICROSECOND, updated_at, CURRENT_TIMESTAMP(6))
    FROM user_taste
    WHERE user_id = :user_id AND slot BETWEEN 1 AND :max_slot
    FOR UPDATE",
        params! {
            "user_id" => user_id.as_bytes().to_vec(),
            "max_slot" => MAX_BEHAVIORAL_SLOT,
        },
        |(slot, vector, weight, age_micros): (u8, Vec<u8>, f32, i64)| Taste {
            slot,
            vector: from_bytes(&vector),
            weight,
            age_days: age_micros as f64 / MICROS_PER_DAY,
        },
    )
    .await
}

/// Every taste of the user, the profile's too, in no order. the age by the database's clock, as
/// select_behavioral_for_update's
pub async fn select_all(
    conn: &mut impl Queryable,
    user_id: Uuid,
) -> mysql_async::Result<Vec<Taste>> {
    conn.exec_map(
        r"-- sql
    SELECT slot, vector, weight, TIMESTAMPDIFF(MICROSECOND, updated_at, CURRENT_TIMESTAMP(6))
    FROM user_taste
    WHERE user_id = :user_id",
        params! {
            "user_id" => user_id.as_bytes().to_vec(),
        },
        |(slot, vector, weight, age_micros): (u8, Vec<u8>, f32, i64)| Taste {
            slot,
            vector: from_bytes(&vector),
            weight,
            age_days: age_micros as f64 / MICROS_PER_DAY,
        },
    )
    .await
}

const MICROS_PER_DAY: f64 = 24.0 * 60.0 * 60.0 * 1_000_000.0;

/// Of a slot that isn't there is fine
pub async fn delete(conn: &mut Conn, user_id: Uuid, slot: u8) -> mysql_async::Result<()> {
    conn.exec_drop(
        r"-- sql
    DELETE FROM user_taste WHERE user_id = :user_id AND slot = :slot",
        params! {
            "user_id" => user_id.as_bytes().to_vec(),
            slot,
        },
    )
    .await
}

fn to_bytes(vector: &[f32]) -> Vec<u8> {
    vector
        .iter()
        .flat_map(|value| value.to_le_bytes())
        .collect()
}

fn from_bytes(bytes: &[u8]) -> Vec<f32> {
    let (chunks, _) = bytes.as_chunks::<4>();
    chunks
        .iter()
        .map(|chunk| f32::from_le_bytes(*chunk))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_vector_is_its_little_endian_f32s() {
        assert_eq!(
            to_bytes(&[1.0, -2.5]),
            [0x00, 0x00, 0x80, 0x3f, 0x00, 0x00, 0x20, 0xc0]
        );
    }

    #[test]
    fn a_vector_reads_back_from_its_bytes() {
        assert_eq!(from_bytes(&to_bytes(&[1.0, -2.5])), [1.0, -2.5]);
    }
}
