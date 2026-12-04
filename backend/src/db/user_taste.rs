use mysql_async::{Conn, params, prelude::Queryable};
use uuid::Uuid;

/// The numbers of a taste vector, bge-m3's: the vector column is as many little-endian f32s
pub const DIMENSION: usize = 1024;

/// Adds the user's vector of the slot, or replaces it. vector has DIMENSION numbers
pub async fn upsert(
    conn: &mut Conn,
    user_id: Uuid,
    slot: u8,
    vector: &[f32],
    strength: f32,
) -> mysql_async::Result<()> {
    conn.exec_drop(
        r"-- sql
    INSERT INTO user_taste (user_id, slot, vector, strength)
    VALUES (:user_id, :slot, :vector, :strength)
    ON DUPLICATE KEY UPDATE
        vector = VALUES(vector),
        strength = VALUES(strength),
        updated_at = CURRENT_TIMESTAMP(6)",
        params! {
            "user_id" => user_id.as_bytes().to_vec(),
            slot,
            "vector" => to_bytes(vector),
            strength,
        },
    )
    .await
}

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
}
