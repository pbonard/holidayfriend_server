use axum::{
    extract::FromRequestParts,
    http::{StatusCode, request::Parts},
};

use jiff::{SignedDuration, Timestamp};
use serde::{Deserialize, Serialize};
use uuid::{Builder, Uuid};

/// The member the gateway verified the access token of, it sets the header from the `sub` claim.
pub struct UserId(pub Uuid);

impl<S: Sync> FromRequestParts<S> for UserId {
    type Rejection = (StatusCode, &'static str);

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Self::Rejection> {
        parts
            .headers
            .get("X-User-Id")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| Uuid::parse_str(value).ok())
            .map(UserId)
            .ok_or((StatusCode::UNAUTHORIZED, "Missing or invalid X-User-Id"))
    }
}

/// `{ "id": "..." }`: a body or query string that only names one thing, e.g. which post to get or which invite to
/// accept, or a response that only gives back the id of what was made. `IdInterface` in the web app.
#[derive(Debug, Serialize, Deserialize)]
pub struct IdStruct {
    pub id: Uuid,
}

/// The smallest v7 id of `days` before `now`: every v7 id below it was made before then. now is the app's clock, the
/// same one that makes the ids. a day is 24 hours, ids have no time zone
pub fn v7_days_before(now: Timestamp, days: u32) -> Uuid {
    let cutoff = now
        .checked_sub(SignedDuration::from_hours(24 * i64::from(days)))
        .unwrap_or(Timestamp::UNIX_EPOCH);
    v7_at(cutoff, &[0; 10])
}

/// The v7 id of the millisecond with `rest` as its other bytes. before 1970 is 1970
fn v7_at(at: Timestamp, rest: &[u8; 10]) -> Uuid {
    let millis = u64::try_from(at.as_millisecond()).unwrap_or_default();
    Builder::from_unix_timestamp_millis(millis, rest).into_uuid()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_ids_made_before_the_days_are_below_it() {
        let sent: Timestamp = "2026-11-11T09:30:15.123Z".parse().unwrap();
        let days = 120;
        let cutoff = v7_days_before(
            sent + SignedDuration::from_hours(24 * i64::from(days)),
            days,
        );
        // the largest id of the millisecond before is still below it
        assert!(v7_at(sent - SignedDuration::from_millis(1), &[0xff; 10]) < cutoff);
        // the smallest id of the cutoff's millisecond isn't
        assert!(v7_at(sent, &[0; 10]) >= cutoff);
        assert!(v7_at(sent, &[0xff; 10]) > cutoff);
    }

    #[test]
    fn days_before_1970_are_1970() {
        assert_eq!(
            v7_days_before(Timestamp::UNIX_EPOCH, 1),
            v7_at(Timestamp::UNIX_EPOCH, &[0; 10])
        );
    }
}
