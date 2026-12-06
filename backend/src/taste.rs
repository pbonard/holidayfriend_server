//! How a user's behavioral tastes move toward a post they did something with: the slot it's like grows toward it, or
//! it takes an empty slot, or the weakest one. user_taste's slots 1..=MAX_BEHAVIORAL_SLOT, 0 is the profile's
//!
//! What a person did with a post comes as a USER_TASTE_TASK of VECTOR_TOPIC, keyed by the person, so their events are
//! folded in one at a time and in order: through the outbox (db/outbox.rs's publish_user_taste) when it goes with a
//! write, else straight to the producer. the vector service finds the post's vector and hands it to ApplyTaste
use serde::Serialize;
use uuid::Uuid;

/// user_taste's slot of the profile, embedded from what the person wrote about themselves
pub const PROFILE_SLOT: u8 = 0;
/// The last of user_taste's behavioral slots
pub const MAX_BEHAVIORAL_SLOT: u8 = 20;
/// The cosine similarity from which a post is of a slot's taste, and grows it instead of taking a slot of its own
const MATCH_THRESHOLD: f32 = 0.65;
/// How fast a slot fades without anything like it: to 1/e of its weight in as many days
const DECAY_TAU_DAYS: f64 = 30.0;
/// How much less an event adds to a heavier taste: event_weight / (1 + decayed)^DAMPENING_POWER. a new taste gets
/// about all of it, a heavy one little, so one the person keeps coming back to levels off low, keeps moving toward
/// new posts and fades soon after they stop. 2: ten times the engagement is about twice the weight
const DAMPENING_POWER: i32 = 2;

/// A behavioral taste as it's saved, in its slot
#[derive(Debug, Clone, PartialEq)]
pub struct Taste {
    pub slot: u8,
    pub vector: Vec<f32>,
    pub weight: f32,
    /// since it was last saved, the database's clock
    pub age_days: f64,
}

/// What to save: the slot, its vector of length 1 and its weight
#[derive(Debug, PartialEq)]
pub struct NewTaste {
    pub slot: u8,
    pub vector: Vec<f32>,
    pub weight: f32,
}

/// The taste most like the post so far, as compute goes through them
struct MostSimilar<'a> {
    taste: &'a Taste,
    /// to the post
    similarity: f32,
    /// the taste's weight after decay
    decayed: f32,
}

/// The slot of the least weight after decay so far, the one a post like none replaces when all are taken
struct Weakest {
    slot: u8,
    decayed: f32,
}

/// The slot to save the post to. tastes are the behavioral ones only:
///   - like a slot's taste: the slot grows by event_weight, dampened the heavier it is, its vector moves toward the
///     post by event_weight's share of its weight and event_weight
///   - else into the first empty slot
///   - else in place of the slot of the least weight, after decay
///
/// post_vector is of length 1, as the embedding service gives it (normalize), and so is every slot's: saved by this
pub fn compute(tastes: &[Taste], post_vector: &[f32], event_weight: f32) -> NewTaste {
    let mut most_similar: Option<MostSimilar> = None;
    let mut weakest: Option<Weakest> = None;
    let mut used = [false; MAX_BEHAVIORAL_SLOT as usize + 1];

    for taste in tastes {
        used[usize::from(taste.slot)] = true;
        let decayed = decayed_weight(taste.weight, taste.age_days);
        if weakest
            .as_ref()
            .is_none_or(|current| decayed < current.decayed)
        {
            weakest = Some(Weakest {
                slot: taste.slot,
                decayed,
            });
        }
        let similarity = dot(post_vector, &taste.vector);
        if most_similar
            .as_ref()
            .is_none_or(|most_similar| similarity > most_similar.similarity)
        {
            most_similar = Some(MostSimilar {
                taste,
                similarity,
                decayed,
            });
        }
    }

    if let Some(MostSimilar {
        taste,
        similarity,
        decayed,
    }) = most_similar
        && similarity >= MATCH_THRESHOLD
    {
        let weight = decayed + event_weight / (1.0 + decayed).powi(DAMPENING_POWER);
        // the event's whole weight, not what it added: else a heavy taste would hardly move
        let alpha = event_weight / (decayed + event_weight);
        let blended: Vec<f32> = taste
            .vector
            .iter()
            .zip(post_vector)
            .map(|(old, new)| (1.0 - alpha) * old + alpha * new)
            .collect();
        return NewTaste {
            slot: taste.slot,
            vector: normalize(&blended),
            weight,
        };
    }
    let slot = (1..=MAX_BEHAVIORAL_SLOT)
        .find(|slot| !used[usize::from(*slot)])
        .or(weakest.map(|weakest| weakest.slot))
        .unwrap_or(1);
    NewTaste {
        slot,
        vector: post_vector.to_vec(),
        weight: event_weight,
    }
}

/// The vectors of the n tastes that weigh most now, the heaviest first. the profile's doesn't fade: it's what the
/// person says they like until they change it, at its own weight
pub fn favorites(tastes: Vec<Taste>, n: usize) -> Vec<Vec<f32>> {
    let mut weighed: Vec<(f32, Taste)> = tastes
        .into_iter()
        .map(|taste| {
            let weight = if taste.slot == PROFILE_SLOT {
                taste.weight
            } else {
                decayed_weight(taste.weight, taste.age_days)
            };
            (weight, taste)
        })
        .collect();
    // by slot after, so the same weights come in the same order
    weighed
        .sort_by(|(a, a_taste), (b, b_taste)| b.total_cmp(a).then(a_taste.slot.cmp(&b_taste.slot)));
    weighed
        .into_iter()
        .take(n)
        .map(|(_, taste)| taste.vector)
        .collect()
}

/// The weight as it is now: it halves about every three weeks since it was saved
fn decayed_weight(weight: f32, age_days: f64) -> f32 {
    weight * (-age_days.max(0.0) / DECAY_TAU_DAYS).exp() as f32
}

/// Of two vectors of length 1, their cosine similarity
fn dot(a: &[f32], b: &[f32]) -> f32 {
    a.iter()
        .zip(b)
        .map(|(x, y)| f64::from(*x) * f64::from(*y))
        .sum::<f64>() as f32
}

/// Scaled to length 1, all zeros stays as it is
fn normalize(vector: &[f32]) -> Vec<f32> {
    let norm = vector
        .iter()
        .map(|x| f64::from(*x) * f64::from(*x))
        .sum::<f64>()
        .sqrt();
    if norm == 0.0 {
        return vector.to_vec();
    }
    vector
        .iter()
        .map(|x| (f64::from(*x) / norm) as f32)
        .collect()
}

/// The vector service's userTasteTask
pub const USER_TASTE_TASK: &str = "user-taste";

/// What the person did something with: a post, its vector from milvus, or someone's profile, its user id: their
/// slot 0 taste. both of the embedding model's, so either moves the same behavioral tastes. in the record as its id
/// and its idType, "post" or "profile"
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "idType", content = "id", rename_all = "lowercase")]
pub enum Target {
    Post(Uuid),
    Profile(Uuid),
}

/// What was done with the target, the more it says about what they like the more it weighs
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TasteEvent {
    /// an invite sent to its author from the post, or to the person from their profile
    Invite,
    /// their own post, written or edited
    OwnPost,
    /// an invite from the person accepted: they chose to meet them, but the sender chose them first
    Accept,
    /// its page opened
    View,
    /// its page shown for 20 seconds: on top of the view, it held them
    Dwell,
}

impl TasteEvent {
    fn weight(self) -> f32 {
        match self {
            TasteEvent::Invite => 1.0,
            TasteEvent::OwnPost => 0.7,
            TasteEvent::Accept => 0.5,
            TasteEvent::View => 0.15,
            TasteEvent::Dwell => 0.35,
        }
    }
}

/// The record's value, the vector service's userTaste
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct UserTasteEvent {
    /// this event's own, made once with its outbox row: the retry job and a replay send the same, so it's applied once
    event_id: Uuid,
    #[serde(flatten)]
    target: Target,
    weight: f32,
}

/// The record's value, the outbox row's payload
pub fn payload(event_id: Uuid, target: Target, event: TasteEvent) -> String {
    serde_json::to_string(&UserTasteEvent {
        event_id,
        target,
        weight: event.weight(),
    })
    .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn taste(slot: u8, vector: &[f32], weight: f32, age_days: f64) -> Taste {
        Taste {
            slot,
            vector: vector.to_vec(),
            weight,
            age_days,
        }
    }

    fn assert_close(a: f32, b: f64) {
        assert!((f64::from(a) - b).abs() < 1e-6, "{a} != {b}");
    }

    #[test]
    fn a_user_with_none_takes_slot_1_with_the_post() {
        assert_eq!(
            compute(&[], &[0.0, 1.0], 0.7),
            NewTaste {
                slot: 1,
                vector: vec![0.0, 1.0],
                weight: 0.7
            }
        );
    }

    #[test]
    fn a_post_like_a_slot_grows_it_toward_the_post() {
        let tastes = [
            taste(1, &[0.0, 1.0], 5.0, 0.0),
            taste(2, &[1.0, 0.0], 1.0, 0.0),
        ];
        // cosine 0.8 to slot 2
        let new_taste = compute(&tastes, &[0.8, 0.6], 1.0);
        assert_eq!(new_taste.slot, 2);
        // 1 + 1 / (1 + 1)^2
        assert_eq!(new_taste.weight, 1.25);
        // halfway between, the event's share of the weight, then to length 1: (0.9, 0.3)/|(0.9, 0.3)|
        assert_close(new_taste.vector[0], 0.9 / 0.9f64.sqrt());
        assert_close(new_taste.vector[1], 0.3 / 0.9f64.sqrt());
    }

    #[test]
    fn a_slot_grows_from_its_decayed_weight() {
        let new_taste = compute(
            &[taste(1, &[1.0, 0.0], 1.0, DECAY_TAU_DAYS)],
            &[1.0, 0.0],
            0.15,
        );
        let decayed = (-1.0f64).exp();
        assert_close(new_taste.weight, decayed + 0.15 / (1.0 + decayed).powi(2));
    }

    #[test]
    fn a_heavy_taste_grows_little_but_still_moves() {
        let new_taste = compute(&[taste(1, &[1.0, 0.0], 3.0, 0.0)], &[0.8, 0.6], 1.0);
        // 1 / (1 + 3)^2
        assert_close(new_taste.weight, 3.0625);
        // a quarter of the way: the event's 1 of 3 + 1, (0.95, 0.15) to length 1
        let length = (0.95f64 * 0.95 + 0.15 * 0.15).sqrt();
        assert_close(new_taste.vector[0], 0.95 / length);
        assert_close(new_taste.vector[1], 0.15 / length);
    }

    #[test]
    fn a_post_like_none_takes_the_first_empty_slot() {
        let tastes = [
            taste(1, &[1.0, 0.0], 1.0, 0.0),
            taste(3, &[-1.0, 0.0], 1.0, 0.0),
        ];
        let new_taste = compute(&tastes, &[0.0, 1.0], 0.15);
        assert_eq!(new_taste.slot, 2);
        assert_eq!(new_taste.weight, 0.15);
    }

    #[test]
    fn all_taken_replaces_the_weakest_after_decay() {
        let mut tastes: Vec<Taste> = (1..=MAX_BEHAVIORAL_SLOT)
            .map(|n| taste(n, &[1.0, 0.0], 1.0, 0.0))
            .collect();
        // the most weight saved, but long ago
        tastes[6] = taste(7, &[1.0, 0.0], 3.0, 90.0);
        assert_eq!(
            compute(&tastes, &[0.0, 1.0], 1.0),
            NewTaste {
                slot: 7,
                vector: vec![0.0, 1.0],
                weight: 1.0
            }
        );
    }

    #[test]
    fn favorites_are_the_heaviest_after_decay() {
        let tastes = vec![
            taste(1, &[1.0], 2.0, 0.0),
            // the most saved, but long ago
            taste(2, &[2.0], 3.0, 90.0),
            taste(3, &[3.0], 0.5, 0.0),
            taste(4, &[4.0], 1.5, 0.0),
        ];
        assert_eq!(favorites(tastes, 3), vec![vec![1.0], vec![4.0], vec![3.0]]);
    }

    #[test]
    fn the_profiles_taste_does_not_fade() {
        let tastes = vec![
            taste(PROFILE_SLOT, &[0.0], 1.0, 365.0),
            taste(1, &[1.0], 1.2, DECAY_TAU_DAYS),
        ];
        assert_eq!(favorites(tastes, 3), vec![vec![0.0], vec![1.0]]);
    }

    #[test]
    fn no_tastes_are_no_favorites() {
        assert!(favorites(Vec::new(), 3).is_empty());
    }

    #[test]
    fn a_value_is_the_event_id_the_post_and_the_events_weight() {
        assert_eq!(
            payload(
                Uuid::from_u128(2),
                Target::Post(Uuid::from_u128(1)),
                TasteEvent::View
            ),
            r#"{"eventId":"00000000-0000-0000-0000-000000000002","idType":"post","id":"00000000-0000-0000-0000-000000000001","weight":0.15}"#
        );
    }

    #[test]
    fn a_profiles_value_is_its_user_id_of_id_type_profile() {
        assert_eq!(
            payload(
                Uuid::from_u128(2),
                Target::Profile(Uuid::from_u128(1)),
                TasteEvent::Invite
            ),
            r#"{"eventId":"00000000-0000-0000-0000-000000000002","idType":"profile","id":"00000000-0000-0000-0000-000000000001","weight":1.0}"#
        );
    }

    #[test]
    fn an_invite_weighs_most_and_a_view_least() {
        assert_eq!(TasteEvent::Invite.weight(), 1.0);
        assert_eq!(TasteEvent::OwnPost.weight(), 0.7);
        assert_eq!(TasteEvent::Accept.weight(), 0.5);
        assert_eq!(TasteEvent::View.weight(), 0.15);
        assert_eq!(TasteEvent::Dwell.weight(), 0.35);
    }
}
