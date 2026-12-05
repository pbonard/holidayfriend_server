use axum::{
    Json,
    extract::{Query, State},
    http::StatusCode,
};
use jiff::Timestamp;
use mysql_async::{Pool, TxOpts};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use crate::{
    db::{
        invite::{self, InviteStatus},
        outbox,
        profile::{self, ProfileBasedIn},
        verdict::{self, Kind, NewVerdict},
    },
    grpc_client::GrpcClient,
    id::{self, IdStruct, UserId},
    kafka::{
        self,
        producer::{self, Producer},
    },
    moderation_client::ModerationClient,
    taste::{self, Target, TasteEvent},
};

const MAX_MESSAGE: usize = 300;
const ALREADY_INVITED: &str = "You already sent this person an invite";
const ALREADY_CHATTING: &str = "You're already chatting with this person";
// how old an invite has to be before it can be sent again
const RESEND_AFTER_DAYS: u32 = 120;
// invites per page of the requests screen. a page shorter than this is the last one, the web app stops there
const LIST_PAGE_SIZE: usize = 20;
// the topic of the ChatMessages of my-server's chat, the cdc-job sends to holidayfriend.chat-message
const CHAT_MESSAGE_TOPIC: &str = "chat-message";

/// An invite with a message, from a post or a profile. it's to the person, not the post: the post is only where they were found
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateInviteRequest {
    to_user_id: Uuid,
    message: String,
    /// the post it's sent from, none from a profile: a sent one is a TasteEvent::Invite of the post too, see
    /// taste_targets
    #[serde(default)]
    post_id: Option<Uuid>,
}

impl CreateInviteRequest {
    /// The request with its message trimmed, when it's valid
    fn validate(mut self, from_user_id: Uuid) -> Result<Self, &'static str> {
        if self.to_user_id == from_user_id {
            return Err("You can't invite yourself");
        }
        let message = self.message.trim();
        if message.is_empty() || message.chars().count() > MAX_MESSAGE {
            return Err("Enter a message of up to 300 characters");
        }
        self.message = message.to_owned();
        Ok(self)
    }
}

/// `POST /invite`. one invite per pair of people: inviting the same person again is a conflict, unless the invite
/// is at least RESEND_AFTER_DAYS old, accepted, declined or not. then it's sent again in its place. chat decides
/// first: one blocked by the invitee isn't sent, and one whose sender still has the chat writes there instead.
/// Errors are plain text, the web app's axios interceptor shows them as they are.
/// A TasteEvent::Invite of each of taste_targets, through the outbox in the transaction that sends it
pub async fn send(
    UserId(from_user_id): UserId,
    State(pool): State<Pool>,
    State(grpc_client): State<GrpcClient>,
    State(producer): State<Producer>,
    Json(request): Json<CreateInviteRequest>,
) -> Result<StatusCode, (StatusCode, &'static str)> {
    let invite = request
        .validate(from_user_id)
        .map_err(|message| (StatusCode::BAD_REQUEST, message))?;

    let failed = |err: mysql_async::Error| {
        tracing::error!(error = %err, "fail to invite");
        (StatusCode::INTERNAL_SERVER_ERROR, "Failed to invite")
    };
    let mut conn = pool.get_conn().await.map_err(failed)?;
    // the recipient's requests show the sender's name, which is on their profile
    if !profile::exists(&mut conn, from_user_id)
        .await
        .map_err(failed)?
    {
        return Err((StatusCode::BAD_REQUEST, "Set up your profile first"));
    }
    if !profile::exists(&mut conn, invite.to_user_id)
        .await
        .map_err(failed)?
    {
        return Err((StatusCode::NOT_FOUND, "User not found"));
    }
    let check = grpc_client
        .check_invite(from_user_id, invite.to_user_id)
        .await
        .map_err(|err| {
            tracing::error!(error = %err, "fail to check invite with chat");
            (StatusCode::INTERNAL_SERVER_ERROR, "Failed to invite")
        })?;
    let targets = taste_targets(invite.post_id, invite.to_user_id);
    if check.blocked {
        // nothing is sent, but the sender gets the answer of a sent one, as with a message to who blocked them, so
        // they can't tell. they wanted to meet them all the same, and their taste isn't shown to anyone. nothing is
        // written, so straight to kafka, no outbox. a failure is only logged: a 500 here only would tell them
        for target in targets {
            if let Err(err) = producer::send(
                &producer,
                kafka::VECTOR_TOPIC,
                from_user_id.as_bytes(),
                Some(taste::payload(Uuid::now_v7(), target, TasteEvent::Invite).as_bytes()),
                vec![(
                    kafka::TASK_TYPE_HEADER.to_string(),
                    taste::USER_TASTE_TASK.as_bytes().to_vec(),
                )],
            )
            .await
            {
                tracing::warn!(error = %err, ?target, "fail to send the taste of a blocked invite");
            }
        }
        return Ok(StatusCode::CREATED);
    }
    // they write in the chat they still have, the message reaches the invitee even when the invitee left. only the
    // sender's chat decides: the answer then never shows the sender whether the invitee left
    if check.sender_has_chat {
        return Err((StatusCode::CONFLICT, ALREADY_CHATTING));
    }

    // v7 is time ordered, so the requests are newest first by id
    let id = Uuid::now_v7();
    // the invite and its taste event together, on the invite's shard. a conflict returns before commit, and dropping
    // the transaction rolls it back
    let mut tx = conn
        .start_transaction(TxOpts::default())
        .await
        .map_err(failed)?;
    // an old enough one is sent again in its place, it's one row per pair
    let sent = invite::resend(
        &mut tx,
        id,
        id::v7_days_before(Timestamp::now(), RESEND_AFTER_DAYS),
        invite.to_user_id,
        from_user_id,
        &invite.message,
    )
    .await
    .map_err(failed)?
        || invite::insert(
            &mut tx,
            id,
            invite.to_user_id,
            from_user_id,
            &invite.message,
        )
        .await
        .map_err(failed)?;
    if !sent {
        // there's one already, too recent to send again
        return Err((StatusCode::CONFLICT, ALREADY_INVITED));
    }
    for target in targets {
        outbox::publish_user_taste(
            &mut tx,
            from_user_id,
            invite.to_user_id,
            target,
            TasteEvent::Invite,
        )
        .await
        .map_err(failed)?;
    }
    tx.commit().await.map_err(failed)?;
    Ok(StatusCode::CREATED)
}

/// What an invite says the sender likes: the invitee's profile, and the post it's sent from when it is. each its
/// own event of the whole weight: the two vectors may be of different tastes, each moves the one it's like
fn taste_targets(post_id: Option<Uuid>, to_user_id: Uuid) -> Vec<Target> {
    post_id
        .map(Target::Post)
        .into_iter()
        .chain([Target::Profile(to_user_id)])
        .collect()
}

/// `InviteListItem` in the web app: one invite sent to the person asking
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InviteListItem {
    /// uuid v7, so it also holds when it was last sent, to the millisecond: the web app reads the time from it
    id: Uuid,
    from_user_id: Uuid,
    /// empty when the sender's profile is gone
    from_name: String,
    /// as much as the sender shows of where they're based in, none when they show neither
    from_based_in: Option<ProfileBasedIn>,
    message: String,
}

/// `GET /invite/list`
#[derive(Debug, Deserialize)]
pub struct ListInvitesQuery {
    /// the id of the last invite of the page before, the older ones come next. the first page leaves it out.
    /// an id and not a page number, so invites arriving or answered while scrolling don't shift the pages
    cursor: Option<Uuid>,
}

/// `GET /invite/list`: the pending invites sent to the person asking, newest first, a page at a time.
/// two round trips, the invites and then their senders, as profiles are on the shards of their own ids
pub async fn list(
    UserId(user_id): UserId,
    State(pool): State<Pool>,
    Query(query): Query<ListInvitesQuery>,
) -> Result<Json<Vec<InviteListItem>>, (StatusCode, &'static str)> {
    let failed = |err: mysql_async::Error| {
        tracing::error!(error = %err, "fail to list invites");
        (StatusCode::INTERNAL_SERVER_ERROR, "Failed to load invites")
    };
    let mut conn = pool.get_conn().await.map_err(failed)?;
    let invites = invite::select_pending_received(&mut conn, user_id, query.cursor, LIST_PAGE_SIZE)
        .await
        .map_err(failed)?;
    if invites.is_empty() {
        return Ok(Json(Vec::new()));
    }

    let senders = profile::select_brief_profiles(
        &mut conn,
        invites.iter().map(|invite| invite.from_user_id).collect(),
    )
    .await
    .map_err(failed)?;

    Ok(Json(
        invites
            .into_iter()
            .map(|invite| {
                let sender = senders.get(&invite.from_user_id);
                InviteListItem {
                    id: invite.id,
                    from_user_id: invite.from_user_id,
                    from_name: sender.map(|sender| sender.name.clone()).unwrap_or_default(),
                    from_based_in: sender.and_then(|sender| sender.based_in.clone()),
                    message: invite.message,
                }
            })
            .collect(),
    ))
}

/// `POST /invite/decline`: the person asking declines an invite sent to them.
/// it stays, declined, so its sender can't send another until it's old enough
pub async fn decline(
    UserId(user_id): UserId,
    State(pool): State<Pool>,
    Json(IdStruct { id }): Json<IdStruct>,
) -> Result<StatusCode, (StatusCode, &'static str)> {
    let failed = |err: mysql_async::Error| {
        tracing::error!(error = %err, "fail to decline invite");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to decline invite",
        )
    };
    let mut conn = pool.get_conn().await.map_err(failed)?;
    let declined = invite::update_pending_to(&mut conn, user_id, id, InviteStatus::Declined)
        .await
        .map_err(failed)?;
    if !declined {
        // none, not to them, already answered, or sent again since with a new id
        return Err((StatusCode::NOT_FOUND, "Invite not found"));
    }
    Ok(StatusCode::NO_CONTENT)
}

/// `POST /invite/accept`: the person asking accepts an invite sent to them, and its message becomes the first
/// message of their chat with its sender. the chat gets it through the outbox in the transaction that accepts it,
/// so it's sent exactly when the invite is accepted: not when accepting fails, and not twice when it's accepted again.
/// so is a TasteEvent::Accept of the sender's profile. the invite and its outbox rows are on the shard of
/// to_user_id, so it's one shard's transaction
pub async fn accept(
    UserId(user_id): UserId,
    State(pool): State<Pool>,
    Json(IdStruct { id }): Json<IdStruct>,
) -> Result<StatusCode, (StatusCode, &'static str)> {
    let failed = |err: mysql_async::Error| {
        tracing::error!(error = %err, "fail to accept invite");
        (StatusCode::INTERNAL_SERVER_ERROR, "Failed to accept invite")
    };
    // none, not to them, already answered, or sent again since with a new id
    let not_found = (StatusCode::NOT_FOUND, "Invite not found");

    let mut conn = pool.get_conn().await.map_err(failed)?;
    let mut tx = conn
        .start_transaction(TxOpts::default())
        .await
        .map_err(failed)?;
    // the update first: it locks the row, so what's read next is the invite this accepted
    if !invite::update_pending_to(&mut tx, user_id, id, InviteStatus::Accepted)
        .await
        .map_err(failed)?
    {
        tx.rollback().await.map_err(failed)?;
        return Err(not_found);
    }
    let Some((from_user_id, message)) = invite::select_sender_and_message(&mut tx, user_id, id)
        .await
        .map_err(failed)?
    else {
        tx.rollback().await.map_err(failed)?;
        return Err(not_found);
    };

    // the invite's message as the chat's first, from its sender to the person who accepted it. "accept" and not
    // "text", so the web app can show it as the invite it was, with contents [message] as a text's. shown as sent when
    // it was accepted: an id of now and not the invite's, as chat hands out the messages newer than a client's cursor,
    // so with the invite's (from when it was sent) a sender whose cursor passed it since would never get it. the
    // transaction already sends it once, the id needn't. no push, the holidayfriend web app has none
    let message_id = Uuid::now_v7();
    let payload = serde_json::to_string(&ChatMessage {
        id: message_id,
        from_id: from_user_id,
        to_id_type: "personal",
        to_id: user_id,
        content_type: "accept",
        contents: vec![message],
        no_push: true,
    })
    // a struct of strings and bools always serializes
    .unwrap_or_default();
    // the message's id is the outbox row's, the kafka key and the id the chat keeps it by
    outbox::publish(
        &mut tx,
        message_id,
        user_id,
        CHAT_MESSAGE_TOPIC,
        None,
        &payload,
    )
    .await
    .map_err(failed)?;
    // the invite doesn't keep the post it was sent from, so the sender's profile
    outbox::publish_user_taste(
        &mut tx,
        user_id,
        user_id,
        Target::Profile(from_user_id),
        TasteEvent::Accept,
    )
    .await
    .map_err(failed)?;
    tx.commit().await.map_err(failed)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InviteReport {
    pub to_user_id: Uuid,
}

pub async fn report(
    UserId(user_id): UserId,
    State(pool): State<Pool>,
    Json(IdStruct { id }): Json<IdStruct>,
) -> Result<StatusCode, (StatusCode, &'static str)> {
    let failed = |err: mysql_async::Error| {
        tracing::error!(error = %err, invite_id = %id, "fail to report invite");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to report the invite",
        )
    };
    let payload = serde_json::to_string(&InviteReport {
        to_user_id: user_id,
    })
    .unwrap_or_default();
    let mut conn = pool.get_conn().await.map_err(failed)?;
    let mut tx = conn
        .start_transaction(TxOpts::default())
        .await
        .map_err(failed)?;
    if !invite::update_pending_to(&mut tx, user_id, id, InviteStatus::Reported)
        .await
        .map_err(failed)?
    {
        return Err((StatusCode::NOT_FOUND, "Invite not found"));
    }
    outbox::publish(
        &mut tx,
        id,
        user_id,
        kafka::TOPIC,
        Some(kafka::REPORT_INVITE_TASK),
        &payload,
    )
    .await
    .map_err(failed)?;
    tx.commit().await.map_err(failed)?;
    tracing::info!(invite_id = %id, reporter_id = %user_id, "invite reported");
    Ok(StatusCode::NO_CONTENT)
}

pub async fn manage_report(
    pool: &Pool,
    moderation_client: &ModerationClient,
    to_user_id: Uuid,
    id: Uuid,
) -> Result<(), String> {
    let failed = |err: mysql_async::Error| err.to_string();
    let mut conn = pool.get_conn().await.map_err(failed)?;
    let Some((from_user_id, message)) =
        invite::select_sender_and_message(&mut conn, to_user_id, id)
            .await
            .map_err(failed)?
    else {
        return Ok(());
    };
    let verdict = moderation_client.evaluate(&[("Message", &message)]).await?;

    let mut tx = conn
        .start_transaction(TxOpts::default())
        .await
        .map_err(failed)?;
    verdict::insert(
        &mut tx,
        &NewVerdict {
            kind: Kind::Invite,
            target_id: id,
            user_id: from_user_id,
            content_updated_at: None,
            contents: json!({ "message": message }),
            model: moderation_client.model(),
            verdict: &verdict,
        },
    )
    .await
    .map_err(failed)?;
    if verdict.violation {
        tracing::info!(
            invite_id = %id,
            category = verdict.category,
            "ban the sender of a violating invite"
        );
        outbox::publish_ban(&mut tx, from_user_id)
            .await
            .map_err(failed)?;
    }
    tx.commit().await.map_err(failed)?;
    Ok(())
}

/// `ChatMessage` of my-server's backend/common/payload.go. the ids are uuid strings, as serde writes a Uuid
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ChatMessage {
    id: Uuid,
    from_id: Uuid,
    to_id_type: &'static str,
    to_id: Uuid,
    content_type: &'static str,
    contents: Vec<String>,
    no_push: bool,
}

#[cfg(test)]
mod tests {

    use super::*;

    fn me() -> Uuid {
        Uuid::from_u128(1)
    }

    fn them() -> Uuid {
        Uuid::from_u128(2)
    }

    fn valid() -> CreateInviteRequest {
        CreateInviteRequest {
            to_user_id: them(),
            message: "Hey! I'm visiting Tokyo next month".into(),
            post_id: None,
        }
    }

    #[test]
    fn one_from_a_post_is_of_the_post_and_the_invitees_profile() {
        let post_id = Uuid::from_u128(7);
        assert_eq!(
            taste_targets(Some(post_id), them()),
            [Target::Post(post_id), Target::Profile(them())]
        );
    }

    #[test]
    fn one_from_a_profile_is_of_the_profile() {
        assert_eq!(taste_targets(None, them()), [Target::Profile(them())]);
    }

    #[test]
    fn accepts_an_invite() {
        let invite = valid().validate(me()).unwrap();
        assert_eq!(invite.to_user_id, them());
    }

    #[test]
    fn trims_the_message() {
        let request = CreateInviteRequest {
            message: "  Hi  ".into(),
            ..valid()
        };
        assert_eq!(request.validate(me()).unwrap().message, "Hi");
    }

    #[test]
    fn rejects_a_blank_message() {
        let request = CreateInviteRequest {
            message: " \n ".into(),
            ..valid()
        };
        assert!(request.validate(me()).is_err());
    }

    #[test]
    fn counts_characters_not_bytes() {
        let request = CreateInviteRequest {
            message: "가".repeat(MAX_MESSAGE),
            ..valid()
        };
        assert!(request.validate(me()).is_ok());
    }

    #[test]
    fn rejects_a_too_long_message() {
        let request = CreateInviteRequest {
            message: "a".repeat(MAX_MESSAGE + 1),
            ..valid()
        };
        assert!(request.validate(me()).is_err());
    }

    #[test]
    fn reads_the_user_id_as_a_uuid() {
        let request: CreateInviteRequest = serde_json::from_str(
            r#"{"toUserId":"00000000-0000-0000-0000-000000000002","message":"Hi"}"#,
        )
        .unwrap();
        assert_eq!(request.to_user_id, them());
        assert_eq!(request.post_id, None);
    }

    #[test]
    fn reads_the_post_it_is_sent_from() {
        let request: CreateInviteRequest = serde_json::from_str(
            r#"{"toUserId":"00000000-0000-0000-0000-000000000002","message":"Hi","postId":"00000000-0000-0000-0000-000000000003"}"#,
        )
        .unwrap();
        assert_eq!(request.post_id, Some(Uuid::from_u128(3)));
    }

    #[test]
    fn rejects_an_invalid_user_id() {
        let request =
            serde_json::from_str::<CreateInviteRequest>(r#"{"toUserId":"mika","message":"Hi"}"#);
        assert!(request.is_err());
    }

    #[test]
    fn writes_the_chat_message_as_go_reads_it() {
        let payload = serde_json::to_value(ChatMessage {
            id: Uuid::from_u128(3),
            from_id: them(),
            to_id_type: "personal",
            to_id: me(),
            content_type: "text",
            contents: vec!["Hi".into()],
            no_push: true,
        })
        .unwrap();
        assert_eq!(
            payload,
            serde_json::json!({
                "id": "00000000-0000-0000-0000-000000000003",
                "fromId": "00000000-0000-0000-0000-000000000002",
                "toIdType": "personal",
                "toId": "00000000-0000-0000-0000-000000000001",
                "contentType": "text",
                "contents": ["Hi"],
                "noPush": true,
            })
        );
    }

    #[test]
    fn rejects_inviting_yourself() {
        let request = CreateInviteRequest {
            to_user_id: me(),
            ..valid()
        };
        assert!(request.validate(me()).is_err());
    }
}
