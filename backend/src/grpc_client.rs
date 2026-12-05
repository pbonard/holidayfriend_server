//! The grpc clients of the other servers: my-server's chat, what it knows about two people, which an invite between
//! them depends on. the vector service (backend/vector), which keeps the posts' vectors in milvus and says which
//! posts are alike, vitess has the posts themselves.

use std::time::Duration;

use tonic::transport::Channel;
use uuid::Uuid;

mod invite_proto {
    tonic::include_proto!("inviteservice");
}

mod vector_proto {
    tonic::include_proto!("vectorservice");
}

use invite_proto::{CheckInviteRequest, invite_service_client::InviteServiceClient};
use vector_proto::{
    RecommendedPostsRequest, RelatedPostsRequest, Taste, vector_service_client::VectorServiceClient,
};

/// What chat knows about a sender and the person they invite
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InviteCheck {
    /// the invitee blocked the sender
    pub blocked: bool,
    /// the sender's inbox still has their chat. only the sender's: whether the invitee left isn't the sender's to know
    pub sender_has_chat: bool,
}

/// What a search is for: the posts like the post of `id`, by the same kind of people, of the city first
pub struct Related<'a> {
    pub id: Uuid,
    pub role: &'a str,
    pub country: &'a str,
    pub city: &'a str,
}

/// Where the servers are and how long a call may take
pub struct GrpcClientConfig {
    /// chat's grpc address, http://host:port
    pub chat_url: String,
    /// the vector service's grpc address, http://host:port
    pub vector_url: String,
    /// for connecting, and for each call
    pub timeout: Duration,
}

#[derive(Clone)]
pub struct GrpcClient {
    invite: InviteServiceClient<Channel>,
    vector: VectorServiceClient<Channel>,
}

impl GrpcClient {
    /// A client of the servers in config. each connects on its first call, and again after the connection fails
    pub fn connect_lazy(config: GrpcClientConfig) -> Self {
        Self {
            invite: InviteServiceClient::new(channel(config.chat_url, "chat_url", config.timeout)),
            vector: VectorServiceClient::new(channel(
                config.vector_url,
                "vector_url",
                config.timeout,
            )),
        }
    }

    pub async fn check_invite(&self, from: Uuid, to: Uuid) -> Result<InviteCheck, tonic::Status> {
        // a clone shares the channel, the call needs its own handle
        let res = self
            .invite
            .clone()
            .check_invite(CheckInviteRequest {
                from_id: from.as_bytes().to_vec(),
                to_id: to.as_bytes().to_vec(),
            })
            .await?
            .into_inner();
        Ok(InviteCheck {
            blocked: res.blocked,
            sender_has_chat: res.sender_has_chat,
        })
    }

    /// The ids of the posts most like the post, the nearest first, without it. none when it isn't indexed yet
    pub async fn related_posts(
        &self,
        related: &Related<'_>,
        limit: usize,
    ) -> Result<Vec<Uuid>, tonic::Status> {
        let res = self
            .vector
            .clone()
            .related_posts(RelatedPostsRequest {
                id: related.id.as_bytes().to_vec(),
                role: related.role.to_string(),
                country: related.country.to_string(),
                city: related.city.to_string(),
                limit: limit as u32,
            })
            .await?
            .into_inner();
        res.ids.iter().map(|id| post_id(id)).collect()
    }

    /// The ids of the posts of the city most like the tastes, the most alike first: of the place's k-means centroids
    /// nearest the tastes, the city's own or else its country's or global. `limit` of them after `cursor`, the last
    /// of the page before. none when no place has centroids yet
    pub async fn recommended_posts(
        &self,
        tastes: Vec<Vec<f32>>,
        country: &str,
        city: &str,
        cursor: Option<Uuid>,
        limit: usize,
    ) -> Result<Vec<Uuid>, tonic::Status> {
        let res = self
            .vector
            .clone()
            .recommended_posts(RecommendedPostsRequest {
                tastes: tastes.into_iter().map(|vector| Taste { vector }).collect(),
                country: country.to_string(),
                city: city.to_string(),
                limit: limit as u32,
                cursor: cursor
                    .map(|cursor| cursor.as_bytes().to_vec())
                    .unwrap_or_default(),
            })
            .await?
            .into_inner();
        res.ids.iter().map(|id| post_id(id)).collect()
    }
}

/// A channel to url, with the timeout for connecting and for each call. name is its config's field, for the log of
/// one that isn't a url
fn channel(url: String, name: &str, timeout: Duration) -> Channel {
    Channel::from_shared(url)
        .unwrap_or_else(|err| {
            tracing::error!(error = %err, "{name} must be a url");
            std::process::exit(1);
        })
        .connect_timeout(timeout)
        .timeout(timeout)
        .connect_lazy()
}

/// A post id the vector service gave, the 16 bytes of its uuid
fn post_id(bytes: &[u8]) -> Result<Uuid, tonic::Status> {
    Uuid::from_slice(bytes)
        .map_err(|err| tonic::Status::internal(format!("a post id isn't a uuid: {err}")))
}
