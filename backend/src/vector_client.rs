//! The grpc client of the vector service (backend/vector): it keeps the posts' vectors in milvus and
//! says which posts are alike, vitess has the posts themselves.

use std::time::Duration;

use tonic::transport::Channel;
use uuid::Uuid;

mod proto {
    tonic::include_proto!("vectorservice");
}

use proto::{RelatedPostsRequest, vector_service_client::VectorServiceClient};

/// What a search is for: the posts like the post of `id`, by the same kind of people, of the city first
pub struct Related<'a> {
    pub id: Uuid,
    pub role: &'a str,
    pub country: &'a str,
    pub city: &'a str,
}

#[derive(Clone)]
pub struct VectorClient {
    client: VectorServiceClient<Channel>,
}

impl VectorClient {
    /// A client of the service at url, http://host:port. it connects on the first call, and again after the
    /// connection fails. timeout is for connecting, and for each call
    pub fn connect_lazy(url: String, timeout: Duration) -> Self {
        let channel = Channel::from_shared(url)
            .unwrap_or_else(|err| {
                tracing::error!(error = %err, "VECTOR_GRPC_URL must be a url");
                std::process::exit(1);
            })
            .connect_timeout(timeout)
            .timeout(timeout)
            .connect_lazy();
        Self {
            client: VectorServiceClient::new(channel),
        }
    }

    /// The ids of the posts most like the post, the nearest first, without it. none when it isn't indexed yet
    pub async fn related_posts(
        &self,
        related: &Related<'_>,
        limit: usize,
    ) -> Result<Vec<Uuid>, String> {
        // a clone shares the channel, the call needs its own handle
        let res = self
            .client
            .clone()
            .related_posts(RelatedPostsRequest {
                id: related.id.as_bytes().to_vec(),
                role: related.role.to_string(),
                country: related.country.to_string(),
                city: related.city.to_string(),
                limit: limit as u32,
            })
            .await
            .map_err(|err| format!("vector: fail to find related posts: {err}"))?
            .into_inner();
        res.ids
            .iter()
            .map(|id| {
                Uuid::from_slice(id).map_err(|err| format!("vector: a post id isn't a uuid: {err}"))
            })
            .collect()
    }
}
