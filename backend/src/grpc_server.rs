//! The grpc server of the posts: the vector service reads a changed post through it to index it, so it needs no
//! database of its own and always indexes the post as it is now.

use std::net::SocketAddr;

use mysql_async::Pool;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, transport::Server};
use uuid::Uuid;

use crate::db::post::{self, PostWithPlaces};

mod proto {
    tonic::include_proto!("postservice");
}

use proto::{
    GetPostRequest, GetPostResponse, Place, Post,
    post_service_server::{PostService, PostServiceServer},
};

/// Where the vector service asks, the pod's grpc port
pub const ADDRESS: &str = "0.0.0.0:50051";

struct Posts {
    pool: Pool,
}

#[tonic::async_trait]
impl PostService for Posts {
    /// The post with every one of its cities, unset when it's gone
    async fn get_post(
        &self,
        request: Request<GetPostRequest>,
    ) -> Result<Response<GetPostResponse>, Status> {
        let id = Uuid::from_slice(&request.get_ref().id)
            .map_err(|_| Status::invalid_argument("id is not a uuid"))?;
        let failed = |err: mysql_async::Error| {
            tracing::error!(error = %err, post_id = %id, "fail to get a post for grpc");
            Status::internal("fail to get the post")
        };
        let mut conn = self.pool.get_conn().await.map_err(failed)?;
        let found = post::select_post(&mut conn, id).await.map_err(failed)?;
        Ok(Response::new(GetPostResponse {
            post: found.map(to_proto),
        }))
    }
}

fn to_proto(post: PostWithPlaces) -> Post {
    Post {
        id: post.id.as_bytes().to_vec(),
        user_id: post.user_id.as_bytes().to_vec(),
        role: post.role,
        title: post.title,
        body: post.body,
        places: post
            .places
            .into_iter()
            .map(|place| Place {
                country: place.country,
                city: place.city,
            })
            .collect(),
    }
}

/// Serves until `shutdown`, then finishes the calls it has
pub async fn serve(pool: Pool, shutdown: CancellationToken) -> Result<(), tonic::transport::Error> {
    let address: SocketAddr = ADDRESS.parse().unwrap_or_else(|err| {
        tracing::error!(error = %err, "fail to parse the grpc address");
        std::process::exit(1);
    });
    tracing::info!("grpc listening on {ADDRESS}");
    Server::builder()
        .add_service(PostServiceServer::new(Posts { pool }))
        .serve_with_shutdown(address, shutdown.cancelled_owned())
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_post_keeps_its_ids_as_bytes_and_every_city() {
        let post = to_proto(PostWithPlaces {
            id: Uuid::from_u128(1),
            user_id: Uuid::from_u128(2),
            role: "traveler".into(),
            title: "title".into(),
            body: "body".into(),
            places: vec![
                crate::place::Place {
                    country: "JP".into(),
                    city: "Tokyo".into(),
                },
                crate::place::Place {
                    country: "KR".into(),
                    city: "Seoul".into(),
                },
            ],
        });
        assert_eq!(post.id, Uuid::from_u128(1).as_bytes());
        assert_eq!(post.user_id, Uuid::from_u128(2).as_bytes());
        assert_eq!(post.role, "traveler");
        assert_eq!(
            post.places,
            [
                Place {
                    country: "JP".into(),
                    city: "Tokyo".into()
                },
                Place {
                    country: "KR".into(),
                    city: "Seoul".into()
                },
            ]
        );
    }
}
