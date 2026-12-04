//! The grpc server of the posts and profiles: the vector service reads a changed post or profile through it to index
//! it, and saves a profile's taste vector back, so it needs no database of its own and always indexes what is there
//! now.

use std::net::SocketAddr;

use mysql_async::{Pool, TxOpts};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, transport::Server};
use uuid::Uuid;

use crate::db::{
    post::{self, PostWithPlaces},
    profile::{self, TasteFields},
    user_taste,
};
use crate::taste;

mod proto {
    tonic::include_proto!("postservice");
}

mod profile_proto {
    tonic::include_proto!("profileservice");
}

use profile_proto::{
    ApplyTasteRequest, ApplyTasteResponse, DeleteTasteRequest, DeleteTasteResponse,
    GetProfileRequest, GetProfileResponse, Profile, SaveTasteRequest, SaveTasteResponse,
    profile_service_server::{ProfileService, ProfileServiceServer},
};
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

struct Profiles {
    pool: Pool,
}

/// user_taste's slots: 0 is the profile's, 1..=MAX_BEHAVIORAL_SLOT the behavioral ones
const MAX_SLOT: u32 = taste::MAX_BEHAVIORAL_SLOT as u32;

fn user_id_of(bytes: &[u8]) -> Result<Uuid, Status> {
    Uuid::from_slice(bytes).map_err(|_| Status::invalid_argument("userId is not a uuid"))
}

fn slot_of(slot: u32) -> Result<u8, Status> {
    if slot > MAX_SLOT {
        return Err(Status::invalid_argument(format!(
            "slot must be 0 to {MAX_SLOT}"
        )));
    }
    Ok(slot as u8)
}

#[tonic::async_trait]
impl ProfileService for Profiles {
    /// What of the profile says what they like, unset when they have none
    async fn get_profile(
        &self,
        request: Request<GetProfileRequest>,
    ) -> Result<Response<GetProfileResponse>, Status> {
        let user_id = user_id_of(&request.get_ref().user_id)?;
        let failed = |err: mysql_async::Error| {
            tracing::error!(error = %err, %user_id, "fail to get a profile for grpc");
            Status::internal("fail to get the profile")
        };
        let mut conn = self.pool.get_conn().await.map_err(failed)?;
        let found = profile::select_taste_fields(&mut conn, user_id)
            .await
            .map_err(failed)?;
        Ok(Response::new(GetProfileResponse {
            profile: found.map(profile_to_proto),
        }))
    }

    /// One transaction on the user's shard: the event marked applied, and the slot it moves. a replay of an applied
    /// event only answers. a profile's vector is its slot 0, read before on its own shard: none, not embedded or
    /// gone, or the user's own, and there's nothing to move toward
    async fn apply_taste(
        &self,
        request: Request<ApplyTasteRequest>,
    ) -> Result<Response<ApplyTasteResponse>, Status> {
        let request = request.into_inner();
        let user_id = user_id_of(&request.user_id)?;
        let event_id = Uuid::from_slice(&request.event_id)
            .ok()
            // its time is how long it's kept: a v4's random first bytes could put it past the cutoff at once
            .filter(|id| id.get_version_num() == 7)
            .ok_or_else(|| Status::invalid_argument("eventId is not a uuid v7"))?;
        if !(request.weight > 0.0 && request.weight.is_finite()) {
            return Err(Status::invalid_argument("weight must be above 0"));
        }
        let failed = |err: mysql_async::Error| {
            tracing::error!(error = %err, %user_id, %event_id, "fail to apply a taste for grpc");
            Status::internal("fail to apply the taste")
        };
        let vector = if request.profile_user_id.is_empty() {
            request.post_vector
        } else {
            if !request.post_vector.is_empty() {
                return Err(Status::invalid_argument(
                    "postVector or profileUserId, not both",
                ));
            }
            let profile_user_id = user_id_of(&request.profile_user_id)?;
            if profile_user_id == user_id {
                return Ok(Response::new(ApplyTasteResponse {}));
            }
            let mut conn = self.pool.get_conn().await.map_err(failed)?;
            match user_taste::select_vector(&mut conn, profile_user_id, taste::PROFILE_SLOT)
                .await
                .map_err(failed)?
            {
                Some(vector) => vector,
                None => return Ok(Response::new(ApplyTasteResponse {})),
            }
        };
        if vector.len() != user_taste::DIMENSION {
            return Err(Status::invalid_argument(format!(
                "the vector must have {} numbers",
                user_taste::DIMENSION
            )));
        }
        // a failure returns before commit, and dropping the transaction rolls it back
        let mut tx = self
            .pool
            .start_transaction(TxOpts::default())
            .await
            .map_err(failed)?;
        if !user_taste::mark_event(&mut tx, user_id, event_id)
            .await
            .map_err(failed)?
        {
            return Ok(Response::new(ApplyTasteResponse {}));
        }
        let tastes = user_taste::select_behavioral_for_update(&mut tx, user_id)
            .await
            .map_err(failed)?;
        let new_taste: taste::NewTaste = taste::compute(&tastes, &vector, request.weight);
        user_taste::upsert(
            &mut tx,
            user_id,
            new_taste.slot,
            &new_taste.vector,
            new_taste.weight,
        )
        .await
        .map_err(failed)?;
        user_taste::delete_old_events(&mut tx, user_id)
            .await
            .map_err(failed)?;
        tx.commit().await.map_err(failed)?;
        Ok(Response::new(ApplyTasteResponse {}))
    }

    async fn save_taste(
        &self,
        request: Request<SaveTasteRequest>,
    ) -> Result<Response<SaveTasteResponse>, Status> {
        let request = request.into_inner();
        let user_id = user_id_of(&request.user_id)?;
        let slot = slot_of(request.slot)?;
        if request.vector.len() != user_taste::DIMENSION {
            return Err(Status::invalid_argument(format!(
                "vector must have {} numbers",
                user_taste::DIMENSION
            )));
        }
        let failed = |err: mysql_async::Error| {
            tracing::error!(error = %err, %user_id, slot, "fail to save a taste for grpc");
            Status::internal("fail to save the taste")
        };
        let mut conn = self.pool.get_conn().await.map_err(failed)?;
        user_taste::upsert(&mut conn, user_id, slot, &request.vector, request.weight)
            .await
            .map_err(failed)?;
        Ok(Response::new(SaveTasteResponse {}))
    }

    async fn delete_taste(
        &self,
        request: Request<DeleteTasteRequest>,
    ) -> Result<Response<DeleteTasteResponse>, Status> {
        let request = request.into_inner();
        let user_id = user_id_of(&request.user_id)?;
        let slot = slot_of(request.slot)?;
        let failed = |err: mysql_async::Error| {
            tracing::error!(error = %err, %user_id, slot, "fail to delete a taste for grpc");
            Status::internal("fail to delete the taste")
        };
        let mut conn = self.pool.get_conn().await.map_err(failed)?;
        user_taste::delete(&mut conn, user_id, slot)
            .await
            .map_err(failed)?;
        Ok(Response::new(DeleteTasteResponse {}))
    }
}

fn profile_to_proto(fields: TasteFields) -> Profile {
    Profile {
        about_me: fields.about_me,
        languages: fields.languages,
        obsession: fields.obsession,
        local_spot: fields.local_spot,
        best_trip: fields.best_trip,
        dream_destination: fields.dream_destination,
        fun_fact: fields.fun_fact,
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
        .add_service(PostServiceServer::new(Posts { pool: pool.clone() }))
        .add_service(ProfileServiceServer::new(Profiles { pool }))
        .serve_with_shutdown(address, shutdown.cancelled_owned())
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_slot_is_0_to_20() {
        assert_eq!(slot_of(0).unwrap(), 0);
        assert_eq!(slot_of(20).unwrap(), 20);
        assert!(slot_of(21).is_err());
    }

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
