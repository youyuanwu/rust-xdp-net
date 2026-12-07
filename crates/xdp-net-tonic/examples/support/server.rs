use std::pin::Pin;

use bytes::BytesMut;
use futures_util::{Stream, stream};
use tonic::{Request, Response, Status, Streaming};

use crate::protocol::{Packet, echo_server::Echo};

pub struct EchoService;

type Replies = Pin<Box<dyn Stream<Item = Result<Packet, Status>> + Send>>;

#[tonic::async_trait]
impl Echo for EchoService {
    async fn unary(&self, request: Request<Packet>) -> Result<Response<Packet>, Status> {
        Ok(Response::new(request.into_inner()))
    }

    async fn upload(
        &self,
        request: Request<Streaming<Packet>>,
    ) -> Result<Response<Packet>, Status> {
        let mut input = request.into_inner();
        let mut data = BytesMut::new();
        let mut count = 0u32;
        while let Some(packet) = input.message().await? {
            if data.len() + packet.data.len() > 1024 * 1024 {
                return Err(Status::resource_exhausted("upload exceeds 1 MiB"));
            }
            data.extend_from_slice(&packet.data);
            count = count
                .checked_add(1)
                .ok_or_else(|| Status::resource_exhausted("too many upload messages"))?;
        }
        Ok(Response::new(Packet {
            data: data.freeze(),
            count,
        }))
    }

    type WatchStream = Replies;

    async fn watch(&self, request: Request<Packet>) -> Result<Response<Replies>, Status> {
        let packet = request.into_inner();
        if !(1..=32).contains(&packet.count) {
            return Err(Status::invalid_argument("watch count must be 1..=32"));
        }
        let count = packet.count;
        Ok(Response::new(Box::pin(stream::iter(
            (0..count).map(move |_| Ok(packet.clone())),
        ))))
    }

    type ChatStream = Replies;

    async fn chat(&self, request: Request<Streaming<Packet>>) -> Result<Response<Replies>, Status> {
        Ok(Response::new(Box::pin(stream::try_unfold(
            request.into_inner(),
            |mut input| async move { Ok(input.message().await?.map(|packet| (packet, input))) },
        ))))
    }
}
