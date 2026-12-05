use std::{
    collections::HashMap,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use chrono::Utc;
use tokio::sync::{watch::Receiver, Mutex};
use tonic::{
    transport::{Channel, Endpoint, Server},
    Request, Response, Status,
};

use crate::{
    cluster::raft::{
        raft_client::RaftClient,
        raft_server::{Raft, RaftServer},
        AppendEntriesReply, AppendEntriesRequest, RequestVoteReply, RequestVoteRequest,
    },
    raft::{become_follower, ConsensusModule, ConsensusModuleState},
};

pub mod raft {
    tonic::include_proto!("raft");
}
#[derive(Debug)]
pub struct RaftService {
    consensus_module: Arc<Mutex<ConsensusModule>>,
}

pub struct RaftPeers {
    clients: HashMap<NodeId, RaftClient<Channel>>,
    peer_ids: Vec<NodeId>,
}

type NodeId = i32;

#[tonic::async_trait]
impl Raft for RaftService {
    async fn request_vote(
        &self,
        request: Request<RequestVoteRequest>,
    ) -> Result<Response<RequestVoteReply>, Status> {
        println!("Got a request: {:?}", request);

        let mut consensus_module = self.consensus_module.lock().await;

        if consensus_module.state == ConsensusModuleState::Dead {
            return Err(Status::new(tonic::Code::FailedPrecondition, "".to_string()));
        }

        let RequestVoteRequest {
            term: request_term,
            candidate_id: request_candidate_id,
        } = request.into_inner();

        if request_term > consensus_module.current_term {
            become_follower(self.consensus_module.clone(), request_term);
        }

        if consensus_module.current_term == request_term
            && (consensus_module.voted_for == None
                || consensus_module.voted_for == Some(request_candidate_id))
        {
            consensus_module.voted_for = Some(request_candidate_id);
            consensus_module.election_reset_event = Utc::now();

            return Ok(Response::new(RequestVoteReply {
                vote_granted: true,
                term: consensus_module.current_term,
            }));
        } else {
            return Ok(Response::new(RequestVoteReply {
                vote_granted: false,
                term: consensus_module.current_term,
            }));
        }
    }

    async fn append_entries(
        &self,
        request: Request<AppendEntriesRequest>,
    ) -> Result<Response<AppendEntriesReply>, Status> {
        let mut consensus_module = self.consensus_module.lock().await;

        if consensus_module.state == ConsensusModuleState::Dead {
            return Err(Status::new(tonic::Code::FailedPrecondition, "".to_string()));
        }

        let AppendEntriesRequest {
            term: request_term,
            leader_id: request_leader_id,
        } = request.into_inner();

        if request_term > consensus_module.current_term {
            become_follower(self.consensus_module.clone(), request_term);
        }

        if request_term == consensus_module.current_term {
            if consensus_module.state != ConsensusModuleState::Follower {
                become_follower(self.consensus_module.clone(), request_term);
            }

            consensus_module.election_reset_event = Utc::now();

            return Ok(Response::new(AppendEntriesReply {
                success: true,
                term: consensus_module.current_term,
            }));
        }

        return Ok(Response::new(AppendEntriesReply {
            success: false,
            term: consensus_module.current_term,
        }));
    }
}

impl RaftPeers {
    pub fn client(&self, id: NodeId) -> Option<RaftClient<Channel>> {
        self.clients.get(&id).cloned() // clone は安い（同じ接続を共有）
    }

    pub fn connect_to_peer(
        &mut self,
        peer_id: NodeId,
        address: SocketAddr,
    ) -> Result<(), tonic::transport::Error> {
        if self.client(peer_id).is_none() {
            let uri = format!("http://{}", address);
            let channel = Endpoint::from_shared(uri)?
                .connect_timeout(Duration::from_millis(500))
                .timeout(Duration::from_millis(1000)) // 選挙タイムアウトなどに合わせて調整
                .http2_keep_alive_interval(Duration::from_secs(10))
                .keep_alive_timeout(Duration::from_secs(5))
                .keep_alive_while_idle(true)
                .connect_lazy(); // ★起動時に相手が落ちていても失敗しない
            self.clients.insert(peer_id, RaftClient::new(channel));
        }

        return Ok(());
    }

    pub fn disconnect_peer(&mut self, peer_id: NodeId) {
        if self.client(peer_id).is_some() {
            self.clients.remove(&peer_id);
        }
    }
}
//
// #[tokio::main]
// pub async fn handle_cluster() -> Result<(), Box<dyn std::error::Error>> {
//     let addr = "[::1]:50051".parse()?;
//
//     let raft_service = RaftService {};
//
//     Server::builder()
//         .add_service(RaftServer::new(raft_service))
//         .serve(addr)
//         .await?;
//
//     Ok(())
// }

#[tokio::main]
pub async fn handle_cluster_test_clinet() -> Result<(), Box<dyn std::error::Error>> {
    //
    //     let mut client = GreeterClient::connect("http://[::1]:50051").await?;
    //
    //     let request = tonic::Request::new(HelloRequest {
    //         name: "Tonic".into(),
    //     });
    //
    //     let response = client.say_hello(request).await?;
    //
    //     println!("RESPONSE={:?}", response);
    //

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        fs::remove_file,
        hash::Hash,
        io::Error,
        net::SocketAddrV4,
        path::Path,
        sync::Condvar,
        thread::{self, sleep},
        time::Duration,
    };

    use tokio::sync::watch;

    use crate::storage::{file_manager, log_manager_v2::LogManagerV2};

    use super::*;

    async fn new_harness(number_of_server: u16) -> Result<(), Error> {
        let (tx, rx) = watch::channel(false);

        let mut server_id_to_ip_address: HashMap<u16, SocketAddr> = HashMap::new();
        for server_id in 0..number_of_server {
            let port = 9000 + server_id;
            server_id_to_ip_address.insert(
                server_id,
                SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), port)),
            );
        }

        let mut server_id_to_consensus_module: HashMap<u16, Arc<Mutex<ConsensusModule>>> =
            HashMap::new();

        for server_id in 0..number_of_server {
            let mut peer_ids: Vec<NodeId> = vec![];
            for peer_id in 0..number_of_server {
                if server_id != peer_id {
                    peer_ids.push(peer_id as i32);
                }
            }

            let rx_clone = rx.clone();

            let server_address = server_id_to_ip_address.get(&server_id).unwrap();
            let listener = tokio::net::TcpListener::bind(server_address.clone()).await?; // ← ここを通過したら起動済み
            let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);

            let consensus_module = ConsensusModule::new(server_id as i32, peer_ids, rx_clone);
            server_id_to_consensus_module.insert(server_id, consensus_module.clone());
            tokio::spawn(async move {
                let raft_service = RaftService { consensus_module };

                if let Err(e) = Server::builder()
                    .add_service(RaftServer::new(raft_service))
                    .serve_with_incoming(incoming)
                    .await
                {
                    eprintln!("server error: {e}");
                }
            });
        }

        return Ok(());
    }
}
