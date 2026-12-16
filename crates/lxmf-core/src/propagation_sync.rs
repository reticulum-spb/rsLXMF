//! Outbound LXMF propagation peer sync over Reticulum's public Link API.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rns_crypto::ed25519::Ed25519PrivateKey;
use rns_runtime::link_client::LinkSession;
use rns_runtime::reticulum::ReticulumHandle;
use rns_transport::messages::TransportMessage;
use tokio::sync::mpsc;

use crate::constants::OFFER_REQUEST_PATH;
use crate::peer::LxmPeer;
use crate::propagation::hex_encode;
use crate::propagation_node::{PropagationNode, PropagationNodeConfig};
use crate::sync::OfferResponse;
use crate::types::PropagationTransientId;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncTaskState {
    Idle,
    Establishing,
    Offering,
    AwaitingResponse,
    Transferring,
    Complete,
    Failed,
}

pub struct PropagationSyncTask {
    node_dest_hash: Option<[u8; 16]>,
    pub propagation_node: Arc<Mutex<PropagationNode>>,
    pub state: SyncTaskState,
    last_sync: Instant,
    sync_interval: Duration,
    sync_started: Option<Instant>,
    sync_timeout: Duration,
    peer: Option<LxmPeer>,
    known_peers: HashMap<[u8; 16], LxmPeer>,
    runtime: Option<ReticulumHandle>,
    identity_pub: Option<[u8; 64]>,
    identity_key: Option<Ed25519PrivateKey>,
    known_identities: HashMap<String, [u8; 64]>,
    workflow_tx: mpsc::UnboundedSender<bool>,
    workflow_rx: mpsc::UnboundedReceiver<bool>,
    workflow_active: bool,
}

impl PropagationSyncTask {
    pub fn new(_transport_tx: mpsc::Sender<TransportMessage>, dest_hash: [u8; 16]) -> Self {
        Self::from_node(Arc::new(Mutex::new(PropagationNode::new(
            PropagationNodeConfig::default(),
            dest_hash,
        ))))
    }

    #[deprecated(note = "construct with a SQLite-backed shared PropagationNode")]
    pub fn with_storage(
        _transport_tx: mpsc::Sender<TransportMessage>,
        dest_hash: [u8; 16],
        storage_path: std::path::PathBuf,
    ) -> std::io::Result<Self> {
        Ok(Self::from_node(Arc::new(Mutex::new(
            PropagationNode::with_storage(
                PropagationNodeConfig::default(),
                dest_hash,
                storage_path,
            )?,
        ))))
    }

    pub fn with_shared_node(
        _transport_tx: mpsc::Sender<TransportMessage>,
        propagation_node: Arc<Mutex<PropagationNode>>,
    ) -> Self {
        Self::from_node(propagation_node)
    }

    fn from_node(propagation_node: Arc<Mutex<PropagationNode>>) -> Self {
        let (workflow_tx, workflow_rx) = mpsc::unbounded_channel();
        Self {
            node_dest_hash: None,
            propagation_node,
            state: SyncTaskState::Idle,
            last_sync: Instant::now(),
            sync_interval: Duration::from_secs(300),
            sync_started: None,
            sync_timeout: Duration::from_secs(120),
            peer: None,
            known_peers: HashMap::new(),
            runtime: None,
            identity_pub: None,
            identity_key: None,
            known_identities: HashMap::new(),
            workflow_tx,
            workflow_rx,
            workflow_active: false,
        }
    }

    pub fn set_runtime_and_identity(
        &mut self,
        runtime: ReticulumHandle,
        identity_pub: [u8; 64],
        identity_key: Ed25519PrivateKey,
    ) {
        self.runtime = Some(runtime);
        self.identity_pub = Some(identity_pub);
        self.identity_key = Some(identity_key);
    }

    pub fn update_peer(
        &mut self,
        hash: [u8; 16],
        data: &crate::handlers::PropagationNodeAnnounceData,
    ) {
        let peer = self
            .known_peers
            .entry(hash)
            .or_insert_with(|| LxmPeer::new(hash));
        peer.peering_timebase = data.timebase as f64;
        peer.peering_cost = data.peering_cost;
        peer.stamp_cost = Some(data.stamp_cost);
        peer.stamp_cost_flexibility = Some(data.stamp_flex);
        peer.propagation_transfer_limit = Some(data.transfer_limit as f64);
        peer.propagation_sync_limit = Some(data.sync_limit as f64);
    }

    pub fn remove_peer(&mut self, hash: &[u8; 16]) {
        self.known_peers.remove(hash);
        if self.node_dest_hash.as_ref() == Some(hash) {
            self.node_dest_hash = None;
        }
    }

    pub fn set_node(&mut self, dest_hash: [u8; 16]) {
        self.node_dest_hash = Some(dest_hash);
    }

    pub fn request_sync_now(&mut self, dest_hash: [u8; 16]) {
        if self.state == SyncTaskState::Idle {
            self.start_sync(dest_hash);
            self.last_sync = Instant::now();
        }
    }

    pub fn node_dest_hash(&self) -> Option<[u8; 16]> {
        self.node_dest_hash
    }

    pub fn accept_message(&mut self, msg: &crate::message::LxMessage) -> bool {
        self.propagation_node
            .lock()
            .map(|mut node| node.accept_message(msg))
            .unwrap_or(false)
    }

    /// LinkSession owns the destination events. This method only updates the
    /// announce-recalled identity cache used when the next sync starts.
    pub fn drain_events(&mut self, known_identities: &HashMap<String, [u8; 64]>) {
        self.known_identities.clone_from(known_identities);
    }

    pub fn tick(&mut self) {
        if let Ok(success) = self.workflow_rx.try_recv() {
            self.workflow_active = false;
            if success
                && let Some(active) = self.peer.as_mut()
                && let Some(peer) = self.known_peers.get_mut(&active.destination_hash)
                && let Some(ids) = active.currently_transferring_messages.take()
            {
                peer.handled_messages.extend(ids);
            }
            self.state = if success {
                SyncTaskState::Complete
            } else {
                SyncTaskState::Failed
            };
        }
        if self.workflow_active {
            if self
                .sync_started
                .is_some_and(|started| started.elapsed() > self.sync_timeout)
            {
                // The LinkSession operation owns its deadline and will report
                // the final result; retain the state until then.
                self.state = SyncTaskState::Failed;
            }
            return;
        }

        match self.state {
            SyncTaskState::Idle => {
                if self.last_sync.elapsed() >= self.sync_interval
                    && let Some(node_hash) = self.node_dest_hash.or_else(|| {
                        self.known_peers
                            .values()
                            .min_by(|a, b| a.last_sync_attempt.total_cmp(&b.last_sync_attempt))
                            .map(|p| p.destination_hash)
                    })
                {
                    if self.message_count() > 0 {
                        self.start_sync(node_hash);
                    } else {
                        self.last_sync = Instant::now();
                    }
                }
            }
            SyncTaskState::Complete | SyncTaskState::Failed => {
                if let Some(peer) = self.peer.as_mut() {
                    peer.link_closed();
                }
                self.peer = None;
                self.sync_started = None;
                self.last_sync = Instant::now();
                self.state = SyncTaskState::Idle;
            }
            _ => {}
        }
    }

    fn start_sync(&mut self, node_hash: [u8; 16]) -> bool {
        let Some(runtime) = self.runtime.clone() else {
            self.state = SyncTaskState::Failed;
            return false;
        };
        let Some(remote_public_key) = self.known_identities.get(&hex_encode(&node_hash)).copied()
        else {
            self.state = SyncTaskState::Failed;
            return false;
        };
        let (Some(identity_pub), Some(identity_key)) = (
            self.identity_pub,
            self.identity_key
                .as_ref()
                .map(|key| Ed25519PrivateKey::from_bytes(&key.to_bytes())),
        ) else {
            self.state = SyncTaskState::Failed;
            return false;
        };

        let Ok(remote_identity) =
            rns_identity::identity::Identity::from_public_key(&remote_public_key)
        else {
            self.state = SyncTaskState::Failed;
            return false;
        };
        let Ok(local_identity) = rns_identity::identity::Identity::from_public_key(&identity_pub)
        else {
            self.state = SyncTaskState::Failed;
            return false;
        };
        let peer = self
            .known_peers
            .entry(node_hash)
            .or_insert_with(|| LxmPeer::new(node_hash));
        peer.last_sync_attempt = crate::now_f64();
        let Some(offered_messages) = self
            .propagation_node
            .lock()
            .ok()
            .map(|node| node.sync_messages(peer))
        else {
            self.state = SyncTaskState::Failed;
            return false;
        };
        if offered_messages.is_empty() {
            self.last_sync = Instant::now();
            return false;
        }
        if !peer.generate_peering_key(&remote_identity.hash, &local_identity.hash) {
            self.state = SyncTaskState::Failed;
            return false;
        }
        let ids = offered_messages
            .iter()
            .map(|(id, _)| *id)
            .collect::<Vec<_>>();
        let offer_data = crate::encode_value(&rmpv::Value::Array(vec![
            rmpv::Value::Binary(peer.peering_key.unwrap().0.to_vec()),
            rmpv::Value::Array(
                ids.iter()
                    .map(|id| rmpv::Value::Binary(id.to_vec()))
                    .collect(),
            ),
        ]));
        let mut peer = LxmPeer::from_announce(
            node_hash,
            peer.peering_timebase,
            peer.propagation_transfer_limit,
            peer.propagation_sync_limit,
            peer.stamp_cost,
            peer.stamp_cost_flexibility,
            Some(peer.peering_cost),
        );
        peer.currently_transferring_messages = Some(ids);
        let result_tx = self.workflow_tx.clone();
        self.workflow_active = true;
        self.state = SyncTaskState::Establishing;
        self.sync_started = Some(Instant::now());
        peer.begin_sync();
        self.peer = Some(peer);
        tokio::spawn(async move {
            let success = propagation_sync_workflow(
                runtime,
                node_hash,
                remote_public_key,
                identity_pub,
                identity_key,
                offer_data,
                offered_messages,
            )
            .await;
            let _ = result_tx.send(success);
        });
        true
    }

    pub fn message_count(&self) -> usize {
        self.propagation_node
            .lock()
            .map(|node| node.message_count())
            .unwrap_or(0)
    }

    pub fn peer(&self) -> Option<&LxmPeer> {
        self.peer.as_ref()
    }
}

pub(crate) async fn propagation_sync_workflow(
    runtime: ReticulumHandle,
    node_hash: [u8; 16],
    remote_public_key: [u8; 64],
    identity_pub: [u8; 64],
    identity_key: Ed25519PrivateKey,
    offer_data: Vec<u8>,
    offered_messages: Vec<(PropagationTransientId, Vec<u8>)>,
) -> bool {
    let workflow = async {
        let mut link = LinkSession::open_with_public_key(
            &runtime,
            rns_identity::identity::Identity::new(),
            node_hash,
            remote_public_key,
            1,
            Duration::from_secs(30),
        )
        .await?;
        link.identify_with(&identity_pub, &identity_key).await?;
        let response = link
            .request(
                OFFER_REQUEST_PATH,
                Some(&offer_data),
                Duration::from_secs(60),
            )
            .await?;
        let wanted = match OfferResponse::from_msgpack(&response) {
            OfferResponse::WantAll => offered_messages
                .iter()
                .map(|(id, _)| *id)
                .collect::<Vec<_>>(),
            OfferResponse::HaveAll => Vec::new(),
            OfferResponse::WantSome(ids) => ids
                .into_iter()
                .map(|id| {
                    let id: PropagationTransientId =
                        id.try_into().map_err(|_| "invalid requested ID")?;
                    if !offered_messages.iter().any(|(offered, _)| offered == &id) {
                        return Err("unoffered ID");
                    }
                    Ok(id)
                })
                .collect::<Result<Vec<_>, &str>>()?,
            _ => return Err("peer rejected propagation offer".into()),
        };
        if !wanted.is_empty() {
            let entries = offered_messages
                .into_iter()
                .filter(|(id, _)| wanted.contains(id))
                .map(|(_, message)| rmpv::Value::Binary(message))
                .collect();
            let batch = crate::encode_value(&rmpv::Value::Array(vec![
                rmpv::Value::F64(crate::now_f64()),
                rmpv::Value::Array(entries),
            ]));
            link.send_resource(batch, true, Duration::from_secs(120))
                .await?;
        }
        link.close().await?;
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    }
    .await;
    if let Err(error) = workflow {
        tracing::warn!(
            error = %error,
            peer = %hex::encode(node_hash),
            "propagation sync over LinkSession failed"
        );
        false
    } else {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_starts_idle() {
        let (tx, _) = mpsc::channel(1);
        let task = PropagationSyncTask::new(tx, [0xAA; 16]);
        assert_eq!(task.state, SyncTaskState::Idle);
        assert_eq!(task.message_count(), 0);
    }

    #[test]
    fn sync_without_runtime_fails_cleanly() {
        let (tx, _) = mpsc::channel(1);
        let mut task = PropagationSyncTask::new(tx, [0xAA; 16]);
        task.request_sync_now([0xBB; 16]);
        assert_eq!(task.state, SyncTaskState::Failed);
    }

    #[test]
    fn shared_node_is_preserved() {
        let (tx, _) = mpsc::channel(1);
        let node = Arc::new(Mutex::new(PropagationNode::new(
            PropagationNodeConfig::default(),
            [0xAA; 16],
        )));
        let task = PropagationSyncTask::with_shared_node(tx, node.clone());
        assert!(Arc::ptr_eq(&task.propagation_node, &node));
    }
}
