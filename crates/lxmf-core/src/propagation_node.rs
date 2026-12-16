//! Store-and-forward propagation node with optional disk persistence.
//!
//! Mirrors propagation node management in Python LXMRouter.py. Provides
//! message acceptance with size/duplicate checks, sync offer generation with
//! per-peer filtering, peer persistence (save/load with handled message sets),
//! and expired message culling with orphaned file cleanup.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use crate::constants::*;
use crate::message::LxMessage;
use crate::peer::LxmPeer;
use crate::propagation::{PropagationEntry, PropagationStore, hex_encode};
use crate::storage::{LxmfStorage, MemoryStorage, StorageError, StoredMessage};
use crate::sync::{OfferResponse, SyncGet, SyncOffer, SyncSession};
use crate::types::PropagationTransientId;

const SYNC_SESSION_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);

#[derive(Debug, Clone)]
pub struct PropagationNodeConfig {
    pub max_storage: usize,
    pub max_message_age: u64,
    /// Messages below this effective stamp value are rejected. Python derives
    /// this from `propagation_stamp_cost - propagation_stamp_cost_flexibility`.
    pub min_stamp_cost: f64,
    pub peering_cost: f64,
    pub max_message_size: usize,
}

impl Default for PropagationNodeConfig {
    fn default() -> Self {
        Self {
            max_storage: PROPAGATION_LIMIT * 1024 * 1024,
            max_message_age: MESSAGE_EXPIRY,
            // Disabled by default; set to PROPAGATION_COST for production.
            min_stamp_cost: 0.0,
            peering_cost: PEERING_COST,
            max_message_size: DELIVERY_LIMIT * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct OfferRequestContext<'a> {
    pub peer_hash: [u8; 16],
    pub identity_known: bool,
    pub is_throttled: bool,
    pub access_allowed: bool,
    pub local_identity_hash: Option<&'a [u8; 16]>,
    pub remote_identity_hash: Option<&'a [u8; 16]>,
}

/// Outcome of [`PropagationNode::handle_get_request`]. Phases 1/3 (and
/// malformed input) are answered from the store alone; phase 2 returns a
/// read plan so the embedder performs blocking file I/O after releasing
/// the node lock.
#[derive(Debug)]
pub enum GetRequestAction {
    Respond(Vec<u8>),
    ServeFiles(GetServePlan),
}

impl GetRequestAction {
    /// Resolve to response bytes, performing any planned file reads inline.
    /// Blocking; do not call while holding a shared node lock.
    pub fn into_response(self) -> Vec<u8> {
        match self {
            GetRequestAction::Respond(bytes) => bytes,
            GetRequestAction::ServeFiles(plan) => plan.serve(),
        }
    }
}

/// Phase-2 read plan: wants resolved and ownership-gated under the node
/// lock; [`GetServePlan::serve`] does the file reads outside it.
#[derive(Debug)]
pub struct GetServePlan {
    reads: Vec<PlannedRead>,
    /// Client transfer limit in bytes (wire value is kB ×1000, Python parity).
    limit_bytes: Option<f64>,
}

#[derive(Debug)]
struct PlannedRead {
    source: PlannedReadSource,
    stamped: bool,
}

#[derive(Debug)]
enum PlannedReadSource {
    File(PathBuf),
    Payload(Vec<u8>),
    Storage {
        storage: crate::storage::StorageHandle,
        transient_id: PropagationTransientId,
    },
}

impl GetServePlan {
    /// Read planned files and encode the phase-2 response. Mirrors Python
    /// LXMRouter.message_get_request limit accounting (LXMRouter.py:1477-1494):
    /// 24-byte base + 16 bytes per message, full stored size counted,
    /// over-limit entries skipped (not a transfer abort), stamps stripped
    /// for client download. Unreadable files are skipped.
    pub fn serve(self) -> Vec<u8> {
        use rmpv::Value;

        const PER_MESSAGE_OVERHEAD: f64 = 16.0;
        let mut cumulative_size: f64 = 24.0;
        let mut messages: Vec<Value> = Vec::new();

        for read in self.reads {
            let data = match read.source {
                PlannedReadSource::File(path) => {
                    let Ok(data) = std::fs::read(&path) else {
                        continue;
                    };
                    data
                }
                PlannedReadSource::Payload(payload) => payload,
                PlannedReadSource::Storage {
                    storage,
                    transient_id,
                } => {
                    let Ok(Some(payload)) = storage.message_payload(&transient_id) else {
                        continue;
                    };
                    payload
                }
            };
            let next_size = cumulative_size + data.len() as f64 + PER_MESSAGE_OVERHEAD;
            if self.limit_bytes.is_some_and(|limit| next_size > limit) {
                continue;
            }
            cumulative_size = next_size;
            let payload = if read.stamped && data.len() >= 32 {
                data[..data.len() - 32].to_vec()
            } else {
                data
            };
            messages.push(Value::Binary(payload));
        }

        crate::encode_value(&Value::Array(messages))
    }
}

/// One pending store-file read produced by
/// [`PropagationNode::plan_message_reads`].
#[derive(Debug)]
pub struct PlannedMessageRead {
    pub transient_id: PropagationTransientId,
    pub path: PathBuf,
}

/// Blocking reads for a plan from [`PropagationNode::plan_message_reads`];
/// call without holding the node lock. Missing/unreadable files are skipped.
pub fn read_planned_messages(
    plan: &[PlannedMessageRead],
) -> Vec<(PropagationTransientId, Vec<u8>)> {
    plan.iter()
        .filter_map(|read| {
            std::fs::read(&read.path)
                .ok()
                .map(|data| (read.transient_id, data))
        })
        .collect()
}

pub struct PropagationNode {
    config: PropagationNodeConfig,
    store: PropagationStore,
    storage: Box<dyn LxmfStorage>,
    storage_reader: Option<crate::storage::StorageHandle>,
    storage_authoritative: bool,
    prioritised_destinations: HashSet<[u8; 16]>,
    sync_sessions: HashMap<[u8; 16], SyncSession>,
    pub dest_hash: [u8; 16],
    storage_path: Option<PathBuf>,
    /// Accepted offers authorize one multi-entry Resource on this Link.
    validated_links: HashMap<[u8; 16], ([u8; 16], std::time::Instant)>,
    /// Failed stamp validation temporarily throttles the sending PN.
    invalid_stamp_times: HashMap<[u8; 16], f64>,
}

impl PropagationNode {
    /// In-memory node (no disk persistence).
    pub fn new(config: PropagationNodeConfig, dest_hash: [u8; 16]) -> Self {
        Self {
            config,
            store: PropagationStore::new(),
            storage: Box::new(MemoryStorage::new()),
            storage_reader: None,
            storage_authoritative: false,
            prioritised_destinations: HashSet::new(),
            sync_sessions: HashMap::new(),
            dest_hash,
            storage_path: None,
            invalid_stamp_times: HashMap::new(),
            validated_links: HashMap::new(),
        }
    }

    pub fn with_storage_backend(
        config: PropagationNodeConfig,
        dest_hash: [u8; 16],
        storage: Box<dyn LxmfStorage>,
    ) -> Self {
        Self {
            config,
            store: PropagationStore::new(),
            storage,
            storage_reader: None,
            storage_authoritative: true,
            prioritised_destinations: HashSet::new(),
            sync_sessions: HashMap::new(),
            dest_hash,
            storage_path: None,
            invalid_stamp_times: HashMap::new(),
            validated_links: HashMap::new(),
        }
    }

    /// Actor-backed node whose phase-2 payload reads are deferred until the
    /// caller has released the node lock.
    pub fn with_shared_storage_backend(
        config: PropagationNodeConfig,
        dest_hash: [u8; 16],
        storage: crate::storage::StorageHandle,
    ) -> Self {
        Self {
            config,
            store: PropagationStore::new(),
            storage: Box::new(storage.clone()),
            storage_reader: Some(storage),
            storage_authoritative: true,
            prioritised_destinations: HashSet::new(),
            sync_sessions: HashMap::new(),
            dest_hash,
            storage_path: None,
            invalid_stamp_times: HashMap::new(),
            validated_links: HashMap::new(),
        }
    }

    pub fn min_stamp_cost(&self) -> f64 {
        self.config.min_stamp_cost
    }

    pub fn set_min_stamp_cost(&mut self, cost: f64) {
        self.config.min_stamp_cost = cost;
    }

    pub fn prioritise_destination(&mut self, destination_hash: [u8; 16]) {
        self.prioritised_destinations.insert(destination_hash);
        self.store.prioritise_destination(destination_hash);
    }

    pub fn unprioritise_destination(&mut self, destination_hash: &[u8; 16]) {
        self.prioritised_destinations.remove(destination_hash);
        self.store.unprioritise_destination(destination_hash);
    }

    /// Disk-backed node. Loads existing messages from `storage_path` on startup.
    #[deprecated(note = "use with_storage_backend or with_shared_storage_backend")]
    pub fn with_storage(
        config: PropagationNodeConfig,
        dest_hash: [u8; 16],
        storage_path: PathBuf,
    ) -> std::io::Result<Self> {
        std::fs::create_dir_all(&storage_path)?;
        let mut node = Self {
            config,
            store: PropagationStore::new(),
            storage: Box::new(MemoryStorage::new()),
            storage_reader: None,
            storage_authoritative: false,
            prioritised_destinations: HashSet::new(),
            sync_sessions: HashMap::new(),
            dest_hash,
            storage_path: Some(storage_path),
            invalid_stamp_times: HashMap::new(),
            validated_links: HashMap::new(),
        };
        node.load_from_disk()?;
        Ok(node)
    }

    /// Returns `true` if the message was stored, `false` on duplicate, overflow,
    /// pack failure, oversized message, or insufficient stamp.
    #[tracing::instrument(
        level = "debug",
        name = "propagation.accept_message",
        skip_all,
        fields(
            transient_id = message.transient_id.as_ref().map(|tid| hex::encode(&tid[..8])),
            size = message.content.len(),
        ),
    )]
    pub fn accept_message(&mut self, message: &LxMessage) -> bool {
        let hash = match message.hash {
            Some(h) => h,
            None => return false,
        };

        let transient_id = message.transient_id.unwrap_or(hash);
        if self.contains(&transient_id) {
            return false;
        }
        let packed = match message.pack() {
            Ok(p) => p,
            Err(_) => return false,
        };
        let msg_size = packed.len();

        if msg_size > self.config.max_message_size {
            return false;
        }
        if (self.storage_authoritative
            && self.total_size().saturating_add(msg_size) > self.config.max_storage)
            || (!self.storage_authoritative && self.total_size() > self.config.max_storage)
        {
            return false;
        }

        let sv = message
            .stamp
            .as_deref()
            .and_then(|stamp| {
                crate::stamper::validated_value(
                    &rns_crypto::sha::full_hash(&packed),
                    stamp,
                    self.config.min_stamp_cost,
                    STAMP_WORKBLOCK_EXPAND_ROUNDS_PN_LEGACY,
                )
            })
            .unwrap_or(0.0);

        if self.config.min_stamp_cost > 0.0 && sv < self.config.min_stamp_cost {
            return false;
        }

        let mut entry =
            PropagationEntry::new(transient_id, hash, message.destination_hash, msg_size, sv);
        entry.stored_at = message.timestamp;

        let stored = StoredMessage::new(
            transient_id,
            hash,
            message.destination_hash,
            message.timestamp as i64,
            sv,
            packed.clone(),
            false,
        );
        if !matches!(self.storage.insert_message(&stored), Ok(true)) {
            return false;
        }
        if self.storage_authoritative {
            return true;
        }

        if let Some(ref dir) = self.storage_path {
            let path = dir.join(entry.filename());
            if let Err(e) = std::fs::write(&path, &packed) {
                // In-memory insert still proceeds on disk failure.
                tracing::warn!(error = %e, "failed to persist propagation message");
            }
        }

        self.store.insert(entry);
        true
    }

    /// Store an already propagation-packed LXMF blob (`dest_hash || encrypted_data`).
    ///
    /// This is the normal client -> propagation-node ingress path. Unlike
    /// [`Self::accept_message`], the node cannot decrypt or unpack this data;
    /// it indexes by the transient ID and serves the raw blob back to the
    /// destination client during `/get`.
    pub fn accept_propagated_blob(&mut self, lxmf_data: &[u8], stamp_value: f64) -> bool {
        if lxmf_data.len() < DESTINATION_LENGTH + 1 {
            return false;
        }
        if self.config.min_stamp_cost > 0.0 && stamp_value < self.config.min_stamp_cost {
            return false;
        }

        let transient_id = rns_crypto::sha::full_hash(lxmf_data);
        if self.contains(&transient_id) {
            return false;
        }
        if lxmf_data.len() > self.config.max_message_size {
            return false;
        }
        if (self.storage_authoritative
            && self.total_size().saturating_add(lxmf_data.len()) > self.config.max_storage)
            || (!self.storage_authoritative && self.total_size() > self.config.max_storage)
        {
            return false;
        }

        let mut destination_hash = [0u8; 16];
        destination_hash.copy_from_slice(&lxmf_data[..DESTINATION_LENGTH]);

        let entry = PropagationEntry::new(
            transient_id,
            transient_id,
            destination_hash,
            lxmf_data.len(),
            stamp_value,
        );

        let stored = StoredMessage::new(
            transient_id,
            transient_id,
            destination_hash,
            crate::now_f64() as i64,
            stamp_value,
            lxmf_data.to_vec(),
            false,
        );
        if !matches!(self.storage.insert_message(&stored), Ok(true)) {
            return false;
        }
        if self.storage_authoritative {
            return true;
        }

        if let Some(ref dir) = self.storage_path {
            let path = dir.join(entry.filename());
            if let Err(e) = std::fs::write(&path, lxmf_data) {
                tracing::warn!(error = %e, "failed to persist propagated message");
            }
        }

        self.store.insert(entry)
    }

    /// Store a validated propagated LXMF blob with its propagation-node stamp.
    ///
    /// Canonical propagation-node storage mirrors upstream Python: keep
    /// `lxmf_data || stamp` on disk so peer sync can forward proof-carrying
    /// data. Client `/get` strips the final 32-byte stamp before returning
    /// messages to recipients.
    pub fn accept_stamped_propagated_blob(
        &mut self,
        lxmf_data: &[u8],
        stamp_data: &[u8; 32],
        stamp_value: f64,
    ) -> bool {
        if lxmf_data.len() < DESTINATION_LENGTH + 1 {
            return false;
        }
        if self.config.min_stamp_cost > 0.0 && stamp_value < self.config.min_stamp_cost {
            return false;
        }

        let transient_id = rns_crypto::sha::full_hash(lxmf_data);
        if self.contains(&transient_id) {
            return false;
        }

        let mut stored_data = Vec::with_capacity(lxmf_data.len() + stamp_data.len());
        stored_data.extend_from_slice(lxmf_data);
        stored_data.extend_from_slice(stamp_data);

        if stored_data.len() > self.config.max_message_size {
            return false;
        }
        if (self.storage_authoritative
            && self.total_size().saturating_add(stored_data.len()) > self.config.max_storage)
            || (!self.storage_authoritative && self.total_size() > self.config.max_storage)
        {
            return false;
        }

        let mut destination_hash = [0u8; 16];
        destination_hash.copy_from_slice(&lxmf_data[..DESTINATION_LENGTH]);

        let entry = PropagationEntry::new_stamped(
            transient_id,
            transient_id,
            destination_hash,
            stored_data.len(),
            stamp_value,
        );

        let stored = StoredMessage::new(
            transient_id,
            transient_id,
            destination_hash,
            crate::now_f64() as i64,
            stamp_value,
            stored_data.clone(),
            true,
        );
        if !matches!(self.storage.insert_message(&stored), Ok(true)) {
            return false;
        }
        if self.storage_authoritative {
            return true;
        }

        if let Some(ref dir) = self.storage_path {
            let path = dir.join(entry.filename());
            if let Err(e) = std::fs::write(&path, &stored_data) {
                tracing::warn!(error = %e, "failed to persist stamped propagated message");
            }
        }

        self.store.insert(entry)
    }

    fn load_from_disk(&mut self) -> std::io::Result<()> {
        let dir = match &self.storage_path {
            Some(d) => d,
            None => return Ok(()),
        };

        if !dir.exists() {
            return Ok(());
        }

        let mut loaded = 0;
        let mut quarantined = 0;
        for entry in std::fs::read_dir(dir)? {
            // One unreadable directory entry or file must not abort the whole
            // store load — quarantine it and keep loading the rest.
            let entry = match entry {
                Ok(e) => e,
                Err(e) => {
                    tracing::warn!(error = %e, "skipping unreadable messagestore entry");
                    quarantined += 1;
                    continue;
                }
            };
            let path = entry.path();
            if !path.is_file() {
                continue;
            }

            let filename = match path.file_name().and_then(|f| f.to_str()) {
                Some(f) => f.to_string(),
                None => continue,
            };

            if filename.ends_with(".peer")
                || filename.ends_with(".msgpack")
                || filename.ends_with(".corrupt")
            {
                continue;
            }

            if let Some((tid, ts, sv)) = PropagationEntry::parse_filename(&filename) {
                let data = match std::fs::read(&path) {
                    Ok(d) => d,
                    Err(e) => {
                        tracing::warn!(
                            file = %path.display(),
                            error = %e,
                            "quarantining unreadable propagation message"
                        );
                        let _ = std::fs::rename(&path, path.with_extension("corrupt"));
                        quarantined += 1;
                        continue;
                    }
                };
                let size = data.len();

                if self.store.contains(&tid) {
                    continue;
                }

                let mut message_hash = [0u8; 32];
                message_hash.copy_from_slice(&rns_crypto::sha::full_hash(&data));

                // Opaque propagated blobs are stored as `dest_hash || encrypted_data`
                // and cannot be unpacked by the node. Recover the routing key from
                // the first 16 bytes before trying the legacy full-message path.
                let mut destination_hash = [0u8; 16];
                if data.len() >= DESTINATION_LENGTH {
                    destination_hash.copy_from_slice(&data[..DESTINATION_LENGTH]);
                }

                let mut pe =
                    PropagationEntry::new_stamped(tid, message_hash, destination_hash, size, sv);
                pe.stored_at = ts;

                if let Ok(msg) = LxMessage::unpack(&data) {
                    pe.message_hash = msg.hash.unwrap_or([0u8; 32]);
                    pe.destination_hash = msg.destination_hash;
                    pe.stamped = false;
                }

                self.store.insert(pe);
                loaded += 1;
            }
        }

        if loaded > 0 || quarantined > 0 {
            tracing::info!(loaded, quarantined, "loaded propagation messages from disk");
        }

        Ok(())
    }

    /// Periodic maintenance: cull expired entries, enforce the storage cap by
    /// weight (Python `clean_message_store` parity — makes room for new
    /// messages instead of wedging at the ingest reject), and clean up
    /// orphaned files.
    pub fn tick(&mut self) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_secs_f64())
            .unwrap_or(0.0);
        if self.storage_authoritative {
            let cutoff = (now - self.config.max_message_age as f64) as i64;
            loop {
                match self.storage.remove_messages_stored_before(cutoff, 128) {
                    Ok(128) => continue,
                    Ok(_) => break,
                    Err(error) => {
                        tracing::warn!(%error, "failed to cull expired propagation messages");
                        break;
                    }
                }
            }
            loop {
                let Ok(stats) = self.storage.message_store_stats() else {
                    break;
                };
                let bytes_to_remove = stats.payload_size.saturating_sub(self.config.max_storage);
                if bytes_to_remove == 0 {
                    break;
                }
                let prioritised = self
                    .prioritised_destinations
                    .iter()
                    .copied()
                    .collect::<Vec<_>>();
                match self.storage.remove_messages_by_weight(
                    bytes_to_remove,
                    now as i64,
                    &prioritised,
                    128,
                ) {
                    Ok(0) => break,
                    Ok(_) => continue,
                    Err(error) => {
                        tracing::warn!(%error, "failed to enforce propagation storage limit");
                        break;
                    }
                }
            }
            self.invalid_stamp_times
                .retain(|_, last_offer| now <= *last_offer + PN_STAMP_THROTTLE as f64);
            self.sync_sessions
                .retain(|_, session| !session.idle_for(SYNC_SESSION_IDLE_TIMEOUT));
            return;
        }
        let before_ids = self.store.transient_ids();
        let before = before_ids.len();
        self.store.cull_expired(self.config.max_message_age);
        self.store.cull_by_weight(self.config.max_storage);
        self.invalid_stamp_times
            .retain(|_, last_offer| now <= *last_offer + PN_STAMP_THROTTLE as f64);
        self.sync_sessions
            .retain(|_, session| !session.idle_for(SYNC_SESSION_IDLE_TIMEOUT));
        let after = self.store.len();

        if before > after {
            for transient_id in before_ids {
                if !self.store.contains(&transient_id) {
                    let _ = self.storage.remove_message(&transient_id);
                }
            }
        }

        if before > after
            && let Some(ref dir) = self.storage_path
        {
            self.cleanup_orphaned_files(dir);
        }
    }

    fn cleanup_orphaned_files(&self, dir: &std::path::Path) {
        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if !path.is_file() {
                    continue;
                }
                let filename = match path.file_name().and_then(|f| f.to_str()) {
                    Some(f) => f.to_string(),
                    None => continue,
                };
                if filename.ends_with(".peer") || filename.ends_with(".msgpack") {
                    continue;
                }
                if let Some((tid, _, _)) = PropagationEntry::parse_filename(&filename)
                    && !self.store.contains(&tid)
                {
                    let _ = std::fs::remove_file(&path);
                }
            }
        }
    }

    /// When `peer_min_stamp_cost` is `Some`, include only messages whose stamp
    /// value meets the peer's threshold, so we don't send messages the peer
    /// would reject for insufficient PoW.
    pub fn create_offer(
        &self,
        _peer_hash: [u8; 16],
        peer_min_stamp_cost: Option<f64>,
    ) -> Vec<PropagationTransientId> {
        if self.storage_authoritative {
            return self
                .storage_metadata_all()
                .into_iter()
                .filter(|metadata| {
                    peer_min_stamp_cost.is_none_or(|minimum| metadata.stamp_value >= minimum)
                })
                .map(|metadata| metadata.transient_id)
                .collect();
        }
        match peer_min_stamp_cost {
            Some(min_cost) if min_cost > 0.0 => self
                .store
                .entries()
                .filter(|e| e.stamp_value >= min_cost)
                .map(|e| e.transient_id)
                .collect(),
            _ => self.store.transient_ids(),
        }
    }

    /// Returns only messages the peer has not already received.
    pub fn create_offer_filtered(
        &self,
        handled: &HashSet<PropagationTransientId>,
    ) -> Vec<PropagationTransientId> {
        self.create_offer([0; 16], None)
            .into_iter()
            .filter(|id| !handled.contains(id))
            .collect()
    }

    pub fn message_count(&self) -> usize {
        if self.storage_authoritative {
            return self
                .storage
                .message_store_stats()
                .map(|stats| stats.count)
                .unwrap_or(0);
        }
        self.store.len()
    }

    pub fn total_size(&self) -> usize {
        if self.storage_authoritative {
            return self
                .storage
                .message_store_stats()
                .map(|stats| stats.payload_size)
                .unwrap_or(0);
        }
        self.store.total_size()
    }

    pub fn contains(&self, transient_id: &PropagationTransientId) -> bool {
        if self.storage_authoritative {
            return self
                .storage
                .message_metadata(transient_id)
                .ok()
                .flatten()
                .is_some();
        }
        self.store.contains(transient_id)
    }

    fn storage_metadata_all(&self) -> Vec<crate::storage::StoredMessageMetadata> {
        const PAGE_SIZE: usize = 256;
        let mut all = Vec::new();
        let mut cursor = None;
        loop {
            let Ok(page) = self
                .storage
                .message_metadata_page(cursor.as_ref(), PAGE_SIZE)
            else {
                break;
            };
            if page.is_empty() {
                break;
            }
            cursor = page.last().map(|metadata| metadata.transient_id);
            let done = page.len() < PAGE_SIZE;
            all.extend(page);
            if done {
                break;
            }
        }
        all
    }

    pub fn get_session(&self, peer_hash: &[u8; 16]) -> Option<&SyncSession> {
        self.sync_sessions.get(peer_hash)
    }

    pub fn get_session_mut(&mut self, peer_hash: &[u8; 16]) -> Option<&mut SyncSession> {
        self.sync_sessions.get_mut(peer_hash)
    }

    pub fn start_session(&mut self, peer_hash: [u8; 16]) -> &mut SyncSession {
        self.sync_sessions
            .entry(peer_hash)
            .or_insert_with(|| SyncSession::new(peer_hash))
    }

    pub fn remove_session(&mut self, peer_hash: &[u8; 16]) {
        self.sync_sessions.remove(peer_hash);
    }

    pub fn has_active_sync_sessions(&self) -> bool {
        !self.sync_sessions.is_empty()
    }

    /// Best-effort reduction of propagation payload when physical SQLite
    /// allocation exceeds the configured message-storage budget.
    pub fn reclaim_physical_overage(&mut self, bytes: usize) -> Result<usize, StorageError> {
        if !self.storage_authoritative || bytes == 0 {
            return Ok(0);
        }
        let prioritised = self
            .prioritised_destinations
            .iter()
            .copied()
            .collect::<Vec<_>>();
        self.storage
            .remove_messages_by_weight(bytes, crate::now_f64() as i64, &prioritised, 128)
    }

    pub fn save_peer(&self, peer: &LxmPeer) -> std::io::Result<()> {
        if let Some(ref dir) = self.storage_path {
            let filename = format!("{}.peer", hex_encode(&peer.destination_hash));
            let path = dir.join(filename);
            let data = peer.to_bytes_with_handled();
            std::fs::write(path, data)?;
        }
        Ok(())
    }

    /// Inverse-offer pattern: the peer lists what it has; we return the IDs
    /// we hold that the peer does not. Python reference:
    /// LXMRouter.offer_request_received().
    pub fn offer_request(
        &mut self,
        _peer_hash: [u8; 16],
        offered_ids: &[PropagationTransientId],
    ) -> Vec<PropagationTransientId> {
        let peer_has: HashSet<PropagationTransientId> = offered_ids.iter().copied().collect();

        self.create_offer([0; 16], None)
            .into_iter()
            .filter(|id| !peer_has.contains(id))
            .collect()
    }

    /// Offer request with typed error responses. Python reference:
    /// LXMRouter.offer_request() (LXMRouter.py:2139-2189).
    ///
    /// The returned `OfferResponse` distinguishes
    /// NoIdentity/Throttled/NoAccess/InvalidKey errors from
    /// HaveAll/WantAll/WantSome outcomes.
    pub fn offer_request_checked(
        &mut self,
        _peer_hash: [u8; 16],
        identity_known: bool,
        is_throttled: bool,
        access_allowed: bool,
        peering_key_valid: bool,
        offered_ids: &[PropagationTransientId],
    ) -> OfferResponse {
        if !identity_known {
            return OfferResponse::ErrorNoIdentity;
        }
        if is_throttled {
            return OfferResponse::ErrorThrottled;
        }
        if !access_allowed {
            return OfferResponse::ErrorNoAccess;
        }
        if !peering_key_valid {
            return OfferResponse::ErrorInvalidKey;
        }

        let wanted: Vec<PropagationTransientId> = offered_ids
            .iter()
            .filter(|id| !self.contains(id))
            .copied()
            .collect();

        if wanted.is_empty() {
            OfferResponse::HaveAll
        } else if wanted.len() == offered_ids.len() {
            OfferResponse::WantAll
        } else {
            OfferResponse::WantSome(wanted.iter().map(|id| id.to_vec()).collect())
        }
    }

    /// Wire format matches Python: Boolean for WantAll/HaveAll, integer for
    /// error codes, array of binary IDs for WantSome.
    pub fn encode_offer_response(response: &OfferResponse) -> Vec<u8> {
        use rmpv::Value;

        let value = match response {
            OfferResponse::WantAll => Value::Boolean(true),
            OfferResponse::HaveAll => Value::Boolean(false),
            OfferResponse::WantSome(ids) => {
                Value::Array(ids.iter().map(|id| Value::Binary(id.clone())).collect())
            }
            OfferResponse::ErrorNoIdentity => Value::from(PeerError::NoIdentity as u64),
            OfferResponse::ErrorNoAccess => Value::from(PeerError::NoAccess as u64),
            OfferResponse::ErrorInvalidKey => Value::from(PeerError::InvalidKey as u64),
            OfferResponse::ErrorThrottled => Value::from(PeerError::Throttled as u64),
            OfferResponse::ErrorInvalidData => Value::from(PeerError::InvalidData as u64),
            OfferResponse::ErrorInvalidStamp => Value::from(PeerError::InvalidStamp as u64),
            OfferResponse::Unknown => Value::Nil,
        };

        crate::encode_value(&value)
    }

    /// Handle a Link REQUEST at the `/offer` path. Python reference:
    /// LXMRouter.offer_request() (LXMRouter.py:2139-2189).
    ///
    /// `request_data` is msgpack `[peering_key, [transient_id_1, ...]]`.
    /// Decodes, runs `offer_request_checked`, and returns an encoded
    /// `OfferResponse` ready for `link.create_response()`.
    pub fn handle_offer_request(
        &mut self,
        request_data: &[u8],
        ctx: OfferRequestContext<'_>,
    ) -> Vec<u8> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        if !ctx.identity_known {
            return Self::encode_offer_response(&OfferResponse::ErrorNoIdentity);
        }
        if ctx.is_throttled {
            return Self::encode_offer_response(&OfferResponse::ErrorThrottled);
        }
        if let Some(&last_time) = self.invalid_stamp_times.get(&ctx.peer_hash)
            && now - last_time < PN_STAMP_THROTTLE as f64
        {
            return Self::encode_offer_response(&OfferResponse::ErrorThrottled);
        }

        if !ctx.access_allowed {
            return Self::encode_offer_response(&OfferResponse::ErrorNoAccess);
        }
        let (peering_key, offered_ids) = match Self::decode_offer_request(request_data) {
            Some(parsed) => parsed,
            None => {
                return Self::encode_offer_response(&OfferResponse::ErrorInvalidData);
            }
        };

        // Python validates peering_id = local_identity.hash || remote_identity.hash.
        let peering_key_valid = if peering_key.is_empty() {
            self.config.peering_cost == 0.0
        } else if peering_key.len() == 32 {
            if let (Some(local_hash), Some(remote_hash)) =
                (ctx.local_identity_hash, ctx.remote_identity_hash)
            {
                let mut key = [0u8; 32];
                key.copy_from_slice(&peering_key);
                let mut peering_id = Vec::with_capacity(32);
                peering_id.extend_from_slice(local_hash);
                peering_id.extend_from_slice(remote_hash);
                crate::stamper::validate_peering_key(&peering_id, &key, self.config.peering_cost)
            } else {
                false
            }
        } else {
            false
        };

        let response = self.offer_request_checked(
            ctx.peer_hash,
            ctx.identity_known,
            ctx.is_throttled,
            ctx.access_allowed,
            peering_key_valid,
            &offered_ids,
        );

        Self::encode_offer_response(&response)
    }

    /// Expected wire format: `[peering_key_bytes, [transient_id_1, ...]]`.
    fn decode_offer_request(data: &[u8]) -> Option<(Vec<u8>, Vec<PropagationTransientId>)> {
        let value: rmpv::Value = rmpv::decode::read_value(&mut &data[..]).ok()?;
        let arr = value.as_array()?;
        if arr.len() < 2 {
            return None;
        }

        let peering_key = arr[0].as_slice().unwrap_or(&[]).to_vec();

        let ids_array = arr[1].as_array()?;
        let mut offered_ids = Vec::with_capacity(ids_array.len());
        for id_val in ids_array {
            if let Some(id_bytes) = id_val.as_slice()
                && id_bytes.len() == 32
            {
                let mut tid = [0u8; 32];
                tid.copy_from_slice(id_bytes);
                offered_ids.push(tid);
            }
        }

        Some((peering_key, offered_ids))
    }

    pub fn record_offer_result(
        &mut self,
        link_id: [u8; 16],
        identity: Option<[u8; 16]>,
        response: &[u8],
    ) {
        self.validated_links.remove(&link_id);
        if let Some(identity) = identity
            && matches!(
                OfferResponse::from_msgpack(response),
                OfferResponse::HaveAll | OfferResponse::WantAll | OfferResponse::WantSome(_)
            )
        {
            self.validated_links
                .retain(|_, (_, time)| time.elapsed() < SYNC_SESSION_IDLE_TIMEOUT);
            let peer = rns_identity::destination::Destination::hash_from_name_and_identity(
                "lxmf.propagation",
                Some(&identity),
            );
            self.validated_links
                .insert(link_id, (peer, std::time::Instant::now()));
        }
    }

    pub fn take_validated_peer(&mut self, link_id: &[u8; 16]) -> Option<[u8; 16]> {
        self.validated_links
            .remove(link_id)
            .filter(|(_, time)| time.elapsed() < SYNC_SESSION_IDLE_TIMEOUT)
            .map(|(peer, _)| peer)
    }

    pub fn throttle_invalid_stamp(&mut self, peer: [u8; 16]) {
        self.invalid_stamp_times.insert(peer, crate::now_f64());
    }

    /// Handle a Link REQUEST at the `/get` path for client download. Python
    /// reference: LXMRouter.message_get_request() (LXMRouter.py:1425-1499).
    ///
    /// Wire format is msgpack `[wants, haves]` or `[wants, haves, delivery_limit]`:
    /// - Phase 1 (list): `[None, None]` -> available transient IDs for the client,
    ///   smallest message first (Python sorts by file size ascending).
    /// - Phase 2 (get):  `[[wants...], [haves...]]` -> haves are purged first
    ///   (Python order), then wants resolve to a [`GetServePlan`] whose file
    ///   reads the embedder performs without holding the node lock.
    /// - Phase 3 (purge): `[None, [received_ids...]]` -> delete from store.
    pub fn handle_get_request(
        &mut self,
        request_data: &[u8],
        client_dest_hash: &[u8; 16],
    ) -> GetRequestAction {
        use rmpv::Value;

        let value: rmpv::Value = match rmpv::decode::read_value(&mut &request_data[..]) {
            Ok(v) => v,
            Err(_) => return GetRequestAction::Respond(crate::encode_value(&Value::Nil)),
        };

        let arr = match value.as_array() {
            Some(a) if a.len() >= 2 => a,
            _ => return GetRequestAction::Respond(crate::encode_value(&Value::Nil)),
        };

        let wants_is_nil = arr[0].is_nil();
        let haves_is_nil = arr[1].is_nil();

        fn parse_store_id(value: &rmpv::Value) -> Option<PropagationTransientId> {
            let id_bytes = value.as_slice()?;
            match id_bytes.len() {
                32 => {
                    let mut tid = [0u8; 32];
                    tid.copy_from_slice(id_bytes);
                    Some(tid)
                }
                _ => None,
            }
        }

        if wants_is_nil && haves_is_nil {
            // Phase 1: list available messages for this client, smallest first.
            let mut available: Vec<(PropagationTransientId, usize)> = if self.storage_authoritative
            {
                self.storage
                    .message_metadata_for_destination(client_dest_hash, None, usize::MAX)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|metadata| (metadata.transient_id, metadata.payload_size))
                    .collect()
            } else {
                self.store
                    .entries_for_destination(client_dest_hash)
                    .into_iter()
                    .map(|entry| (entry.transient_id, entry.size))
                    .collect()
            };
            available.sort_by_key(|(_, size)| *size);
            let id_list: Vec<Value> = available
                .iter()
                .map(|(transient_id, _)| Value::Binary(transient_id.to_vec()))
                .collect();
            GetRequestAction::Respond(crate::encode_value(&Value::Array(id_list)))
        } else if wants_is_nil && !haves_is_nil {
            // Phase 3: purge messages the client already received. Python
            // returns the (empty) response_messages list here.
            if let Some(haves_arr) = arr[1].as_array() {
                for have_val in haves_arr {
                    if let Some(tid) = parse_store_id(have_val) {
                        self.purge_client_entry(&tid, client_dest_hash);
                    }
                }
            }
            GetRequestAction::Respond(crate::encode_value(&Value::Array(Vec::new())))
        } else {
            // Phase 2: purge haves first (Python order — an ID in both wants
            // and haves is purged, not served), then resolve wants into a
            // read plan executed after the node lock is released.
            if let Some(haves_arr) = arr[1].as_array() {
                for have_val in haves_arr {
                    if let Some(tid) = parse_store_id(have_val) {
                        self.purge_client_entry(&tid, client_dest_hash);
                    }
                }
            }

            let mut reads = Vec::new();
            if let Some(wants_arr) = arr[0].as_array() {
                for want_val in wants_arr {
                    if let Some(tid) = parse_store_id(want_val) {
                        if let Some(ref dir) = self.storage_path
                            && let Some(entry) = self.store.get(&tid)
                            && entry.destination_hash == *client_dest_hash
                        {
                            reads.push(PlannedRead {
                                source: PlannedReadSource::File(dir.join(entry.filename())),
                                stamped: entry.stamped,
                            });
                        } else if let Some(storage) = &self.storage_reader
                            && let Ok(Some(metadata)) = self.storage.message_metadata(&tid)
                            && metadata.destination_hash == *client_dest_hash
                        {
                            reads.push(PlannedRead {
                                source: PlannedReadSource::Storage {
                                    storage: storage.clone(),
                                    transient_id: tid,
                                },
                                stamped: metadata.stamped,
                            });
                        } else if self.storage_authoritative
                            && let Ok(Some(metadata)) = self.storage.message_metadata(&tid)
                            && metadata.destination_hash == *client_dest_hash
                            && let Ok(Some(payload)) = self.storage.message_payload(&tid)
                        {
                            reads.push(PlannedRead {
                                source: PlannedReadSource::Payload(payload),
                                stamped: metadata.stamped,
                            });
                        }
                    }
                }
            }

            // Wire value is kilobytes ×1000 (Python LXMRouter.py:1471).
            let limit_bytes = if arr.len() > 2 {
                arr[2].as_f64().map(|kb| kb * 1000.0)
            } else {
                None
            };

            GetRequestAction::ServeFiles(GetServePlan { reads, limit_bytes })
        }
    }

    /// Remove a store entry on a client's behalf — only when the entry is
    /// addressed to that client (Python LXMRouter.py:1454 ownership gate);
    /// foreign transient IDs are ignored.
    fn purge_client_entry(&mut self, tid: &PropagationTransientId, client_dest_hash: &[u8; 16]) {
        let owned = if self.storage_authoritative {
            self.storage
                .message_metadata(tid)
                .ok()
                .flatten()
                .is_some_and(|metadata| metadata.destination_hash == *client_dest_hash)
        } else {
            self.store
                .get(tid)
                .is_some_and(|entry| entry.destination_hash == *client_dest_hash)
        };
        if !owned {
            return;
        }
        if let Some(entry) = self.store.remove(tid)
            && let Some(ref dir) = self.storage_path
        {
            let path = dir.join(entry.filename());
            let _ = std::fs::remove_file(&path);
        }
        let _ = self.storage.remove_message(tid);
    }

    /// Resolve requested transient IDs into store-file read plans (no I/O).
    /// Perform the reads via [`read_planned_messages`] after releasing the
    /// node lock. Returns an empty vec when there is no disk storage.
    pub fn plan_message_reads(
        &self,
        requested_ids: &[PropagationTransientId],
    ) -> Vec<PlannedMessageRead> {
        let dir = match &self.storage_path {
            Some(d) => d,
            None => return Vec::new(),
        };

        requested_ids
            .iter()
            .filter_map(|tid| {
                self.store.get(tid).map(|entry| PlannedMessageRead {
                    transient_id: *tid,
                    path: dir.join(entry.filename()),
                })
            })
            .collect()
    }

    /// Fetch raw packed message data for each requested transient ID. Python
    /// reference: LXMRouter.message_get_request_received(). Blocking
    /// convenience over [`Self::plan_message_reads`] — prefer the staged pair
    /// when the node sits behind a shared lock.
    pub fn message_get_request(
        &self,
        requested_ids: &[PropagationTransientId],
    ) -> Vec<(PropagationTransientId, Vec<u8>)> {
        if self.storage_authoritative {
            return requested_ids
                .iter()
                .filter_map(|transient_id| {
                    self.storage
                        .message_payload(transient_id)
                        .ok()
                        .flatten()
                        .map(|payload| (*transient_id, payload))
                })
                .collect();
        }
        read_planned_messages(&self.plan_message_reads(requested_ids))
    }

    /// Select only stamped entries, before reading their payloads. The peer
    /// transfer budget includes 16 bytes per entry and 24 bytes per batch.
    pub(crate) fn sync_messages(&self, peer: &LxmPeer) -> Vec<(PropagationTransientId, Vec<u8>)> {
        let now = crate::now_f64();
        let mut entries = if self.storage_authoritative {
            self.storage_metadata_all()
                .into_iter()
                .filter(|m| m.stamped)
                .map(|m| {
                    let mut e = PropagationEntry::new_stamped(
                        m.transient_id,
                        m.message_hash,
                        m.destination_hash,
                        m.payload_size,
                        m.stamp_value,
                    );
                    e.stored_at = m.stored_at as f64;
                    e
                })
                .collect::<Vec<_>>()
        } else {
            self.store
                .entries()
                .filter(|e| e.stamped)
                .cloned()
                .collect()
        };
        entries.retain(|e| {
            !peer.has_handled(&e.transient_id)
                && e.stamp_value >= peer.minimum_accepted_stamp_cost()
        });
        entries.sort_by(|a, b| {
            self.store
                .compute_weight(a, now)
                .total_cmp(&self.store.compute_weight(b, now))
        });
        let transfer = peer
            .propagation_transfer_limit
            .unwrap_or(PROPAGATION_LIMIT as f64)
            * 1000.0;
        let sync = peer.propagation_sync_limit.unwrap_or(SYNC_LIMIT as f64) * 1000.0;
        let mut total = 24.0;
        entries
            .into_iter()
            .filter_map(|entry| {
                let size = entry.size as f64 + 16.0;
                if size > transfer || total + size >= sync {
                    return None;
                }
                let id = entry.transient_id;
                let data = self
                    .storage
                    .message_payload(&id)
                    .ok()
                    .flatten()
                    .or_else(|| {
                        std::fs::read(self.storage_path.as_ref()?.join(entry.filename())).ok()
                    })?;
                total += size;
                Some((id, data))
            })
            .collect()
    }

    /// Produce a `SyncOffer` listing message IDs the peer has not yet handled.
    /// The caller sends it over an established link. Python reference:
    /// LXMRouter.sync_request_received().
    pub fn prepare_sync_offer(&mut self, peer_hash: [u8; 16]) -> SyncOffer {
        // Compute IDs before borrowing sync_sessions mutably.
        let our_ids = if let Some(peer) = self.load_peer(&peer_hash) {
            self.create_offer_filtered(&peer.handled_messages)
        } else {
            self.create_offer(peer_hash, None)
        };

        let session = self
            .sync_sessions
            .entry(peer_hash)
            .or_insert_with(|| SyncSession::new(peer_hash));
        session.prepare_offer(our_ids, Vec::new())
    }

    /// Compare a peer's `SyncOffer` against our store and return a `SyncGet`
    /// listing IDs we want. Python reference: LXMRouter.offer_request_received().
    pub fn process_sync_offer(&mut self, peer_hash: [u8; 16], offer: &SyncOffer) -> SyncGet {
        let mut tmp_session = SyncSession::new(peer_hash);
        let result =
            tmp_session.process_offer_with(offer, |transient_id| self.contains(transient_id));
        self.sync_sessions.insert(peer_hash, tmp_session);
        result
    }

    /// Return the packed message data for each ID in `get`. The caller
    /// transfers each blob as a Resource over the link. Python reference:
    /// LXMRouter.message_get_request_received().
    pub fn process_sync_get(&mut self, peer_hash: [u8; 16], get: &SyncGet) -> Vec<Vec<u8>> {
        if let Some(session) = self.sync_sessions.get_mut(&peer_hash) {
            session.process_get(get);
        } else {
            let mut session = SyncSession::new(peer_hash);
            session.process_get(get);
            self.sync_sessions.insert(peer_hash, session);
        }

        let wanted: Vec<PropagationTransientId> = get
            .wanted_ids
            .iter()
            .filter_map(|id_bytes| {
                if id_bytes.len() != 32 {
                    return None;
                }
                let mut tid = [0u8; 32];
                tid.copy_from_slice(id_bytes);
                Some(tid)
            })
            .collect();

        self.message_get_request(&wanted)
            .into_iter()
            .map(|(_tid, data)| data)
            .collect()
    }

    /// Record a successful transfer for a peer. Loads the peer, adds the
    /// transient ID to its handled set, saves it, and records the transfer in
    /// the sync session. Python reference:
    /// LXMRouter.propagation_resource_concluded() (LXMRouter.py:2271) --
    /// `peer.queue_handled_message(transient_id)`.
    pub fn mark_peer_handled(
        &mut self,
        peer_hash: &[u8; 16],
        transient_id: &PropagationTransientId,
    ) {
        if let Some(mut peer) = self.load_peer(peer_hash) {
            peer.add_handled_message(transient_id);
            let _ = self.save_peer(&peer);
        }

        if let Some(session) = self.sync_sessions.get_mut(peer_hash) {
            session.record_transfer();
        }
    }

    pub fn complete_sync(&mut self, peer_hash: &[u8; 16]) {
        if let Some(session) = self.sync_sessions.get_mut(peer_hash) {
            session.mark_complete();
        }
        self.remove_session(peer_hash);
    }

    fn load_peer(&self, peer_hash: &[u8; 16]) -> Option<LxmPeer> {
        let dir = self.storage_path.as_ref()?;
        let filename = format!("{}.peer", hex_encode(peer_hash));
        let path = dir.join(filename);
        let data = std::fs::read(&path).ok()?;
        let mut peer = LxmPeer::from_bytes_with_handled(&data)?;
        self.prune_handled_against_store(&mut peer);
        Some(peer)
    }

    pub fn load_peers(&self) -> Vec<LxmPeer> {
        let dir = match &self.storage_path {
            Some(d) => d,
            None => return Vec::new(),
        };

        let mut peers = Vec::new();
        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().map(|e| e == "peer").unwrap_or(false)
                    && let Ok(data) = std::fs::read(&path)
                    && let Some(mut peer) = LxmPeer::from_bytes_with_handled(&data)
                {
                    self.prune_handled_against_store(&mut peer);
                    peers.push(peer);
                }
            }
        }
        peers
    }

    /// Drop handled-message IDs whose store entries no longer exist (Python
    /// `LXMPeer.from_dict` keeps only IDs in `router.propagation_entries`).
    /// Without this the per-peer sets — and the `.peer` files they round-trip
    /// through on every sync — grow with total propagated volume forever.
    /// Files converge lazily: the next `mark_peer_handled` saves the pruned set.
    fn prune_handled_against_store(&self, peer: &mut LxmPeer) {
        peer.handled_messages.retain(|id| self.contains(id));
    }
}

impl std::fmt::Debug for PropagationNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PropagationNode")
            .field("dest_hash", &hex_encode(&self.dest_hash))
            .field("message_count", &self.message_count())
            .field("total_size", &self.total_size())
            .field("sessions", &self.sync_sessions.len())
            .field("storage_path", &self.storage_path)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constants::DeliveryMethod;

    fn make_signed_message(dest: [u8; 16], src: [u8; 16], title: &str, content: &str) -> LxMessage {
        let key = rns_crypto::ed25519::Ed25519PrivateKey::generate();
        let mut msg = LxMessage::new(dest, src, title, content, DeliveryMethod::Propagated);
        msg.sign(&key).unwrap();
        msg
    }

    fn tid(byte: u8) -> PropagationTransientId {
        [byte; 32]
    }

    fn id(byte: u8) -> Vec<u8> {
        vec![byte; 32]
    }

    fn peering_key(local_identity: &[u8; 16], remote_identity: &[u8; 16], cost: f64) -> [u8; 32] {
        let mut peering_id = Vec::with_capacity(32);
        peering_id.extend_from_slice(local_identity);
        peering_id.extend_from_slice(remote_identity);
        crate::stamper::generate_stamp(
            &peering_id,
            cost,
            crate::constants::STAMP_WORKBLOCK_EXPAND_ROUNDS_PEERING,
        )
        .unwrap()
        .0
    }

    fn offer_ctx<'a>(
        peer_hash: [u8; 16],
        identity_known: bool,
        is_throttled: bool,
        access_allowed: bool,
        local_identity_hash: Option<&'a [u8; 16]>,
        remote_identity_hash: Option<&'a [u8; 16]>,
    ) -> OfferRequestContext<'a> {
        OfferRequestContext {
            peer_hash,
            identity_known,
            is_throttled,
            access_allowed,
            local_identity_hash,
            remote_identity_hash,
        }
    }

    #[test]
    fn test_new_propagation_node() {
        let node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);
        assert_eq!(node.message_count(), 0);
        assert_eq!(node.total_size(), 0);
        assert_eq!(node.dest_hash, [0xAA; 16]);
    }

    #[test]
    fn test_accept_message() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);
        let msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "content");
        assert!(msg.hash.is_some());
        assert!(node.accept_message(&msg));
        assert_eq!(node.message_count(), 1);
    }

    #[test]
    fn test_reject_duplicate() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);
        let msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "duplicate");
        assert!(node.accept_message(&msg));
        assert!(!node.accept_message(&msg));
        assert_eq!(node.message_count(), 1);
    }

    #[test]
    fn test_reject_no_hash() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);
        let msg = LxMessage::new(
            [0xBB; 16],
            [0xCC; 16],
            "Test",
            "no hash",
            DeliveryMethod::Propagated,
        );
        assert!(msg.hash.is_none());
        assert!(!node.accept_message(&msg));
    }

    #[test]
    fn test_reject_store_full() {
        let config = PropagationNodeConfig {
            max_storage: 1,
            ..Default::default()
        };
        let mut node = PropagationNode::new(config, [0xAA; 16]);

        let msg1 = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "msg1");
        assert!(node.accept_message(&msg1));

        let msg2 = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "msg2");
        assert!(!node.accept_message(&msg2));
    }

    #[test]
    fn authoritative_storage_enforces_total_and_message_size_limits() {
        let first = [[0x11; 16].as_slice(), &[0x01, 0x02][..]].concat();
        let second = [[0x22; 16].as_slice(), &[0x03][..]].concat();
        let mut node = PropagationNode::with_storage_backend(
            PropagationNodeConfig {
                max_storage: first.len() + second.len() - 1,
                max_message_size: first.len(),
                ..Default::default()
            },
            [0xAA; 16],
            Box::new(MemoryStorage::new()),
        );

        assert!(node.accept_propagated_blob(&first, 0.0));
        assert!(!node.accept_propagated_blob(&second, 0.0));
        assert_eq!(node.message_count(), 1);
        assert_eq!(node.total_size(), first.len());

        let oversized = [[0x33; 16].as_slice(), &[0x04, 0x05, 0x06][..]].concat();
        assert_eq!(oversized.len(), first.len() + 1);
        assert!(!node.accept_propagated_blob(&oversized, 0.0));
        assert_eq!(node.message_count(), 1);
        assert_eq!(node.total_size(), first.len());
    }

    #[test]
    fn test_create_offer() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);
        let msg1 = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "msg1");
        let msg2 = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "msg2");
        node.accept_message(&msg1);
        node.accept_message(&msg2);

        let offer = node.create_offer([0xFF; 16], None);
        assert_eq!(offer.len(), 2);
    }

    #[test]
    fn test_create_offer_filtered() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);

        let msg1 = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "msg1");
        let msg2 = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "msg2");

        let tid1 = msg1.transient_id.unwrap();
        node.accept_message(&msg1);
        node.accept_message(&msg2);

        let all = node.create_offer([0xFF; 16], None);
        assert_eq!(all.len(), 2);

        let mut handled = HashSet::new();
        handled.insert(tid1);

        let filtered = node.create_offer_filtered(&handled);
        assert_eq!(filtered.len(), 1);
    }

    #[test]
    fn test_propagation_disk_persistence() {
        let dir = std::env::temp_dir().join("lxmf_test_prop_persist");
        let _ = std::fs::remove_dir_all(&dir);

        {
            let mut node = PropagationNode::with_storage(
                PropagationNodeConfig::default(),
                [0xAA; 16],
                dir.clone(),
            )
            .unwrap();

            let msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "persistent content");
            assert!(node.accept_message(&msg));
            assert_eq!(node.message_count(), 1);
        }

        // Fresh node reloads from disk.
        {
            let node = PropagationNode::with_storage(
                PropagationNodeConfig::default(),
                [0xAA; 16],
                dir.clone(),
            )
            .unwrap();
            assert_eq!(node.message_count(), 1);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_disk_load_ignores_pre_fix_16_byte_transient_id_filenames() {
        let dir = std::env::temp_dir().join("lxmf_test_prop_reject_16_byte_ids");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let old_filename = "aabbccddaabbccddaabbccddaabbccdd_1234567890_0";
        let mut lxmf_data = vec![0xBB; 16];
        lxmf_data.extend_from_slice(&[0xCC; 64]);
        std::fs::write(dir.join(old_filename), &lxmf_data).unwrap();

        let node = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();
        assert_eq!(node.message_count(), 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// T0-1: `/get` ownership gating — a client may only list, download, and
    /// purge messages addressed to itself (Python LXMRouter.py:1454/1479).
    #[test]
    fn test_get_request_ownership_gating() {
        use rmpv::Value;

        let dir = std::env::temp_dir().join("lxmf_test_get_ownership");
        let _ = std::fs::remove_dir_all(&dir);
        let mut node = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();

        let client_a = [0xCC; 16];
        let client_b = [0xDD; 16];
        let msg_a = make_signed_message(client_a, [0xBB; 16], "Test", "for A");
        let msg_b = make_signed_message(client_b, [0xBB; 16], "Test", "for B");
        assert!(node.accept_message(&msg_a));
        assert!(node.accept_message(&msg_b));

        let tid_a = node.store.entries_for_destination(&client_a)[0].transient_id;
        let tid_b = node.store.entries_for_destination(&client_b)[0].transient_id;

        let encode_req = |wants: Option<&[[u8; 32]]>, haves: Option<&[[u8; 32]]>| -> Vec<u8> {
            let to_val = |ids: Option<&[[u8; 32]]>| match ids {
                Some(list) => {
                    Value::Array(list.iter().map(|t| Value::Binary(t.to_vec())).collect())
                }
                None => Value::Nil,
            };
            crate::encode_value(&Value::Array(vec![to_val(wants), to_val(haves)]))
        };
        let decode_msgs = |resp: &[u8]| -> usize {
            match rmpv::decode::read_value(&mut &resp[..]).unwrap() {
                Value::Array(items) => items.len(),
                _ => panic!("expected array response"),
            }
        };

        // A requesting B's message gets nothing.
        let resp = node
            .handle_get_request(&encode_req(Some(&[tid_b]), Some(&[])), &client_a)
            .into_response();
        assert_eq!(decode_msgs(&resp), 0);
        assert!(node.store.get(&tid_b).is_some());

        // A's haves cannot purge B's entry (Phase 3).
        node.handle_get_request(&encode_req(None, Some(&[tid_b])), &client_a);
        assert!(
            node.store.get(&tid_b).is_some(),
            "foreign purge must be ignored"
        );
        assert!(
            dir.join(node.store.get(&tid_b).unwrap().filename())
                .exists(),
            "B's file must survive A's purge attempt"
        );

        // A can still fetch its own message...
        let resp = node
            .handle_get_request(&encode_req(Some(&[tid_a]), Some(&[])), &client_a)
            .into_response();
        assert_eq!(decode_msgs(&resp), 1);

        // ...and purge it.
        node.handle_get_request(&encode_req(None, Some(&[tid_a])), &client_a);
        assert!(node.store.get(&tid_a).is_none(), "own purge must work");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// T1-15: one unreadable file in the messagestore must not abort the
    /// whole store load — it is quarantined (renamed `.corrupt`) and the
    /// remaining entries load.
    #[cfg(unix)]
    #[test]
    fn test_disk_load_quarantines_unreadable_file() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join("lxmf_test_prop_quarantine");
        let _ = std::fs::remove_dir_all(&dir);

        {
            let mut node = PropagationNode::with_storage(
                PropagationNodeConfig::default(),
                [0xAA; 16],
                dir.clone(),
            )
            .unwrap();
            let msg_a = make_signed_message([0xCC; 16], [0xBB; 16], "Test", "loads fine");
            let msg_b = make_signed_message([0xDD; 16], [0xBB; 16], "Test", "will corrupt");
            assert!(node.accept_message(&msg_a));
            assert!(node.accept_message(&msg_b));
        }

        // Make one stored file unreadable (read() will fail, parse_filename
        // still succeeds — the load must skip + quarantine it).
        let victim = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .find(|p| p.is_file() && !p.to_string_lossy().ends_with(".msgpack"))
            .expect("expected a stored message file");
        std::fs::set_permissions(&victim, std::fs::Permissions::from_mode(0o000)).unwrap();

        let node = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();
        assert_eq!(
            node.message_count(),
            1,
            "remaining entry must load despite the unreadable file"
        );
        assert!(
            victim.with_extension("corrupt").exists(),
            "unreadable file must be quarantined"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_tick_culls_expired() {
        let config = PropagationNodeConfig {
            max_message_age: 1,
            ..Default::default()
        };
        let mut node = PropagationNode::new(config, [0xAA; 16]);

        let mut msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "will expire");
        msg.timestamp = 1000.0;
        node.accept_message(&msg);
        assert_eq!(node.message_count(), 1);

        node.tick();
        assert_eq!(node.message_count(), 0);
    }

    #[test]
    fn verified_offer_is_bound_to_one_link_and_allows_retry() {
        let mut node = PropagationNode::new(
            PropagationNodeConfig {
                peering_cost: 0.0,
                ..Default::default()
            },
            [1; 16],
        );
        let id = [2; 16];
        let peer = rns_identity::destination::Destination::hash_from_name_and_identity(
            "lxmf.propagation",
            Some(&id),
        );
        let handler = crate::handlers::PropagationRequestHandler::new([1; 16]);
        let data = crate::encode_value(&rmpv::Value::Array(vec![
            rmpv::Value::Binary(vec![0; 32]),
            rmpv::Value::Array(vec![]),
        ]));
        for _ in 0..2 {
            let response = handler.handle_offer_request(Some(&id), &data, &mut node);
            node.record_offer_result([3; 16], Some(id), &response);
            assert_eq!(node.take_validated_peer(&[4; 16]), None);
            assert_eq!(node.take_validated_peer(&[3; 16]), Some(peer));
            assert_eq!(node.take_validated_peer(&[3; 16]), None);
        }
        node.throttle_invalid_stamp(peer);
        let response = handler.handle_offer_request(Some(&id), &data, &mut node);
        assert!(matches!(
            OfferResponse::from_msgpack(&response),
            OfferResponse::ErrorThrottled
        ));
    }

    #[test]
    fn test_tick_culls_expired_offer_throttles() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs_f64();
        node.invalid_stamp_times
            .insert([0x01; 16], now - PN_STAMP_THROTTLE as f64 - 1.0);
        node.invalid_stamp_times.insert([0x02; 16], now);

        node.tick();

        assert!(!node.invalid_stamp_times.contains_key(&[0x01; 16]));
        assert!(node.invalid_stamp_times.contains_key(&[0x02; 16]));
    }

    #[test]
    fn test_tick_culls_idle_sync_sessions() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);
        let stale_peer = [0x01; 16];
        let active_peer = [0x02; 16];
        node.start_session(stale_peer).set_last_activity(
            std::time::Instant::now()
                - SYNC_SESSION_IDLE_TIMEOUT
                - std::time::Duration::from_secs(1),
        );
        node.start_session(active_peer);

        node.tick();

        assert!(node.get_session(&stale_peer).is_none());
        assert!(node.get_session(&active_peer).is_some());
    }

    /// After a message is culled (expired), the same message resurfacing
    /// must be accepted again — the node's "seen" memory is the store
    /// itself, not a separate dedup log. Otherwise a node that culled a
    /// message and then received it again from another peer would
    /// silently drop it, breaking store-and-forward semantics.
    #[test]
    fn test_reaccept_after_cull() {
        let config = PropagationNodeConfig {
            max_message_age: 1,
            ..Default::default()
        };
        let mut node = PropagationNode::new(config, [0xAA; 16]);

        let mut msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "cull then redeliver");
        msg.timestamp = 1000.0;
        assert!(node.accept_message(&msg), "first accept");
        assert_eq!(node.message_count(), 1);

        node.tick();
        assert_eq!(node.message_count(), 0, "culled by tick");

        // Fresh timestamp so the re-delivery isn't itself expired.
        msg.timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs_f64();
        assert!(
            node.accept_message(&msg),
            "same message re-accepted after cull"
        );
        assert_eq!(node.message_count(), 1);
    }

    /// A store that was full and rejecting new messages must recover
    /// capacity after culling — the reject-store-full path is transient,
    /// not terminal. Exercises: fill → reject → cull expired → accept.
    #[test]
    fn test_accept_after_store_full_and_cull() {
        let config = PropagationNodeConfig {
            max_storage: 1,
            max_message_age: 1,
            ..Default::default()
        };
        let mut node = PropagationNode::new(config, [0xAA; 16]);

        let mut msg1 = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "first");
        msg1.timestamp = 1000.0; // ancient so tick will cull it
        assert!(node.accept_message(&msg1));

        let msg2 = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "rejected-while-full");
        assert!(
            !node.accept_message(&msg2),
            "store full, second message must reject"
        );

        node.tick();
        assert_eq!(node.message_count(), 0, "expired msg culled");

        let msg3 = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "accepted-after-cull");
        assert!(
            node.accept_message(&msg3),
            "store has space after cull, next message accepted"
        );
        assert_eq!(node.message_count(), 1);
    }

    #[test]
    fn test_tick_enforces_weight_cap() {
        let mut node = PropagationNode::new(
            PropagationNodeConfig {
                max_storage: 1,
                ..PropagationNodeConfig::default()
            },
            [0xAA; 16],
        );
        let msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "weight-cull");
        assert!(
            node.accept_message(&msg),
            "ingest cap checks size before insert, first message is admitted"
        );
        assert_eq!(node.message_count(), 1);
        node.tick();
        assert_eq!(
            node.message_count(),
            0,
            "tick must cull the store down to the weight cap"
        );
    }

    #[test]
    fn authoritative_tick_culls_weighted_messages_and_preserves_priority() {
        let prioritised_destination = [0xBB; 16];
        let ordinary_destination = [0xCC; 16];
        let prioritised = [prioritised_destination.as_slice(), &[0x01; 32]].concat();
        let ordinary = [ordinary_destination.as_slice(), &[0x02; 32]].concat();
        let prioritised_id = rns_crypto::sha::full_hash(&prioritised);
        let ordinary_id = rns_crypto::sha::full_hash(&ordinary);
        let mut node = PropagationNode::with_storage_backend(
            PropagationNodeConfig {
                max_storage: prioritised.len() + ordinary.len(),
                ..Default::default()
            },
            [0xAA; 16],
            Box::new(MemoryStorage::new()),
        );
        node.prioritise_destination(prioritised_destination);
        assert!(node.accept_propagated_blob(&prioritised, 0.0));
        assert!(node.accept_propagated_blob(&ordinary, 0.0));

        node.config.max_storage = prioritised.len();
        node.tick();

        assert!(node.contains(&prioritised_id));
        assert!(!node.contains(&ordinary_id));
        assert_eq!(node.total_size(), prioritised.len());
    }

    #[test]
    fn test_peer_persistence() {
        let dir = std::env::temp_dir().join("lxmf_test_peer_persist");
        let _ = std::fs::remove_dir_all(&dir);

        let mut node = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();

        // Load-time prune (Python LXMPeer.from_dict parity): a handled ID
        // backed by a live store entry survives; one whose message is gone
        // from the store is dropped.
        let msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "peer-persist");
        assert!(node.accept_message(&msg));
        let live_id = node.create_offer_filtered(&HashSet::new())[0];

        let mut peer = LxmPeer::new([0xBB; 16]);
        peer.add_handled_message(&live_id);
        peer.add_handled_message(&tid(0xCC));
        node.save_peer(&peer).unwrap();

        let loaded_peers = node.load_peers();
        assert_eq!(loaded_peers.len(), 1);
        assert!(loaded_peers[0].has_handled(&live_id));
        assert!(
            !loaded_peers[0].has_handled(&tid(0xCC)),
            "handled ID without a store entry must be pruned at load"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_peer_persistence_multiple() {
        let dir = std::env::temp_dir().join("lxmf_test_peer_persist_multi");
        let _ = std::fs::remove_dir_all(&dir);

        let node = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();

        let mut peer1 = LxmPeer::new([0xBB; 16]);
        peer1.add_handled_message(&tid(0x11));
        node.save_peer(&peer1).unwrap();

        let mut peer2 = LxmPeer::new([0xDD; 16]);
        peer2.add_handled_message(&tid(0x22));
        peer2.add_handled_message(&tid(0x33));
        node.save_peer(&peer2).unwrap();

        let loaded = node.load_peers();
        assert_eq!(loaded.len(), 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_no_persistence_without_storage_path() {
        let node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);

        let peer = LxmPeer::new([0xBB; 16]);
        node.save_peer(&peer).unwrap();

        let loaded = node.load_peers();
        assert!(loaded.is_empty());
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn sqlite_sync_preserves_stamp_and_applies_fractional_cost_and_limits() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("node.db");
        let body = vec![0x13; 152];
        let stamp = [0x42; 32];
        {
            let storage = crate::storage::spawn_sqlite_storage_actor(db.clone()).unwrap();
            let mut node =
                PropagationNode::with_shared_storage_backend(Default::default(), [1; 16], storage);
            assert!(node.accept_stamped_propagated_blob(&body, &stamp, 4.296875));
        }
        let storage = crate::storage::spawn_sqlite_storage_actor(db).unwrap();
        let node =
            PropagationNode::with_shared_storage_backend(Default::default(), [1; 16], storage);
        let mut peer = LxmPeer::from_announce(
            [2; 16],
            1.0,
            Some(0.2),
            Some(0.224),
            Some(5.25),
            Some(1.0),
            Some(4.0),
        );
        assert!(node.sync_messages(&peer).is_empty());
        peer.propagation_sync_limit = Some(0.225);
        let messages = node.sync_messages(&peer);
        assert_eq!(
            messages,
            vec![(
                rns_crypto::sha::full_hash(&body),
                [body, stamp.to_vec()].concat()
            )]
        );
        peer.stamp_cost = Some(5.3);
        assert!(node.sync_messages(&peer).is_empty());
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn sqlite_backed_node_recovers_offers_and_payload_after_restart() {
        use crate::storage::spawn_sqlite_storage_actor;

        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("propagation.sqlite");
        let destination_hash = [0x77; 16];
        let mut payload = destination_hash.to_vec();
        payload.extend_from_slice(b"opaque encrypted payload");
        let transient_id = rns_crypto::sha::full_hash(&payload);

        {
            let handle = spawn_sqlite_storage_actor(database.clone()).unwrap();
            let mut node = PropagationNode::with_shared_storage_backend(
                PropagationNodeConfig::default(),
                [0x55; 16],
                handle,
            );
            assert!(node.accept_propagated_blob(&payload, 8.0));
            assert_eq!(node.message_count(), 1);
        }

        let handle = spawn_sqlite_storage_actor(database).unwrap();
        let mut node = PropagationNode::with_shared_storage_backend(
            PropagationNodeConfig::default(),
            [0x55; 16],
            handle.clone(),
        );
        assert!(node.contains(&transient_id));
        assert_eq!(node.create_offer([0; 16], None), vec![transient_id]);
        assert_eq!(
            node.message_get_request(&[transient_id]),
            vec![(transient_id, payload)]
        );

        use rmpv::Value;
        let get_request = crate::encode_value(&Value::Array(vec![
            Value::Array(vec![Value::Binary(transient_id.to_vec())]),
            Value::Array(Vec::new()),
        ]));
        let action = node.handle_get_request(&get_request, &destination_hash);
        let GetRequestAction::ServeFiles(plan) = action else {
            panic!("phase 2 must return a deferred SQLite read plan");
        };

        // Deleting after planning but before serving proves that the payload
        // was not eagerly loaded while the node was borrowed.
        let mut storage = handle;
        assert!(storage.remove_message(&transient_id).unwrap());
        let response = plan.serve();
        let decoded: Value = rmpv::decode::read_value(&mut &response[..]).unwrap();
        assert!(decoded.as_array().unwrap().is_empty());
    }

    #[test]
    fn test_disk_cleanup_on_cull() {
        let dir = std::env::temp_dir().join("lxmf_test_disk_cleanup");
        let _ = std::fs::remove_dir_all(&dir);

        let config = PropagationNodeConfig {
            max_message_age: 1,
            ..Default::default()
        };
        let mut node = PropagationNode::with_storage(config, [0xAA; 16], dir.clone()).unwrap();

        let mut msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "cleanup test");
        msg.timestamp = 1000.0;
        node.accept_message(&msg);

        let file_count = std::fs::read_dir(&dir)
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .ok()
                    .and_then(|e| {
                        e.path()
                            .file_name()
                            .map(|f| !f.to_str().unwrap_or("").ends_with(".peer"))
                    })
                    .unwrap_or(false)
            })
            .count();
        assert_eq!(file_count, 1);

        node.tick();
        assert_eq!(node.message_count(), 0);

        let remaining = std::fs::read_dir(&dir)
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .ok()
                    .and_then(|e| {
                        e.path()
                            .file_name()
                            .map(|f| !f.to_str().unwrap_or("").ends_with(".peer"))
                    })
                    .unwrap_or(false)
            })
            .count();
        assert_eq!(remaining, 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_sync_session_management() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);
        let peer_hash = [0xBB; 16];

        assert!(node.get_session(&peer_hash).is_none());

        let session = node.start_session(peer_hash);
        assert_eq!(session.peer_hash, peer_hash);

        assert!(node.get_session(&peer_hash).is_some());

        node.remove_session(&peer_hash);
        assert!(node.get_session(&peer_hash).is_none());
    }

    #[test]
    fn test_offer_request_returns_missing() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);

        let msg1 = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "msg1");
        let msg2 = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "msg2");
        let msg3 = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "msg3");

        let tid1 = msg1.transient_id.unwrap();
        let tid2 = msg2.transient_id.unwrap();
        let tid3 = msg3.transient_id.unwrap();

        node.accept_message(&msg1);
        node.accept_message(&msg2);
        node.accept_message(&msg3);

        let peer_has = [tid1, tid2];
        let missing = node.offer_request([0xDD; 16], &peer_has);

        assert_eq!(missing.len(), 1);
        assert!(missing.contains(&tid3));
    }

    #[test]
    fn test_offer_request_peer_has_nothing() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);

        let msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "content");
        node.accept_message(&msg);

        let missing = node.offer_request([0xDD; 16], &[]);
        assert_eq!(missing.len(), 1);
    }

    #[test]
    fn test_offer_request_peer_has_everything() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);

        let msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "content");
        let tid = msg.transient_id.unwrap();
        node.accept_message(&msg);

        let missing = node.offer_request([0xDD; 16], &[tid]);
        assert!(missing.is_empty());
    }

    #[test]
    fn test_message_get_request_with_storage() {
        let dir = std::env::temp_dir().join("lxmf_test_msg_get");
        let _ = std::fs::remove_dir_all(&dir);

        let mut node = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();

        let msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "get request content");
        let tid = msg.transient_id.unwrap();
        node.accept_message(&msg);

        let results = node.message_get_request(&[tid]);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, tid);
        assert!(!results[0].1.is_empty());

        let unpacked = LxMessage::unpack(&results[0].1);
        assert!(unpacked.is_ok());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_message_get_request_unknown_id() {
        let dir = std::env::temp_dir().join("lxmf_test_msg_get_unknown");
        let _ = std::fs::remove_dir_all(&dir);

        let node = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();

        let results = node.message_get_request(&[tid(0xFF)]);
        assert!(results.is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_message_get_request_no_storage() {
        let node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);

        let results = node.message_get_request(&[tid(0xFF)]);
        assert!(results.is_empty());
    }

    #[test]
    fn test_prepare_sync_offer() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);

        let msg1 = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "sync1");
        let msg2 = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "sync2");
        node.accept_message(&msg1);
        node.accept_message(&msg2);

        let peer_hash = [0xDD; 16];
        let offer = node.prepare_sync_offer(peer_hash);

        assert_eq!(offer.transient_ids.len(), 2);
        assert!(node.get_session(&peer_hash).is_some());
    }

    #[test]
    fn test_process_sync_offer_and_get() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);

        let msg1 = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "has_this");
        let tid1 = msg1.transient_id.unwrap();
        node.accept_message(&msg1);

        let peer_hash = [0xDD; 16];
        let tid2 = tid(0xEE);
        let offer = crate::sync::SyncOffer {
            peering_key: Vec::new(),
            transient_ids: vec![tid1.to_vec(), tid2.to_vec()],
        };

        let get = node.process_sync_offer(peer_hash, &offer);
        assert_eq!(get.wanted_ids.len(), 1);
        assert_eq!(get.wanted_ids[0], tid2.to_vec());
    }

    #[test]
    fn test_sync_lifecycle_complete() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);
        let peer_hash = [0xDD; 16];

        let msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "lifecycle");
        node.accept_message(&msg);

        let _offer = node.prepare_sync_offer(peer_hash);
        assert!(node.get_session(&peer_hash).is_some());

        node.complete_sync(&peer_hash);
        assert!(node.get_session(&peer_hash).is_none());
    }

    #[test]
    fn test_process_sync_get_with_storage() {
        let dir = std::env::temp_dir().join("lxmf_test_sync_get");
        let _ = std::fs::remove_dir_all(&dir);

        let mut node = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();

        let msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "sync get content");
        let tid = msg.transient_id.unwrap();
        node.accept_message(&msg);

        let get = crate::sync::SyncGet {
            wanted_ids: vec![tid.to_vec()],
        };
        let peer_hash = [0xDD; 16];
        let messages = node.process_sync_get(peer_hash, &get);

        assert_eq!(messages.len(), 1);
        assert!(!messages[0].is_empty());

        let unpacked = LxMessage::unpack(&messages[0]);
        assert!(unpacked.is_ok());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_offer_request_checked_no_identity() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);
        let resp = node.offer_request_checked([0xDD; 16], false, false, true, true, &[]);
        assert_eq!(resp, OfferResponse::ErrorNoIdentity);
    }

    #[test]
    fn test_offer_request_checked_throttled() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);
        let resp = node.offer_request_checked([0xDD; 16], true, true, true, true, &[]);
        assert_eq!(resp, OfferResponse::ErrorThrottled);
    }

    #[test]
    fn test_offer_request_checked_no_access() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);
        let resp = node.offer_request_checked([0xDD; 16], true, false, false, true, &[]);
        assert_eq!(resp, OfferResponse::ErrorNoAccess);
    }

    #[test]
    fn test_offer_request_checked_invalid_key() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);
        let resp = node.offer_request_checked([0xDD; 16], true, false, true, false, &[]);
        assert_eq!(resp, OfferResponse::ErrorInvalidKey);
    }

    #[test]
    fn test_offer_request_checked_have_all() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);
        let msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "content");
        let tid = msg.transient_id.unwrap();
        node.accept_message(&msg);

        let resp = node.offer_request_checked([0xDD; 16], true, false, true, true, &[tid]);
        assert_eq!(resp, OfferResponse::HaveAll);
    }

    #[test]
    fn test_offer_request_checked_want_all() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);

        let resp = node.offer_request_checked(
            [0xDD; 16],
            true,
            false,
            true,
            true,
            &[tid(0x11), tid(0x22)],
        );
        assert_eq!(resp, OfferResponse::WantAll);
    }

    #[test]
    fn test_offer_request_checked_want_some() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);
        let msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "content");
        let stored_tid = msg.transient_id.unwrap();
        node.accept_message(&msg);

        let resp = node.offer_request_checked(
            [0xDD; 16],
            true,
            false,
            true,
            true,
            &[stored_tid, tid(0x99)],
        );
        match resp {
            OfferResponse::WantSome(ids) => {
                assert_eq!(ids.len(), 1);
                assert_eq!(ids[0], id(0x99));
            }
            _ => panic!("expected WantSome"),
        }
    }

    #[test]
    fn test_encode_offer_response_roundtrip() {
        let encoded = PropagationNode::encode_offer_response(&OfferResponse::WantAll);
        let parsed = OfferResponse::from_msgpack(&encoded);
        assert_eq!(parsed, OfferResponse::WantAll);

        let encoded = PropagationNode::encode_offer_response(&OfferResponse::HaveAll);
        let parsed = OfferResponse::from_msgpack(&encoded);
        assert_eq!(parsed, OfferResponse::HaveAll);

        let encoded = PropagationNode::encode_offer_response(&OfferResponse::ErrorNoIdentity);
        let parsed = OfferResponse::from_msgpack(&encoded);
        assert_eq!(parsed, OfferResponse::ErrorNoIdentity);

        let encoded = PropagationNode::encode_offer_response(&OfferResponse::ErrorThrottled);
        let parsed = OfferResponse::from_msgpack(&encoded);
        assert_eq!(parsed, OfferResponse::ErrorThrottled);

        let ids = vec![id(0xAA), id(0xBB)];
        let encoded = PropagationNode::encode_offer_response(&OfferResponse::WantSome(ids.clone()));
        let parsed = OfferResponse::from_msgpack(&encoded);
        match parsed {
            OfferResponse::WantSome(parsed_ids) => {
                assert_eq!(parsed_ids, ids);
            }
            _ => panic!("expected WantSome"),
        }
    }

    #[test]
    fn test_handle_offer_request_valid() {
        let cost = 8.0;
        let local_identity = [0xAA; 16];
        let remote_identity = [0xBB; 16];
        let config = PropagationNodeConfig {
            peering_cost: cost,
            ..Default::default()
        };
        let mut node = PropagationNode::new(config, [0xCC; 16]);
        let key = peering_key(&local_identity, &remote_identity, cost);

        use rmpv::Value;
        let offer = Value::Array(vec![
            Value::Binary(key.to_vec()),
            Value::Array(vec![Value::Binary(id(0x11)), Value::Binary(id(0x22))]),
        ]);
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, &offer).unwrap();

        let response_bytes = node.handle_offer_request(
            &buf,
            offer_ctx(
                [0xDD; 16],
                true,
                false,
                true,
                Some(&local_identity),
                Some(&remote_identity),
            ),
        );
        let response = OfferResponse::from_msgpack(&response_bytes);
        assert_eq!(response, OfferResponse::WantAll);
    }

    #[test]
    fn test_handle_offer_request_rejects_empty_peering_key_when_cost_required() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);
        let local_identity = [0xAA; 16];
        let remote_identity = [0xBB; 16];

        use rmpv::Value;
        let offer = Value::Array(vec![
            Value::Binary(vec![]),
            Value::Array(vec![Value::Binary(id(0x11))]),
        ]);
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, &offer).unwrap();

        let response_bytes = node.handle_offer_request(
            &buf,
            offer_ctx(
                [0xDD; 16],
                true,
                false,
                true,
                Some(&local_identity),
                Some(&remote_identity),
            ),
        );
        let response = OfferResponse::from_msgpack(&response_bytes);
        assert_eq!(response, OfferResponse::ErrorInvalidKey);
    }

    #[test]
    fn test_handle_offer_request_rejects_wrong_peering_identity_order() {
        let cost = 8.0;
        let local_identity = [0xAA; 16];
        let remote_identity = [0xBB; 16];
        let config = PropagationNodeConfig {
            peering_cost: cost,
            ..Default::default()
        };
        let mut node = PropagationNode::new(config, [0xCC; 16]);
        let expected_material = [local_identity.as_slice(), remote_identity.as_slice()].concat();
        let key = loop {
            let candidate = peering_key(&remote_identity, &local_identity, cost);
            if !crate::stamper::validate_peering_key(&expected_material, &candidate, cost) {
                break candidate;
            }
        };

        use rmpv::Value;
        let offer = Value::Array(vec![
            Value::Binary(key.to_vec()),
            Value::Array(vec![Value::Binary(id(0x11))]),
        ]);
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, &offer).unwrap();

        let response_bytes = node.handle_offer_request(
            &buf,
            offer_ctx(
                [0xDD; 16],
                true,
                false,
                true,
                Some(&local_identity),
                Some(&remote_identity),
            ),
        );
        let response = OfferResponse::from_msgpack(&response_bytes);
        assert_eq!(response, OfferResponse::ErrorInvalidKey);
    }

    #[test]
    fn test_handle_offer_request_no_identity() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);

        use rmpv::Value;
        let offer = Value::Array(vec![Value::Binary(vec![]), Value::Array(vec![])]);
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, &offer).unwrap();

        let response_bytes =
            node.handle_offer_request(&buf, offer_ctx([0xBB; 16], false, false, true, None, None));
        let response = OfferResponse::from_msgpack(&response_bytes);
        assert_eq!(response, OfferResponse::ErrorNoIdentity);
    }

    #[test]
    fn test_handle_offer_request_invalid_data() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);

        let response_bytes = node.handle_offer_request(
            &[0xFF, 0xFF],
            offer_ctx([0xBB; 16], true, false, true, None, None),
        );
        let response = OfferResponse::from_msgpack(&response_bytes);
        assert_eq!(response, OfferResponse::ErrorInvalidData);
    }

    #[test]
    fn test_decode_offer_request_valid() {
        use rmpv::Value;
        let offer = Value::Array(vec![
            Value::Binary(vec![0xAA; 32]),
            Value::Array(vec![Value::Binary(id(0x11)), Value::Binary(id(0x22))]),
        ]);
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, &offer).unwrap();

        let result = PropagationNode::decode_offer_request(&buf);
        assert!(result.is_some());
        let (key, ids) = result.unwrap();
        assert_eq!(key, vec![0xAA; 32]);
        assert_eq!(ids.len(), 2);
        assert_eq!(ids[0], tid(0x11));
        assert_eq!(ids[1], tid(0x22));
    }

    #[test]
    fn test_decode_offer_request_filters_bad_ids() {
        use rmpv::Value;
        let offer = Value::Array(vec![
            Value::Binary(vec![]),
            Value::Array(vec![
                Value::Binary(vec![0x11; 16]),
                Value::Binary(vec![0x22; 8]),
                Value::Binary(id(0x33)),
            ]),
        ]);
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, &offer).unwrap();

        let (_, ids) = PropagationNode::decode_offer_request(&buf).unwrap();
        assert_eq!(ids.len(), 1);
        assert_eq!(ids[0], tid(0x33));
    }

    #[test]
    fn test_handle_get_request_list_phase() {
        let dir = std::env::temp_dir().join("lxmf_test_get_list");
        let _ = std::fs::remove_dir_all(&dir);

        let mut node = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();

        let msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "get list content");
        node.accept_message(&msg);

        use rmpv::Value;
        let request = Value::Array(vec![Value::Nil, Value::Nil]);
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, &request).unwrap();

        let response_bytes = node.handle_get_request(&buf, &[0xBB; 16]).into_response();
        let response: rmpv::Value = rmpv::decode::read_value(&mut &response_bytes[..]).unwrap();
        let arr = response.as_array().unwrap();
        assert_eq!(arr.len(), 1);
        assert_eq!(arr[0].as_slice().unwrap().len(), 32);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_handle_get_request_list_empty() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);

        use rmpv::Value;
        let request = Value::Array(vec![Value::Nil, Value::Nil]);
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, &request).unwrap();

        let response_bytes = node.handle_get_request(&buf, &[0xBB; 16]).into_response();
        let response: rmpv::Value = rmpv::decode::read_value(&mut &response_bytes[..]).unwrap();
        let arr = response.as_array().unwrap();
        assert!(arr.is_empty());
    }

    #[test]
    fn test_accept_propagated_blob_and_get_with_full_hash_id() {
        let dir = std::env::temp_dir().join("lxmf_test_propagated_blob_get");
        let _ = std::fs::remove_dir_all(&dir);

        let mut node = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();

        let mut lxmf_data = vec![0xBB; 16];
        lxmf_data.extend_from_slice(&[0xCC; 128]);
        assert!(node.accept_propagated_blob(&lxmf_data, 0.0));

        let full_id = rns_crypto::sha::full_hash(&lxmf_data);
        use rmpv::Value;
        let list_request = Value::Array(vec![Value::Nil, Value::Nil]);
        let mut list_buf = Vec::new();
        rmpv::encode::write_value(&mut list_buf, &list_request).unwrap();
        let list_response = node
            .handle_get_request(&list_buf, &[0xBB; 16])
            .into_response();
        let list_value: Value = rmpv::decode::read_value(&mut &list_response[..]).unwrap();
        assert_eq!(list_value.as_array().unwrap().len(), 1);

        let get_request = Value::Array(vec![
            Value::Array(vec![Value::Binary(full_id.to_vec())]),
            Value::Array(vec![]),
        ]);
        let mut get_buf = Vec::new();
        rmpv::encode::write_value(&mut get_buf, &get_request).unwrap();
        let get_response = node
            .handle_get_request(&get_buf, &[0xBB; 16])
            .into_response();
        let get_value: Value = rmpv::decode::read_value(&mut &get_response[..]).unwrap();
        let messages = get_value.as_array().unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].as_slice().unwrap(), lxmf_data.as_slice());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_stamped_propagated_blob_strips_only_for_client_download() {
        let dir = std::env::temp_dir().join("lxmf_test_stamped_blob_get");
        let _ = std::fs::remove_dir_all(&dir);

        let mut node = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();

        let mut lxmf_data = vec![0xBB; 16];
        lxmf_data.extend_from_slice(&[0xCC; 128]);
        let stamp = [0x5A; 32];
        let full_id = rns_crypto::sha::full_hash(&lxmf_data);

        assert!(node.accept_stamped_propagated_blob(&lxmf_data, &stamp, 0.0));

        let peer_results = node.message_get_request(&[full_id]);
        assert_eq!(peer_results.len(), 1);
        let mut expected_stamped = lxmf_data.clone();
        expected_stamped.extend_from_slice(&stamp);
        assert_eq!(peer_results[0].1, expected_stamped);

        use rmpv::Value;
        let get_request = Value::Array(vec![
            Value::Array(vec![Value::Binary(full_id.to_vec())]),
            Value::Array(vec![]),
        ]);
        let mut get_buf = Vec::new();
        rmpv::encode::write_value(&mut get_buf, &get_request).unwrap();
        let get_response = node
            .handle_get_request(&get_buf, &[0xBB; 16])
            .into_response();
        let get_value: Value = rmpv::decode::read_value(&mut &get_response[..]).unwrap();
        let messages = get_value.as_array().unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].as_slice().unwrap(), lxmf_data.as_slice());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_reloaded_stamped_blob_strips_for_client_download() {
        let dir = std::env::temp_dir().join("lxmf_test_stamped_blob_reload_get");
        let _ = std::fs::remove_dir_all(&dir);

        let mut lxmf_data = vec![0xBB; 16];
        lxmf_data.extend_from_slice(&[0xCC; 128]);
        let stamp = [0x5A; 32];
        let full_id = rns_crypto::sha::full_hash(&lxmf_data);

        {
            let mut node = PropagationNode::with_storage(
                PropagationNodeConfig::default(),
                [0xAA; 16],
                dir.clone(),
            )
            .unwrap();
            assert!(node.accept_stamped_propagated_blob(&lxmf_data, &stamp, 0.0));
        }

        let mut reloaded = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();

        use rmpv::Value;
        let get_request = Value::Array(vec![
            Value::Array(vec![Value::Binary(full_id.to_vec())]),
            Value::Array(vec![]),
        ]);
        let mut get_buf = Vec::new();
        rmpv::encode::write_value(&mut get_buf, &get_request).unwrap();
        let get_response = reloaded
            .handle_get_request(&get_buf, &[0xBB; 16])
            .into_response();
        let get_value: Value = rmpv::decode::read_value(&mut &get_response[..]).unwrap();
        let messages = get_value.as_array().unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].as_slice().unwrap(), lxmf_data.as_slice());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_accept_propagated_blob_enforces_min_stamp_cost() {
        let config = PropagationNodeConfig {
            min_stamp_cost: 8.0,
            ..Default::default()
        };
        let mut node = PropagationNode::new(config, [0xAA; 16]);

        let mut lxmf_data = vec![0xBB; 16];
        lxmf_data.extend_from_slice(&[0xCC; 128]);

        assert!(!node.accept_propagated_blob(&lxmf_data, 7.0));
        assert_eq!(node.message_count(), 0);

        assert!(node.accept_propagated_blob(&lxmf_data, 8.0));
        assert_eq!(node.message_count(), 1);
    }

    #[test]
    fn test_opaque_propagated_blob_reload_preserves_destination() {
        let dir = std::env::temp_dir().join("lxmf_test_propagated_blob_reload");
        let _ = std::fs::remove_dir_all(&dir);

        let mut node = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();

        let mut lxmf_data = vec![0xBB; 16];
        lxmf_data.extend_from_slice(&[0xCC; 128]);
        assert!(node.accept_propagated_blob(&lxmf_data, 0.0));
        drop(node);

        let mut reloaded = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();

        use rmpv::Value;
        let list_request = Value::Array(vec![Value::Nil, Value::Nil]);
        let mut list_buf = Vec::new();
        rmpv::encode::write_value(&mut list_buf, &list_request).unwrap();
        let response = reloaded
            .handle_get_request(&list_buf, &[0xBB; 16])
            .into_response();
        let value: Value = rmpv::decode::read_value(&mut &response[..]).unwrap();
        assert_eq!(value.as_array().unwrap().len(), 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_handle_get_request_purge_phase() {
        let dir = std::env::temp_dir().join("lxmf_test_get_purge");
        let _ = std::fs::remove_dir_all(&dir);

        let mut node = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();

        let msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "purge content");
        let tid = msg.transient_id.unwrap();
        node.accept_message(&msg);
        assert_eq!(node.message_count(), 1);

        use rmpv::Value;
        let request = Value::Array(vec![
            Value::Nil,
            Value::Array(vec![Value::Binary(tid.to_vec())]),
        ]);
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, &request).unwrap();

        let _response_bytes = node.handle_get_request(&buf, &[0xBB; 16]).into_response();
        assert_eq!(node.message_count(), 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_handle_get_request_get_phase() {
        let dir = std::env::temp_dir().join("lxmf_test_get_data");
        let _ = std::fs::remove_dir_all(&dir);

        let mut node = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();

        let msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "get data content");
        let tid = msg.transient_id.unwrap();
        node.accept_message(&msg);

        use rmpv::Value;
        let request = Value::Array(vec![
            Value::Array(vec![Value::Binary(tid.to_vec())]),
            Value::Array(vec![]),
        ]);
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, &request).unwrap();

        let response_bytes = node.handle_get_request(&buf, &[0xBB; 16]).into_response();
        let response: rmpv::Value = rmpv::decode::read_value(&mut &response_bytes[..]).unwrap();
        let arr = response.as_array().unwrap();
        assert_eq!(arr.len(), 1);
        assert!(!arr[0].as_slice().unwrap().is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// T2-8b: phase 2 must come back as a read plan (file I/O deferred until
    /// after the node lock is released); phases 1/3 answer immediately.
    #[test]
    fn test_get_request_phase2_returns_serve_plan() {
        use rmpv::Value;

        let dir = std::env::temp_dir().join("lxmf_test_get_serve_plan");
        let _ = std::fs::remove_dir_all(&dir);
        let mut node = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();

        let mut blob = vec![0xBB; 16];
        blob.extend_from_slice(&[0x11; 64]);
        assert!(node.accept_propagated_blob(&blob, 0.0));
        let tid = rns_crypto::sha::full_hash(&blob);

        let list_req = crate::encode_value(&Value::Array(vec![Value::Nil, Value::Nil]));
        assert!(matches!(
            node.handle_get_request(&list_req, &[0xBB; 16]),
            GetRequestAction::Respond(_)
        ));

        let purge_req = crate::encode_value(&Value::Array(vec![
            Value::Nil,
            Value::Array(vec![Value::Binary(vec![0xEE; 32])]),
        ]));
        assert!(matches!(
            node.handle_get_request(&purge_req, &[0xBB; 16]),
            GetRequestAction::Respond(_)
        ));

        let get_req = crate::encode_value(&Value::Array(vec![
            Value::Array(vec![Value::Binary(tid.to_vec())]),
            Value::Array(vec![]),
        ]));
        let action = node.handle_get_request(&get_req, &[0xBB; 16]);
        let GetRequestAction::ServeFiles(plan) = action else {
            panic!("phase 2 must return a serve plan");
        };
        // Reads resolve after the node borrow ends (embedder drops the lock).
        drop(node);
        let response: Value = rmpv::decode::read_value(&mut &plan.serve()[..]).unwrap();
        let messages = response.as_array().unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].as_slice().unwrap(), blob.as_slice());

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// T2-8b parity: haves are purged before wants resolve (Python
    /// LXMRouter.py:1451-1462) — an ID in both is purged, not served.
    #[test]
    fn test_get_phase_purges_haves_before_serving_wants() {
        use rmpv::Value;

        let dir = std::env::temp_dir().join("lxmf_test_get_purge_first");
        let _ = std::fs::remove_dir_all(&dir);
        let mut node = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();

        let mut blob = vec![0xBB; 16];
        blob.extend_from_slice(&[0x22; 48]);
        assert!(node.accept_propagated_blob(&blob, 0.0));
        let tid = rns_crypto::sha::full_hash(&blob);

        let req = crate::encode_value(&Value::Array(vec![
            Value::Array(vec![Value::Binary(tid.to_vec())]),
            Value::Array(vec![Value::Binary(tid.to_vec())]),
        ]));
        let response_bytes = node.handle_get_request(&req, &[0xBB; 16]).into_response();
        let response: Value = rmpv::decode::read_value(&mut &response_bytes[..]).unwrap();
        assert!(
            response.as_array().unwrap().is_empty(),
            "ID in both wants and haves must be purged, not served"
        );
        assert_eq!(node.message_count(), 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// T2-8b parity: transfer limit is kB ×1000 with 24-byte base and 16-byte
    /// per-message overhead, and over-limit entries are skipped rather than
    /// aborting the serve loop (Python LXMRouter.py:1471-1494).
    #[test]
    fn test_get_phase_transfer_limit_python_accounting() {
        use rmpv::Value;

        let dir = std::env::temp_dir().join("lxmf_test_get_limit_accounting");
        let _ = std::fs::remove_dir_all(&dir);
        let mut node = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();

        let make_blob = |fill: u8, total_len: usize| {
            let mut blob = vec![0xBB; 16];
            blob.extend(std::iter::repeat_n(fill, total_len - 16));
            blob
        };
        // Cumulative starts at 24, +16 per message: a (100 B) -> 140;
        // b (350 B) -> 506 > 500 so skipped (would pass a 1024-unit limit of
        // 512, pinning the ×1000 wire unit); c (50 B) -> 206, still served.
        let blob_a = make_blob(0x01, 100);
        let blob_b = make_blob(0x02, 350);
        let blob_c = make_blob(0x03, 50);
        for blob in [&blob_a, &blob_b, &blob_c] {
            assert!(node.accept_propagated_blob(blob, 0.0));
        }

        let wants: Vec<Value> = [&blob_a, &blob_b, &blob_c]
            .iter()
            .map(|blob| Value::Binary(rns_crypto::sha::full_hash(blob).to_vec()))
            .collect();
        let req = crate::encode_value(&Value::Array(vec![
            Value::Array(wants),
            Value::Array(vec![]),
            Value::F64(0.5),
        ]));

        let response_bytes = node.handle_get_request(&req, &[0xBB; 16]).into_response();
        let response: Value = rmpv::decode::read_value(&mut &response_bytes[..]).unwrap();
        let messages = response.as_array().unwrap();
        assert_eq!(messages.len(), 2, "b is skipped, a and c are served");
        assert_eq!(messages[0].as_slice().unwrap(), blob_a.as_slice());
        assert_eq!(messages[1].as_slice().unwrap(), blob_c.as_slice());

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// T2-8b parity: phase-1 listing is sorted smallest message first
    /// (Python LXMRouter.py:1437-1444).
    #[test]
    fn test_get_list_phase_sorted_smallest_first() {
        use rmpv::Value;

        let dir = std::env::temp_dir().join("lxmf_test_get_list_sorted");
        let _ = std::fs::remove_dir_all(&dir);
        let mut node = PropagationNode::with_storage(
            PropagationNodeConfig::default(),
            [0xAA; 16],
            dir.clone(),
        )
        .unwrap();

        let make_blob = |fill: u8, total_len: usize| {
            let mut blob = vec![0xBB; 16];
            blob.extend(std::iter::repeat_n(fill, total_len - 16));
            blob
        };
        let blob_large = make_blob(0x04, 300);
        let blob_small = make_blob(0x05, 100);
        let blob_mid = make_blob(0x06, 200);
        for blob in [&blob_large, &blob_small, &blob_mid] {
            assert!(node.accept_propagated_blob(blob, 0.0));
        }

        let list_req = crate::encode_value(&Value::Array(vec![Value::Nil, Value::Nil]));
        let response_bytes = node
            .handle_get_request(&list_req, &[0xBB; 16])
            .into_response();
        let response: Value = rmpv::decode::read_value(&mut &response_bytes[..]).unwrap();
        let ids: Vec<Vec<u8>> = response
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_slice().unwrap().to_vec())
            .collect();
        let expected: Vec<Vec<u8>> = [&blob_small, &blob_mid, &blob_large]
            .iter()
            .map(|blob| rns_crypto::sha::full_hash(blob).to_vec())
            .collect();
        assert_eq!(ids, expected);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_stamp_cost_validation_rejects_unstamped() {
        let config = PropagationNodeConfig {
            min_stamp_cost: 8.0,
            ..Default::default()
        };
        let mut node = PropagationNode::new(config, [0xAA; 16]);
        let msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "unstamped");

        assert!(!node.accept_message(&msg));
        assert_eq!(node.message_count(), 0);
    }

    #[test]
    fn test_stamp_cost_zero_accepts_all() {
        let config = PropagationNodeConfig {
            min_stamp_cost: 0.0,
            ..Default::default()
        };
        let mut node = PropagationNode::new(config, [0xAA; 16]);
        let msg = make_signed_message([0xBB; 16], [0xCC; 16], "Test", "no_cost");

        assert!(node.accept_message(&msg));
        assert_eq!(node.message_count(), 1);
    }

    #[test]
    fn test_create_offer_with_stamp_filter() {
        let mut node = PropagationNode::new(PropagationNodeConfig::default(), [0xAA; 16]);

        let entry1 = crate::propagation::PropagationEntry {
            transient_id: tid(0x01),
            message_hash: [0x11; 32],
            destination_hash: [0xCC; 16],
            stored_at: 1000.0,
            stamp_value: 20.0,
            size: 100,
            collected: false,
            stamped: false,
        };
        let entry2 = crate::propagation::PropagationEntry {
            transient_id: tid(0x02),
            message_hash: [0x22; 32],
            destination_hash: [0xCC; 16],
            stored_at: 1000.0,
            stamp_value: 5.0,
            size: 100,
            collected: false,
            stamped: false,
        };
        node.store.insert(entry1);
        node.store.insert(entry2);

        let all = node.create_offer([0xFF; 16], None);
        assert_eq!(all.len(), 2);

        let filtered = node.create_offer([0xFF; 16], Some(10.0));
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0], tid(0x01));

        let all2 = node.create_offer([0xFF; 16], Some(0.0));
        assert_eq!(all2.len(), 2);
    }
}
