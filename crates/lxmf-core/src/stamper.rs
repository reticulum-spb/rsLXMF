//! LXMF 1.3.2 uses unexpanded material for new stamps. Receivers also
//! try the HKDF workblock used by earlier versions.

use rns_crypto::stamps::Work;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use rand::RngCore;
use rns_crypto::hkdf::hkdf_sha256;
use rns_crypto::sha::sha256;

/// Parsed propagation-node stamp parts: `(transient_id, lxm_data, value, stamp)`.
pub type PropagationStampParts = ([u8; 32], Vec<u8>, f64, [u8; 32]);

/// Matches Python `LXStamper.stamp_workblock(material, expand_rounds)`:
///
/// For each round n in 0..expand_rounds:
///   salt = SHA256(material + msgpack.packb(n))
///   workblock += HKDF(length=256, derive_from=material, salt=salt, context=None)
///
/// Zero rounds returns the material unchanged. Otherwise produces `expand_rounds * 256` bytes.
pub fn stamp_workblock(material: &[u8], expand_rounds: usize) -> Vec<u8> {
    if expand_rounds == 0 {
        return material.to_vec();
    }
    let mut workblock = Vec::with_capacity(expand_rounds * 256);

    for n in 0..expand_rounds {
        let n_packed = pack_msgpack_uint(n);

        let mut salt_input = Vec::with_capacity(material.len() + n_packed.len());
        salt_input.extend_from_slice(material);
        salt_input.extend_from_slice(&n_packed);
        let salt = sha256(&salt_input);

        let chunk = hkdf_sha256(256, material, Some(&salt), None)
            .expect("HKDF expand failed for stamp workblock");
        workblock.extend_from_slice(&chunk);
    }

    workblock
}

fn pack_msgpack_uint(n: usize) -> Vec<u8> {
    let value = rmpv::Value::Integer(rmpv::Integer::from(n as u64));
    crate::encode_value(&value)
}

fn fixed_cost(cost: f64) -> u16 {
    (cost.clamp(0.0, 100.0) * 256.0).round() as u16
}

pub fn quantize_cost(cost: f64) -> f64 {
    f64::from(fixed_cost(cost)) / 256.0
}

pub fn stamp_value(workblock: &[u8], stamp: &[u8; 32]) -> f64 {
    Work::new(&[workblock], 0).value(stamp)
}

pub fn stamp_valid(stamp: &[u8; 32], cost: f64, workblock: &[u8]) -> bool {
    cost.is_finite() && Work::new(&[workblock], fixed_cost(cost)).valid(stamp)
}

pub(crate) fn validated_value(
    material: &[u8],
    stamp: &[u8],
    cost: f64,
    legacy_rounds: usize,
) -> Option<f64> {
    if !cost.is_finite() {
        return None;
    }
    let check = |block: &[u8]| {
        let work = Work::new(&[block], fixed_cost(cost));
        work.valid(stamp).then(|| work.value(stamp))
    };
    check(material).or_else(|| check(&stamp_workblock(material, legacy_rounds)))
}

/// Give-up bound for stamp searches: 64× the expected `2^cost` work, so the
/// failure probability for an honest cost is ~e^-64 while a hostile cost can
/// no longer pin a thread forever. Costs ≥ 58 (cap would overflow u64) are
/// unsatisfiable on real hardware and fail immediately. Python has no cap and
/// blocks until success — deliberate divergence, see fix-registry.
pub fn stamp_iteration_cap(cost: u8) -> Option<u64> {
    if cost >= 58 {
        return None;
    }
    Some(64u64 << cost)
}

/// Single-threaded brute-force stamp search. Bounded by
/// [`stamp_iteration_cap`]; returns `None` when the cap is exhausted or the
/// cost is unsatisfiable.
pub fn generate_stamp(material: &[u8], cost: f64, expand_rounds: usize) -> Option<([u8; 32], f64)> {
    search(
        material,
        cost,
        expand_rounds,
        stamp_iteration_cap(cost.ceil() as u8)?,
        None,
    )
}

fn search(
    material: &[u8],
    cost: f64,
    rounds: usize,
    limit: u64,
    cancel: Option<&AtomicBool>,
) -> Option<([u8; 32], f64)> {
    if !cost.is_finite() || !(0.0..=100.0).contains(&cost) {
        return None;
    }
    if cost == 0.0 {
        return Some(([0; 32], 0.0));
    }
    let block = stamp_workblock(material, rounds);
    let work = Work::new(&[&block], fixed_cost(cost));
    let mut rng = rand::thread_rng();
    for _ in 0..limit {
        if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            return None;
        }
        let stamp = rand_bytes_from(&mut rng);
        if work.valid(&stamp) {
            return Some((stamp, work.value(&stamp)));
        }
    }
    None
}

pub fn generate_stamp_limited(
    material: &[u8],
    cost: f64,
    expand_rounds: usize,
    max_iterations: u64,
) -> Option<[u8; 32]> {
    search(material, cost, expand_rounds, max_iterations, None).map(|pair| pair.0)
}

pub fn validate_stamp(
    message_id: &[u8; 32],
    stamp: &[u8; 32],
    cost: f64,
    expand_rounds: usize,
) -> bool {
    if expand_rounds == 0 {
        validated_value(
            message_id,
            stamp,
            cost,
            crate::constants::STAMP_WORKBLOCK_EXPAND_ROUNDS_LEGACY,
        )
        .is_some()
    } else {
        stamp_valid(stamp, cost, &stamp_workblock(message_id, expand_rounds))
    }
}

pub fn validate_peering_key(peering_id: &[u8], peering_key: &[u8; 32], target_cost: f64) -> bool {
    validated_value(
        peering_id,
        peering_key,
        target_cost,
        crate::constants::STAMP_WORKBLOCK_EXPAND_ROUNDS_PEERING_LEGACY,
    )
    .is_some()
}

/// Python reference: LXStamper.py:53-65 (`validate_pn_stamp`).
///
/// `transient_data = lxm_data || stamp` where stamp is the last 32 bytes.
/// Uses `STAMP_WORKBLOCK_EXPAND_ROUNDS_PN` for workblock generation.
pub fn validate_pn_stamp(transient_data: &[u8], target_cost: f64) -> Option<PropagationStampParts> {
    let stamp_size = 32;
    let lxmf_overhead = crate::constants::LXMF_OVERHEAD;

    if transient_data.len() <= lxmf_overhead + stamp_size {
        return None;
    }

    let split = transient_data.len() - stamp_size;
    let lxm_data = &transient_data[..split];
    let stamp_bytes = &transient_data[split..];
    let mut stamp = [0u8; 32];
    stamp.copy_from_slice(stamp_bytes);

    let transient_id = rns_crypto::sha::full_hash(lxm_data);
    let value = validated_value(
        &transient_id,
        &stamp,
        target_cost,
        crate::constants::STAMP_WORKBLOCK_EXPAND_ROUNDS_PN_LEGACY,
    )?;
    Some((transient_id, lxm_data.to_vec(), value, stamp))
}

/// Cancellation handle for a deferred PoW task.
#[derive(Clone)]
pub struct DeferredStampHandle {
    cancel: Arc<AtomicBool>,
}

impl DeferredStampHandle {
    pub fn cancel(&self) {
        self.cancel.store(true, Ordering::Relaxed);
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel.load(Ordering::Relaxed)
    }
}

#[derive(Debug)]
pub enum DeferredStampResult {
    Success { stamp: [u8; 32], value: f64 },
    Cancelled,
    Failed,
}

/// Spawn a deferred stamp-generation task on a blocking worker.
///
/// Returns a cancellation handle and a oneshot receiver for the result.
#[tracing::instrument(
    level = "debug",
    name = "stamper.compute",
    skip_all,
    fields(
        msg_id = %hex::encode(&message_id[..8]),
        cost,
        expand_rounds,
    ),
)]
pub fn spawn_deferred_stamp(
    message_id: [u8; 32],
    cost: f64,
    expand_rounds: usize,
) -> (
    DeferredStampHandle,
    tokio::sync::oneshot::Receiver<DeferredStampResult>,
) {
    let handle = tokio::runtime::Handle::current();
    spawn_deferred_stamp_on(&handle, message_id, cost, expand_rounds)
}

/// Handle-explicit variant: callable from `spawn_blocking` threads (no
/// implicit runtime context) — the manager tick runs there.
pub fn spawn_deferred_stamp_on(
    runtime: &tokio::runtime::Handle,
    message_id: [u8; 32],
    cost: f64,
    expand_rounds: usize,
) -> (
    DeferredStampHandle,
    tokio::sync::oneshot::Receiver<DeferredStampResult>,
) {
    let cancel = Arc::new(AtomicBool::new(false));
    let (tx, rx) = tokio::sync::oneshot::channel();

    let cancel_flag = cancel.clone();
    runtime.spawn_blocking(move || {
        let result = stamp_iteration_cap(cost.ceil() as u8)
            .and_then(|limit| search(&message_id, cost, expand_rounds, limit, Some(&cancel_flag)))
            .map_or_else(
                || {
                    if cancel_flag.load(Ordering::Relaxed) {
                        DeferredStampResult::Cancelled
                    } else {
                        DeferredStampResult::Failed
                    }
                },
                |(stamp, value)| DeferredStampResult::Success { stamp, value },
            );
        let _ = tx.send(result);
    });

    (DeferredStampHandle { cancel }, rx)
}

pub(crate) fn rand_bytes() -> [u8; 32] {
    let mut rng = rand::thread_rng();
    rand_bytes_from(&mut rng)
}

fn rand_bytes_from(rng: &mut impl RngCore) -> [u8; 32] {
    let mut bytes = [0u8; 32];
    rng.fill_bytes(&mut bytes);
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constants::{
        STAMP_WORKBLOCK_EXPAND_ROUNDS, STAMP_WORKBLOCK_EXPAND_ROUNDS_LEGACY,
        STAMP_WORKBLOCK_EXPAND_ROUNDS_PN_LEGACY,
    };

    #[test]
    fn test_workblock_deterministic() {
        let id = sha256(b"test message id");
        let wb1 = stamp_workblock(&id, 10);
        let wb2 = stamp_workblock(&id, 10);
        assert_eq!(wb1, wb2);
        assert_eq!(wb1.len(), 10 * 256);
    }

    #[test]
    fn test_workblock_different_rounds() {
        let id = sha256(b"test");
        let wb1 = stamp_workblock(&id, 10);
        let wb2 = stamp_workblock(&id, 20);
        assert_ne!(wb1, wb2);
    }

    /// Workblock for the legacy message expand rounds matches the Python
    /// construction's size: 3000 rounds * 256 bytes.
    #[test]
    fn test_workblock_message_rounds_size() {
        let id = sha256(b"size check");
        let wb = stamp_workblock(&id, STAMP_WORKBLOCK_EXPAND_ROUNDS_LEGACY);
        assert_eq!(wb.len(), STAMP_WORKBLOCK_EXPAND_ROUNDS_LEGACY * 256);
    }

    #[test]
    fn unexpanded_material_is_used_by_default() {
        assert_eq!(
            stamp_workblock(b"test", STAMP_WORKBLOCK_EXPAND_ROUNDS),
            b"test"
        );
    }

    #[test]
    fn test_stamp_valid_cost_zero() {
        let stamp = [0u8; 32];
        let workblock = [0u8; 32];
        assert!(stamp_valid(&stamp, 0.0, &workblock));
    }

    #[test]
    fn test_generate_stamp_cost_zero() {
        let id = sha256(b"test");
        let (stamp, value) = generate_stamp(&id, 0.0, 20).unwrap();
        assert_eq!(stamp, [0u8; 32]);
        assert_eq!(value, 0.0);
    }

    /// T0-4: the stamp search is bounded — an unsatisfiable (hostile) cost
    /// returns `None` immediately instead of pinning the thread forever.
    #[test]
    fn test_generate_stamp_capped_for_hostile_cost() {
        assert_eq!(stamp_iteration_cap(1), Some(128));
        assert_eq!(stamp_iteration_cap(26), Some(64u64 << 26));
        assert!(stamp_iteration_cap(57).is_some());
        assert_eq!(stamp_iteration_cap(58), None);
        assert_eq!(stamp_iteration_cap(255), None);

        let id = sha256(b"hostile cost");
        // Cost 255 must fail fast (cap is None — no workblock spin at all).
        assert!(generate_stamp(&id, 255.0, 20).is_none());
        // Sane costs still succeed.
        assert!(generate_stamp(&id, 4.0, 20).is_some());
    }

    #[test]
    fn test_generate_and_validate_stamp() {
        let id = sha256(b"test message for stamping");
        let cost = 4.0;

        let stamp = generate_stamp_limited(&id, cost, STAMP_WORKBLOCK_EXPAND_ROUNDS, 1_000_000);
        assert!(stamp.is_some(), "should find a stamp with cost={cost}");

        let stamp = stamp.unwrap();
        assert!(validate_stamp(
            &id,
            &stamp,
            cost,
            STAMP_WORKBLOCK_EXPAND_ROUNDS
        ));
    }

    #[test]
    fn test_validate_wrong_stamp() {
        let id = sha256(b"test");
        let wrong_stamp = [0xFFu8; 32];
        assert!(!validate_stamp(&id, &wrong_stamp, 32.0, 20));
    }

    #[test]
    fn test_generate_stamp_limited_fails() {
        let id = sha256(b"test");
        let result = generate_stamp_limited(&id, 128.0, 20, 10);
        assert!(result.is_none());
    }

    #[test]
    fn test_stamp_value_consistency() {
        let id = sha256(b"consistency test");
        let cost = 4.0;
        if let Some(stamp) = generate_stamp_limited(&id, cost, 20, 1_000_000) {
            let workblock = stamp_workblock(&id, 20);
            let value = stamp_value(&workblock, &stamp);
            assert!(value >= cost);
            assert!(stamp_valid(&stamp, cost, &workblock));
        }
    }

    #[test]
    fn test_workblock_arbitrary_length_input() {
        let short_material = b"short";
        let wb = stamp_workblock(short_material, 5);
        assert_eq!(wb.len(), 5 * 256);

        let wb2 = stamp_workblock(short_material, 5);
        assert_eq!(wb, wb2);

        let wb3 = stamp_workblock(b"other", 5);
        assert_ne!(wb, wb3);
    }

    #[test]
    fn test_different_expand_round_constants() {
        let id = sha256(b"test expand rounds");
        let wb_pn = stamp_workblock(&id, STAMP_WORKBLOCK_EXPAND_ROUNDS_PN_LEGACY);
        let wb_peering = stamp_workblock(
            &id,
            crate::constants::STAMP_WORKBLOCK_EXPAND_ROUNDS_PEERING_LEGACY,
        );
        // Workblocks are prefix-stable per construction; only length differs.
        assert_eq!(wb_pn[..wb_peering.len()], wb_peering[..]);
        assert_eq!(wb_pn.len(), STAMP_WORKBLOCK_EXPAND_ROUNDS_PN_LEGACY * 256);
        assert_eq!(
            wb_peering.len(),
            crate::constants::STAMP_WORKBLOCK_EXPAND_ROUNDS_PEERING_LEGACY * 256
        );
    }

    /// The first 256-byte chunk of the workblock is identical regardless of
    /// total round count — Python builds it incrementally the same way.
    #[test]
    fn test_workblock_prefix_stability() {
        let id = sha256(b"prefix stability");
        let wb_small = stamp_workblock(&id, 2);
        let wb_large = stamp_workblock(&id, 5);
        assert_eq!(wb_small[..], wb_large[..2 * 256]);
    }

    #[test]
    fn test_deferred_stamp_handle_cancel() {
        let handle = DeferredStampHandle {
            cancel: Arc::new(AtomicBool::new(false)),
        };
        assert!(!handle.is_cancelled());
        handle.cancel();
        assert!(handle.is_cancelled());
    }

    /// End-to-end: a stamp worker running a high-cost PoW must observe the
    /// cancellation flag and report `DeferredStampResult::Cancelled`
    /// without panicking. This exercises the worker checkpoint rather than
    /// only the handle state.
    #[tokio::test]
    async fn test_deferred_stamp_cancelled_mid_computation() {
        // Cost 32 is intentionally high enough that the worker is still
        // looping when cancellation is requested.
        let id = sha256(b"mid-pow cancel");
        let (handle, rx) = spawn_deferred_stamp(id, 32.0, 10);

        // Allow the worker to enter its inner loop.
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        handle.cancel();

        let result = tokio::time::timeout(std::time::Duration::from_secs(3), rx)
            .await
            .expect("worker should report back within 3s of cancel")
            .expect("oneshot sender dropped");

        assert!(
            matches!(result, DeferredStampResult::Cancelled),
            "worker must report Cancelled after handle.cancel(), got {result:?}"
        );
    }

    /// Cost=0 is the degenerate case: no work to do, oneshot fires
    /// immediately with a zero stamp + value. Cancelling after the fact
    /// must not race or produce a spurious Cancelled result.
    #[tokio::test]
    async fn test_deferred_stamp_zero_cost_completes_before_cancel() {
        let id = sha256(b"zero cost");
        let (handle, rx) = spawn_deferred_stamp(id, 0.0, 10);

        let result = tokio::time::timeout(std::time::Duration::from_secs(3), rx)
            .await
            .expect("cost=0 returns immediately")
            .expect("oneshot sender dropped");

        assert!(
            matches!(result, DeferredStampResult::Success { value: 0.0, .. }),
            "cost=0 returns Success with zero value, got {result:?}"
        );
        // The handle remains usable after completion; cancel is a no-op here.
        handle.cancel();
        assert!(handle.is_cancelled());
    }

    #[test]
    fn test_workblock_peering_id_length() {
        let mut peering_id = Vec::with_capacity(32);
        peering_id.extend_from_slice(&[0xAA; 16]);
        peering_id.extend_from_slice(&[0xBB; 16]);
        let wb = stamp_workblock(
            &peering_id,
            crate::constants::STAMP_WORKBLOCK_EXPAND_ROUNDS_PEERING_LEGACY,
        );
        assert_eq!(
            wb.len(),
            crate::constants::STAMP_WORKBLOCK_EXPAND_ROUNDS_PEERING_LEGACY * 256
        );
    }

    #[test]
    fn test_validate_peering_key_cost_zero() {
        let peering_id = [0xAA; 32];
        let peering_key = [0xFF; 32];
        assert!(validate_peering_key(&peering_id, &peering_key, 0.0));
    }

    #[test]
    fn test_validate_peering_key_invalid() {
        let mut peering_id = Vec::with_capacity(32);
        peering_id.extend_from_slice(&[0xAA; 16]);
        peering_id.extend_from_slice(&[0xBB; 16]);
        let peering_key = [0xFF; 32];
        assert!(!validate_peering_key(&peering_id, &peering_key, 32.0));
    }

    #[test]
    fn test_validate_pn_stamp_too_short() {
        let short_data = vec![0u8; crate::constants::LXMF_OVERHEAD + 32];
        assert!(validate_pn_stamp(&short_data, 0.0).is_none());
    }

    #[test]
    fn test_validate_pn_stamp_extracts_parts() {
        let lxm_data = vec![0xAB; crate::constants::LXMF_OVERHEAD + 64];
        let stamp = [0u8; 32];

        let mut transient_data = lxm_data.clone();
        transient_data.extend_from_slice(&stamp);

        let result = validate_pn_stamp(&transient_data, 0.0);
        assert!(result.is_some());

        let (transient_id, extracted_lxm, value, extracted_stamp) = result.unwrap();
        assert_eq!(extracted_lxm, lxm_data);
        assert_eq!(extracted_stamp, stamp);
        assert_eq!(transient_id, rns_crypto::sha::full_hash(&lxm_data));
        let _ = value;
    }

    #[test]
    fn test_stamp_value_matches_direct_sha256_of_workblock_and_stamp() {
        let material = sha256(b"propagation transient id");
        let workblock = stamp_workblock(&material, STAMP_WORKBLOCK_EXPAND_ROUNDS_PN_LEGACY);
        let stamp = [0x5Au8; 32];

        let mut direct = Vec::with_capacity(workblock.len() + stamp.len());
        direct.extend_from_slice(&workblock);
        direct.extend_from_slice(&stamp);
        let direct_hash = sha256(&direct);

        assert_eq!(
            stamp_value(&workblock, &stamp).floor() as usize,
            direct_hash.iter().take_while(|&&b| b == 0).count() * 8
                + direct_hash
                    .iter()
                    .find(|&&b| b != 0)
                    .unwrap()
                    .leading_zeros() as usize
        );
    }

    #[test]
    fn test_validate_pn_stamp_high_cost_fails() {
        let lxm_data = vec![0xCD; crate::constants::LXMF_OVERHEAD + 100];
        let stamp = [0xFF; 32];

        let mut transient_data = lxm_data.clone();
        transient_data.extend_from_slice(&stamp);

        let result = validate_pn_stamp(&transient_data, 32.0);
        assert!(result.is_none());
    }
}
