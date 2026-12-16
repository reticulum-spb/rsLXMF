//! Fixed vectors from LXMF 1.3.2 specs/work/vectors/lxmf.json (5eb0b73).
use lxmf_core::{constants::DeliveryMethod, handlers::*, message::LxMessage, stamper::*};
use rns_crypto::ed25519::Ed25519PublicKey;

#[test]
fn signed_python_frames() {
    let key = Ed25519PublicKey::from_bytes(
        &hex::decode("29acbae141bccaf0b22e1a94d34d0bc7361e526d0bfe12c89794bc9322966dd7")
            .unwrap()
            .try_into()
            .unwrap(),
    )
    .unwrap();
    for (wire, mid, valid) in [
        (
            "cf0b2a4a8d2a0b6978b71290da7cc80efae321c442e3c9bdcd7a3e79d850e03ce166905010593fd2433064d51e0b89d1e327cbe4a2ecda0d90ec5f75e204c7f0a59ad4a1dc86cbfb74ca25e9a0fcd9c96319f775aca0d58acd642be2c220b20494cb41d954fc40100000c402d0afc40568656c6c6f820f02cd0101c40200ff",
            "5ebdbdaacf32556a138b7abfab6f3014122ed4fa9f96176e585fb582139b3973",
            true,
        ),
        (
            "cf0b2a4a8d2a0b6978b71290da7cc80efae321c442e3c9bdcd7a3e79d850e03cd947ea9ec034633304965715f3121ec10236f7163a7f2395adac06840c21b8a4850d58ac5f9e5f1f5ccfe2ceb0777bcf055696da0b57f37bbac8e22e1f7a610994cb41d954fc40100000c402d0afc5000568656c6c6f820f02cd0101c40200ff",
            "fb267e128c4f9fd1ce39085fdbaab0e5492036618adb122c980c1f979884b67c",
            true,
        ),
        (
            "cf0b2a4a8d2a0b6978b71290da7cc80efae321c442e3c9bdcd7a3e79d850e03cd947ea9ec034633304965715f3121ec10236f7163a7f2395adac06840c21b8a4850d58ac5f9e5f1f5ccfe2ceb0777bcf055696da0b57f37bbac8e22e1f7a610995cb41d954fc40100000c402d0afc5000568656c6c6f820f02cd0101c40200ffc4200000000000000000000000000000000000000000000000000000000000000000",
            "5ebdbdaacf32556a138b7abfab6f3014122ed4fa9f96176e585fb582139b3973",
            false,
        ),
        (
            "cf0b2a4a8d2a0b6978b71290da7cc80efae321c442e3c9bdcd7a3e79d850e03cf69429c4cb77ec4dd40bfdfc918b912db007e990b05640c7e88da0ceb198eebc60a8397600c8c483a4de7e7fbdccafc5358faafad791e82776b7059aba8f280a95cb41d954fc40100000c400c40474657374810c92cb41d95550a0100000c410000102030405060708090a0b0c0d0e0fc4200000000000000000000000000000000000000000000000000000000000000002",
            "a5721d761a5417c11d11876590212e06c69128579c8944143d9c90fc2f2bb8aa",
            true,
        ),
    ] {
        let bytes = hex::decode(wire).unwrap();
        let mut msg = LxMessage::unpack(&bytes).unwrap();
        assert_eq!(hex::encode(msg.message_id.unwrap()), mid);
        assert_eq!(msg.verify(&key), valid);
        assert_eq!(msg.pack().unwrap(), bytes);
        assert!(msg.get_field(1).is_none());
    }
}

#[test]
fn python_stamps_and_legacy_fallback() {
    let mut msg=LxMessage::unpack(&hex::decode("cf0b2a4a8d2a0b6978b71290da7cc80efae321c442e3c9bdcd7a3e79d850e03cf69429c4cb77ec4dd40bfdfc918b912db007e990b05640c7e88da0ceb198eebc60a8397600c8c483a4de7e7fbdccafc5358faafad791e82776b7059aba8f280a95cb41d954fc40100000c400c40474657374810c92cb41d95550a0100000c410000102030405060708090a0b0c0d0e0fc4200000000000000000000000000000000000000000000000000000000000000002").unwrap()).unwrap();
    for (nonce, value) in [
        (2, Some(4.70703125)),
        (0x47, Some(6.44921875)),
        (0x46, None),
    ] {
        msg.stamp.as_mut().unwrap()[31] = nonce;
        assert_eq!(msg.validate_stamp_with_tickets(4.25, None), value.is_some());
        assert_eq!(msg.stamp_value, value);
    }
    let peer =
        hex::decode("069092a03c194639207219dd05f9c840aca31af0441d81dbec71e82da0b4b5f5").unwrap();
    for nonce in [7, 0x35] {
        let mut key = [0; 32];
        key[31] = nonce;
        assert!(validate_peering_key(&peer, &key, 4.25));
    }
    let mut entry=hex::decode("cf0b2a4a8d2a0b6978b71290da7cc80e493e82fc74464a59268817623d2053c5eb8e2cc4a988b4fee179ec6b010d531da0a1a2a3a4a5a6a7a8a9aaabacadaeaf61b87b4a206ada3e590ba3ca9bc628ff744efd62679833193aad5cea78c693012f182f37935c2af1df3fbc2d1cab0ba0eb59a8cba8ccf3755d824a5d9009836cc049a13fd0f73f34fb52d9b8f56614b84d0b14960353597a4cadcaebbdc1f7fc8350471434ad1fb913394b21796c96c84dfa689d2b3b9044be428ef99cd75da40c18fb7766182952ddc440a9b54021cb0000000000000000000000000000000000000000000000000000000000000037").unwrap();
    for (nonce, cost, value) in [
        (0x37u16, 4.25, 4.296875),
        (0x0f, 4.25, 4.640625),
        (0x3158, 13.0, 13.06640625),
    ] {
        let n = entry.len();
        entry[n - 2..].copy_from_slice(&nonce.to_be_bytes());
        assert_eq!(validate_pn_stamp(&entry, cost).unwrap().2, value);
    }
}

#[test]
fn python_announces() {
    assert_eq!(
        hex::encode(get_announce_app_data(Some("Узел"), Some(4.25))),
        "94c408d0a3d0b7d0b5d0bb059100cb4011000000000000"
    );
    assert_eq!(
        parse_announce_app_data(b" Legacy "),
        Some((Some("Legacy".into()), None))
    );
    for (wire, cost) in [
        (
            "97c2ce6553f100c3cd0100cd28009317031883ccfea46c786d6400a5312e332e3201c402504e",
            23.0,
        ),
        (
            "98c2ce6553f100c3cd0100cd28009317031883ccfea46c786d6400a5312e332e3201c402504e93cb4036800000000000cb4008000000000000cb4037333333333333",
            22.5,
        ),
    ] {
        let pn = parse_pn_announce_data(&hex::decode(wire).unwrap()).unwrap();
        assert_eq!(pn.stamp_cost, cost);
        assert_eq!(pn.metadata[&254], b"lxmd");
    }
}

#[test]
fn opportunistic_boundary_includes_stamp() {
    for (length, stamp, expected) in [
        (287, None, DeliveryMethod::Opportunistic),
        (288, None, DeliveryMethod::Direct),
        (287, Some(vec![0; 32]), DeliveryMethod::Direct),
    ] {
        let mut msg = LxMessage::new(
            [1; 16],
            [2; 16],
            "",
            &"x".repeat(length),
            DeliveryMethod::Opportunistic,
        );
        msg.stamp = stamp;
        msg.select_delivery_method();
        assert_eq!(msg.method, expected);
    }
}

/// Supply the reference checkout and its RNS dependency on PYTHONPATH.
#[test]
#[ignore = "requires Python LXMF 1.3.2 and Reticulum 1.6.2"]
fn python_accepts_rust_message_and_announces() {
    use rns_crypto::ed25519::Ed25519PrivateKey;
    let key = Ed25519PrivateKey::from_bytes(&std::array::from_fn(|i| i as u8 + 32));
    let src = hex::decode("fae321c442e3c9bdcd7a3e79d850e03c")
        .unwrap()
        .try_into()
        .unwrap();
    let mut msg = LxMessage::new([1; 16], src, "Test", "Привет", DeliveryMethod::Direct);
    msg.sign(&key).unwrap();
    msg.stamp_cost = Some(4.25);
    msg.get_stamp().unwrap();
    let pn = PropagationNodeAnnounceData::new(true, 256, 10240, 22.5, 3.0, 23.2);
    let status=std::process::Command::new("python3").arg("-c").arg(r#"
import sys, LXMF, RNS
from LXMF.LXMF import pn_announce_data_is_valid, pn_stamp_cost_from_app_data, stamp_cost_from_app_data
from unittest.mock import patch
wire, delivery, pn, mid = map(bytes.fromhex,sys.argv[1:])
assert LXMF.__version__ == '1.3.2' and RNS.__version__ == '1.6.2'
identity=RNS.Identity(create_keys=False)
identity.load_private_key(bytes(range(64)))
with patch.object(RNS.Identity, 'recall', side_effect=lambda h, **kw: identity if h==wire[16:32] else None), patch.object(RNS.Transport,'register_destination'), patch.object(RNS.Reticulum,'get_instance') as instance:
    instance.return_value.is_blackholed.return_value=False
    msg=LXMF.LXMessage.unpack_from_bytes(wire)
assert msg.signature_validated and msg.message_id == mid
assert stamp_cost_from_app_data(delivery)==4.25 and msg.validate_stamp(4.25)
assert pn_announce_data_is_valid(pn) and pn_stamp_cost_from_app_data(pn)==22.5
"#)
    .arg(hex::encode(msg.pack().unwrap())).arg(hex::encode(get_announce_app_data(Some("Test"),Some(4.25))))
    .arg(hex::encode(get_propagation_node_app_data(&pn))).arg(hex::encode(msg.message_id.unwrap())).status().unwrap();
    assert!(status.success());
}
