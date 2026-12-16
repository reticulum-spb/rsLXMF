# LXMF 1.3.2 compatibility

**Verdict — needs-verification.** The checks below cover selected protocol paths.
The reference is Python LXMF 1.3.2 at `5eb0b73` with Reticulum 1.6.2 at
`aba86469`. Rust tests use the sibling rsReticulum checkout at `aee8e74`.
The original Python specification and its fixed vectors are unchanged.

## Changes for Rust callers

- Stamp costs, measured values and peering costs use `f64`. Use `Some(4.25)`
  or `Some(12.0)` in Rust. Integer YAML values and existing integer SQLite
  records remain readable. The wire threshold is quantized to 1/256 bit.
- Use `get_stamp_cost(&destination)` for the announced price of a 16-byte address.
  Both `get_outbound_lxm_stamp_cost(&mid)` and
  `get_outbound_lxm_propagation_stamp_cost(&mid)` use a 32-byte message ID.
  The former returns no work cost when sending with a ticket.
- `generate_ticket` issues a secret for incoming replies. `remember_ticket`
  stores a received secret for outgoing replies. Earlier SQLite databases did
  not record ticket direction. Existing rows are treated as outbound tickets.
  Reissue any previously granted inbound tickets.
- The daemon defaults to delivery cost 12 and a 1 kB delivery limit, matching
  Python `Utilities/lxmd.py`. Explicit YAML values override these defaults.
  The core router retains the Python library default of 1000 kB.
  See [configuration](CONFIG.md) for the node and peering defaults.

## Verification matrix

|ID and impact|Reference and earlier discrepancy|Regression evidence|
|---|---|---|
|01 blocker|LXStamper.py and RNS/Stamps.py use unexpanded material for new work. Expanded-only validation rejected current stamps. Integer prices lost fractional thresholds.|The Python vectors in `tests/python_132.rs` check message, PN and peering stamps including 3000, 1000 and 25 legacy rounds. The PN sample scores 4.296875 at cost 4.25.|
|02 blocker|LXMRouter.get_propagation_node_app_data includes implementation and version strings. Missing keys caused Python to reject Rust nodes. Announcements also lacked fractional prices.|Python validates the Rust PN announcement and reads its 22.5 target. Rust accepts seven and eight fields and reads the fractional delivery price.|
|03 major|LXMessage.unpack_from_bytes preserves the four-element payload for signature validation. Repacking for storage could drop extension fields. The opportunistic size estimate also exceeded the SINGLE limit.|The direct and nonminimal vectors check MID, Ed25519 and exact re-emission. The size test covers 287 and 288 bytes of content plus a stamped message.|
|04 major|LXMRouter.lxmf_delivery and Storage.remember_ticket distinguish issued and received secrets. A shared lookup could use a ticket in the wrong direction.|Router restart and storage contract tests cover expiry, replacement and direction. Daemon tests check the source signature before learning a ticket.|
|05 blocker|LXMPeer.sync and LXMRouter.propagation_resource_concluded use one batch per offer. File-only reads omitted SQLite payloads and individual raw resources lacked the wrapper.|The SQLite test reloads a stamped entry and checks both byte limits. The shared-instance test sends two entries in one Resource. The receiver checks the offer on the same Link for multi-entry resources.|
|06 major|LXMRouter.message_get_request and offer_request apply client identity and static PN access lists. The daemon previously created an unconfigured handler per request.|The daemon installs the configured handler. The Link authorization and repeated offer tests cover successful offers and throttling after invalid work. Full network access-policy testing remains open.|

## Reproduction

From the repository root, with the two Python checkouts beside the SPb directory,
run the following commands. The workspace integration tests open local sockets.
The Python test substitutes identity lookup and destination registration in
process so it needs no running Python router.

```sh
export PYTHONPATH="$(realpath ../../LXMF):$(realpath ../../Reticulum)"
cargo test --workspace --no-fail-fast -- --include-ignored
cargo check --workspace --all-targets
cargo check -p lxmf-tools --no-default-features --features reticulum-client,sqlite-bundled
cargo fmt --all -- --check
```

The Python test consumes a Rust-generated message and announces. The Rust
tests consume fixed Python frames. Local shared-instance network tests use Rust
on both ends. A mixed Python/Rust daemon network, slow-link retry timing, late
proofs, all PAPER cases and the PN rejection signal remain unverified.

## Remaining differences

Rust limits stamp searches and rejects work whose iteration budget cannot fit
in a 64-bit counter. The daemon rounds fractional kB configuration up to whole
kB. The public field map exposes byte-sized keys and UTF-8 text. Wider keys and
binary text survive forwarding of the original signed payload. Editing and
re-signing through the text API can lose those values.

The runtime supplies completed resources and packet receipts. The LXMF
adapter checks payload size at completion and cannot yet reproduce every Python
resource advertisement decision, client app flag or invalid-stamp proof
sequence. Peer selection, ticket delivery rate limiting and persistence of
active sync progress also need further comparison.
