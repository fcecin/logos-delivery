{.used.}

import std/sequtils
import chronos, results, testutils/unittests
import
  libp2p/[
    switch, multiaddress, peerinfo, crypto/crypto, extended_peer_record, signed_envelope
  ]
import
  logos_delivery/waku/discovery/signed_service_record,
  logos_delivery/waku/discovery/peer_discovery_interface,
  ../testlib/wakucore

suite "Signed service record":
  asyncTest "encodes this node's identity, the one service, and verifies":
    let switch = newTestSwitch()
    await switch.start()
    defer:
      await switch.stop()
    let peerInfo = switch.peerInfo

    let bytes = signedServiceRecord(
        peerInfo,
        switch.localPeerInfo.privateKey,
        peerInfo.addrs,
        "/logos/delivery",
        @[1'u8, 2, 3],
      )
      .expect("signs")

    let decoded = SignedExtendedPeerRecord.decode(bytes).expect("decodes")
    decoded.checkValid().expect("signature matches the record's peer id")
    check:
      decoded.data.peerId == peerInfo.peerId
      decoded.data.addresses.len == peerInfo.addrs.len
      decoded.data.services.len == 1
      decoded.data.services[0].id == "/logos/delivery"
      decoded.data.services[0].data == Opt.some(@[1'u8, 2, 3])
      decoded.data.seqNo > 0

  asyncTest "lists the extra services after the one it is filed under":
    let switch = newTestSwitch()
    await switch.start()
    defer:
      await switch.stop()
    let peerInfo = switch.peerInfo
    ## The sizes a delivery record of a mix node has: a full payload and a key.
    let payload = newSeq[byte](32)
    let mixKey = newSeq[byte](32)

    let bytes = signedServiceRecord(
        peerInfo,
        switch.localPeerInfo.privateKey,
        peerInfo.addrs,
        "/logos/delivery",
        payload,
        @[DiscoveredService(id: "/mix/1.0.0", data: mixKey)],
      )
      .expect("signs")

    let decoded = SignedExtendedPeerRecord.decode(bytes).expect("decodes")
    decoded.checkValid().expect("signature matches the record's peer id")
    check:
      decoded.isValid() # within what a registrar accepts
      decoded.data.services.len == 2
      decoded.data.services[0].id == "/logos/delivery"
      decoded.data.services[1].id == "/mix/1.0.0"
      decoded.data.services[1].data == Opt.some(mixKey)

  asyncTest "a record signed with another key does not verify":
    let switch = newTestSwitch()
    await switch.start()
    defer:
      await switch.stop()

    let bytes = signedServiceRecord(
        switch.peerInfo,
        generateSecp256k1Key(),
        switch.peerInfo.addrs,
        "/logos/delivery",
        @[],
      )
      .expect("signs, wrong key")
    ## decode verifies the envelope signature against the embedded key; the
    ## record's peer id then fails to match it
    check SignedExtendedPeerRecord.decode(bytes).isErr() or
      SignedExtendedPeerRecord.decode(bytes).get().checkValid().isErr()

  test "a node without addresses cannot be advertised":
    let key = generateSecp256k1Key()
    let peerInfo = PeerInfo.newSignedPeerInfo(key).get()
    let configured = @[MultiAddress.init("/ip4/203.0.113.7/tcp/4001").get()]
    check signedServiceRecord(peerInfo, key, configured, "/logos/delivery", @[]).isErr()

  test "the published addresses replace the ones of the switch":
    let key = generateSecp256k1Key()
    let own = @[MultiAddress.init("/ip4/10.0.0.1/tcp/4001").get()]
    let peerInfo = PeerInfo.newSignedPeerInfo(key, own).get()
    let published = @[MultiAddress.init("/ip4/203.0.113.7/tcp/4001").get()]

    proc sign(addresses: seq[MultiAddress]): Result[seq[byte], string] =
      return signedServiceRecord(peerInfo, key, addresses, "/logos/delivery", @[])

    let record = SignedExtendedPeerRecord.decode(sign(published).get()).get()
    check:
      record.data.addresses.mapIt(it.address) == published
      sign(@[]).isErr()
