{.used.}

import
  std/[importutils, net, sequtils, strutils, tables],
  brokers/broker_context,
  chronos,
  confutils,
  results,
  stew/[byteutils, endians2],
  testutils/unittests,
  eth/p2p/discoveryv5/enr,
  libp2p/[extended_peer_record, multiaddress, peerid, peerinfo, switch, wire],
  libp2p/protocols/protocol,
  libp2p/protocols/connectivity/autonat/types as autonat_types,
  libp2p/protocols/connectivity/relay/utils as relay_utils,
  libp2p/stream/connection
import
  logos_delivery/api/conf/logos_delivery_conf_json,
  logos_delivery/waku/discovery/external_service_discovery {.all.},
  logos_delivery/waku/[
    waku,
    common/logging,
    discovery/peer_discovery_interface,
    discovery/signed_service_record,
    factory/waku_conf,
    factory/conf_builder/conf_builder,
    net/reachability,
    node/enr_addresses,
    node/waku_node,
    persistency/persistency,
    requests/node_state_requests,
    waku_core/peers,
    waku_enr,
  ],
  tools/confutils/cli_args,
  ../testlib/[testasync, wakucore, wakunode]

proc testWakuConf(
    relay = true,
    natStrategy = "none",
    circuitRelayClient = true,
    dcutr = false,
    forceReachability = Opt.none(ForceReachability),
): WakuConf =
  var builder = WakuConfBuilder.init()
  builder.withNodeKey(generateSecp256k1Key())
  builder.withP2pListenAddress(parseIpAddress("127.0.0.1"))
  builder.withP2pTcpPort(Port(0))
  builder.withNatStrategy(natStrategy)
  builder.withLocalStoragePath(InMemoryStoragePath)
  builder.withMaxConnections(50)
  builder.withRelayServiceRatio("50:50")
  builder.withClusterId(DefaultClusterId)
  builder.withSubscribeShards(@[DefaultShardId])
  builder.withRelay(relay)
  builder.withRendezvous(false)
  builder.withCircuitRelayClient(circuitRelayClient)
  builder.withDcutr(dcutr)
  if forceReachability.isSome():
    builder.withForceReachability(forceReachability.get())
  builder.quicConf.withEnabled(false)
  builder.build().valueOr:
    raiseAssert "failed to build test WakuConf: " & error

proc rawMultiaddrsField(record: enr.Record): seq[byte] =
  let typed = record.toTyped().expect("typed record")
  typed.tryGet(MultiaddrEnrField, seq[byte]).expect("raw multiaddrs field")

proc decodeWireEntries(raw: seq[byte]): seq[MultiAddress] =
  var entries: seq[MultiAddress]
  var pos = 0
  while pos + 2 <= raw.len:
    let n = uint16.fromBytesBE(raw[pos ..< pos + 2]).int
    pos.inc(2)
    entries.add(MultiAddress.init(raw[pos ..< pos + n]).tryGet())
    pos.inc(n)
  entries

proc enrMultiaddrs(record: enr.Record): seq[MultiAddress] =
  let typed = record.toTyped().valueOr:
    return @[]
  typed.multiaddrs().get(@[])

suite "Circuit relay discovery advertisement":
  test "enr strips p2p circuit on encode and restores it on decode":
    let relayPid = PeerId.init(generateSecp256k1Key()).tryGet()
    let ownPid = PeerId.init(generateSecp256k1Key()).tryGet()
    let circuit = MultiAddress
      .init("/ip4/203.0.113.10/tcp/60000/p2p/" & $relayPid & "/p2p-circuit")
      .tryGet()
    let withOwnId = MultiAddress
      .init(
        "/ip4/203.0.113.10/tcp/60000/p2p/" & $relayPid & "/p2p-circuit/p2p/" & $ownPid
      )
      .tryGet()
    let direct = MultiAddress.init("/ip4/203.0.113.20/tcp/60001").tryGet()
    let key = generateSecp256k1Key()

    var builder = EnrBuilder.init(key)
    builder.withMultiaddrs(@[withOwnId, direct])
    let record = builder.build().expect("record")

    # Wire bytes follow RFC 31: no /p2p-circuit suffix on the wire.
    let wireEntries = decodeWireEntries(record.rawMultiaddrsField())
    check:
      wireEntries.len == 2
      wireEntries.allIt("/p2p-circuit" notin $it)
      wireEntries.anyIt("/p2p/" & $relayPid in $it)

    # Decoded multiaddrs restore /p2p-circuit on relay routes and keep direct ones.
    let decoded = record.toTyped().expect("typed").multiaddrs.expect("multiaddrs")
    check decoded == @[circuit, direct]

    # Legacy ENRs that still include /p2p-circuit on the wire decode without duplicating it.
    let rawCircuit = circuit.data.buffer
    let legacyField =
      concat(@(rawCircuit.len.uint16.toBytes(Endianness.bigEndian)), rawCircuit)
    var legacyBuilder = EnrBuilder.init(key)
    legacyBuilder.addFieldPair(MultiaddrEnrField, legacyField)
    let legacyRec = legacyBuilder.build().expect("legacy record")
    let legacyDecoded =
      legacyRec.toTyped().expect("legacy typed").multiaddrs.expect("legacy multiaddrs")
    check legacyDecoded == @[circuit]

    # Legacy direct ENR entry carrying the record's own /p2p/<id> stays direct on decode.
    let keyPeerId = PeerId.init(key).tryGet()
    let legacyDirect =
      MultiAddress.init("/ip4/203.0.113.20/tcp/60001/p2p/" & $keyPeerId).tryGet()
    let rawDirect = legacyDirect.data.buffer
    let legacyDirectField =
      concat(@(rawDirect.len.uint16.toBytes(Endianness.bigEndian)), rawDirect)
    var legacyDirectBuilder = EnrBuilder.init(key)
    legacyDirectBuilder.addFieldPair(MultiaddrEnrField, legacyDirectField)
    let legacyDirectRec = legacyDirectBuilder.build().expect("legacy direct record")
    let legacyDirectDecoded =
      legacyDirectRec.toTyped().expect("typed").multiaddrs.expect("multiaddrs")
    check legacyDirectDecoded == @[legacyDirect]

    # Oversized relay lists trim to fit the 300-byte ENR budget and handle none fitting.
    var manyRelays: seq[MultiAddress]
    for i in 0 ..< 8:
      let pid = PeerId.init(generateSecp256k1Key()).tryGet()
      manyRelays.add(
        MultiAddress
          .init(
            "/ip4/203.0.113." & $(i + 1) & "/tcp/60000/p2p/" & $pid & "/p2p-circuit"
          )
          .tryGet()
      )
    var trimmed = EnrBuilder.init(key).build().expect("base record")
    let baseline: EnrBaseline =
      (ip: Opt.some(parseIpAddress("192.0.2.1")), tcp: Opt.some(Port(60000)))
    let trimRes =
      trimmed.updateEnrAddresses(key, manyRelays, baseline, preferRelayOnly = true)
    require trimRes.isOk()
    let trimmedTyped = trimmed.toTyped().expect("trimmed typed")
    let trimmedAddrs = trimmedTyped.multiaddrs.expect("trimmed multiaddrs")
    check:
      trimmed.raw.len <= Discv5SeedMaxSize
      trimmedAddrs.len > 0
      trimmedAddrs.len < manyRelays.len
      trimmedAddrs.allIt(it.isCircuitRelayMA())
      trimmedTyped.ip().isNone()
      trimmedTyped.tcp().isNone()

    # Fill the ENR with an opaque custom field so no relay address fits.
    var fullBuilder = EnrBuilder.init(key)
    fullBuilder.addFieldPair("pad", newSeq[byte](165))
    var fullRec = fullBuilder.build().expect("full record")
    let noneFitRes =
      fullRec.updateEnrAddresses(key, @[circuit], baseline, preferRelayOnly = true)
    require noneFitRes.isOk()
    let fullTyped = fullRec.toTyped().expect("full typed")
    check:
      fullRec.raw.len <= Discv5SeedMaxSize
      fullTyped.multiaddrs().isNone() or fullTyped.multiaddrs().get().len == 0

  test "force reachability parses cli and json overrides":
    check:
      parseForceReachability("public") ==
        Result[ForceReachability, string].ok(ForceReachability.Public)
      parseForceReachability("PRIVATE") ==
        Result[ForceReachability, string].ok(ForceReachability.Private)
      parseForceReachability("unknown").isErr()

    let cliPriv =
      WakuNodeConf.load(version = "", cmdLine = @["--force-reachability=private"])
    let cliPrivWaku = cliPriv.toWakuConf().valueOr:
      raiseAssert "cli private toWakuConf failed: " & error
    check cliPrivWaku.forceReachability == Opt.some(ForceReachability.Private)

    let jsonPub = parseLogosDeliveryConf(
      """{"mode": "Core", "messagingOverrides": {"force-reachability": "public"}}"""
    ).valueOr:
      raiseAssert "parseLogosDeliveryConf failed: " & error
    let jsonPubWaku = WakuNodeConf(jsonPub.kernelConf).toWakuConf().valueOr:
        raiseAssert "json public toWakuConf failed: " & error
    check jsonPubWaku.forceReachability == Opt.some(ForceReachability.Public)

  test "signed service record prefers circuit relay addresses when not reachable":
    let key = generateSecp256k1Key()
    let relayPid = PeerId.init(generateSecp256k1Key()).tryGet()
    let direct = MultiAddress.init("/ip4/192.168.1.10/tcp/60000").tryGet()
    let circuit = MultiAddress
      .init("/ip4/203.0.113.1/tcp/60000/p2p/" & $relayPid & "/p2p-circuit")
      .tryGet()
    let peerInfo = PeerInfo.new(key)
    peerInfo.addrs = @[direct, circuit]

    let privateBytes = signedServiceRecord(
      peerInfo, key, "/logos/delivery", @[1'u8], notReachable = true
    ).valueOr:
      raiseAssert "private signedServiceRecord failed: " & error
    let privateEnv = SignedExtendedPeerRecord.decode(privateBytes).valueOr:
      raiseAssert "decode private record failed: " & $error
    check privateEnv.data.addresses.mapIt(it.address) == @[circuit]

    let publicBytes = signedServiceRecord(
      peerInfo, key, "/logos/delivery", @[1'u8], notReachable = false
    ).valueOr:
      raiseAssert "public signedServiceRecord failed: " & error
    let publicEnv = SignedExtendedPeerRecord.decode(publicBytes).valueOr:
      raiseAssert "decode public record failed: " & $error
    check publicEnv.data.addresses.mapIt(it.address) == @[direct, circuit]

  asyncTest "forced private node reserves relay publishes enr refreshes on drop and is dialable":
    let relayWaku = (
      await Waku.new(
        testWakuConf(
          relay = true,
          circuitRelayClient = false,
          forceReachability = Opt.some(ForceReachability.Public),
        )
      )
    ).valueOr:
      raiseAssert "relayWaku Waku.new failed: " & error
    let privateWaku = (
      await Waku.new(
        testWakuConf(
          relay = true,
          circuitRelayClient = true,
          forceReachability = Opt.some(ForceReachability.Private),
        )
      )
    ).valueOr:
      raiseAssert "privateWaku Waku.new failed: " & error
    let dialerWaku = (
      await Waku.new(testWakuConf(relay = true, circuitRelayClient = false))
    ).valueOr:
      raiseAssert "dialerWaku Waku.new failed: " & error

    let s1 = await relayWaku.start()
    let s2 = await privateWaku.start()
    let s3 = await dialerWaku.start()
    require s1.isOk()
    require s2.isOk()
    require s3.isOk()
    defer:
      let e3 = await dialerWaku.stop()
      let e2 = await privateWaku.stop()
      let e1 = await relayWaku.stop()
      check:
        e1.isOk()
        e2.isOk()
        e3.isOk()

    # Forced public core immediately mounts hop server; forced private never does.
    check:
      relayWaku.circuitRelayHop.hopMounted
      relay_utils.RelayV2HopCodec in relayWaku.node.switch.peerInfo.protocols
      not privateWaku.circuitRelayHop.hopMounted

    const TestCodec = "/logos/test/discovery-circuit/1.0.0"
    var proto = LPProtocol(codecs: @[TestCodec])
    proto.handler = proc(
        stream: Stream, protoName: string
    ) {.async: (raises: [CancelledError]).} =
      try:
        let payload = string.fromBytes(await stream.readLp(1024))
        await stream.writeLp("enr:" & payload)
      except LPStreamError:
        discard
      finally:
        await stream.close()
    await proto.start()
    privateWaku.node.switch.mount(proto)

    # Connect the private node to the relay; AutoRelayService reserves immediately.
    let relayPid = relayWaku.node.switch.peerInfo.peerId
    await privateWaku.node.switch.connect(
      relayPid, relayWaku.node.switch.peerInfo.addrs
    )

    checkUntilTimeout:
      privateWaku.node.discoveryAddresses().len > 0
      privateWaku.node.discoveryAddresses().allIt(it.isCircuitRelayMA())
      enrMultiaddrs(privateWaku.node.enr).len > 0
      enrMultiaddrs(privateWaku.node.enr).allIt(it.isCircuitRelayMA())

    # The ENR omits the unreachable direct IP/TCP scalars and compacts /p2p-circuit on wire.
    let publishedEnr = privateWaku.node.enr
    let publishedTyped = publishedEnr.toTyped().expect("published typed")
    let wireAddrs = decodeWireEntries(publishedEnr.rawMultiaddrsField())
    check:
      publishedTyped.ip().isNone()
      publishedTyped.tcp().isNone()
      wireAddrs.allIt("/p2p-circuit" notin $it)

    # A third node parses only the published ENR and dials the private node via the relay.
    let discovered = publishedEnr.toRemotePeerInfo().valueOr:
      raiseAssert "toRemotePeerInfo failed: " & $error
    check:
      discovered.peerId == privateWaku.node.switch.peerInfo.peerId
      discovered.addrs.len > 0
      discovered.addrs.allIt(it.isCircuitRelayMA())

    let stream =
      await dialerWaku.node.switch.dial(discovered.peerId, discovered.addrs, TestCodec)
    await stream.writeLp("via-enr")
    let reply = string.fromBytes(await stream.readLp(1024))
    await stream.close()
    check reply == "enr:via-enr"

    # Dropping the relay connection drops the reservation and refreshes the ENR.
    await privateWaku.node.switch.disconnect(relayPid)
    checkUntilTimeout:
      not privateWaku.node.announcedAddresses.anyIt(it.isCircuitRelayMA())
      not enrMultiaddrs(privateWaku.node.enr).anyIt(it.isCircuitRelayMA())

  asyncTest "external service discovery resigns advert when reachability flips":
    let nodeKey = generateSecp256k1Key()
    let node = newTestWakuNode(
      nodeKey, parseIpAddress("127.0.0.1"), Port(0), quicEnabled = false
    )
    await node.start()
    defer:
      await node.stop()

    let ctx = NewBrokerContext()
    let pRes = GetNodePeerInfo.reprovideIt(ctx):
      ok(node.switch.peerInfo)
    let kRes = GetNodeKey.reprovideIt(ctx):
      ok(nodeKey)
    let sRes = GetNodeSwitch.reprovideIt(ctx):
      ok(node.switch)
    require pRes.isOk()
    require kRes.isOk()
    require sRes.isOk()

    privateAccess(ExternalServiceDiscovery)
    privateAccess(Advert)
    let backend = ExternalServiceDiscovery.create(0)
    backend.nodeCtx = ctx
    let iface: IPeerDiscovery = backend

    let adv1 = await iface.startAdvertising("service:/test", @[1'u8], @[])
    require adv1.isOk()
    backend.adverts.withValue("service:/test", advert):
      advert.taken = true
      advert.resign = false

    # Unchanged reachability and payload leave the advert marked as taken.
    let adv2 = await iface.startAdvertising("service:/test", @[1'u8], @[])
    require adv2.isOk()
    check:
      backend.adverts["service:/test"].taken
      not backend.adverts["service:/test"].resign
      backend.adverts["service:/test"].version == 0

    # Flipping transport reachability forces a resign even with identical payload.
    for t in node.switch.transports:
      t.networkReachability = NetworkReachability.NotReachable
    let adv3 = await iface.startAdvertising("service:/test", @[1'u8], @[])
    require adv3.isOk()
    check:
      not backend.adverts["service:/test"].taken
      backend.adverts["service:/test"].resign
      backend.adverts["service:/test"].version == 1
