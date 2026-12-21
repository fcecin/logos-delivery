{.used.}

import
  std/[net, sequtils],
  chronos,
  metrics,
  results,
  stew/byteutils,
  testutils/unittests,
  libp2p/[multiaddress, peerid, peerstore, switch],
  libp2p/protocols/protocol,
  libp2p/protocols/connectivity/autonat/types as autonat_types,
  libp2p/protocols/connectivity/relay/[client, relay_metrics, utils as relay_utils],
  libp2p/stream/connection
import
  logos_delivery/api/conf/logos_delivery_conf_json,
  logos_delivery/waku/node/peer_manager/peer_manager {.all.},
  logos_delivery/waku/[
    waku,
    waku_core/codecs,
    factory/waku_conf,
    factory/conf_builder/conf_builder,
    node/circuit_relay_hop,
    waku_node,
    node/waku_switch,
    persistency/persistency,
  ],
  tools/confutils/cli_args,
  ../testlib/[testasync, wakucore, wakunode]

proc testWakuConfRes(
    relay = true,
    natStrategy = "none",
    circuitRelayClient = true,
    circuitRelayMaxRelays = DefaultCircuitRelayMaxRelays,
    circuitRelayHop = true,
    limitDurationSec = DefaultCircuitRelayLimitDurationSec,
    limitDataBytes = DefaultCircuitRelayLimitDataBytes,
    maxCircuits = DefaultCircuitRelayMaxCircuits,
    maxCircuitsPerPeer = DefaultCircuitRelayMaxCircuitsPerPeer,
    reservationTtlSec = DefaultCircuitRelayReservationTtlSec,
): Result[WakuConf, string] =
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
  builder.withCircuitRelayMaxRelays(circuitRelayMaxRelays)
  builder.withCircuitRelayHop(circuitRelayHop)
  builder.withCircuitRelayLimitDurationSec(limitDurationSec)
  builder.withCircuitRelayLimitDataBytes(limitDataBytes)
  builder.withCircuitRelayMaxCircuits(maxCircuits)
  builder.withCircuitRelayMaxCircuitsPerPeer(maxCircuitsPerPeer)
  builder.withCircuitRelayReservationTtlSec(reservationTtlSec)
  builder.quicConf.withEnabled(false)
  builder.build()

proc testWakuConf(
    relay = true,
    natStrategy = "none",
    circuitRelayClient = true,
    circuitRelayMaxRelays = DefaultCircuitRelayMaxRelays,
    circuitRelayHop = true,
    limitDurationSec = DefaultCircuitRelayLimitDurationSec,
    limitDataBytes = DefaultCircuitRelayLimitDataBytes,
    maxCircuits = DefaultCircuitRelayMaxCircuits,
    maxCircuitsPerPeer = DefaultCircuitRelayMaxCircuitsPerPeer,
    reservationTtlSec = DefaultCircuitRelayReservationTtlSec,
): WakuConf =
  testWakuConfRes(
    relay = relay,
    natStrategy = natStrategy,
    circuitRelayClient = circuitRelayClient,
    circuitRelayMaxRelays = circuitRelayMaxRelays,
    circuitRelayHop = circuitRelayHop,
    limitDurationSec = limitDurationSec,
    limitDataBytes = limitDataBytes,
    maxCircuits = maxCircuits,
    maxCircuitsPerPeer = maxCircuitsPerPeer,
    reservationTtlSec = reservationTtlSec,
  ).valueOr:
    raiseAssert "failed to build test WakuConf: " & error

proc findRelayClient(switch: Switch): RelayClient =
  for h in switch.ms.handlers:
    if h.protocol of RelayClient:
      return RelayClient(h.protocol)
  raiseAssert "RelayClient not mounted on switch"

proc relayBytesTotal(): float64 =
  let inBytes =
    try:
      libp2p_relay_bytes.value(["in"])
    except KeyError:
      0.0
  let outBytes =
    try:
      libp2p_relay_bytes.value(["out"])
    except KeyError:
      0.0
  inBytes + outBytes

suite "Circuit relay hop server":
  asyncTest "public core node serves hop with configured limits and default core node dials circuit":
    let relayWaku = (
      await Waku.new(
        testWakuConf(
          relay = true,
          natStrategy = "extip:127.0.0.1",
          limitDurationSec = 300'u32,
          limitDataBytes = 262144'u64,
          maxCircuits = 64,
          maxCircuitsPerPeer = 8,
          reservationTtlSec = 1800'u32,
        )
      )
    ).valueOr:
      raiseAssert "relay Waku.new failed: " & error
    let natWaku = (
      await Waku.new(
        testWakuConf(
          relay = false, circuitRelayClient = true, circuitRelayMaxRelays = 1
        )
      )
    ).valueOr:
      raiseAssert "nat Waku.new failed: " & error
    let dialerWaku = (
      await Waku.new(testWakuConf(relay = true, circuitRelayClient = false))
    ).valueOr:
      raiseAssert "dialer Waku.new failed: " & error

    let startRelay = await relayWaku.start()
    let startNat = await natWaku.start()
    let startDialer = await dialerWaku.start()
    require startRelay.isOk()
    require startNat.isOk()
    require startDialer.isOk()
    defer:
      let stopDialer = await dialerWaku.stop()
      let stopNat = await natWaku.stop()
      let stopRelay = await relayWaku.stop()
      check:
        stopDialer.isOk()
        stopNat.isOk()
        stopRelay.isOk()

    check:
      relayWaku.circuitRelayHop.hopMounted
      relay_utils.RelayV2HopCodec in relayWaku.node.switch.peerInfo.protocols
      not natWaku.circuitRelayHop.hopMounted
      relay_utils.RelayV2HopCodec notin natWaku.node.switch.peerInfo.protocols
      not dialerWaku.circuitRelayHop.hopMounted
      relay_utils.RelayV2HopCodec notin dialerWaku.node.switch.peerInfo.protocols

    # Mount a small echo protocol on the NAT'd node to verify relayed traffic.
    const TestCodec = "/logos/test/circuit-hop/1.0.0"
    let received = newFuture[string]()
    var proto = LPProtocol(codecs: @[TestCodec])
    proto.handler = proc(
        stream: Stream, protoName: string
    ) {.async: (raises: [CancelledError]).} =
      try:
        let payload = string.fromBytes(await stream.readLp(1024))
        await stream.writeLp("ack:" & payload)
        if not received.finished():
          received.complete(payload)
      except LPStreamError:
        discard
      finally:
        await stream.close()
    await proto.start()
    natWaku.node.switch.mount(proto)

    let relayPeerId = relayWaku.node.switch.peerInfo.peerId
    let relayAddrs = relayWaku.node.switch.peerInfo.addrs
    let bytesBefore = relayBytesTotal()

    await natWaku.node.switch.connect(relayPeerId, relayAddrs)
    let natClient = findRelayClient(natWaku.node.switch)
    let rsvp = await natClient.reserve(relayPeerId, relayAddrs)
    check:
      rsvp.limitDuration == 300'u32
      rsvp.limitData == 262144'u64
      rsvp.addrs.len > 0
      libp2p_relay_reservations_active.value() >= 1.0

    # A default core node (even with circuitRelayClient = false) has RelayTransport
    # and can dial the NAT'd peer through the circuit address.
    let circuitAddrs =
      rsvp.addrs.mapIt(MultiAddress.init($it & "/p2p-circuit").tryGet())
    let stream = await dialerWaku.node.switch.dial(
      natWaku.node.switch.peerInfo.peerId, circuitAddrs, TestCodec
    )
    await stream.writeLp("hello-circuit")
    let reply = string.fromBytes(await stream.readLp(1024))
    await stream.close()

    let receivedOk = await received.withTimeout(3.seconds)
    check:
      receivedOk
      received.read() == "hello-circuit"
      reply == "ack:hello-circuit"

    # nim-libp2p records libp2p_relay_bytes when the relayed circuit closes.
    await dialerWaku.node.switch.disconnect(natWaku.node.switch.peerInfo.peerId)
    checkUntilTimeout:
      relayBytesTotal() > bytesBefore

  asyncTest "core node toggles hop server on reachability and pushes protocol change":
    let coreWaku = (await Waku.new(testWakuConf(relay = true))).valueOr:
      raiseAssert "core Waku.new failed: " & error
    let peerWaku = (await Waku.new(testWakuConf(relay = false))).valueOr:
      raiseAssert "peer Waku.new failed: " & error

    let startCore = await coreWaku.start()
    let startPeer = await peerWaku.start()
    require startCore.isOk()
    require startPeer.isOk()
    defer:
      let stopPeer = await peerWaku.stop()
      let stopCore = await coreWaku.stop()
      check:
        stopPeer.isOk()
        stopCore.isOk()

    let corePeerId = coreWaku.node.switch.peerInfo.peerId
    await peerWaku.node.switch.connect(corePeerId, coreWaku.node.switch.peerInfo.addrs)

    check:
      not coreWaku.circuitRelayHop.hopMounted
      relay_utils.RelayV2HopCodec notin coreWaku.node.switch.peerInfo.protocols
      relay_utils.RelayV2HopCodec notin
        peerWaku.node.switch.peerStore[ProtoBook][corePeerId]

    coreWaku.circuitRelayHop.onReachabilityChanged(NetworkReachability.Reachable)
    checkUntilTimeout:
      coreWaku.circuitRelayHop.hopMounted
      relay_utils.RelayV2HopCodec in coreWaku.node.switch.peerInfo.protocols
      relay_utils.RelayV2HopCodec in
        peerWaku.node.switch.peerStore[ProtoBook][corePeerId]

    coreWaku.circuitRelayHop.onReachabilityChanged(NetworkReachability.NotReachable)
    checkUntilTimeout:
      not coreWaku.circuitRelayHop.hopMounted
      relay_utils.RelayV2HopCodec notin coreWaku.node.switch.peerInfo.protocols
      relay_utils.RelayV2HopCodec notin
        peerWaku.node.switch.peerStore[ProtoBook][corePeerId]

  asyncTest "edge node and disabled core node never enable hop server":
    let edgeWaku = (
      await Waku.new(testWakuConf(relay = false, natStrategy = "extip:127.0.0.1"))
    ).valueOr:
      raiseAssert "edge Waku.new failed: " & error
    let disabledCoreWaku = (
      await Waku.new(
        testWakuConf(
          relay = true, natStrategy = "extip:127.0.0.1", circuitRelayHop = false
        )
      )
    ).valueOr:
      raiseAssert "disabled core Waku.new failed: " & error

    let startEdge = await edgeWaku.start()
    let startDisabled = await disabledCoreWaku.start()
    require startEdge.isOk()
    require startDisabled.isOk()
    defer:
      let stopDisabled = await disabledCoreWaku.stop()
      let stopEdge = await edgeWaku.stop()
      check:
        stopDisabled.isOk()
        stopEdge.isOk()

    edgeWaku.circuitRelayHop.onReachabilityChanged(NetworkReachability.Reachable)
    disabledCoreWaku.circuitRelayHop.onReachabilityChanged(
      NetworkReachability.Reachable
    )
    check:
      not edgeWaku.circuitRelayHop.hopMounted
      not disabledCoreWaku.circuitRelayHop.hopMounted
      relay_utils.RelayV2HopCodec notin edgeWaku.node.switch.peerInfo.protocols
      relay_utils.RelayV2HopCodec notin disabledCoreWaku.node.switch.peerInfo.protocols

  asyncTest "peer manager protects active circuit relay peer from idle and relay eviction":
    let localNode = newTestWakuNode(
      generateSecp256k1Key(), parseIpAddress("127.0.0.1"), Port(0), quicEnabled = false
    )
    let relayNode = newTestWakuNode(
      generateSecp256k1Key(), parseIpAddress("127.0.0.1"), Port(0), quicEnabled = false
    )
    let unprotectedNode = newTestWakuNode(
      generateSecp256k1Key(), parseIpAddress("127.0.0.1"), Port(0), quicEnabled = false
    )
    let mountLocal = await localNode.mountRelay()
    require mountLocal.isOk()

    proc mountStubRelayCodec(node: WakuNode) {.async.} =
      var stub = LPProtocol(codecs: @[WakuRelayCodec])
      stub.handler = proc(
          stream: Stream, proto: string
      ) {.async: (raises: [CancelledError]).} =
        await stream.close()
      await stub.start()
      node.switch.mount(stub)

    await allFutures(
      mountStubRelayCodec(relayNode), mountStubRelayCodec(unprotectedNode)
    )
    await allFutures(localNode.start(), relayNode.start(), unprotectedNode.start())
    defer:
      await allFutures(localNode.stop(), relayNode.stop(), unprotectedNode.stop())

    let localPeerId = localNode.switch.peerInfo.peerId
    let localAddrs = localNode.switch.peerInfo.addrs
    let relayPeerId = relayNode.switch.peerInfo.peerId
    let unprotectedPeerId = unprotectedNode.switch.peerInfo.peerId
    await relayNode.switch.connect(localPeerId, localAddrs)
    await unprotectedNode.switch.connect(localPeerId, localAddrs)
    checkUntilTimeout:
      localNode.peerManager.connectedSince(relayPeerId).isSome()
      localNode.peerManager.connectedSince(unprotectedPeerId).isSome()
      WakuRelayCodec in localNode.switch.peerStore[ProtoBook][relayPeerId]
      WakuRelayCodec in localNode.switch.peerStore[ProtoBook][unprotectedPeerId]

    localNode.peerManager.evictionGrace = ZeroDuration
    localNode.peerManager.idleConnTimeout = ZeroDuration
    localNode.peerManager.protect(relayPeerId, CircuitRelayProtectionTag)

    # Relay eviction (`isEvictable`) skips the protected relay peer while allowing others.
    check:
      not localNode.peerManager.isEvictable(relayPeerId, WakuRelayCodec)
      localNode.peerManager.isEvictable(unprotectedPeerId, WakuRelayCodec)

    # Idle pruning evicts the unprotected peer and keeps the protected relay peer.
    await localNode.peerManager.pruneIdleConns(WakuRelayCodec)
    checkUntilTimeout:
      not localNode.switch.isConnected(unprotectedPeerId)
    check localNode.switch.isConnected(relayPeerId)

    # Releasing protection restores evictability and lets idle pruning disconnect it.
    localNode.peerManager.unprotect(relayPeerId, CircuitRelayProtectionTag)
    check localNode.peerManager.isEvictable(relayPeerId, WakuRelayCodec)
    await localNode.peerManager.pruneIdleConns(WakuRelayCodec)
    checkUntilTimeout:
      not localNode.switch.isConnected(relayPeerId)

  asyncTest "two connections to the same peer are allowed for direct upgrades":
    let nodeA = newTestWakuNode(
      generateSecp256k1Key(), parseIpAddress("127.0.0.1"), Port(0), quicEnabled = false
    )
    let nodeB = newTestWakuNode(
      generateSecp256k1Key(), parseIpAddress("127.0.0.1"), Port(0), quicEnabled = false
    )
    await allFutures(nodeA.start(), nodeB.start())
    defer:
      await allFutures(nodeA.stop(), nodeB.stop())

    let peerB = nodeB.switch.peerInfo.peerId
    let addrsB = nodeB.switch.peerInfo.addrs
    await nodeA.switch.connect(peerB, addrsB, reuseConnection = false)
    await nodeA.switch.connect(peerB, addrsB, reuseConnection = false)
    check:
      MaxConnectionsPerPeer == 2
      nodeA.switch.connManager.connCount(peerB) == 2

  test "circuit relay config validation and json overrides":
    check:
      testWakuConfRes(circuitRelayMaxRelays = 0).errorOr("") ==
        "circuit-relay-max-relays must be at least 1"
      testWakuConfRes(circuitRelayClient = false, circuitRelayMaxRelays = 0).isOk()
      testWakuConfRes(reservationTtlSec = 60'u32).errorOr("") ==
        "circuit-relay-reservation-ttl must be between 61 and 86400 seconds"
      testWakuConfRes(reservationTtlSec = 86401'u32).errorOr("") ==
        "circuit-relay-reservation-ttl must be between 61 and 86400 seconds"
      testWakuConfRes(limitDurationSec = 0'u32).errorOr("") ==
        "circuit-relay-limit-duration must be greater than 0"
      testWakuConfRes(limitDataBytes = 0'u64).errorOr("") ==
        "circuit-relay-limit-data must be greater than 0"
      testWakuConfRes(maxCircuits = 0).errorOr("") ==
        "circuit-relay-max-circuits must be at least 1"
      testWakuConfRes(maxCircuitsPerPeer = 0).errorOr("") ==
        "circuit-relay-max-circuits-per-peer must be at least 1"
      testWakuConfRes(maxCircuits = 4, maxCircuitsPerPeer = 5).errorOr("") ==
        "circuit-relay-max-circuits-per-peer cannot exceed circuit-relay-max-circuits"

    let jsonCfg = """{
      "mode": "Core",
      "messagingOverrides": {
        "circuit-relay-client": false,
        "circuit-relay-max-relays": 4,
        "circuit-relay-hop": true,
        "circuit-relay-reservation-ttl": 1800,
        "circuit-relay-limit-duration": 600,
        "circuit-relay-limit-data": 2097152,
        "circuit-relay-max-circuits": 256,
        "circuit-relay-max-circuits-per-peer": 32
      }
    }"""
    let parsed = parseLogosDeliveryConf(jsonCfg).valueOr:
      raiseAssert "parseLogosDeliveryConf failed: " & error
    let wakuConf = WakuNodeConf(parsed.kernelConf).toWakuConf().valueOr:
        raiseAssert "toWakuConf failed: " & error
    check:
      not wakuConf.circuitRelayClient
      wakuConf.circuitRelayMaxRelays == 4
      wakuConf.circuitRelayHop.enabled
      wakuConf.circuitRelayHop.reservationTtlSec == 1800'u32
      wakuConf.circuitRelayHop.limitDurationSec == 600'u32
      wakuConf.circuitRelayHop.limitDataBytes == 2097152'u64
      wakuConf.circuitRelayHop.maxCircuits == 256
      wakuConf.circuitRelayHop.maxCircuitsPerPeer == 32

    let edgeParsed = parseLogosDeliveryConf("""{"mode": "Edge"}""").valueOr:
      raiseAssert "edge parseLogosDeliveryConf failed: " & error
    let edgeWakuConf = WakuNodeConf(edgeParsed.kernelConf).toWakuConf().valueOr:
        raiseAssert "edge toWakuConf failed: " & error
    check:
      edgeWakuConf.circuitRelayClient
      not edgeWakuConf.circuitRelayHop.enabled

  test "extractRelayPeerIds parses unique relay peers from circuit multiaddresses":
    let pid1 = PeerId.init(generateSecp256k1Key()).tryGet()
    let pid2 = PeerId.init(generateSecp256k1Key()).tryGet()
    let addrs = @[
      MultiAddress
        .init("/ip4/203.0.113.1/tcp/60000/p2p/" & $pid1 & "/p2p-circuit")
        .tryGet(),
      MultiAddress
        .init("/ip4/203.0.113.1/udp/60000/quic-v1/p2p/" & $pid1 & "/p2p-circuit")
        .tryGet(),
      MultiAddress
        .init("/ip4/203.0.113.2/tcp/60000/p2p/" & $pid2 & "/p2p-circuit")
        .tryGet(),
      MultiAddress.init("/ip4/203.0.113.3/tcp/60000").tryGet(),
    ]
    check extractRelayPeerIds(addrs) == @[pid1, pid2]

  test "ignored flag warnings report disabled circuit relay client and hop flags":
    let defaults = defaultKernelConf(ModeProtocolFlags()).get()

    var disabledClient = defaultKernelConf().get()
    disabledClient.circuitRelayClient = Opt.some(false)
    disabledClient.circuitRelayMaxRelays = Opt.some(4)
    let disabledClientWaku = disabledClient.toWakuConf().valueOr:
      raiseAssert error
    check ignoredFlagWarnings(disabledClient, defaults, disabledClientWaku) ==
      @["--circuit-relay-max-relays is ignored: --circuit-relay-client is not enabled"]

    var disabledHop = defaultKernelConf().get()
    disabledHop.circuitRelayHop = Opt.some(false)
    disabledHop.circuitRelayMaxCircuits = Opt.some(64)
    let disabledHopWaku = disabledHop.toWakuConf().valueOr:
      raiseAssert error
    check ignoredFlagWarnings(disabledHop, defaults, disabledHopWaku) ==
      @["--circuit-relay-max-circuits is ignored: --circuit-relay-hop is not enabled"]

    var edgeWithHop = defaultKernelConf().get()
    edgeWithHop.relay = Opt.some(false)
    edgeWithHop.circuitRelayHop = Opt.some(true)
    edgeWithHop.circuitRelayLimitDurationSec = Opt.some(300'u32)
    let edgeWithHopWaku = edgeWithHop.toWakuConf().valueOr:
      raiseAssert error
    check ignoredFlagWarnings(edgeWithHop, defaults, edgeWithHopWaku) ==
      @[
        "--circuit-relay-hop is ignored: --relay is not enabled",
        "--circuit-relay-limit-duration is ignored: --relay is not enabled",
      ]
