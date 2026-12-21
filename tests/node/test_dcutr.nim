{.used.}

import
  std/[net, sequtils],
  chronos,
  confutils,
  metrics,
  results,
  stew/byteutils,
  testutils/unittests,
  libp2p/[multiaddress, peerid, switch],
  libp2p/protocols/protocol,
  libp2p/protocols/connectivity/dcutr/core as dcutr_core,
  libp2p/protocols/connectivity/relay/[client, relay],
  libp2p/stream/connection
import
  logos_delivery/api/conf/logos_delivery_conf_json,
  logos_delivery/waku/[
    waku,
    common/logging,
    factory/waku_conf,
    factory/conf_builder/conf_builder,
    node/dcutr_service,
    persistency/persistency,
  ],
  tools/confutils/cli_args,
  ../testlib/[testasync, wakucore]

proc testWakuConf(
    relay = true, natStrategy = "none", circuitRelayClient = true, dcutr = true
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
  builder.quicConf.withEnabled(false)
  builder.build().valueOr:
    raiseAssert "failed to build test WakuConf: " & error

proc findRelayClient(switch: Switch): RelayClient =
  for h in switch.ms.handlers:
    if h.protocol of RelayClient:
      return RelayClient(h.protocol)
  raiseAssert "RelayClient not mounted on switch"

proc punchAttempts(role, methodName: string): float64 {.gcsafe.} =
  {.cast(gcsafe).}:
    try:
      logos_delivery_dcutr_punch_attempts.value([role, methodName])
    except KeyError:
      0.0

proc punchResults(role, outcome: string): float64 {.gcsafe.} =
  {.cast(gcsafe).}:
    try:
      logos_delivery_dcutr_punch_results.value([role, outcome])
    except KeyError:
      0.0

proc hasRelayedConnection(switch: Switch, peerId: PeerId): bool =
  switch.connManager.getConnections(peerId).valueOr(@[]).anyIt(
    it.connection.isRelayed()
  )

suite "DCUtR on all nodes":
  asyncTest "public core nat core and edge nodes mount dcutr by default and respect dcutr config":
    let publicCore = (
      await Waku.new(
        testWakuConf(
          relay = true, natStrategy = "extip:127.0.0.1", circuitRelayClient = false
        )
      )
    ).valueOr:
      raiseAssert "publicCore Waku.new failed: " & error
    let natCore = (
      await Waku.new(testWakuConf(relay = true, circuitRelayClient = true))
    ).valueOr:
      raiseAssert "natCore Waku.new failed: " & error
    let edge = (await Waku.new(testWakuConf(relay = false, circuitRelayClient = true))).valueOr:
      raiseAssert "edge Waku.new failed: " & error
    let disabled = (await Waku.new(testWakuConf(relay = true, dcutr = false))).valueOr:
      raiseAssert "disabled Waku.new failed: " & error

    let s1 = await publicCore.start()
    let s2 = await natCore.start()
    let s3 = await edge.start()
    let s4 = await disabled.start()
    require s1.isOk()
    require s2.isOk()
    require s3.isOk()
    require s4.isOk()
    defer:
      let e4 = await disabled.stop()
      let e3 = await edge.stop()
      let e2 = await natCore.stop()
      let e1 = await publicCore.stop()
      check:
        e1.isOk()
        e2.isOk()
        e3.isOk()
        e4.isOk()

    check:
      not publicCore.dcutrService.isNil()
      not natCore.dcutrService.isNil()
      not edge.dcutrService.isNil()
      disabled.dcutrService.isNil()
      dcutr_core.DcutrCodec in publicCore.node.switch.peerInfo.protocols
      dcutr_core.DcutrCodec in natCore.node.switch.peerInfo.protocols
      dcutr_core.DcutrCodec in edge.node.switch.peerInfo.protocols
      dcutr_core.DcutrCodec notin disabled.node.switch.peerInfo.protocols

    # Verify CLI and liblogosdelivery JSON configs can toggle dcutr.
    let cliDisabled = WakuNodeConf.load(version = "", cmdLine = @["--dcutr=false"])
    let cliWaku = cliDisabled.toWakuConf().valueOr:
      raiseAssert "cli toWakuConf failed: " & error
    check not cliWaku.dcutr

    let jsonDisabled = parseLogosDeliveryConf(
      """{"mode": "Edge", "messagingOverrides": {"dcutr": false}}"""
    ).valueOr:
      raiseAssert "parseLogosDeliveryConf failed: " & error
    let jsonWaku = WakuNodeConf(jsonDisabled.kernelConf).toWakuConf().valueOr:
        raiseAssert "json toWakuConf failed: " & error
    check not jsonWaku.dcutr

    let jsonDefault = parseLogosDeliveryConf("""{"mode": "Core"}""").valueOr:
      raiseAssert "parseLogosDeliveryConf default failed: " & error
    let jsonDefaultWaku = WakuNodeConf(jsonDefault.kernelConf).toWakuConf().valueOr:
        raiseAssert "json default toWakuConf failed: " & error
    check jsonDefaultWaku.dcutr

  asyncTest "relayed connection upgrades via direct connection reversal and closes relay leg":
    let relayWaku = (
      await Waku.new(
        testWakuConf(
          relay = true, natStrategy = "extip:127.0.0.1", circuitRelayClient = false
        )
      )
    ).valueOr:
      raiseAssert "relayWaku Waku.new failed: " & error
    let responderWaku = (
      await Waku.new(testWakuConf(relay = false, circuitRelayClient = true))
    ).valueOr:
      raiseAssert "responderWaku Waku.new failed: " & error
    let dialerWaku = (
      await Waku.new(
        testWakuConf(
          relay = true, natStrategy = "extip:127.0.0.1", circuitRelayClient = false
        )
      )
    ).valueOr:
      raiseAssert "dialerWaku Waku.new failed: " & error

    # Allow loopback in directDialAddrs for local testing.
    responderWaku.dcutrService.allowPrivateDirectAddrs = true
    var succeededPeers: seq[PeerId]
    responderWaku.dcutrService.onPunchSucceeded = proc(
        peerId: PeerId
    ) {.gcsafe, raises: [].} =
      succeededPeers.add(peerId)

    let s1 = await relayWaku.start()
    let s2 = await responderWaku.start()
    let s3 = await dialerWaku.start()
    require s1.isOk()
    require s2.isOk()
    require s3.isOk()
    defer:
      let e3 = await dialerWaku.stop()
      let e2 = await responderWaku.stop()
      let e1 = await relayWaku.stop()
      check:
        e1.isOk()
        e2.isOk()
        e3.isOk()

    let relayPid = relayWaku.node.switch.peerInfo.peerId
    let relayAddrs = relayWaku.node.switch.peerInfo.addrs
    await responderWaku.node.switch.connect(relayPid, relayAddrs)
    let rsvp =
      await findRelayClient(responderWaku.node.switch).reserve(relayPid, relayAddrs)
    let circuitAddrs =
      rsvp.addrs.mapIt(MultiAddress.init($it & "/p2p-circuit").tryGet())

    let attemptsBefore = punchAttempts("initiator", "direct")
    let okBefore = punchResults("initiator", "direct_ok")

    let responderPid = responderWaku.node.switch.peerInfo.peerId
    let dialerPid = dialerWaku.node.switch.peerInfo.peerId
    await dialerWaku.node.switch.connect(responderPid, circuitAddrs)

    checkUntilTimeout:
      hasDirectConnection(responderWaku.node.switch, dialerPid)
      hasDirectConnection(dialerWaku.node.switch, responderPid)
      not hasRelayedConnection(responderWaku.node.switch, dialerPid)
      dialerPid in succeededPeers
      punchAttempts("initiator", "direct") > attemptsBefore
      punchResults("initiator", "direct_ok") > okBefore

  asyncTest "coordinated dcutr handshake upgrades relayed connection to direct":
    let relayWaku = (
      await Waku.new(
        testWakuConf(
          relay = true, natStrategy = "extip:127.0.0.1", circuitRelayClient = false
        )
      )
    ).valueOr:
      raiseAssert "relayWaku Waku.new failed: " & error
    let responderWaku = (
      await Waku.new(testWakuConf(relay = false, circuitRelayClient = true))
    ).valueOr:
      raiseAssert "responderWaku Waku.new failed: " & error
    let dialerWaku = (
      await Waku.new(testWakuConf(relay = true, circuitRelayClient = false))
    ).valueOr:
      raiseAssert "dialerWaku Waku.new failed: " & error

    # Force Step 2 (DCUtR Connect/Sync) so both client and server DCUtR handlers run.
    responderWaku.dcutrService.skipDirectReversal = true

    let s1 = await relayWaku.start()
    let s2 = await responderWaku.start()
    let s3 = await dialerWaku.start()
    require s1.isOk()
    require s2.isOk()
    require s3.isOk()
    defer:
      let e3 = await dialerWaku.stop()
      let e2 = await responderWaku.stop()
      let e1 = await relayWaku.stop()
      check:
        e1.isOk()
        e2.isOk()
        e3.isOk()

    let relayPid = relayWaku.node.switch.peerInfo.peerId
    let relayAddrs = relayWaku.node.switch.peerInfo.addrs
    await responderWaku.node.switch.connect(relayPid, relayAddrs)
    let rsvp =
      await findRelayClient(responderWaku.node.switch).reserve(relayPid, relayAddrs)
    let circuitAddrs =
      rsvp.addrs.mapIt(MultiAddress.init($it & "/p2p-circuit").tryGet())

    let initOkBefore = punchResults("initiator", "dcutr_ok")
    let recvOkBefore = punchResults("receiver", "dcutr_ok")

    let responderPid = responderWaku.node.switch.peerInfo.peerId
    let dialerPid = dialerWaku.node.switch.peerInfo.peerId
    await dialerWaku.node.switch.connect(responderPid, circuitAddrs)

    checkUntilTimeout:
      hasDirectConnection(responderWaku.node.switch, dialerPid)
      hasDirectConnection(dialerWaku.node.switch, responderPid)
      not hasRelayedConnection(responderWaku.node.switch, dialerPid)
      punchResults("initiator", "dcutr_ok") > initOkBefore
      punchResults("receiver", "dcutr_ok") > recvOkBefore

  asyncTest "failed dcutr punch keeps relayed connection alive and reports failure":
    let relayWaku = (
      await Waku.new(
        testWakuConf(
          relay = true, natStrategy = "extip:127.0.0.1", circuitRelayClient = false
        )
      )
    ).valueOr:
      raiseAssert "relayWaku Waku.new failed: " & error
    let responderWaku = (
      await Waku.new(testWakuConf(relay = false, circuitRelayClient = true))
    ).valueOr:
      raiseAssert "responderWaku Waku.new failed: " & error
    # Disable DCUtR on the dialer so the responder's DCUtR punch fails.
    let dialerWaku = (
      await Waku.new(
        testWakuConf(relay = true, circuitRelayClient = false, dcutr = false)
      )
    ).valueOr:
      raiseAssert "dialerWaku Waku.new failed: " & error

    responderWaku.dcutrService.skipDirectReversal = true
    var failedPeers: seq[PeerId]
    responderWaku.dcutrService.onPunchFailed = proc(
        peerId: PeerId
    ) {.gcsafe, raises: [].} =
      failedPeers.add(peerId)

    let s1 = await relayWaku.start()
    let s2 = await responderWaku.start()
    let s3 = await dialerWaku.start()
    require s1.isOk()
    require s2.isOk()
    require s3.isOk()
    defer:
      let e3 = await dialerWaku.stop()
      let e2 = await responderWaku.stop()
      let e1 = await relayWaku.stop()
      check:
        e1.isOk()
        e2.isOk()
        e3.isOk()

    const TestCodec = "/logos/test/dcutr-fallback/1.0.0"
    var proto = LPProtocol(codecs: @[TestCodec])
    proto.handler = proc(
        stream: Stream, protoName: string
    ) {.async: (raises: [CancelledError]).} =
      try:
        let payload = string.fromBytes(await stream.readLp(1024))
        await stream.writeLp("relayed:" & payload)
      except LPStreamError:
        discard
      finally:
        await stream.close()
    await proto.start()
    responderWaku.node.switch.mount(proto)

    let relayPid = relayWaku.node.switch.peerInfo.peerId
    let relayAddrs = relayWaku.node.switch.peerInfo.addrs
    await responderWaku.node.switch.connect(relayPid, relayAddrs)
    let rsvp =
      await findRelayClient(responderWaku.node.switch).reserve(relayPid, relayAddrs)
    let circuitAddrs =
      rsvp.addrs.mapIt(MultiAddress.init($it & "/p2p-circuit").tryGet())

    let failedBefore = punchResults("initiator", "failed")
    let responderPid = responderWaku.node.switch.peerInfo.peerId
    let dialerPid = dialerWaku.node.switch.peerInfo.peerId
    await dialerWaku.node.switch.connect(responderPid, circuitAddrs)

    checkUntilTimeout:
      dialerPid in failedPeers
      punchResults("initiator", "failed") > failedBefore

    # The relayed connection must remain alive and carry traffic.
    check:
      hasRelayedConnection(responderWaku.node.switch, dialerPid)
      not hasDirectConnection(responderWaku.node.switch, dialerPid)

    let stream =
      await dialerWaku.node.switch.dial(responderPid, circuitAddrs, TestCodec)
    await stream.writeLp("still-working")
    let reply = string.fromBytes(await stream.readLp(1024))
    await stream.close()
    check reply == "relayed:still-working"
