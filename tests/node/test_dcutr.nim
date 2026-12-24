{.used.}

import std/[algorithm, importutils, sequtils, tables]
import
  chronos,
  metrics,
  results,
  testutils/unittests,
  libp2p/[
    address_manager, multiaddress, multistream, peeraddrpolicy, peerid, peerstore,
    switch,
  ],
  libp2p/protocols/[identify, protocol],
  libp2p/protocols/connectivity/dcutr/core as dcutr_core,
  libp2p/protocols/connectivity/relay/relay,
  libp2p/stream/connection
import libp2p/services/hpservice {.all.}
import
  logos_delivery/conf/kernel_conf,
  logos_delivery/waku/node/dcutr_service {.all.},
  logos_delivery/waku/node/peer_manager/peer_manager {.all.},
  logos_delivery/waku/[waku, node/peer_manager],
  ../testlib/[circuit_relay, futures, testasync, wakucore]

privateAccess(Waku)
privateAccess(DcutrService)
privateAccess(HPService)
privateAccess(hpservice.Upgrade)

const PublicAddress = "/ip4/93.184.216.34/tcp/4001"

type RelayNetwork = object
  relay, responder, dialer: Waku

proc acceptAll(ma: MultiAddress): bool {.gcsafe, raises: [].} =
  return true

proc testDcutr(closeGrace = 50.milliseconds): DcutrService =
  ## A service that also dials loopback addresses.
  return DcutrService.new(closeGrace = closeGrace, addressPolicy = acceptAll)

proc useDcutr(waku: Waku, service: DcutrService) =
  ## Replaces the DCUtR service of a node that did not start.
  # The new service also asks the peer manager of the node about open requests.
  service.hasOpenRequest = waku.dcutrService.hasOpenRequest
  let i = waku.node.switch.services.find(Service(waku.dcutrService))
  waku.node.switch.services[i] = Service(service)
  waku.dcutrService = service

proc forgetAddressesOf(waku, peer: Waku) =
  ## Makes `waku` start a hole punch with `peer`, because it has no address to dial.
  ## The oldest handler of an event runs first, so `waku` must not run yet.
  let peerId = peer.peerId()
  let addressBook = waku.node.switch.peerStore[AddressBook]
  waku.node.switch.addPeerEventHandler(
    proc(identified: PeerId, event: PeerEvent) {.async: (raises: [CancelledError]).} =
      if identified == peerId:
        discard addressBook.del(peerId)
    ,
    PeerEventKind.Identified,
  )

proc withoutDcutr(conf: var KernelConf) {.gcsafe, raises: [].} =
  conf.nodeConf.transport.dcutr = false

proc startRelayNetwork(
    responderDcutr = testDcutr(),
    dialerDcutr = testDcutr(),
    responderOptions: SetOptions = nil,
    dialerOptions: SetOptions = nil,
    responderPunches = false,
): Future[RelayNetwork] {.async.} =
  ## `responder` serves the echo protocol and gets a reservation on `relay`.
  ## A node without a service here keeps the default DCUtR service.
  ## With `responderPunches`, the responder starts a hole punch and no direct dial.
  let relay = await newLoopbackWaku(externalAddress = true)
  let responder =
    await newLoopbackWaku(relay = false, client = true, setOptions = responderOptions)
  let dialer = await newLoopbackWaku(hop = false, setOptions = dialerOptions)
  if not responderDcutr.isNil():
    responder.useDcutr(responderDcutr)
  if not dialerDcutr.isNil():
    dialer.useDcutr(dialerDcutr)
  if responderPunches:
    responder.forgetAddressesOf(dialer)
  responder.mountEcho()
  await startNodes(@[relay, responder, dialer])
  await responder.reserveOn(relay)
  return RelayNetwork(relay: relay, responder: responder, dialer: dialer)

proc stop(net: RelayNetwork) {.async.} =
  await stopNodes(@[net.dialer, net.responder, net.relay])

proc hasDirectConnection(waku, peer: Waku): bool =
  return waku.node.switch.hasDirectConnection(peer.peerId())

proc hasIdentifiedDirectConn(waku, peer: Waku): bool =
  return waku.dcutrService.hasIdentifiedDirectConn(waku.node.switch, peer.peerId())

proc hasRelayedConnection(waku, peer: Waku): bool =
  return waku.node.switch.connManager.getConnections(peer.peerId()).valueOr(@[]).anyIt(
      it.connection.isRelayed()
    )

proc hasOpenRelayedConnection(waku, peer: Waku): bool =
  ## False from the start of the close, which takes some time.
  return waku.node.switch.connManager.getConnections(peer.peerId()).valueOr(@[]).anyIt(
      it.connection.isRelayed() and not it.connection.closed()
    )

proc attempts(role, punchMethod: string): float64 =
  {.cast(gcsafe).}:
    try:
      return logos_delivery_dcutr_punch_attempts.value([role, punchMethod])
    except KeyError:
      return 0.0

proc outcomes(role, punchMethod, punchResult: string): float64 =
  {.cast(gcsafe).}:
    try:
      return logos_delivery_dcutr_punch_results.value([role, punchMethod, punchResult])
    except KeyError:
      return 0.0

proc resultCounts(role: string): seq[float64] =
  ## The count of each result that an attempt of `role` can have.
  var counts: seq[float64]
  for punchMethod in UpgradeMethod:
    for punchResult in UpgradeResult:
      counts.add(outcomes(role, $punchMethod, $punchResult))
  return counts

proc connectWithoutPunch(net: RelayNetwork) {.async.} =
  ## Connects over the relay, and waits until the responder skips its own hole punch.
  let skippedBefore = outcomes("initiator", "dcutr", "skipped")
  await net.dialer.connectThrough(net.relay, net.responder)
  checkUntilTimeout:
    outcomes("initiator", "dcutr", "skipped") >= skippedBefore + 1

proc openDirect(net: RelayNetwork) {.async.} =
  ## The dialer opens a direct connection next to the relayed one.
  await net.dialer.node.switch.connect(
    net.responder.peerId(),
    net.responder.node.switch.addressManager.boundAddrs,
    reuseConnection = false,
  )
  checkUntilTimeout:
    net.responder.hasDirectConnection(net.dialer)

proc holdRelayedIdentify(waku: Waku): Future[void] =
  ## Leaves each Identify request on a relayed connection open, as a full circuit does.
  ## The result completes when the first such request arrives.
  let requestArrived = newFuture[void]("relayed-identify-arrived")
  let identify = waku.node.switch.peerStore.identify
  let answer = identify.handler
  identify.handler = proc(
      stream: Stream, proto: ProtoCodec
  ) {.async: (raises: [CancelledError]).} =
    if not stream.isRelayed():
      await answer(stream, proto)
      return
    if not requestArrived.finished():
      requestArrived.complete()
    await stream.join()
  return requestArrived

proc upgradeOf(waku, peer: Waku): Future[void] =
  ## The upgrade that `waku` runs for `peer`.
  return waku.dcutrService.holePunching.upgrades[peer.peerId()].task

proc announce(waku: Waku, addrs: seq[MultiAddress]) {.async.} =
  waku.node.switch.addressManager.setAnnouncedAddrs(addrs)
  await waku.node.switch.refreshAddresses()

proc startSilentServer(): (StreamServer, AsyncEvent) =
  ## A TCP server that sends no answer, so each dial to it waits.
  ## The event tells that a client is connected.
  let accepted = newAsyncEvent()
  proc holdClient(
      server: StreamServer, client: StreamTransport
  ) {.async: (raises: []).} =
    accepted.fire()
    try:
      discard await client.read()
    except CancelledError, TransportError:
      discard
    await client.closeWait()

  let server = createStreamServer(initTAddress("127.0.0.1:0"), holdClient)
  server.start()
  return (server, accepted)

proc openDcutr(net: RelayNetwork): Future[Stream] {.async.} =
  ## Opens a DCUtR stream from the dialer to the responder.
  return
    await net.dialer.node.switch.dial(net.responder.peerId(), dcutr_core.DcutrCodec)

proc holdPunch(net: RelayNetwork): Future[Future[void]] {.async.} =
  ## Returns the hole punch that the responder starts.
  ## The dialer never answers its Connect message.
  let connectArrived = newFuture[void]("connect-arrived")
  let silentDcutr = LPProtocol(codecs: @[dcutr_core.DcutrCodec])
  silentDcutr.handler = proc(
      stream: Stream, proto: ProtoCodec
  ) {.async: (raises: [CancelledError]).} =
    try:
      discard await stream.readLp(1024)
      connectArrived.complete()
      discard await stream.readLp(1024)
    except LPStreamError:
      discard
    finally:
      await stream.close()
  await silentDcutr.start()
  net.dialer.node.switch.mount(silentDcutr)

  await net.dialer.connectThrough(net.relay, net.responder)
  await connectArrived.wait(FUTURE_TIMEOUT_MEDIUM)
  return net.responder.upgradeOf(net.dialer)

proc crossPunches(responderIsSmaller: bool): Future[RelayNetwork] {.async.} =
  ## A network where the responder has the smaller or the larger peer ID.
  let keys =
    [generateSecp256k1Key(), generateSecp256k1Key()].sortedByIt($PeerId.init(it).get())
  let responderKey =
    if responderIsSmaller:
      keys[0]
    else:
      keys[1]
  let dialerKey =
    if responderIsSmaller:
      keys[1]
    else:
      keys[0]
  return await startRelayNetwork(
    dialerDcutr = nil,
    responderOptions = proc(conf: var KernelConf) =
      conf.nodeConf.nodeKey = Opt.some(responderKey),
    dialerOptions = proc(conf: var KernelConf) =
      conf.nodeConf.nodeKey = Opt.some(dialerKey)
      conf.withoutDcutr(),
    responderPunches = true,
  )

proc mountFalseDcutr(waku: Waku, answer: seq[MultiAddress]) {.async.} =
  ## Answers each Connect message with `answer`, and dials nothing.
  let falseDcutr = LPProtocol(codecs: @[dcutr_core.DcutrCodec])
  falseDcutr.handler = proc(
      stream: Stream, proto: ProtoCodec
  ) {.async: (raises: [CancelledError]).} =
    try:
      discard await stream.readLp(1024)
      await stream.send(MsgType.Connect, answer)
      discard await stream.readLp(1024)
    except LPStreamError:
      discard
    finally:
      await stream.close()
  await falseDcutr.start()
  waku.node.switch.mount(falseDcutr)

proc quicAddr(i: int): MultiAddress =
  return address("/ip4/93.184.216." & $i & "/udp/4001/quic-v1")

procSuite "DCUtR Service":
  asyncTest "every node serves DCUtR unless the configuration disables it":
    let publicCore = await newLoopbackWaku(externalAddress = true)
    let natCore = await newLoopbackWaku(client = true)
    let edge = await newLoopbackWaku(relay = false, client = true)
    let disabled = await newLoopbackWaku(setOptions = withoutDcutr)
    let nodes = @[publicCore, natCore, edge, disabled]
    await startNodes(nodes)
    defer:
      await stopNodes(nodes)

    check:
      dcutr_core.DcutrCodec in publicCore.protocols()
      dcutr_core.DcutrCodec in natCore.protocols()
      dcutr_core.DcutrCodec in edge.protocols()
      dcutr_core.DcutrCodec notin disabled.protocols()

  asyncTest "a direct dial replaces a relayed connection":
    let net = await startRelayNetwork()
    defer:
      await net.stop()
    let attemptsBefore = attempts("initiator", "direct")
    let successesBefore = outcomes("initiator", "direct", "ok")

    await net.dialer.connectThrough(net.relay, net.responder)

    checkUntilTimeout:
      net.responder.hasDirectConnection(net.dialer)
      net.dialer.hasDirectConnection(net.responder)
      not net.responder.hasRelayedConnection(net.dialer)
      attempts("initiator", "direct") >= attemptsBefore + 1
      outcomes("initiator", "direct", "ok") >= successesBefore + 1

  asyncTest "a hole punch replaces a relayed connection":
    let net = await startRelayNetwork(responderPunches = true)
    defer:
      await net.stop()
    let directBefore = attempts("initiator", "direct")
    let initiatorBefore = outcomes("initiator", "dcutr", "ok")
    let receiverBefore = outcomes("receiver", "dcutr", "ok")

    await net.dialer.connectThrough(net.relay, net.responder)

    checkUntilTimeout:
      net.responder.hasDirectConnection(net.dialer)
      net.dialer.hasDirectConnection(net.responder)
      not net.responder.hasRelayedConnection(net.dialer)
      outcomes("initiator", "dcutr", "ok") >= initiatorBefore + 1
      outcomes("receiver", "dcutr", "ok") >= receiverBefore + 1
    # The responder knew no address, so it dialed nothing before the hole punch.
    check attempts("initiator", "direct") == directBefore

  asyncTest "a failed hole punch keeps the relayed connection":
    let net = await startRelayNetwork(
      dialerDcutr = nil, dialerOptions = withoutDcutr, responderPunches = true
    )
    defer:
      await net.stop()
    let failuresBefore = outcomes("initiator", "dcutr", "failed")

    await net.dialer.connectThrough(net.relay, net.responder)
    checkUntilTimeout:
      outcomes("initiator", "dcutr", "failed") >= failuresBefore + 1

    let message = @[byte(1), 2, 3]
    let reply = await net.dialer.sendEcho(net.responder, message)
    check:
      reply == message
      net.responder.hasRelayedConnection(net.dialer)
      not net.responder.hasDirectConnection(net.dialer)

  asyncTest "a node with only private addresses starts no hole punch":
    let net = await startRelayNetwork(responderDcutr = nil, dialerDcutr = nil)
    defer:
      await net.stop()
    let skippedBefore = outcomes("initiator", "dcutr", "skipped")

    await net.dialer.connectThrough(net.relay, net.responder)

    checkUntilTimeout:
      outcomes("initiator", "dcutr", "skipped") >= skippedBefore + 1
    check:
      net.responder.hasRelayedConnection(net.dialer)
      not net.responder.hasDirectConnection(net.dialer)

  asyncTest "the receiver dials no private address of a Connect message":
    let net = await startRelayNetwork(
      responderDcutr = nil, dialerDcutr = nil, dialerOptions = withoutDcutr
    )
    defer:
      await net.stop()
    await net.connectWithoutPunch()
    await net.responder.announce(@[address(PublicAddress)])
    let skippedBefore = outcomes("receiver", "dcutr", "skipped")

    # The responder can dial the dialer, but only at its loopback address.
    let stream = await net.openDcutr()
    defer:
      await stream.close()
    let privateAddrs =
      net.dialer.node.switch.peerInfo.addrs & address("/ip4/169.254.169.254/tcp/80")
    await stream.send(MsgType.Connect, privateAddrs)
    let answer = await stream.receive(MsgType.Connect).wait(FUTURE_TIMEOUT_MEDIUM)
    await stream.send(MsgType.Sync, @[])

    checkUntilTimeout:
      outcomes("receiver", "dcutr", "skipped") >= skippedBefore + 1
    check:
      answer.addrs == @[address(PublicAddress)]
      not net.responder.hasDirectConnection(net.dialer)

  asyncTest "the initiator dials no private address of a Connect answer":
    let net = await startRelayNetwork(
      responderDcutr = nil, dialerDcutr = nil, dialerOptions = withoutDcutr
    )
    defer:
      await net.stop()
    await net.responder.announce(@[address(PublicAddress)])
    # The initiator can dial its peer, but only at this loopback address.
    await net.dialer.mountFalseDcutr(net.dialer.node.switch.peerInfo.addrs)
    let skippedBefore = outcomes("initiator", "dcutr", "skipped")

    await net.dialer.connectThrough(net.relay, net.responder)

    checkUntilTimeout:
      outcomes("initiator", "dcutr", "skipped") >= skippedBefore + 1
    check not net.responder.hasDirectConnection(net.dialer)

  asyncTest "an initiator without QUIC dials the TCP address after eight QUIC addresses":
    let net = await startRelayNetwork(
      dialerDcutr = nil, dialerOptions = withoutDcutr, responderPunches = true
    )
    defer:
      await net.stop()
    let dialed = newAsyncEvent()
    proc acceptDial(
        server: StreamServer, client: StreamTransport
    ) {.async: (raises: []).} =
      dialed.fire()
      await client.closeWait()

    let server = createStreamServer(initTAddress("127.0.0.1:0"), acceptDial)
    server.start()
    defer:
      server.stop()
      await server.closeWait()
    let tcpAddress = MultiAddress.init(server.localAddress()).get()
    await net.dialer.mountFalseDcutr((1 .. 8).mapIt(quicAddr(it)) & tcpAddress)

    await net.dialer.connectThrough(net.relay, net.responder)
    checkUntilTimeout:
      dialed.isSet()

  asyncTest "a receiver without a public address records a skipped hole punch":
    let net = await startRelayNetwork(
      responderDcutr = nil, dialerDcutr = nil, dialerOptions = withoutDcutr
    )
    defer:
      await net.stop()
    await net.connectWithoutPunch()
    let skippedBefore = outcomes("receiver", "dcutr", "skipped")
    let failedBefore = outcomes("receiver", "dcutr", "failed")

    let stream = await net.openDcutr()
    defer:
      await stream.close()
    await stream.send(MsgType.Connect, @[address(PublicAddress)])
    # The receiver has no address for an answer, so it ends the stream.
    expect LPStreamEOFError:
      discard await stream.readLp(1024).wait(FUTURE_TIMEOUT_MEDIUM)

    checkUntilTimeout:
      outcomes("receiver", "dcutr", "skipped") >= skippedBefore + 1
    check outcomes("receiver", "dcutr", "failed") == failedBefore

  asyncTest "a receiver that only guesses its public address records a skipped hole punch":
    let net = await startRelayNetwork(
      responderDcutr = nil, dialerDcutr = nil, dialerOptions = withoutDcutr
    )
    defer:
      await net.stop()
    await net.connectWithoutPunch()
    # Four peers report one IP address with four ports, as for dials from free ports.
    let switch = net.responder.node.switch
    for i in 1 .. 4:
      let observed = address("/ip4/93.184.216.34/tcp/" & $(40000 + i))
      let observer = address("/ip4/198.51.100." & $i & "/tcp/4001")
      check switch.addressManager.addObservation(newPeerId(), observed, observer)
    let skippedBefore = outcomes("receiver", "dcutr", "skipped")
    let failedBefore = outcomes("receiver", "dcutr", "failed")

    let stream = await net.openDcutr()
    defer:
      await stream.close()
    await stream.send(MsgType.Connect, @[address("/ip4/93.184.216.35/tcp/4001")])
    expect LPStreamEOFError:
      discard await stream.readLp(1024).wait(FUTURE_TIMEOUT_MEDIUM)

    checkUntilTimeout:
      outcomes("receiver", "dcutr", "skipped") >= skippedBefore + 1
    check outcomes("receiver", "dcutr", "failed") == failedBefore

  asyncTest "a stop ends a hole punch in flight and records no result":
    let net = await startRelayNetwork(
      dialerDcutr = nil, dialerOptions = withoutDcutr, responderPunches = true
    )
    defer:
      await net.stop()
    let resultsBefore = resultCounts("initiator")

    let punch = await net.holdPunch()
    check not punch.finished()
    await net.responder.dcutrService.stop(net.responder.node.switch)

    check:
      punch.finished()
      resultCounts("initiator") == resultsBefore
      net.responder.hasRelayedConnection(net.dialer)

  asyncTest "a stop ends a served hole punch and records no result":
    let net = await startRelayNetwork(
      responderDcutr = nil, dialerDcutr = nil, dialerOptions = withoutDcutr
    )
    defer:
      await net.stop()
    await net.connectWithoutPunch()
    let service = net.responder.dcutrService
    let resultsBefore = resultCounts("receiver")

    let stream = await net.openDcutr()
    defer:
      await stream.close()
    checkUntilTimeout:
      net.dialer.peerId() in service.holePunching.upgrades
    let served = net.responder.upgradeOf(net.dialer)
    await service.stop(net.responder.node.switch)

    check:
      served.finished()
      resultCounts("receiver") == resultsBefore

  asyncTest "a service that starts again upgrades a relayed connection":
    let net = await startRelayNetwork()
    defer:
      await net.stop()
    let service = net.responder.dcutrService
    let switch = net.responder.node.switch

    await service.stop(switch)
    await service.stop(switch)
    check dcutr_core.DcutrCodec notin net.responder.protocols()

    await service.start(switch)
    await service.start(switch)
    check net.responder.protocols().count(dcutr_core.DcutrCodec) == 1
    await net.dialer.connectThrough(net.relay, net.responder)
    checkUntilTimeout:
      net.responder.hasDirectConnection(net.dialer)
      not net.responder.hasRelayedConnection(net.dialer)

  asyncTest "a stopped service does not follow the connections of the node":
    let node = await newLoopbackWaku(hop = false)
    let first = await newLoopbackWaku(hop = false)
    let second = await newLoopbackWaku(hop = false)
    await startNodes(@[node, first, second])
    defer:
      await stopNodes(@[node, first, second])
    let service = node.dcutrService

    await node.connect(first)
    check toSeq(service.identifiedConns.keys) == @[first.peerId()]
    await service.stop(node.node.switch)
    await node.connect(second)
    check service.identifiedConns.len == 0

  asyncTest "a direct dial without an answer fails after the time limit":
    let limited =
      DcutrService.new(connectTimeout = 200.milliseconds, addressPolicy = acceptAll)
    let (server, accepted) = startSilentServer()
    defer:
      server.stop()
      await server.closeWait()
    let net = await startRelayNetwork(
      responderDcutr = limited, dialerDcutr = nil, dialerOptions = withoutDcutr
    )
    defer:
      await net.stop()
    # Identify gives this address to the responder.
    await net.dialer.announce(@[MultiAddress.init(server.localAddress()).get()])
    let failedBefore = outcomes("initiator", "direct", "failed")

    await net.dialer.connectThrough(net.relay, net.responder)
    checkUntilTimeout:
      outcomes("initiator", "direct", "failed") >= failedBefore + 1
    check accepted.isSet()

  asyncTest "a hole punch of a silent peer fails after the time limit":
    let net = await startRelayNetwork(
      responderDcutr = DcutrService.new(connectTimeout = 200.milliseconds),
      dialerDcutr = nil,
      dialerOptions = withoutDcutr,
    )
    defer:
      await net.stop()
    await net.connectWithoutPunch()
    let failedBefore = outcomes("receiver", "dcutr", "failed")

    let stream = await net.openDcutr()
    defer:
      await stream.close()
    checkUntilTimeout:
      outcomes("receiver", "dcutr", "failed") >= failedBefore + 1

  asyncTest "a peer can have only one DCUtR stream open":
    let net = await startRelayNetwork(
      responderDcutr = nil, dialerDcutr = nil, dialerOptions = withoutDcutr
    )
    var streams: seq[Stream]
    defer:
      await allFutures(streams.mapIt(it.close()))
      await net.stop()
    await net.connectWithoutPunch()

    proc isAccepted(): Future[bool] {.async.} =
      # A `dial` can return before the responder accepts the stream.
      let connManager = net.dialer.node.switch.connManager
      let stream = await connManager.getStream(net.responder.peerId())
      streams.add(stream)
      return await MultistreamSelect.select(stream, dcutr_core.DcutrCodec)

    let first = await isAccepted()
    let second = await isAccepted()
    check:
      first
      not second

  asyncTest "the smaller peer id keeps its hole punch when two of them cross":
    let net = await crossPunches(responderIsSmaller = true)
    defer:
      await net.stop()
    let punch = await net.holdPunch()
    let attemptsBefore = attempts("receiver", "dcutr")

    let stream = await net.openDcutr()
    defer:
      await stream.close()
    expect LPStreamResetError:
      discard await stream.readLp(1024).wait(FUTURE_TIMEOUT_MEDIUM)

    check:
      not punch.finished()
      attempts("receiver", "dcutr") == attemptsBefore

  asyncTest "the larger peer id drops its hole punch and serves the other one":
    let net = await crossPunches(responderIsSmaller = false)
    defer:
      await net.stop()
    let punch = await net.holdPunch()
    let failedBefore = outcomes("receiver", "dcutr", "failed")
    let initiatorBefore = resultCounts("initiator")

    let stream = await net.openDcutr()
    defer:
      await stream.close()
    await stream.send(MsgType.Connect, net.dialer.node.switch.peerInfo.addrs)
    discard await stream.receive(MsgType.Connect).wait(FUTURE_TIMEOUT_MEDIUM)
    check:
      punch.finished()
      resultCounts("initiator") == initiatorBefore

    # A stream that ends before the Sync message is a failed hole punch.
    await stream.close()
    checkUntilTimeout:
      outcomes("receiver", "dcutr", "failed") >= failedBefore + 1

  asyncTest "a direct peer cannot start a hole punch":
    let waku = await newLoopbackWaku()
    let peer = await newLoopbackWaku(setOptions = withoutDcutr)
    await startNodes(@[waku, peer])
    defer:
      await stopNodes(@[peer, waku])
    await peer.connect(waku)
    let attemptsBefore = attempts("receiver", "dcutr")

    let stream = await peer.node.switch.dial(waku.peerId(), dcutr_core.DcutrCodec)
    defer:
      await stream.close()
    expect LPStreamResetError:
      discard await stream.readLp(1024).wait(FUTURE_TIMEOUT_MEDIUM)

    check attempts("receiver", "dcutr") == attemptsBefore

  asyncTest "the relayed connection stays until the direct connection is identified":
    let net = await startRelayNetwork(
      responderDcutr = testDcutr(closeGrace = ZeroDuration),
      dialerDcutr = nil,
      dialerOptions = withoutDcutr,
      responderPunches = true,
    )
    let released = newAsyncEvent()
    defer:
      released.fire()
      await net.stop()
    let identify = net.dialer.node.switch.peerStore.identify
    let answer = identify.handler
    identify.handler = proc(
        stream: Stream, proto: ProtoCodec
    ) {.async: (raises: [CancelledError]).} =
      if not stream.isRelayed():
        await released.wait()
      await answer(stream, proto)

    # The dialer gives an address that nobody can dial, and then connects directly.
    await net.dialer.mountFalseDcutr(@[address("/ip4/127.0.0.1/tcp/1")])
    let successesBefore = outcomes("initiator", "dcutr", "ok")
    await net.dialer.connectThrough(net.relay, net.responder)
    await net.openDirect()
    checkUntilTimeout:
      outcomes("initiator", "dcutr", "ok") >= successesBefore + 1
    # The service looks at the relayed connection some event loop steps later.
    await stepsAsync(10)
    check:
      net.responder.hasOpenRelayedConnection(net.dialer)
      not net.responder.hasIdentifiedDirectConn(net.dialer)

    # A new event of the relayed connection does not prove the direct one.
    let connManager = net.responder.node.switch.connManager
    let dialerId = net.dialer.peerId()
    let conns = connManager.getConnections(dialerId).get().mapIt(it.connection)
    let event =
      PeerEvent(kind: PeerEventKind.Identified, conn: conns.filterIt(it.isRelayed())[0])
    await connManager.triggerPeerEvents(dialerId, event)
    check not net.responder.hasIdentifiedDirectConn(net.dialer)

    released.fire()
    checkUntilTimeout:
      net.responder.hasIdentifiedDirectConn(net.dialer)
      not net.responder.hasRelayedConnection(net.dialer)

  asyncTest "a new stream uses the direct connection that replaced a relayed one":
    let net = await startRelayNetwork(
      responderDcutr = nil, dialerDcutr = nil, dialerOptions = withoutDcutr
    )
    defer:
      await net.stop()
    let switch = net.dialer.node.switch
    let responderId = net.responder.peerId()
    let directAddrs = net.responder.node.switch.addressManager.boundAddrs

    await net.connectWithoutPunch()
    let onRelay = await switch.dial(responderId, IdentifyCodec)
    defer:
      await onRelay.close()
    await switch.connect(responderId, directAddrs, reuseConnection = false)
    check:
      onRelay.isRelayed()
      net.dialer.hasOpenRelayedConnection(net.responder)
      net.dialer.hasDirectConnection(net.responder)

    let byPeer = await switch.dial(responderId, IdentifyCodec)
    defer:
      await byPeer.close()
    let byAddress = await switch.dial(responderId, directAddrs, IdentifyCodec)
    defer:
      await byAddress.close()
    check:
      not byPeer.isRelayed()
      not byAddress.isRelayed()

  asyncTest "a new stream does not wait for a hole punch in flight":
    let net = await startRelayNetwork(
      dialerDcutr = nil, dialerOptions = withoutDcutr, responderPunches = true
    )
    defer:
      await net.stop()
    let (server, accepted) = startSilentServer()
    defer:
      server.stop()
      await server.closeWait()
    await net.dialer.mountFalseDcutr(@[MultiAddress.init(server.localAddress()).get()])
    let switch = net.responder.node.switch
    let dialerId = net.dialer.peerId()
    let dialerAddrs = net.dialer.node.switch.peerInfo.addrs

    await net.dialer.connectThrough(net.relay, net.responder)
    await accepted.wait().wait(FUTURE_TIMEOUT_MEDIUM)
    let punch = net.responder.upgradeOf(net.dialer)

    let stream = await switch.dial(dialerId, dialerAddrs, IdentifyCodec).wait(
      FUTURE_TIMEOUT_MEDIUM
    )
    defer:
      await stream.close()
    check:
      stream.isRelayed()
      not punch.finished()

    # A forced dial stays with libp2p, which waits for the hole punch.
    let forced = switch.dial(dialerId, dialerAddrs, @[IdentifyCodec], forceDial = true)
    let hasEnded = await forced.withTimeout(200.milliseconds)
    check:
      not hasEnded
      not punch.finished()
    await forced.cancelAndWait()

  asyncTest "a new stream uses a direct connection that is older than the relayed one":
    let net = await startRelayNetwork(
      responderDcutr = nil, dialerDcutr = nil, dialerOptions = withoutDcutr
    )
    defer:
      await net.stop()
    let switch = net.dialer.node.switch
    let relayed =
      net.relay.peerId().routeOver($net.relay.node.switch.addressManager.boundAddrs[0])

    # The dialer accepts the direct connection, and dials the relayed one later.
    await net.responder.connect(net.dialer)
    await switch.connect(net.responder.peerId(), @[relayed], reuseConnection = false)
    check net.dialer.hasDirectConnection(net.responder)

    let stream = await switch.dial(net.responder.peerId(), IdentifyCodec)
    defer:
      await stream.close()
    check not stream.isRelayed()

  asyncTest "an open store request keeps the relayed connection until it ends":
    let net = await startRelayNetwork(
      responderDcutr = testDcutr(closeGrace = ZeroDuration),
      dialerDcutr = nil,
      dialerOptions = withoutDcutr,
    )
    defer:
      await net.stop()
    let service = net.responder.dcutrService
    let peerManager = net.responder.node.peerManager
    let dialerId = net.dialer.peerId()
    var probes = 0
    let probe = service.hasOpenRequest
    service.hasOpenRequest = proc(peerId: PeerId): bool {.gcsafe, raises: [].} =
      probes.inc()
      return probe(peerId)

    peerManager.addActiveStoreRequest(dialerId)
    await net.dialer.connectThrough(net.relay, net.responder)
    checkUntilTimeout:
      probes >= 2
    check:
      net.responder.hasIdentifiedDirectConn(net.dialer)
      net.responder.hasOpenRelayedConnection(net.dialer)

    peerManager.removeActiveStoreRequest(dialerId)
    checkUntilTimeout:
      not net.responder.hasRelayedConnection(net.dialer)

  asyncTest "an open store request keeps a relayed connection that answers no probe":
    let net = await startRelayNetwork(
      responderDcutr = nil, dialerDcutr = nil, dialerOptions = withoutDcutr
    )
    defer:
      await net.stop()
    let peerManager = net.responder.node.peerManager
    let dialerId = net.dialer.peerId()
    peerManager.connProbeTimeout = 500.milliseconds

    await net.connectWithoutPunch()
    let probeArrived = net.dialer.holdRelayedIdentify()
    peerManager.addActiveStoreRequest(dialerId)
    await net.openDirect()
    await peerManager.closeDeadConns(dialerId)
    check:
      not probeArrived.finished()
      net.responder.hasOpenRelayedConnection(net.dialer)

    peerManager.removeActiveStoreRequest(dialerId)
    await peerManager.closeDeadConns(dialerId)
    check:
      probeArrived.finished()
      not net.responder.hasOpenRelayedConnection(net.dialer)
      net.responder.hasDirectConnection(net.dialer)

  asyncTest "a store request that starts during a probe keeps the relayed connection":
    let net = await startRelayNetwork(
      responderDcutr = nil, dialerDcutr = nil, dialerOptions = withoutDcutr
    )
    defer:
      await net.stop()
    let peerManager = net.responder.node.peerManager
    let dialerId = net.dialer.peerId()
    peerManager.connProbeTimeout = 500.milliseconds

    await net.connectWithoutPunch()
    let probeArrived = net.dialer.holdRelayedIdentify()
    await net.openDirect()
    let probing = peerManager.closeDeadConns(dialerId)
    await probeArrived.wait(FUTURE_TIMEOUT_MEDIUM)
    peerManager.addActiveStoreRequest(dialerId)
    await probing.wait(FUTURE_TIMEOUT_MEDIUM)
    check net.responder.hasOpenRelayedConnection(net.dialer)

  asyncTest "a punched address does not come before the relay route of the peer":
    let net =
      await startRelayNetwork(responderDcutr = nil, responderOptions = withoutDcutr)
    defer:
      await net.stop()
    let dialerId = net.dialer.peerId()
    let punchesBefore = outcomes("receiver", "dcutr", "ok")

    # The test starts the hole punch, so only the receiver dials.
    await net.dialer.connectThrough(net.relay, net.responder)
    let responderSwitch = net.responder.node.switch
    let stream = await responderSwitch.dial(dialerId, dcutr_core.DcutrCodec)
    defer:
      await stream.close()
    await stream.send(MsgType.Connect, responderSwitch.addressManager.boundAddrs)
    discard await stream.readLp(1024).wait(FUTURE_TIMEOUT_MEDIUM)
    await stream.send(MsgType.Sync, @[])
    checkUntilTimeout:
      outcomes("receiver", "dcutr", "ok") >= punchesBefore + 1

    let addrs = net.dialer.node.peerManager.getPeer(net.responder.peerId()).addrs
    check:
      net.dialer.hasDirectConnection(net.responder)
      addrs[0] in net.relay.routes()

  test "the default policy rejects addresses that are not global unicast":
    let blocked = [
      "/ip4/239.255.255.250/udp/1900/quic-v1", "/ip4/224.0.0.1/tcp/4001",
      "/ip4/240.0.0.1/tcp/4001", "/ip4/127.0.0.1/tcp/4001", "/ip4/192.168.1.5/tcp/4001",
      "/ip6/ff02::1/tcp/4001", "/ip6/fec0::1/tcp/4001",
      "/ip6/2002:7f00:0001::1/tcp/4001", "/ip6/64:ff9b::127.0.0.1/tcp/4001",
      "/ip6/::127.0.0.1/tcp/4001", "/dns4/example.com/tcp/4001",
    ].mapIt(address(it))
    let allowed = [
      "/ip4/93.184.216.34/tcp/4001", "/ip6/2606:2800:220:1:248:1893:25c8:1946/tcp/4001"
    ].mapIt(address(it))
    let policy = DcutrService.new().addressPolicy
    check policy.filterAddrs(blocked & allowed) == allowed
