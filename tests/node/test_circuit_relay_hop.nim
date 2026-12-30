{.used.}

import
  std/[importutils, sequtils, sets, strutils, tables, times],
  chronos,
  metrics,
  testutils/unittests,
  results,
  libp2p/[
    address_manager,
    local_peer_info,
    multiaddress,
    multistream,
    muxers/muxer,
    peerid,
    peerstore,
    switch,
  ],
  libp2p/protocols/protocol,
  libp2p/protocols/connectivity/relay/
    [client, messages, relay, relay_metrics, utils as relay_utils],
  libp2p/protocols/connectivity/autonat/types as autonat_types,
  libp2p_mix/[exit_layer, serialization]
import
  logos_delivery/conf/kernel_conf,
  logos_delivery/waku/[
    waku,
    waku_core/message/default_values,
    waku_relay/protocol,
    net/relay_route,
    node/circuit_relay_client,
    node/waku_node,
    node/peer_manager,
  ],
  ../testlib/[circuit_relay, futures, log_counter, stub_relay, testasync, wakucore]
import logos_delivery/waku/node/circuit_relay_hop {.all.}
from ../testlib/wakunode import defaultTestKernelConf

privateAccess(Waku)
privateAccess(CircuitRelayHopService)
privateAccess(LocalPeerInfo)
privateAccess(PeerManager)
privateAccess(Relay)

const
  LanAddress = "/ip4/192.168.77.7/tcp/4001"
  PublicAddress = "/ip4/93.184.216.34/tcp/4001"

proc openHopStreams(waku: Waku): int =
  ## The hop streams that this node serves now.
  var count = 0
  for muxers in waku.node.switch.connManager.getConnections().values():
    for muxer in muxers:
      count.inc(muxer.getStreams().countIt(it.protocol == relay_utils.RelayV2HopCodec))
  return count

proc activeReservations(): float64 =
  {.cast(gcsafe).}:
    return libp2p_relay_reservations_active.value()

proc newHopService(
    maxCircuits: int, maxCircuitsPerPeer: int, hasExternalAddress: bool
): CircuitRelayHopService =
  let conf = CircuitRelayHopConf(
    maxCircuits: maxCircuits, maxCircuitsPerPeer: Opt.some(maxCircuitsPerPeer)
  )
  return CircuitRelayHopService.new(conf, hasExternalAddress)

proc newPruningRelay(): (Switch, CircuitRelayHopService, PeerManager) =
  ## A hop server whose peer manager evicts each peer that has no protection.
  let relay = newRelayStubSwitch()
  let hopService = newHopService(
    DefaultCircuitRelayMaxCircuits,
    DefaultCircuitRelayMaxCircuitsPerPeer,
    hasExternalAddress = false,
  )
  relay.services.add(Service(hopService))
  let pm = PeerManager.new(relay)
  pm.isCircuitRelayReservationHolder = proc(
      peerId: PeerId
  ): bool {.gcsafe, raises: [].} =
    return hopService.hasActiveReservation(peerId)
  pm.inRelayPeersTarget = 0
  pm.outRelayPeersTarget = 0
  pm.evictionGrace = ZeroDuration
  pm.idleConnTimeout = ZeroDuration
  return (relay, hopService, pm)

proc announce(node: Switch, addrs: seq[string]) {.async.} =
  node.addressManager.setAnnouncedAddrs(addrs.mapIt(address(it)))
  await node.refreshAddresses()

proc startLanNode(): Future[(Switch, CircuitRelayHopService)] {.async.} =
  ## A node that announces only an address of its local network.
  let node = newTestSwitch(address = Opt.some(address("/ip4/0.0.0.0/tcp/0")))
  let hopService = newHopService(1, 1, hasExternalAddress = false)
  node.services.add(Service(hopService))
  await node.start()
  await node.announce(@[LanAddress])
  return (node, hopService)

proc serveHop(hopService: CircuitRelayHopService) {.async.} =
  hopService.onReachabilityChanged(NetworkReachability.Reachable)
  checkUntilTimeout:
    hopService.hopMounted

proc reserveOn(client, relay: Switch) {.async.} =
  let relayClient = CircuitRelayClient.new()
  relayClient.setup(client)
  let reserved = await relayClient.tryReserve(relay.peerInfo.peerId)
  check reserved.isOk()

proc nestedAddress(relay: Waku, text: string): MultiAddress =
  ## An address of `relay` that goes over a second relay.
  return address($newPeerId().routeOver(text) & "/p2p/" & $relay.peerId())

procSuite "Circuit Relay v2 Hop Server":
  asyncTest "a node with an external address serves hop although AutoNAT cannot reach it":
    let relayWaku = await newLoopbackWaku(
      externalAddress = true,
      setOptions = proc(conf: var KernelConf) =
        conf.nodeConf.transport.circuitRelayHop = CircuitRelayHopConf(
          reservationTtlSec: 1800,
          limitDurationSec: 600,
          limitDataBytes: 2097152,
          maxCircuits: 64,
          maxCircuitsPerPeer: Opt.some(8),
        ),
    )
    let clientWaku = await newLoopbackWaku(hop = false)
    await startNodes(@[relayWaku, clientWaku])
    defer:
      await stopNodes(@[clientWaku, relayWaku])

    relayWaku.circuitRelayHop.onReachabilityChanged(NetworkReachability.NotReachable)
    check:
      relayWaku.circuitRelayHop.hopMounted
      relay_utils.RelayV2HopCodec in relayWaku.protocols()

    await clientWaku.connect(relayWaku)
    let rsvp = await clientWaku.findRelayClient().reserve(relayWaku.peerId())
    let hopRelay = relayWaku.circuitRelayHop.hopRelay
    check:
      relayWaku.node.peerManager.isCircuitRelayReservationHolder(clientWaku.peerId())
      rsvp.addrs.len > 0
      rsvp.limitDuration == 600'u32
      rsvp.limitData == 2097152'u64
      hopRelay.maxCircuit == 64
      hopRelay.maxCircuitPerPeer == 8
      hopRelay.reservationTTL == initDuration(seconds = 1800)

  asyncTest "an external endpoint carries the local peer ID exactly once":
    let key = generateSecp256k1Key()
    let full = PublicAddress & "/p2p/" & $PeerId.init(key).get()
    let relay = await newLoopbackWaku(
      setOptions = proc(conf: var KernelConf) =
        conf.nodeConf.nodeKey = Opt.some(key)
        conf.nodeConf.transport.extMultiAddrs = @[full]
        conf.nodeConf.transport.extMultiAddrsOnly = true
    )
    let client = await newLoopbackWaku(hop = false)
    await startNodes(@[relay, client])
    defer:
      await stopNodes(@[client, relay])
    await client.connect(relay)
    let reservation = await client.findRelayClient().reserve(relay.peerId())
    check:
      relay.node.switch.peerAddrs == @[address(PublicAddress)]
      relay.node.info().listenAddresses == @[full]
      reservation.addrs == @[address(full)]

  asyncTest "an external endpoint cannot name a different destination":
    var conf = defaultTestKernelConf()
    conf.nodeConf.transport.extMultiAddrs = @[PublicAddress & "/p2p/" & $newPeerId()]
    let created = await Waku.new(conf)
    require created.isErr()
    check "local peer ID" in created.error

  asyncTest "a node without an external address serves hop while AutoNAT can reach it":
    let relayWaku = await newLoopbackWaku()
    let peerWaku = await newLoopbackWaku(hop = false)
    await startNodes(@[relayWaku, peerWaku])
    defer:
      await stopNodes(@[peerWaku, relayWaku])

    await peerWaku.connect(relayWaku)
    check:
      not relayWaku.circuitRelayHop.hopMounted
      relay_utils.RelayV2HopCodec notin relayWaku.protocols()

    # Identify push tells the connected peer about each change.
    let peerView = peerWaku.node.switch.peerStore[ProtoBook]
    await relayWaku.notifyReachability(NetworkReachability.Reachable)
    checkUntilTimeout:
      relayWaku.circuitRelayHop.hopMounted
      relay_utils.RelayV2HopCodec in peerView[relayWaku.peerId()]

    await relayWaku.notifyReachability(NetworkReachability.NotReachable)
    checkUntilTimeout:
      not relayWaku.circuitRelayHop.hopMounted
      relay_utils.RelayV2HopCodec notin peerView[relayWaku.peerId()]

  asyncTest "a restart forgets the reachability and adds no second hop handler":
    let waku = await newLoopbackWaku()
    let localPeerInfo = waku.node.switch.localPeerInfo
    proc hopHandlers(): int =
      return
        waku.node.switch.ms.handlers.countIt(relay_utils.RelayV2HopCodec in it.protos)

    await startNodes(@[waku])
    defer:
      await stopNodes(@[waku])
    await waku.circuitRelayHop.serveHop()
    let observerCount = localPeerInfo.observers.len
    check hopHandlers() == 1

    await stopNodes(@[waku])
    await startNodes(@[waku])
    check:
      not waku.circuitRelayHop.hopMounted
      hopHandlers() == 0
      localPeerInfo.observers.len == observerCount

    await waku.circuitRelayHop.serveHop()
    check hopHandlers() == 1

  asyncTest "a reachable node serves hop only while it announces a public address":
    const Name = "/dns4/relay.example.org/tcp/4001"
    let (relay, hopService) = await startLanNode()
    defer:
      await relay.stop()
    let notices = countLogs("Circuit-relay hop server stays off")
    defer:
      notices.stop()
    hopService.hopOffReportDelay = ZeroDuration
    hopService.onReachabilityChanged(NetworkReachability.Reachable)
    checkUntilTimeout:
      hopService.hopOffReport.finished()
    check:
      notices.count == atInfo(1)
      not hopService.hopMounted

    for text in [PublicAddress, Name]:
      await relay.announce(@[LanAddress, text])
      checkUntilTimeout:
        hopService.hopMounted
        relay_utils.RelayV2HopCodec in relay.peerInfo.protocols

      # The address of a relay that this node uses is not an address of this node.
      await relay.announce(@[LanAddress, $newPeerId().routeOver(Name)])
      checkUntilTimeout:
        not hopService.hopMounted
        relay_utils.RelayV2HopCodec notin relay.peerInfo.protocols

    # A node without a listen address is not a loopback node.
    relay.addressManager.setBoundAddrs(@[])
    await relay.announce(@[LanAddress])
    check not hopService.hopMounted

  asyncTest "hop starts when AutoNAT reports before the public address is announced":
    let relay = newTestSwitch(address = Opt.some(address("/ip4/0.0.0.0/tcp/0")))
    let hopService = newHopService(1, 1, hasExternalAddress = false)
    relay.services.add(Service(hopService))
    await relay.start()
    defer:
      await relay.stop()

    let manager = relay.addressManager
    let confirmed = address(PublicAddress)
    var announcedAtReport: seq[MultiAddress]
    manager.onReachabilityChange = proc(
        reachability: NetworkReachability
    ) {.async: (raises: [CancelledError]).} =
      announcedAtReport = relay.peerInfo.addrs
      hopService.onReachabilityChanged(reachability)
    manager.add(confirmed, AddrSource.Identify)
    manager.update(confirmed, AddrState.Confirmed)
    await relay.refreshAddresses()
    checkUntilTimeout:
      hopService.hopMounted
    check:
      announcedAtReport.len > 0
      confirmed notin announcedAtReport

  asyncTest "a node whose public address comes late logs no notice about hop":
    let (relay, hopService) = await startLanNode()
    defer:
      await relay.stop()
    let notices = countLogs("Circuit-relay hop server stays off")
    defer:
      notices.stop()

    # AutoNAT v1 has a result, but too few peers reported the public address yet.
    hopService.onReachabilityChanged(NetworkReachability.Reachable)
    let firstWait = hopService.hopOffReport
    await relay.refreshAddresses()
    check not firstWait.finished()

    # A new result starts a new wait.
    hopService.onReachabilityChanged(NetworkReachability.NotReachable)
    hopService.onReachabilityChanged(NetworkReachability.Reachable)
    checkUntilTimeout:
      firstWait.finished()
    check not hopService.hopOffReport.finished()

    await relay.announce(@[LanAddress, PublicAddress])
    checkUntilTimeout:
      hopService.hopMounted
    hopService.hopOffReportDelay = ZeroDuration
    await hopService.reportHopOff()
    check notices.count == 0

  asyncTest "each loss of the last public address starts a fresh diagnostic wait":
    let (relay, hop) = await startLanNode()
    defer:
      await relay.stop()
    await relay.announce(@[PublicAddress])
    hop.onReachabilityChanged(NetworkReachability.Reachable)
    await relay.announce(@[LanAddress])
    let first = hop.hopOffReport
    require not first.isNil()
    await relay.announce(@[LanAddress, "/ip4/192.168.77.8/tcp/4001"])
    check hop.hopOffReport == first
    await relay.announce(@[PublicAddress])
    checkUntilTimeout:
      first.finished()
      hop.hopOffReport.isNil()
    await relay.announce(@[LanAddress])
    check:
      not hop.hopOffReport.isNil()
      hop.hopOffReport != first

  asyncTest "a result that comes before the start also starts the wait for the notice":
    let node = newTestSwitch(address = Opt.some(address("/ip4/0.0.0.0/tcp/0")))
    node.addressManager.setAnnouncedAddrs(@[address(LanAddress)])
    let hopService = newHopService(1, 1, hasExternalAddress = false)
    hopService.onReachabilityChanged(NetworkReachability.Reachable)
    check hopService.hopOffReport.isNil()

    await node.start()
    defer:
      await hopService.stop(node)
      await node.stop()
    await hopService.start(node)
    check:
      not hopService.hopMounted
      not hopService.hopOffReport.isNil()
      not hopService.hopOffReport.finished()

  asyncTest "only a change of the addresses makes the hop server check its state":
    let (relay, hopService) = await startLanNode()
    defer:
      await relay.stop()
    let sync = hopService.syncFut

    relay.localPeerInfo.addProtocol(ProtoCodec("/test/other/1.0.0"))
    check hopService.syncFut == sync

    await relay.announce(@[LanAddress, "/ip4/192.168.77.8/tcp/4001"])
    check hopService.syncFut != sync

  asyncTest "a stop ends the wait that comes before the notice":
    let (relay, hopService) = await startLanNode()
    defer:
      await relay.stop()

    hopService.onReachabilityChanged(NetworkReachability.Reachable)
    let wait = hopService.hopOffReport
    check not wait.finished()
    await hopService.stop(relay)

    check:
      wait.finished()
      hopService.hopOffReport.isNil()

  asyncTest "a hop change signs no new ENR":
    let waku = await newLoopbackWaku()
    await startNodes(@[waku])
    defer:
      await stopNodes(@[waku])
    let seqNum = waku.node.enr.seqNum

    waku.circuitRelayHop.onReachabilityChanged(NetworkReachability.Reachable)
    checkUntilTimeout:
      waku.circuitRelayHop.hopMounted
    waku.circuitRelayHop.onReachabilityChanged(NetworkReachability.NotReachable)
    checkUntilTimeout:
      not waku.circuitRelayHop.hopMounted

    check waku.node.enr.seqNum == seqNum

  asyncTest "a hop change does not crash a suspended Mix exit handler":
    let waku = await newLoopbackWaku()
    let gate = newAsyncEvent()
    let entered = newFuture[void]("entered-exit-handler")
    const TestExitCodec = "/test/mix-exit-suspend/1.0.0"

    let exitProto = LPProtocol(codecs: @[ProtoCodec(TestExitCodec)])
    exitProto.handler = proc(
        stream: Stream, proto: ProtoCodec
    ) {.async: (raises: [CancelledError]).} =
      if not entered.finished():
        entered.complete()
      await gate.wait()
    waku.node.switch.mount(exitProto)
    await startNodes(@[waku])
    defer:
      gate.fire()
      await stopNodes(@[waku])

    let exitLayer = ExitLayer.init(
      switch = waku.node.switch,
      onReplyDialer = proc(
          surb: SURB, message: seq[byte]
      ) {.async: (raises: [CancelledError]).} =
        discard,
      destReadBehaviors = newTable[string, DestReadBehavior](),
    )
    let exitFut = exitLayer.onMessage(TestExitCodec, @[byte(42)], Hop(), @[])
    let handlerEntered = await entered.withTimeout(FUTURE_TIMEOUT_MEDIUM)
    require handlerEntered

    # The exit layer iterates `ms.handlers` while its handler is suspended.
    let handlerCount = waku.node.switch.ms.handlers.len
    waku.circuitRelayHop.onReachabilityChanged(NetworkReachability.Reachable)
    checkUntilTimeout:
      waku.circuitRelayHop.hopMounted
    waku.circuitRelayHop.onReachabilityChanged(NetworkReachability.NotReachable)
    checkUntilTimeout:
      not waku.circuitRelayHop.hopMounted
    check waku.node.switch.ms.handlers.len == handlerCount

    gate.fire()
    await exitFut

  asyncTest "a silent hop stream is reset":
    let relayWaku = await newLoopbackWaku(externalAddress = true)
    let clientWaku = await newLoopbackWaku(hop = false)
    await startNodes(@[relayWaku, clientWaku])
    relayWaku.circuitRelayHop.hopRelay.hopReadTimeout = chronos.milliseconds(200)
    defer:
      await stopNodes(@[clientWaku, relayWaku])

    await clientWaku.connect(relayWaku)
    let stream =
      await clientWaku.node.switch.dial(relayWaku.peerId(), relay_utils.RelayV2HopCodec)
    defer:
      await stream.close()

    expect LPStreamResetError:
      discard await stream.readLp(1024).wait(FUTURE_TIMEOUT_MEDIUM)

  asyncTest "a peer with all its circuits open can renew its reservation":
    const MaxCircuits = 8
    let relayWaku = await newLoopbackWaku(
      externalAddress = true,
      setOptions = proc(conf: var KernelConf) =
        conf.nodeConf.transport.circuitRelayHop.maxCircuitsPerPeer =
          Opt.some(MaxCircuits),
    )
    let clientWaku = await newLoopbackWaku(hop = false)
    await startNodes(@[relayWaku, clientWaku])
    # The silent streams of this test must not time out before its last check.
    relayWaku.circuitRelayHop.hopRelay.hopReadTimeout = chronos.minutes(1)
    await clientWaku.connect(relayWaku)
    var streams: seq[Stream]
    defer:
      await allFutures(streams.mapIt(it.close()))
      await stopNodes(@[clientWaku, relayWaku])

    # A silent hop stream counts against the same limit as the stream of a circuit.
    proc openTo(count: int) {.async.} =
      while streams.len < count:
        let stream = await clientWaku.node.switch.dial(
          relayWaku.peerId(), relay_utils.RelayV2HopCodec
        )
        streams.add(stream)
      checkUntilTimeout:
        relayWaku.openHopStreams() == count

    let client = clientWaku.findRelayClient()
    await openTo(MaxCircuits)
    let renewed = await client.tryReserve(relayWaku.peerId())
    check renewed.isOk()

    await openTo(MaxCircuits + 1)
    let refused = await client.tryReserve(relayWaku.peerId())
    check refused.isErr()

  asyncTest "a relay with no free reservation renews the reservation of a peer":
    let relay = newTestSwitch()
    let hopService = newHopService(1, 1, hasExternalAddress = true)
    relay.services.add(Service(hopService))
    let (holder, other) = (newTestSwitch(), newTestSwitch())
    await allFutures(relay.start(), holder.start(), other.start())
    defer:
      await allFutures(relay.stop(), holder.stop(), other.stop())
    let (relayId, holderId) = (relay.peerInfo.peerId, holder.peerInfo.peerId)
    for peer in [holder, other]:
      await peer.connect(relayId, relay.peerInfo.addrs)

    await holder.reserveOn(relay)
    let firstExpiry = hopService.hopRelay.rsvp[holderId]
    let otherClient = CircuitRelayClient.new()
    otherClient.setup(other)
    let refused = await otherClient.tryReserve(relayId)
    check refused.isErr()

    await holder.reserveOn(relay)
    check hopService.hopRelay.rsvp[holderId] > firstExpiry

  asyncTest "a peer that leaves right after its request keeps no reservation":
    let relay = newTestSwitch()
    let hopService = newHopService(1, 1, hasExternalAddress = true)
    relay.services.add(Service(hopService))
    let (leaver, other) = (newTestSwitch(), newTestSwitch())
    await allFutures(relay.start(), leaver.start(), other.start())
    defer:
      await allFutures(relay.stop(), leaver.stop(), other.stop())
    let (relayId, leaverId) = (relay.peerInfo.peerId, leaver.peerInfo.peerId)
    for peer in [leaver, other]:
      await peer.connect(relayId, relay.peerInfo.addrs)

    proc servesLeaver(): bool =
      let muxers = relay.connManager.getConnections(leaverId).valueOr(@[])
      return
        muxers.anyIt(it.getStreams().anyIt(it.protocol == relay_utils.RelayV2HopCodec))

    let stream = await leaver.dial(relayId, relay_utils.RelayV2HopCodec)
    checkUntilTimeout:
      servesLeaver()

    # The request and the end of the TCP connection get to the relay together.
    # This closes the connection and leaves the muxer, so the peer sends no GoAway.
    await stream.writeLp(encode(HopMessage(msgType: Opt.some(HopMessageType.Reserve))))
    await leaver.connManager.selectMuxer(relayId).connection.close()
    checkUntilTimeout:
      not relay.isConnected(leaverId)

    check not hopService.hasActiveReservation(leaverId)
    # The relay can hold only one reservation, and it must be free.
    await other.reserveOn(relay)

  asyncTest "a reservation ends when hop stops":
    let relay = newTestSwitch()
    let hopService = newHopService(1, 1, hasExternalAddress = false)
    relay.services.add(Service(hopService))
    let (holder, other) = (newTestSwitch(), newTestSwitch())
    await allFutures(relay.start(), holder.start(), other.start())
    defer:
      await allFutures(relay.stop(), holder.stop(), other.stop())
    let (holderId, otherId) = (holder.peerInfo.peerId, other.peerInfo.peerId)
    for peer in [holder, other]:
      await peer.connect(relay.peerInfo.peerId, relay.peerInfo.addrs)

    await hopService.serveHop()
    await holder.reserveOn(relay)
    check hopService.hasActiveReservation(holderId)

    hopService.onReachabilityChanged(NetworkReachability.NotReachable)
    checkUntilTimeout:
      not hopService.hopMounted
    check not hopService.hasActiveReservation(holderId)

    # `Relay` dropped the reservation when it stopped, so the peer has no protection.
    await hopService.serveHop()
    check not hopService.hasActiveReservation(holderId)

    # The relay can hold only one reservation, and it must be free.
    await other.reserveOn(relay)
    check hopService.hasActiveReservation(otherId)

    await relay.stop()
    check not hopService.hasActiveReservation(otherId)

  asyncTest "an open circuit ends when hop stops":
    let relay = await newLoopbackWaku()
    let client = await newLoopbackWaku(hop = false, client = true)
    let dialer = await newLoopbackWaku(hop = false)
    await startNodes(@[relay, client, dialer])
    defer:
      await stopNodes(@[dialer, client, relay])
    await relay.circuitRelayHop.serveHop()
    await client.reserveOn(relay)
    await dialer.connectThrough(relay, client)
    check dialer.node.switch.isConnected(client.peerId())

    relay.circuitRelayHop.onReachabilityChanged(NetworkReachability.NotReachable)
    checkUntilTimeout:
      not dialer.node.switch.isConnected(client.peerId())
    check:
      dialer.node.switch.isConnected(relay.peerId())
      client.node.switch.isConnected(relay.peerId())

  asyncTest "a reservation keeps only the addresses of its relay":
    let hostile = await newLoopbackWaku(hop = false)
    let client = await newLoopbackWaku(hop = false)
    let own = address("/ip4/192.0.2.1/tcp/4001/p2p/" & $hostile.peerId())
    let answer = @[
      address("/ip4/192.0.2.2/tcp/4001/p2p/" & $newPeerId()),
      address("/ip4/192.0.2.3/tcp/4001"),
      hostile.nestedAddress("/ip4/192.0.2.4/tcp/4001"),
      own,
    ]
    hostile.mountFalseRelay(
      proc(): seq[MultiAddress] {.gcsafe, raises: [].} =
        answer
    )
    await startNodes(@[hostile, client])
    defer:
      await stopNodes(@[client, hostile])

    await client.connect(hostile)
    let rsvp = await client.findRelayClient().reserve(hostile.peerId())
    check rsvp.addrs == @[own]

  asyncTest "a reservation without an address of its relay is refused":
    let hostile = await newLoopbackWaku(hop = false)
    let client = await newLoopbackWaku(hop = false)
    let foreign = @[
      address("/ip4/192.0.2.2/tcp/4001/p2p/" & $newPeerId()),
      address("/ip4/192.0.2.3/tcp/4001"),
    ]
    let nested = @[hostile.nestedAddress("/ip4/192.0.2.4/tcp/4001")]
    var answer: seq[MultiAddress]
    hostile.mountFalseRelay(
      proc(): seq[MultiAddress] {.gcsafe, raises: [].} =
        answer
    )
    await startNodes(@[hostile, client])
    defer:
      await stopNodes(@[client, hostile])

    await client.connect(hostile)
    for addrs in [newSeq[MultiAddress](), foreign, nested]:
      answer = addrs
      let reserved = await client.findRelayClient().tryReserve(hostile.peerId())
      check reserved.isErr()

  asyncTest "a relay on a public IP address can give only public addresses":
    let relay = await newLoopbackWaku(hop = false)
    let client = await newLoopbackWaku(hop = false)
    proc addressesOf(texts: seq[string]): seq[MultiAddress] =
      return texts.mapIt(address(it & "/p2p/" & $relay.peerId()))

    let public = addressesOf(
      @[
        "/ip4/93.184.216.34/tcp/4001", "/ip4/93.184.216.34/udp/4001/quic-v1",
        "/dns4/relay.example.org/tcp/443/wss",
      ]
    )
    let private = addressesOf(
      @[
        "/ip4/127.0.0.1/tcp/4001", "/ip4/192.168.77.7/tcp/4001",
        "/ip4/10.0.0.7/udp/4001/quic-v1", "/ip4/0.0.0.0/tcp/4001", "/ip6/::1/tcp/4001",
      ]
    )
    var answer: seq[MultiAddress]
    relay.mountFalseRelay(
      proc(): seq[MultiAddress] {.gcsafe, raises: [].} =
        answer
    )
    await startNodes(@[relay, client])
    defer:
      await stopNodes(@[client, relay])

    await client.connect(relay)
    let connection =
      client.node.switch.connManager.selectMuxer(relay.peerId()).connection
    let relayClient = client.findRelayClient()
    for remote in ["/ip4/93.184.216.34/tcp/4001", "/ip6/::ffff:93.184.216.34/tcp/4001"]:
      connection.observedAddr = Opt.some(address(remote))
      answer = private & public
      let filtered = await relayClient.reserve(relay.peerId())
      answer = private
      let refused = await relayClient.tryReserve(relay.peerId())
      check:
        filtered.addrs == public
        refused.isErr()

    # A relay in the local network can give its private addresses.
    # No peer can dial a wildcard address, so libp2p removes it.
    connection.observedAddr = Opt.some(address("/ip4/192.168.77.7/tcp/4001"))
    let unchanged = await relayClient.reserve(relay.peerId())
    check unchanged.addrs == private.filterIt("/ip4/0.0.0.0/" notin $it)

  asyncTest "a node asks a relay again after a reservation without an address":
    let relay = await newLoopbackWaku(hop = false)
    let client = await newLoopbackWaku(hop = false, client = true)
    let own = address("/ip4/192.0.2.1/tcp/4001/p2p/" & $relay.peerId())
    var requests = 0
    relay.mountFalseRelay(
      proc(): seq[MultiAddress] {.gcsafe, raises: [].} =
        requests.inc()
        if requests == 1:
          return @[]
        return @[own]
    )
    await startNodes(@[relay, client])
    defer:
      await stopNodes(@[client, relay])

    await client.reserveOn(relay)
    check requests == 2

  asyncTest "a relay can open 32 STOP streams to its client":
    let relay = await newLoopbackWaku(externalAddress = true)
    let client = await newLoopbackWaku(hop = false, client = true)
    await startNodes(@[relay, client])
    var streams: seq[Stream]
    defer:
      await allFutures(streams.mapIt(it.close()))
      await stopNodes(@[client, relay])
    await client.reserveOn(relay)

    proc openStop(): Future[bool] {.async.} =
      let stream = await relay.node.switch.connManager.getStream(client.peerId())
      streams.add(stream)
      return await MultistreamSelect.select(stream, relay_utils.RelayV2StopCodec)

    proc openStops(): int =
      let muxers = client.node.switch.connManager.getConnections(relay.peerId())
      return muxers.valueOr(@[]).mapIt(it.getStreams()).concat().countIt(
          it.protocol == relay_utils.RelayV2StopCodec and it.dir == Direction.In and
            not it.closed()
        )

    for _ in 1 .. 32:
      let accepted = await openStop()
      check accepted
    let oneMore = await openStop()
    check:
      not oneMore
      openStops() == 32

    await streams[0].close()
    checkUntilTimeout:
      openStops() == 31

    # The client closes a stream that it refuses, and the relay keeps its end open.
    client.findRelayClient().allowInboundStop = nil
    let accepted = await openStop()
    let answer = await streams[^1].refusal()
    check:
      accepted
      answer.status == Opt.some(StatusV2.PermissionDenied)
      openStops() == 31

  asyncTest "idle pruning spares a peer until its connection and its reservation end":
    let (relay, hopService, pm) = newPruningRelay()
    let (holder, other) = (newRelayStubSwitch(), newRelayStubSwitch())
    await allFutures(relay.start(), holder.start(), other.start())
    defer:
      await allFutures(relay.stop(), holder.stop(), other.stop())
    let (holderId, otherId) = (holder.peerInfo.peerId, other.peerInfo.peerId)
    let relayId = relay.peerInfo.peerId

    proc isIdleRelayPeer(peerId: PeerId): bool =
      return
        WakuRelayCodec in relay.peerStore[ProtoBook][peerId] and
        pm.connectedSince(peerId).isSome() and
        not pm.hasStreamOtherThan(peerId, WakuRelayCodec)

    await hopService.serveHop()
    for peer in [holder, other]:
      await peer.connect(relayId, relay.peerInfo.addrs)
    await holder.reserveOn(relay)
    checkUntilTimeout:
      isIdleRelayPeer(holderId)
      isIdleRelayPeer(otherId)

    await pm.pruneIdleConns(WakuRelayCodec)
    checkUntilTimeout:
      not relay.isConnected(otherId)
    check:
      relay.isConnected(holderId)
      hopService.hasActiveReservation(holderId)

    await holder.disconnect(relayId)
    checkUntilTimeout:
      not hopService.hasActiveReservation(holderId)
    await holder.connect(relayId, relay.peerInfo.addrs)
    checkUntilTimeout:
      isIdleRelayPeer(holderId)
    await pm.pruneIdleConns(WakuRelayCodec)
    checkUntilTimeout:
      not relay.isConnected(holderId)

  asyncTest "inbound pruning spares a relay peer with a reservation until hop stops":
    let (relay, hopService, pm) = newPruningRelay()
    let (holder, other) = (newRelayStubSwitch(), newRelayStubSwitch())
    await allFutures(relay.start(), holder.start(), other.start())
    defer:
      await allFutures(relay.stop(), holder.stop(), other.stop())
    let (holderId, otherId) = (holder.peerInfo.peerId, other.peerInfo.peerId)

    await hopService.serveHop()
    for peer in [holder, other]:
      await peer.openRelayStream(relay)
    await holder.reserveOn(relay)
    checkUntilTimeout:
      pm.connectedPeers(WakuRelayCodec)[0].toHashSet() == toHashSet([holderId, otherId])
      pm.connectedSince(holderId).isSome()
      pm.connectedSince(otherId).isSome()
      not pm.hasStreamOtherThan(holderId, WakuRelayCodec)

    await pm.connectToRelayPeers()
    checkUntilTimeout:
      not relay.isConnected(otherId)
    check:
      relay.isConnected(holderId)
      hopService.hasActiveReservation(holderId)

    hopService.onReachabilityChanged(NetworkReachability.NotReachable)
    checkUntilTimeout:
      not hopService.hopMounted
    check not hopService.hasActiveReservation(holderId)
    await pm.connectToRelayPeers()
    checkUntilTimeout:
      not relay.isConnected(holderId)

  asyncTest "the ip colocation limit also applies to a peer that holds a reservation":
    let relayWaku = await newLoopbackWaku(externalAddress = true)
    let holder = await newLoopbackWaku(relay = false, hop = false)
    let newcomer = await newLoopbackWaku(relay = false, hop = false)
    await startNodes(@[relayWaku, holder, newcomer])
    defer:
      await stopNodes(@[newcomer, holder, relayWaku])

    await holder.connect(relayWaku)
    let reserved = await holder.findRelayClient().tryReserve(relayWaku.peerId())
    check:
      reserved.isOk()
      relayWaku.circuitRelayHop.hasActiveReservation(holder.peerId())

    relayWaku.node.peerManager.colocationLimit = 1
    await newcomer.connect(relayWaku)
    checkUntilTimeout:
      not relayWaku.node.switch.isConnected(holder.peerId())
    check relayWaku.node.switch.isConnected(newcomer.peerId())

  asyncTest "a peer that leaves while hop is off keeps the reservation gauge at zero":
    let relayWaku = await newLoopbackWaku()
    let clientA = await newLoopbackWaku(hop = false)
    let clientB = await newLoopbackWaku(hop = false)
    await startNodes(@[relayWaku, clientA, clientB])
    defer:
      await stopNodes(@[clientB, clientA, relayWaku])

    relayWaku.circuitRelayHop.onReachabilityChanged(NetworkReachability.Reachable)
    checkUntilTimeout:
      relayWaku.circuitRelayHop.hopMounted
    for client in [clientA, clientB]:
      await client.connect(relayWaku)
      let reserved = await client.findRelayClient().tryReserve(relayWaku.peerId())
      check reserved.isOk()
    checkUntilTimeout:
      activeReservations() == 2.0

    relayWaku.circuitRelayHop.onReachabilityChanged(NetworkReachability.NotReachable)
    checkUntilTimeout:
      not relayWaku.circuitRelayHop.hopMounted
    await relayWaku.node.switch.disconnect(clientA.peerId())
    checkUntilTimeout:
      not relayWaku.node.switch.isConnected(clientA.peerId())
    check activeReservations() == 0.0

  asyncTest "edge and disabled core nodes have no hop service":
    let edgeWaku = await newLoopbackWaku(externalAddress = true, relay = false)
    let disabledWaku = await newLoopbackWaku(externalAddress = true, hop = false)
    await startNodes(@[edgeWaku, disabledWaku])
    defer:
      await stopNodes(@[disabledWaku, edgeWaku])

    check:
      edgeWaku.circuitRelayHop.isNil()
      disabledWaku.circuitRelayHop.isNil()
      relay_utils.RelayV2HopCodec notin edgeWaku.protocols()
      relay_utils.RelayV2HopCodec notin disabledWaku.protocols()

suite "Circuit Relay v2 Client":
  asyncTest "a node behind NAT gets a full size message over its reserved relay":
    let relayWaku = await newLoopbackWaku(externalAddress = true)
    let natWaku = await newLoopbackWaku(hop = false, client = true)
    let dialerWaku = await newLoopbackWaku(hop = false)
    natWaku.mountEcho()
    await startNodes(@[relayWaku, natWaku, dialerWaku])
    defer:
      await stopNodes(@[dialerWaku, natWaku, relayWaku])

    await natWaku.reserveOn(relayWaku)
    await dialerWaku.connectThrough(relayWaku, natWaku)
    let message = newSeqWith(DefaultMaxWakuMessageSize.int, byte(7))
    let reply = await dialerWaku.sendEcho(natWaku, message)
    check reply == message

    # A reachable node drops its reservations, so no relay can open a STOP stream.
    await natWaku.notifyReachability(NetworkReachability.Reachable)
    check not natWaku.findRelayClient().allowInboundStop(relayWaku.peerId())

  asyncTest "a STOP stream from a relay without a reservation is refused":
    let victimWaku = await newLoopbackWaku(hop = false, client = true)
    let attackerWaku = await newLoopbackWaku(externalAddress = true)
    await startNodes(@[victimWaku, attackerWaku])
    defer:
      await stopNodes(@[attackerWaku, victimWaku])

    await attackerWaku.connect(victimWaku)
    let stopStream = await attackerWaku.node.switch.dial(
      victimWaku.peerId(), relay_utils.RelayV2StopCodec
    )
    defer:
      await stopStream.close()
    let source = newPeerId()
    let stopMsg = StopMessage(
      msgType: Opt.some(StopMessageType.Connect),
      peer: Opt.some(Peer(peerId: Opt.some(source), addrs: @[])),
    )
    await stopStream.writeLp(encode(stopMsg))

    let answer = await stopStream.refusal()
    check:
      answer.status == Opt.some(StatusV2.PermissionDenied)
      not victimWaku.node.switch.isConnected(source)

  asyncTest "a node serves STOP and refuses circuit relay v1":
    let waku = await newLoopbackWaku(hop = false)
    let peerWaku = await newLoopbackWaku(hop = false)
    await startNodes(@[waku, peerWaku])
    defer:
      await stopNodes(@[peerWaku, waku])
    check:
      relay_utils.RelayV2StopCodec in waku.protocols()
      relay_utils.RelayV1Codec notin waku.protocols()

    await peerWaku.connect(waku)
    expect DialFailedError:
      let stream =
        await peerWaku.node.switch.dial(waku.peerId(), relay_utils.RelayV1Codec)
      await stream.close()

  test "relay peer ids come from the circuit addresses":
    let (relayA, relayB, target) = (newPeerId(), newPeerId(), newPeerId())
    let addrs = [
      "/ip4/192.0.2.1/tcp/4001",
      "/ip4/192.0.2.1/tcp/4001/p2p/" & $target,
      "/ip4/192.0.2.2/tcp/4001/p2p/" & $relayB & "/p2p-circuit",
      "/ip4/192.0.2.3/udp/4001/quic-v1/p2p/" & $relayA & "/p2p-circuit",
      "/ip4/192.0.2.2/udp/4001/quic-v1/p2p/" & $relayB & "/p2p-circuit",
      "/ip4/192.0.2.4/tcp/4001/p2p-circuit",
      "/p2p-circuit",
    ].mapIt(MultiAddress.init(it).get())

    check extractRelayPeerIds(addrs) == @[relayB, relayA]
