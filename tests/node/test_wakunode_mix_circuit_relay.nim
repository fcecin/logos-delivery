{.used.}

import std/[algorithm, importutils, sequtils, sets, tables]
import
  chronos,
  results,
  stew/byteutils,
  testutils/unittests,
  libp2p/[address_manager, multiaddress, multicodec, peerid, peerinfo, switch, wire],
  libp2p/crypto/crypto,
  libp2p/nameresolving/mockresolver,
  libp2p/protocols/protocol,
  libp2p/protocols/connectivity/autonat/types as autonat_types,
  libp2p/protocols/connectivity/relay/relay as libp2p_relay,
  libp2p/services/autorelayservice,
  libp2p_mix/[curve25519, mix_protocol, serialization, sphinx]
import
  logos_delivery/api/events/kernel_events,
  logos_delivery/conf/kernel_conf,
  logos_delivery/waku/[
    waku,
    waku_core,
    waku_mix,
    net/net_config,
    net/relay_route,
    node/health_monitor/mix_readiness,
    node/mix_relay_routes {.all.},
    node/relay_reservations,
    node/waku_node {.all.},
    node/waku_node/lightpush,
    node/waku_node/relay,
    rln/rln_plugin,
  ],
  ../testlib/[circuit_relay, log_counter, mix_peers, testasync, wakucore, wakunode]

privateAccess(AutoRelayService)
privateAccess(Waku)
privateAccess(WakuNode)

const
  NumMixCores = 4
  RelayName = "relay.example.org"
  DnsRelay = "/dns4/" & RelayName
  RelayIp = "93.184.216.34"
  PublicHost = "/ip4/" & RelayIp & "/tcp/4001"
  ReplyWarning = "Mix replies to this node can fail"
  NoAddressWarning = "No announced address can carry mix replies"
  NoRelayRouteWarning = "Mix has no relay route for its replies"
  UnusableRouteWarning = "Mix cannot use a relay route for its replies"

type
  CredentialRef = ref object
    value: ReplyCredential

  RelayResolver = ref object of MockResolver
    ## Knows only `RelayName`, and counts its lookups.
    lookups: int
    gate: AsyncEvent ## Holds each answer, when it is not nil.
    ignoresCancel: bool ## A lookup at the gate does not end when it is cancelled.

  FailingProtocol = ref object of LPProtocol
    ## Ends the start of its node, after the node knows its addresses.
    atStart: proc() {.gcsafe, raises: [].}

method start(self: FailingProtocol) {.async: (raises: [CancelledError]).} =
  self.atStart()
  raise newException(CancelledError, "This protocol does not start")

method resolveIp*(
    self: RelayResolver, address: string, port: Port, domain: Domain = Domain.AF_UNSPEC
): Future[seq[TransportAddress]] {.
    async: (raises: [CancelledError, TransportAddressError])
.} =
  self.lookups.inc()
  if not self.gate.isNil():
    if self.ignoresCancel:
      await noCancel self.gate.wait()
    else:
      await self.gate.wait()
  return await procCall MockResolver(self).resolveIp(address, port, domain)

proc setAnswer(resolver: RelayResolver, ip: string) =
  resolver.ipResponses[(RelayName, false)] = @[ip]

proc useResolver(waku: Waku, answer = ""): RelayResolver {.discardable.} =
  ## The node then does each lookup for Mix with this resolver.
  ## Without an `answer`, each lookup fails.
  let resolver = RelayResolver()
  if answer.len > 0:
    resolver.setAnswer(answer)
  waku.node.switch.nameResolver = resolver
  return resolver

proc withQuic(conf: var KernelConf) {.gcsafe, raises: [].} =
  conf.nodeConf.transport.quic = true

proc withWebSocket(conf: var KernelConf) {.gcsafe, raises: [].} =
  conf.nodeConf.transport.websocket = Opt.some(WebSocketConf(port: Port(0)))

proc announceOnly(
    conf: var KernelConf, addresses: varargs[string]
) {.gcsafe, raises: [].} =
  conf.nodeConf.transport.extMultiAddrs = @addresses
  conf.nodeConf.transport.extMultiAddrsOnly = true

proc withMix(allowAllAddresses: bool, setOptions: SetOptions = nil): SetOptions =
  return proc(conf: var KernelConf) {.gcsafe, raises: [].} =
    conf.protocolsConf.mix.enabled = true
    conf.protocolsConf.mix.allowAllAddresses = allowAllAddresses
    if not setOptions.isNil():
      setOptions(conf)

proc withConfiguredRoutes(
    routes: seq[MultiAddress], maxRelays = DefaultCircuitRelayMaxRelays
): SetOptions =
  ## Mix on a node whose operator set `routes` with `--ext-multiaddr`.
  ## The nodes of the tests have loopback addresses, so Mix accepts all addresses.
  return withMix(
    allowAllAddresses = true,
    proc(conf: var KernelConf) {.gcsafe, raises: [].} =
      conf.nodeConf.transport.circuitRelayMaxRelays = maxRelays
      conf.nodeConf.transport.extMultiAddrs = routes.mapIt($it),
  )

proc setReservation(sender: Waku, route: MultiAddress) =
  # Isolate DNS timing from the relay connection and reservation protocol.
  sender.reservations.autoRelayService.relayAddresses[route.relayOf().get()] = @[route]

proc withReservedRoute(route: MultiAddress): Future[Waku] {.async.} =
  let sender =
    await newLoopbackWaku(client = true, setOptions = withConfiguredRoutes(@[route]))
  sender.setReservation(route)
  return sender

proc selfHop(waku: Waku): Opt[MultiAddress] =
  return waku.node.wakuMix.selfHop()

proc newReplyBlock(sender, responder: Waku): (SURB, CredentialRef) =
  ## A reply block from `sender` with which `responder` sends one reply.
  var reply = sender.node.wakuMix.createSurb(
    MixDestination.exitNode(responder.peerId())
  ).valueOr:
    raiseAssert "Failed to create a reply block: " & error
  return (reply.surb, CredentialRef(value: move(reply.credential)))

proc hasRelayedConnection(waku: Waku, peers: seq[Waku]): bool =
  return peers.anyIt(
    waku.node.switch.connManager.getConnections(it.peerId()).valueOr(@[]).anyIt(
      it.connection.isRelayed()
    )
  )

proc checkReplies(relay: Waku) {.async.} =
  ## A node behind NAT gets a Mix reply and a Lightpush answer over `relay`.
  var cores: seq[Waku]
  for _ in 0 ..< NumMixCores:
    let core = await newLoopbackWaku(
      hop = false,
      setOptions = withMix(
        allowAllAddresses = true,
        proc(conf: var KernelConf) {.gcsafe, raises: [].} =
          conf.protocolsConf.lightpush.enabled = true
          conf.nodeConf.transport.dcutr = false,
      ),
    )
    cores.add(core)
  let sender = await newLoopbackWaku(
    relay = false,
    client = true,
    setOptions = withMix(
      allowAllAddresses = true,
      proc(conf: var KernelConf) {.gcsafe, raises: [].} =
        conf.nodeConf.transport.dcutr = false,
    ),
  )
  sender.useResolver("127.0.0.1")
  await startNodes(cores & sender)
  defer:
    await stopNodes(sender & cores)

  proc ignoreMessage(topic: PubsubTopic, message: WakuMessage) {.async.} =
    discard

  for core in cores:
    let subscribed =
      core.node.subscribe((kind: PubsubSub, topic: DefaultPubsubTopic), ignoreMessage)
    require subscribed.isOk()

  # No core knows an address of the sender.
  let members = cores.mapIt(
    RemotePeerInfo.init(
      it.peerId(),
      it.node.switch.peerInfo.addrs,
      mixPubKey = it.node.wakuMix.currentMixPubKey(),
    )
  )
  for i, core in cores:
    for j, member in members:
      if i != j:
        core.node.peerManager.addTestMixPeer(member)
  for member in members:
    sender.node.peerManager.addTestMixPeer(member)

  await sender.reserveOn(relay)
  let boundAddr = relay.node.switch.addressManager.boundAddrs[0]
  checkUntilTimeout:
    sender.selfHop() == Opt.some(relay.peerId().routeOver($boundAddr))

  let (replyBlock, credential) = sender.newReplyBlock(cores[0])
  let received = newFuture[string]("mix reply")
  let registered = sender.node.wakuMix.registerRawSurbReplyHandler(
    proc(
        reply: RawSurbReply
    ): Future[RawSurbReplyDisposition] {.async: (raises: [CancelledError]).} =
      let message = recoverReply(credential.value, reply).valueOr:
        return RawSurbReplyDisposition.Unhandled
      if not received.finished():
        received.complete(string.fromBytes(message))
      return RawSurbReplyDisposition.Handled
  )
  require registered.isOk()
  defer:
    sender.node.wakuMix.unregisterRawSurbReplyHandler()

  let sent = await cores[0].node.wakuMix.sendSurbReply(replyBlock, toBytes("reply"))
  require sent.isOk()
  let arrived = await received.withTimeout(chronos.seconds(20))
  require arrived
  check:
    received.read() == "reply"
    sender.hasRelayedConnection(cores)

  let message = WakuMessage(
    payload: toBytes("request"),
    contentTopic: DefaultContentTopic,
    timestamp: getNowInNanosecondTime(),
  )
  let published = await sender.node.lightpushPublish(
    Opt.some(DefaultPubsubTopic), message, Opt.some(members[0]), mixify = true
  )
  check published.isOk()

procSuite "Mix Replies over a Circuit Relay":
  asyncTest "a node behind NAT gets its Mix replies at its relay":
    let relay = await newLoopbackWaku(externalAddress = true)
    let sender = await newLoopbackWaku(
      client = true, setOptions = withMix(allowAllAddresses = true)
    )
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[sender, relay])
    let node = sender.node
    let direct = sender.selfHop()
    check direct == Opt.some(node.switch.peerInfo.addrs[0])

    await sender.reserveOn(relay)
    let relayed = Opt.some(relay.routes()[0])
    checkUntilTimeout:
      sender.selfHop() == relayed
    check node.wakuMix.selfHopUsable()

    node.setNodeReachability(NetworkReachability.Reachable)
    check sender.selfHop() == direct
    node.setNodeReachability(NetworkReachability.NotReachable)
    check sender.selfHop() == relayed

    await node.switch.disconnect(relay.peerId())
    checkUntilTimeout:
      sender.selfHop() == direct

  asyncTest "a private address is no reply address on a public network, a relay is":
    let relay = await newLoopbackWaku(
      setOptions = proc(conf: var KernelConf) =
        conf.announceOnly(PublicHost)
    )
    let sender = await newLoopbackWaku(
      client = true, setOptions = withMix(allowAllAddresses = false)
    )
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[sender, relay])
    let node = sender.node
    # A router behind a second NAT maps a port of its private address.
    let lan = address("/ip4/192.168.1.5/tcp/60000")
    let mapper: AddressMapper = proc(
        addrs: seq[MultiAddress]
    ): Future[seq[MultiAddress]] {.async: (raises: [CancelledError]).} =
      return addrs & lan
    node.switch.addressManager.addMapper(mapper, AddrSource.Upnp)
    await node.switch.refreshAddresses()
    check:
      lan in node.announcedAddresses
      node.wakuMix.selfHopMissing()
      node.mixUnusable() == MixUnusable.SelfHop
      node.mixHopReady()

    await sender.reserveOn(relay)
    await node.switch.refreshAddresses()
    check:
      sender.selfHop() == Opt.some(relay.routes()[0])
      node.mixUnusable() == MixUnusable.PoolTooSmall
      not node.mixHopReady()

  asyncTest "an answer in a private network is no address for Mix replies":
    ## The Mix node that sends a reply dials this address in its own network.
    const PrivateIps =
      @["127.0.0.1", "169.254.169.254", "10.0.0.7", "192.168.1.9", "100.64.0.1"]
    let route = newPeerId().routeOver(DnsRelay & "/tcp/4001")
    for allowAllAddresses in [false, true]:
      let waku =
        await newLoopbackWaku(client = true, setOptions = withMix(allowAllAddresses))
      waku.setReservation(route)
      let resolver = waku.useResolver()
      let mix = waku.node.wakuMix
      for ip in PrivateIps & RelayIp:
        resolver.setAnswer(ip)
        let update = await mix.updateSelfHop(@[route], @[])
        let isAccepted = allowAllAddresses or ip == RelayIp
        check:
          update.hop.isSome() == isAccepted
          update.lookupFailed != isAccepted
          mix.selfHopUsable() == isAccepted

  asyncTest "a private address is a reply address only when all addresses are allowed":
    let lan = address("/ip4/192.168.1.5/tcp/60000")
    let public = address(PublicHost)
    for allowAllAddresses in [false, true]:
      let waku = await newLoopbackWaku(setOptions = withMix(allowAllAddresses))
      let mix = waku.node.wakuMix
      # The mount gives Mix the first announced address, which is on loopback.
      check mix.selfHopUsable() == allowAllAddresses

      let private = await mix.updateSelfHop(@[], @[lan])
      check:
        private.hop.isSome() == allowAllAddresses
        not private.lookupFailed
        mix.selfHopUsable() == allowAllAddresses

      let first = await mix.updateSelfHop(@[], @[lan, public])
      check:
        first.hop == Opt.some(if allowAllAddresses: lan else: public)
        mix.selfHopUsable()

  asyncTest "a lookup replaces the DNS name of a relay":
    for suffix in ["/tcp/4001", "/udp/4001/quic-v1"]:
      let announced = DnsRelay & suffix
      let relay = await newLoopbackWaku(
        setOptions = proc(conf: var KernelConf) =
          conf.announceOnly(announced)
      )
      let sender = await newLoopbackWaku(
        client = true, setOptions = withMix(allowAllAddresses = false)
      )
      sender.useResolver(RelayIp)
      await startNodes(@[relay, sender])
      defer:
        await stopNodes(@[sender, relay])
      await sender.reserveOn(relay)
      let route = relay.peerId().routeOver("/ip4/" & RelayIp & suffix)
      checkUntilTimeout:
        sender.selfHop() == Opt.some(route)
      check relay.routes() == @[relay.peerId().routeOver(announced)]

  asyncTest "a relay with a TCP address gives a TCP reply route":
    ## A reply has one route, and the Mix node that dials it can run without QUIC.
    let relay = await newLoopbackWaku(
      setOptions = proc(conf: var KernelConf) =
        conf.announceOnly(
          DnsRelay & "/tcp/443/wss",
          DnsRelay & "/udp/4001/quic-v1",
          DnsRelay & "/tcp/4002",
        )
    )
    let sender = await newLoopbackWaku(
      client = true, setOptions = withMix(allowAllAddresses = false)
    )
    let resolver = sender.useResolver(RelayIp)
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[sender, relay])
    await sender.reserveOn(relay)
    checkUntilTimeout:
      sender.selfHop() ==
        Opt.some(relay.peerId().routeOver("/ip4/" & RelayIp & "/tcp/4002"))
    check resolver.lookups > 0

  asyncTest "the best route is public and uses TCP and needs no lookup":
    let relay = await newLoopbackWaku(externalAddress = true)
    let sender = await newLoopbackWaku(hop = false)
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[sender, relay])
    await sender.connect(relay)
    let relayId = relay.peerId()
    let ranked = @[
      "/ip4/93.184.216.34/tcp/4001",
      DnsRelay & "/tcp/4001",
      "/ip4/93.184.216.34/udp/4001/quic-v1",
      DnsRelay & "/udp/4001/quic-v1",
      "/ip4/10.0.0.5/tcp/4001",
      "/ip4/10.0.0.5/udp/4001/quic-v1",
    ].mapIt(relayId.routeOver(it))
    let switch = sender.node.switch
    check switch.selectMixRoutes(ranked.reversed()) == ranked

    # An address that the relay does not announce comes last.
    switch.peerStore[AddressBook][relayId] = @[address("/ip4/10.0.0.5/tcp/4001")]
    check switch.selectMixRoutes(ranked) == ranked[4] & ranked[0 .. 3] & ranked[5]

  asyncTest "a relay with many routes leaves a place for each other route":
    ## Each route can need a DNS lookup, so Mix tries only some of them.
    let greedy = await newLoopbackWaku(externalAddress = true)
    let modest = await newLoopbackWaku(externalAddress = true)
    let configured = newPeerId().routeOver(PublicHost)
    let sender = await newLoopbackWaku(setOptions = withConfiguredRoutes(@[configured]))
    await startNodes(@[greedy, modest, sender])
    defer:
      await stopNodes(@[sender, modest, greedy])
    await sender.connect(greedy)
    await sender.connect(modest)
    let many =
      (1 .. 20).toSeq().mapIt(greedy.peerId().routeOver("/ip4/1.1.1." & $it & "/tcp/1"))
    let one = modest.peerId().routeOver(DnsRelay & "/udp/4001/quic-v1")
    let expected = @[many[0], one] & many[1 .. MaxMixRelayCandidates - 2]
    check:
      expected.len == MaxMixRelayCandidates
      sender.node.switch.selectMixRoutes(many & one) == expected

    # Connections alone give no relay permission to open a STOP stream.
    let localPeerInfo = sender.node.switch.localPeerInfo
    localPeerInfo.publishAddrs(localPeerInfo.peerAddrs & many & one)
    check sender.node.mixRelayRoutes().len == 0

  asyncTest "the limit applies to the routes of all the relays together":
    ## An extra configured route over the reserved relay survives the limit.
    let reserved = await newLoopbackWaku(externalAddress = true)
    let connected = await newLoopbackWaku(externalAddress = true)
    let configured = reserved.peerId().routeOver(DnsRelay & "/tcp/4001")
    let sender = await newLoopbackWaku(
      client = true, setOptions = withConfiguredRoutes(@[configured], maxRelays = 1)
    )
    await startNodes(@[reserved, connected, sender])
    defer:
      await stopNodes(@[sender, connected, reserved])
    await sender.reserveOn(reserved)
    await sender.connect(connected)

    var routes: array[2, seq[MultiAddress]]
    for i, relay in [reserved, connected]:
      for port in 1 .. MaxMixRelayCandidates:
        routes[i].add(relay.peerId().routeOver("/ip4/1.1.1.1/tcp/" & $port))
    let localPeerInfo = sender.node.switch.localPeerInfo
    localPeerInfo.publishAddrs(@[configured] & routes[1] & routes[0])
    check sender.node.mixRelayRoutes() == routes[0] & configured

  test "a name that can need many lookups is no Mix address":
    let relay = newPeerId()
    for suffix in ["", "/tcp/4001", "/udp/4001/quic-v1"]:
      let name = "/dnsaddr/" & RelayName & suffix
      check:
        not isMixAddress(address(name))
        not relay.routeOver(name).isMixRoute()
    check isMixAddress(address(DnsRelay & "/tcp/4001"))

  asyncTest "a route that Mix cannot encode or over an unknown relay is not selected":
    let relay = await newLoopbackWaku(externalAddress = true)
    let sender = await newLoopbackWaku(hop = false)
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[sender, relay])
    await sender.connect(relay)
    let relayId = relay.peerId()
    let usable = relayId.routeOver("/ip4/10.0.0.5/tcp/4001")
    let routes = @[
      newPeerId().routeOver("/ip4/93.184.216.35/tcp/4001"),
      relayId.routeOver(DnsRelay & "/tcp/443/wss"),
      relayId.routeOver("/dns6/relay.example.org/tcp/4001"),
      relayId.routeOver("/ip6/2606:2800:220:1::1/tcp/4001"),
      usable,
    ]
    check sender.node.switch.selectMixRoutes(routes) == @[usable]

  asyncTest "a route that does not name its relay is no Mix route":
    let relay = await newLoopbackWaku(externalAddress = true)
    let sender = await newLoopbackWaku(hop = false)
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[sender, relay])
    await sender.connect(relay)
    let unnamed = @[
      address("/ip4/1.2.3.4/tcp/4001/ws/p2p-circuit"),
      address("/ip4/1.2.3.4/udp/4001/quic-v1/ws/p2p-circuit"),
    ]
    check:
      unnamed.filterIt(it.isMixRoute()).len == 0
      sender.node.switch.selectMixRoutes(unnamed & relay.routes()) == relay.routes()

  asyncTest "a configured route without STOP permission gives no reply hop":
    let relay = newPeerId()
    for route in [relay.routeOver(PublicHost), relay.routeOver(DnsRelay & "/tcp/4001")]:
      let configured = $route
      let sender = await newLoopbackWaku(
        setOptions = withMix(
          false,
          proc(conf: var KernelConf) =
            conf.announceOnly(configured),
        )
      )
      let node = sender.node
      let resolver = sender.useResolver(RelayIp)
      check not node.wakuMix.selfHopUsable()
      await startNodes(@[sender])
      defer:
        await stopNodes(@[sender])
      node.setNodeReachability(NetworkReachability.NotReachable)
      check:
        not node.wakuMix.selfHopUsable()
        node.mixRelayRoutes().len == 0
        node.mixReplyFallback(Opt.some(route)) ==
          Opt.some(MixReplyFallback.NoRelayClient)
        node.switch.peerAddrs.len == 0
        resolver.lookups == 0

  asyncTest "a lookup that fails runs again until it finds the relay":
    let relay = newPeerId()
    let configured = relay.routeOver(DnsRelay & "/tcp/4001")
    let sender = await withReservedRoute(configured)
    let resolver = sender.useResolver()
    await startNodes(@[sender])
    defer:
      await stopNodes(@[sender])
    let node = sender.node
    let direct = sender.selfHop()
    let warnings = countLogs(UnusableRouteWarning, "DNS")
    defer:
      warnings.stop()

    node.mixLookupRetryTime = chronos.milliseconds(10)
    node.setNodeReachability(NetworkReachability.NotReachable)
    checkUntilTimeout:
      resolver.lookups >= 3
    check:
      sender.selfHop() == direct
      warnings.count == 1

    resolver.setAnswer(RelayIp)
    checkUntilTimeout:
      node.mixHopUpdate.finished()
    check sender.selfHop() == Opt.some(relay.routeOver("/ip4/" & RelayIp & "/tcp/4001"))

  asyncTest "a lookup that waits does not replace a newer reply address":
    let configured = newPeerId().routeOver(DnsRelay & "/tcp/4001")
    let sender = await withReservedRoute(configured)
    let resolver = sender.useResolver(RelayIp)
    await startNodes(@[sender])
    defer:
      await stopNodes(@[sender])
    let node = sender.node
    let direct = sender.selfHop()

    resolver.gate = newAsyncEvent()
    node.setNodeReachability(NetworkReachability.NotReachable)
    let waiting = node.mixHopUpdate
    check:
      resolver.lookups == 1
      not waiting.finished()

    node.setNodeReachability(NetworkReachability.Reachable)
    resolver.gate.fire()
    checkUntilTimeout:
      waiting.finished()
      node.mixHopUpdate.finished()
    check sender.selfHop() == direct

  asyncTest "a stop ends a lookup that waits":
    let configured = newPeerId().routeOver(DnsRelay & "/tcp/4001")
    let sender = await withReservedRoute(configured)
    let resolver = sender.useResolver()
    await startNodes(@[sender])
    let node = sender.node
    let warnings = countLogs(UnusableRouteWarning)
    defer:
      warnings.stop()

    resolver.gate = newAsyncEvent()
    node.setNodeReachability(NetworkReachability.NotReachable)
    let waiting = node.mixHopUpdate
    check not waiting.finished()
    await stopNodes(@[sender])
    check:
      waiting.finished()
      node.mixHopUpdate.isNil()
      warnings.count == 0

  asyncTest "an update of the reply hop changes nothing after a newer one or a stop":
    let configured = newPeerId().routeOver(DnsRelay & "/tcp/4001")
    let other = address("/ip4/93.184.216.35/tcp/4001")
    for isStop in [false, true]:
      let sender = await withReservedRoute(configured)
      let resolver = sender.useResolver(RelayIp)
      await startNodes(@[sender])
      defer:
        await stopNodes(@[sender])
      let node = sender.node
      let localPeerInfo = node.switch.localPeerInfo
      let announced = localPeerInfo.peerAddrs
      let changes = countLogs("Mix self hop changed", $other)
      defer:
        changes.stop()

      # The lookup of the first update goes on after a cancel.
      resolver.gate = newAsyncEvent()
      resolver.ignoresCancel = true
      node.setNodeReachability(NetworkReachability.NotReachable)
      let first = node.mixHopUpdate
      # The second update needs no lookup, but it waits for the first one.
      localPeerInfo.publishAddrs(@[other])
      let second = node.mixHopUpdate
      check:
        not first.finished()
        not second.finished()

      let last =
        if isStop:
          node.endMixHopUpdate()
        else:
          localPeerInfo.publishAddrs(announced)
          node.mixHopUpdate
      resolver.gate.fire()
      await last
      check:
        first.finished()
        second.finished()
        changes.count == 0

  asyncTest "a lookup that fails after a stop gives no warning":
    let configured = newPeerId().routeOver(DnsRelay & "/tcp/4001")
    let sender = await withReservedRoute(configured)
    let resolver = sender.useResolver()
    let warnings = countLogs(ReplyWarning)
    defer:
      warnings.stop()
    await startNodes(@[sender])
    defer:
      await stopNodes(@[sender])
    let node = sender.node

    # The lookup goes on after a cancel.
    resolver.gate = newAsyncEvent()
    resolver.ignoresCancel = true
    node.setNodeReachability(NetworkReachability.NotReachable)
    let update = node.mixHopUpdate
    check not update.finished()
    let ending = node.endMixHopUpdate()
    resolver.gate.fire()
    await ending
    check:
      update.finished()
      resolver.lookups == 1
      warnings.count == 0
      node.relaySearch.isNil()

  asyncTest "a late address refresh and AutoNAT verdict cannot undo shutdown":
    let sender = await newLoopbackWaku(
      client = true, setOptions = withMix(allowAllAddresses = true)
    )
    await startNodes(@[sender])
    let node = sender.node
    var verdicts = 0
    let before = node.enr.seqNum
    # Replay the address callbacks after the final Mix drain.
    let lateVerdict = proc(): Future[void] {.async.} =
      discard await node.baseMapper(@[address(PublicHost)])
      node.switch.localPeerInfo.publishAddrs(@[address(PublicHost)])
      node.setNodeReachability(NetworkReachability.NotReachable)
      verdicts.inc()
    node.rlnPlugin = Opt.some(RlnPlugin(name: "late verdict", stop: lateVerdict))
    await stopNodes(@[sender])
    check:
      verdicts == 1
      node.baseAnnounced.isNone()
      node.enr.seqNum == before
      node.relaySearch.isNil()
      node.mixHopUpdate.isNil()

  asyncTest "a node does no lookup of its own name for its Mix replies":
    ## The hosts file of a node can map its name to a loopback address.
    let named = address(DnsRelay & "/tcp/4001")
    for allowAllAddresses in [false, true]:
      let sender = await newLoopbackWaku(
        setOptions = withMix(
          allowAllAddresses,
          proc(conf: var KernelConf) {.gcsafe, raises: [].} =
            conf.announceOnly($named),
        )
      )
      let resolver = sender.useResolver("127.0.0.2")
      await startNodes(@[sender])
      defer:
        await stopNodes(@[sender])
      let node = sender.node
      let bound = Opt.some(node.switch.addressManager.boundAddrs[0])
      check:
        node.announcedAddresses == @[named]
        node.wakuMix.selfHopUsable() == allowAllAddresses
        (sender.selfHop() == bound) == allowAllAddresses
        resolver.lookups == 0

  asyncTest "a configured route without a reservation cannot replace a lost relay":
    let relay = await newLoopbackWaku(externalAddress = true)
    let configured = newPeerId().routeOver("/ip4/93.184.216.34/tcp/4001")
    let sender = await newLoopbackWaku(
      client = true, setOptions = withConfiguredRoutes(@[configured])
    )
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[sender, relay])

    let direct = sender.selfHop()
    await sender.notifyReachability(NetworkReachability.NotReachable)
    check sender.selfHop() == direct

    await sender.reserveOn(relay)
    checkUntilTimeout:
      sender.selfHop() == Opt.some(relay.routes()[0])

    await sender.node.switch.disconnect(relay.peerId())
    checkUntilTimeout:
      sender.selfHop() == direct

  asyncTest "a reservation selects one of two configured relay routes":
    let relay = await newLoopbackWaku(externalAddress = true)
    let other = await newLoopbackWaku(externalAddress = true)
    await startNodes(@[relay, other])
    defer:
      await stopNodes(@[relay, other])
    # The first route is the better one, because its address is public.
    let first = other.peerId().routeOver("/ip4/93.184.216.34/tcp/4001")
    let reserved = relay.routes()[0]
    let sender = await newLoopbackWaku(
      client = true,
      setOptions = withConfiguredRoutes(@[first, reserved], maxRelays = 1),
    )
    await startNodes(@[sender])
    defer:
      await stopNodes(@[sender])
    let node = sender.node

    let direct = sender.selfHop()
    node.setNodeReachability(NetworkReachability.NotReachable)
    await sender.connect(relay)
    node.copyCommittedAddresses()
    check:
      sender.selfHop() == direct
      node.mixRelayRoutes().len == 0

    await sender.reserveOn(relay)
    check sender.selfHop() == Opt.some(reserved)

    # The relay of the first route is up, but it gives no reservation.
    await sender.connect(other)
    node.copyCommittedAddresses()
    check sender.selfHop() == Opt.some(reserved)

    check node.announcedAddresses.filterIt(it.isCircuitRelayMA()) == @[reserved]
    await node.switch.disconnect(other.peerId())
    await node.switch.disconnect(relay.peerId())
    checkUntilTimeout:
      sender.reservations.relays().len == 0
      sender.selfHop() == direct
      node.mixRelayRoutes().len == 0

  asyncTest "a reservation selects the reply route in a fixed list of addresses":
    ## Only the configured routes with a reservation can be announced.
    let relay = await newLoopbackWaku(
      setOptions = proc(conf: var KernelConf) =
        conf.announceOnly(PublicHost)
    )
    await startNodes(@[relay])
    defer:
      await stopNodes(@[relay])
    let first = newPeerId().routeOver("/ip4/93.184.216.34/tcp/4001")
    let reserved = relay.routes()[0]
    let sender = await newLoopbackWaku(
      client = true,
      setOptions = withMix(
        allowAllAddresses = false,
        proc(conf: var KernelConf) {.gcsafe, raises: [].} =
          conf.announceOnly($first, $reserved),
      ),
    )
    await startNodes(@[sender])
    defer:
      await stopNodes(@[sender])

    await sender.notifyReachability(NetworkReachability.NotReachable)
    check not sender.node.wakuMix.selfHopUsable()
    await sender.reserveOn(relay)
    check:
      sender.selfHop() == Opt.some(reserved)
      sender.node.announcedAddresses == @[reserved]
      sender.node.wakuMix.selfHopUsable()
    var lost = false
    let ctx = sender.node.brokerCtx
    let listening = MixSelfHopChangedEvent.listenIt(ctx):
      if not it.usable:
        lost = true
    let listener = listening.get()
    defer:
      await MixSelfHopChangedEvent.dropListener(ctx, listener)
    await sender.notifyReachability(NetworkReachability.Reachable)
    checkUntilTimeout:
      sender.reservations.relays().len == 0
      not sender.node.wakuMix.selfHopUsable()
      sender.node.announcedAddresses.len == 0
      lost

  asyncTest "a route is one candidate also when it has more than one source":
    ## Each candidate with a DNS name can need a lookup.
    let relay = await newLoopbackWaku(externalAddress = true)
    await startNodes(@[relay])
    defer:
      await stopNodes(@[relay])
    let sender = await newLoopbackWaku(
      client = true, setOptions = withConfiguredRoutes(relay.routes())
    )
    await startNodes(@[sender])
    defer:
      await stopNodes(@[sender])

    # The relay is connected, it gave a reservation, and the operator configured it.
    await sender.reserveOn(relay)
    check sender.node.mixRelayRoutes() == relay.routes()

  asyncTest "a relay that stops its hop server ends its reply route":
    let relay = await newLoopbackWaku(externalAddress = true)
    let sender = await newLoopbackWaku(
      client = true, setOptions = withMix(allowAllAddresses = true)
    )
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[sender, relay])
    let direct = sender.selfHop()
    await sender.reserveOn(relay)
    checkUntilTimeout:
      sender.selfHop() == Opt.some(relay.routes()[0])

    # The relay reports its new protocols with Identify push.
    await relay.circuitRelayHop.stop(relay.node.switch)
    checkUntilTimeout:
      sender.selfHop() == direct
    check sender.node.switch.isConnected(relay.peerId())

  asyncTest "a configured TCP route stays the reply route when its relay adds a QUIC route":
    let relay = await newLoopbackWaku(externalAddress = true, setOptions = withQuic)
    await startNodes(@[relay])
    defer:
      await stopNodes(@[relay])
    let routes = relay.routes()
    let configured = routes.filterIt(it.contains(multiCodec("tcp")).get(false))
    let supplied = routes.filterIt(it.contains(multiCodec("quic-v1")).get(false))
    require configured.len == 1 and supplied.len == 1

    let sender = await newLoopbackWaku(
      client = true,
      setOptions = withMix(
        allowAllAddresses = true,
        proc(conf: var KernelConf) {.gcsafe, raises: [].} =
          conf.withQuic()
          conf.nodeConf.transport.extMultiAddrs = @[$configured[0]],
      ),
    )
    await startNodes(@[sender])
    defer:
      await stopNodes(@[sender])
    let quic =
      relay.node.switch.addressManager.boundAddrs.filterIt(QUIC_V1_IP4.match(it))
    await sender.node.switch.connect(relay.peerId(), quic)
    await sender.reserveOn(relay)
    checkUntilTimeout:
      supplied[0] in sender.node.announcedAddresses
    check sender.selfHop() == Opt.some(configured[0])

  test "a relay without a secp256k1 peer ID has no Mix route":
    ## Mix has a fixed size for a peer ID, and an Ed25519 one is one byte shorter.
    const RelayHost = "/ip4/93.184.216.34/tcp/4001"
    let key = crypto.PrivateKey.random(PKScheme.Ed25519, crypto.newRng()).get()
    let foreign = PeerId.init(key).get()
    check:
      newPeerId().routeOver(RelayHost).isMixRoute()
      not foreign.routeOver(RelayHost).isMixRoute()

  asyncTest "a route over an unknown relay is not the last resort":
    let node = newTestWakuNode(
      generateSecp256k1Key(), parseIpAddress("0.0.0.0"), quicEnabled = false
    )
    let mixKeys = generateKeyPair().expect("mix key pair")
    let mounted = await node.mountMix(
      DefaultClusterId, mixKeys.privateKey, @[], allowAllAddresses = true
    )
    require mounted.isOk()
    await node.start()
    defer:
      await node.stop()
    let direct = node.wakuMix.selfHop()

    let unknown = newPeerId().routeOver("/ip4/93.184.216.34/tcp/4001")
    let announced = unknown & node.switch.peerInfo.addrs
    node.switch.localPeerInfo.publishAddrs(announced)
    check:
      node.announcedAddresses == announced
      node.wakuMix.selfHop() == direct

  asyncTest "a healthy node behind NAT logs no warning about its Mix replies":
    ## On a public network, such a node has no address for its replies at first.
    let relay = await newLoopbackWaku(
      setOptions = proc(conf: var KernelConf) =
        conf.announceOnly(PublicHost)
    )
    let sender = await newLoopbackWaku(
      client = true, setOptions = withMix(allowAllAddresses = false)
    )
    let warnings = countLogs(ReplyWarning)
    defer:
      warnings.stop()
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[sender, relay])
    let node = sender.node
    let relayed = Opt.some(relay.routes()[0])

    # AutoNAT reports the node before AutoRelay gets the reservation.
    await sender.reserveOn(relay)
    checkUntilTimeout:
      sender.selfHop() == relayed
    check node.relaySearch.isNil()

    # A stop drops the route, but a switch that stops announces no addresses.
    let changes = countLogs("Mix self hop changed")
    defer:
      changes.stop()
    await stopNodes(@[sender])
    check:
      changes.count == 0
      node.relaySearch.isNil()
      warnings.count == 0

  asyncTest "a relay route or a reachable node ends the wait for a relay":
    let relay = await newLoopbackWaku(externalAddress = true)
    let sender = await newLoopbackWaku(
      client = true, setOptions = withMix(allowAllAddresses = true)
    )
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[sender, relay])
    let node = sender.node
    let warnings = countLogs(NoRelayRouteWarning)
    defer:
      warnings.stop()

    await sender.notifyReachability(NetworkReachability.NotReachable)
    let first = node.relaySearch
    require not first.isNil()
    node.copyCommittedAddresses()
    check node.relaySearch == first
    await sender.connect(relay)
    checkUntilTimeout:
      sender.selfHop() == Opt.some(relay.routes()[0])
      first.finished()
    check node.relaySearch.isNil()

    await node.switch.disconnect(relay.peerId())
    checkUntilTimeout:
      not node.relaySearch.isNil()
    let second = node.relaySearch
    node.setNodeReachability(NetworkReachability.Reachable)
    checkUntilTimeout:
      second.finished()
    check node.relaySearch.isNil()

    # The node can become reachable at the moment when the wait ends.
    node.relaySearchTime = chronos.milliseconds(10)
    node.setNodeReachability(NetworkReachability.NotReachable)
    let third = node.relaySearch
    require not third.isNil()
    node.nodeReachability = NetworkReachability.Reachable
    checkUntilTimeout:
      third.finished()
    check warnings.count == 0

  asyncTest "a relay that ends its reservation starts the wait for a relay":
    let relay = await newLoopbackWaku(externalAddress = true)
    let sender = await newLoopbackWaku(
      client = true, setOptions = withMix(allowAllAddresses = true)
    )
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[sender, relay])
    let node = sender.node
    let warnings = countLogs(UnusableRouteWarning)
    defer:
      warnings.stop()
    await sender.reserveOn(relay)
    checkUntilTimeout:
      sender.selfHop() == Opt.some(relay.routes()[0])

    # AutoRelay reports the end before it drops the route.
    # The relay stays connected.
    let autoRelay = sender.reservations.autoRelayService
    autoRelay.relayPeers.getOrDefault(relay.peerId()).cancelSoon()
    checkUntilTimeout:
      not node.relaySearch.isNil()
    check:
      node.switch.isConnected(relay.peerId())
      not sender.selfHop().get().isCircuitRelayMA()
      warnings.count == 0

  asyncTest "a reachable node with no address for its Mix replies warns after a wait":
    let sender = await newLoopbackWaku(setOptions = withMix(allowAllAddresses = false))
    let warnings = countLogs(NoAddressWarning)
    defer:
      warnings.stop()
    await startNodes(@[sender])
    defer:
      await stopNodes(@[sender])
    let node = sender.node
    # AutoNAT did not report yet if other peers can dial this node.
    check node.wakuMix.selfHopMissing()
    require node.relaySearch.isNil()

    # A NAT mapping can give the address soon.
    node.relaySearchTime = chronos.milliseconds(50)
    node.setNodeReachability(NetworkReachability.Reachable)
    let search = node.relaySearch
    require not search.isNil()
    node.copyCommittedAddresses()
    check:
      node.relaySearch == search
      warnings.count == 0
    await search
    check warnings.count == 1
    node.copyCommittedAddresses()
    check:
      node.relaySearch.isNil()
      warnings.count == 1

    # An address ends the condition, so the next loss is a new one.
    let localPeerInfo = node.switch.localPeerInfo
    let private = localPeerInfo.peerAddrs
    localPeerInfo.publishAddrs(@[address(PublicHost)])
    check sender.selfHop() == Opt.some(address(PublicHost))
    localPeerInfo.publishAddrs(private)
    require not node.relaySearch.isNil()
    await node.relaySearch
    check warnings.count == 2

  asyncTest "a node with a configured address that Mix cannot use warns immediately":
    ## Mix does no lookup of the name of this node.
    let sender = await newLoopbackWaku(
      setOptions = withMix(
        allowAllAddresses = false,
        proc(conf: var KernelConf) {.gcsafe, raises: [].} =
          conf.announceOnly("/dns4/node.example.org/tcp/4001"),
      )
    )
    let warnings = countLogs(NoAddressWarning)
    defer:
      warnings.stop()
    await startNodes(@[sender])
    defer:
      await stopNodes(@[sender])
    check:
      warnings.count == 1
      sender.node.relaySearch.isNil()

  asyncTest "the warning names the address that Mix uses when the wait ends":
    let sender = await newLoopbackWaku(
      client = true, setOptions = withMix(allowAllAddresses = false)
    )
    await startNodes(@[sender])
    defer:
      await stopNodes(@[sender])
    let node = sender.node
    let mapped = address("/ip4/93.184.216.34/tcp/4001")
    let warnings = countLogs(NoRelayRouteWarning)
    defer:
      warnings.stop()
    let current = countLogs(NoRelayRouteWarning, $mapped)
    defer:
      current.stop()

    node.relaySearchTime = chronos.seconds(1)
    await sender.notifyReachability(NetworkReachability.NotReachable)
    let search = node.relaySearch
    require not search.isNil()
    # A router can map a port during the wait.
    let mapper: AddressMapper = proc(
        addrs: seq[MultiAddress]
    ): Future[seq[MultiAddress]] {.async: (raises: [CancelledError]).} =
      return @[mapped]
    node.switch.addressManager.addMapper(mapper, AddrSource.Upnp)
    await node.switch.refreshAddresses()
    check:
      sender.selfHop() == Opt.some(mapped)
      node.relaySearch == search
    checkUntilTimeout:
      search.finished()
    check:
      warnings.count == 1
      current.count == 1

  asyncTest "a node that finds no relay warns one time until it uses one":
    let relay = await newLoopbackWaku(externalAddress = true)
    let sender = await newLoopbackWaku(
      client = true, setOptions = withMix(allowAllAddresses = true)
    )
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[sender, relay])
    let node = sender.node
    node.relaySearchTime = chronos.milliseconds(100)
    let warnings = countLogs(NoRelayRouteWarning)
    defer:
      warnings.stop()

    await sender.notifyReachability(NetworkReachability.NotReachable)
    checkUntilTimeout:
      warnings.count == 1
    check node.relaySearch.isNil()
    node.setNodeReachability(NetworkReachability.Reachable)
    node.setNodeReachability(NetworkReachability.NotReachable)
    check:
      node.relaySearch.isNil()
      warnings.count == 1

    # A relay route ends the condition, so the next loss is a new one.
    await sender.connect(relay)
    checkUntilTimeout:
      sender.selfHop() == Opt.some(relay.routes()[0])
    await node.switch.disconnect(relay.peerId())
    checkUntilTimeout:
      warnings.count == 2
    await stopNodes(@[sender])
    check node.mixFallbacksWarned == {}

  asyncTest "a node that fails to start does not wait for a relay":
    # No interface has this address, so the bind fails.
    let unassigned = parseIpAddress("192.0.2.1")
    let sender = await newLoopbackWaku(
      client = true,
      setOptions = withMix(
        allowAllAddresses = false,
        proc(conf: var KernelConf) {.gcsafe, raises: [].} =
          conf.nodeConf.transport.forceReachability =
            Opt.some(ForceReachability.Private)
          conf.nodeConf.transport.address = unassigned
          conf.nodeConf.transport.tcpPort = Port(60000),
      ),
    )
    let started = await sender.start()
    check:
      started.isErr()
      sender.node.nodeReachability == NetworkReachability.NotReachable
      sender.node.relaySearch.isNil()

  asyncTest "a start that fails after the bind ends the wait for a relay":
    let sender = await newLoopbackWaku(
      client = true,
      setOptions = withMix(
        allowAllAddresses = true,
        proc(conf: var KernelConf) {.gcsafe, raises: [].} =
          conf.nodeConf.transport.forceReachability =
            Opt.some(ForceReachability.Private),
      ),
    )
    let node = sender.node
    var search: Future[void].Raising([])
    let protocol = FailingProtocol(
      codecs: @[ProtoCodec("/test/no-start/1.0.0")],
      atStart: proc() =
        search = node.relaySearch,
    )
    protocol.handler = proc(
        stream: Stream, proto: ProtoCodec
    ) {.async: (raises: [CancelledError]).} =
      discard
    node.switch.mount(protocol)
    let started = await sender.start()
    check started.isErr()
    require not search.isNil()
    check:
      search.finished()
      node.relaySearch.isNil()

    # The node has no addresses now, so no late event starts an update.
    node.setNodeReachability(NetworkReachability.Reachable)
    node.setNodeReachability(NetworkReachability.NotReachable)
    node.updateMixSelfHop()
    check:
      node.relaySearch.isNil()
      node.mixHopUpdate.isNil()

  asyncTest "a stop ends the wait for a relay":
    let sender = await newLoopbackWaku(
      client = true, setOptions = withMix(allowAllAddresses = true)
    )
    let warnings = countLogs(ReplyWarning)
    defer:
      warnings.stop()
    await startNodes(@[sender])
    let node = sender.node
    await sender.notifyReachability(NetworkReachability.NotReachable)
    let search = node.relaySearch
    require not search.isNil()
    await stopNodes(@[sender])
    check:
      search.finished()
      node.relaySearch.isNil()
      warnings.count == 0

  asyncTest "one warning tells that Mix cannot use the configured relay route":
    let configured = newPeerId().routeOver(DnsRelay & "/tcp/4001")
    let relay = await newLoopbackWaku(externalAddress = true)
    let sender = await withReservedRoute(configured)
    let resolver = sender.useResolver()
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[sender, relay])
    let node = sender.node
    let warnings = countLogs(UnusableRouteWarning)
    defer:
      warnings.stop()

    # Other peers can dial the direct address of a reachable node.
    node.setNodeReachability(NetworkReachability.Reachable)
    check:
      warnings.count == 0
      resolver.lookups == 0
    for lookups in 1 .. 2:
      let expected = lookups
      node.setNodeReachability(NetworkReachability.NotReachable)
      checkUntilTimeout:
        resolver.lookups == expected
      check warnings.count == 1
      node.setNodeReachability(NetworkReachability.Reachable)

    # A usable route ends the condition, so the next loss is a new one.
    await sender.reserveOn(relay)
    checkUntilTimeout:
      sender.selfHop() == Opt.some(relay.routes()[0])
    check warnings.count == 1
    await node.switch.disconnect(relay.peerId())
    checkUntilTimeout:
      warnings.count == 2
    await stopNodes(@[sender])
    check node.mixFallbacksWarned == {}

  asyncTest "the warning is about the routes that Mix tries, not the published ones":
    ## A node publishes two routes of each relay, and Mix can try a third one.
    const Relay = "/ip4/" & RelayIp
    let relay = await newLoopbackWaku(
      setOptions = proc(conf: var KernelConf) =
        conf.announceOnly(
          Relay & "/tcp/443/wss", Relay & "/tcp/444/wss", DnsRelay & "/tcp/4002"
        )
    )
    let sender = await newLoopbackWaku(
      client = true, setOptions = withMix(allowAllAddresses = false)
    )
    sender.useResolver()
    let warnings = countLogs(ReplyWarning, UnusableRouteWarning, "DNS")
    defer:
      warnings.stop()
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[sender, relay])
    await sender.reserveOn(relay)
    let node = sender.node
    await node.switch.refreshAddresses()
    let route = relay.peerId().routeOver(DnsRelay & "/tcp/4002")
    check:
      node.mixRelayRoutes() == @[route]
      route notin node.relayRoutes()
      warnings.count == 1

  asyncTest "a relay route that Mix cannot use has its own warning":
    let relay = await newLoopbackWaku(
      setOptions = proc(conf: var KernelConf) =
        conf.withWebSocket()
        conf.announceOnly(DnsRelay & "/tcp/443/wss")
    )
    let sender = await newLoopbackWaku(
      client = true, setOptions = withMix(allowAllAddresses = false, withWebSocket)
    )
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[sender, relay])
    let node = sender.node
    let noRoute = countLogs(NoRelayRouteWarning)
    defer:
      noRoute.stop()
    let unusable = countLogs(UnusableRouteWarning)
    defer:
      unusable.stop()

    # The node waits for a relay, and then a relay gives a route that Mix cannot use.
    await sender.notifyReachability(NetworkReachability.NotReachable)
    let search = node.relaySearch
    require not search.isNil()
    let dialed =
      relay.node.switch.addressManager.boundAddrs.filterIt(WebSockets.match(it))
    await node.switch.connect(relay.peerId(), dialed)
    checkUntilTimeout:
      unusable.count == 1
      search.finished()
    check:
      node.relaySearch.isNil()
      noRoute.count == 0

  asyncTest "a node without a relay client warns immediately":
    let sender = await newLoopbackWaku(setOptions = withMix(allowAllAddresses = false))
    await startNodes(@[sender])
    defer:
      await stopNodes(@[sender])
    let warnings = countLogs(NoRelayRouteWarning)
    defer:
      warnings.stop()

    await sender.notifyReachability(NetworkReachability.NotReachable)
    check:
      warnings.count == 1
      sender.node.relaySearch.isNil()

  asyncTest "a node behind NAT gets a Mix reply and a Lightpush answer over its relay":
    let relay = await newLoopbackWaku(externalAddress = true)
    await startNodes(@[relay])
    defer:
      await stopNodes(@[relay])
    await relay.checkReplies()

  asyncTest "a node behind NAT gets its Mix replies over a relay with a DNS name":
    let relay = await newLoopbackWaku(externalAddress = true)
    await startNodes(@[relay])
    defer:
      await stopNodes(@[relay])
    let switch = relay.node.switch
    let port = getPorts(switch.addressManager.boundAddrs).get().tcpPort.get()
    let named = address(DnsRelay & "/tcp/" & $port)
    switch.addressManager.setAnnouncedAddrs(@[named])
    await switch.refreshAddresses()
    require relay.routes() == @[relay.peerId().routeOver($named)]
    await relay.checkReplies()

  asyncTest "a NATted Mix node does not use a discv5 learned public IP as self-hop":
    let sender = await newLoopbackWaku(
      client = true, setOptions = withMix(allowAllAddresses = false)
    )
    await startNodes(@[sender])
    defer:
      await stopNodes(@[sender])
    let node = sender.node
    node.enrLearnedEndpoint = Opt.some((ip: parseIpAddress("8.8.8.8"), udp: Port(9000)))
    await sender.notifyReachability(NetworkReachability.NotReachable)
    if not node.mixHopUpdate.isNil():
      await node.mixHopUpdate
    check not node.wakuMix.selfHopUsable()

  asyncTest "stopping a NATted Mix node with a reservation emits no fallback warning":
    let
      relay = await newLoopbackWaku(externalAddress = true)
      sender = await newLoopbackWaku(
        client = true, setOptions = withMix(allowAllAddresses = true)
      )
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[relay])
    await sender.reserveOn(relay)
    checkUntilTimeout:
      sender.node.relayRoutes().len > 0
    if not sender.node.mixHopUpdate.isNil():
      await sender.node.mixHopUpdate

    let warnings = countLogs(ReplyWarning)
    defer:
      warnings.stop()
    await stopNodes(@[sender])
    check warnings.count == 0
