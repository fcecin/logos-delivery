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
  libp2p/protocols/connectivity/autonat/types as autonat_types,
  libp2p/protocols/connectivity/relay/relay as libp2p_relay,
  libp2p/services/autorelayservice,
  libp2p_mix/[curve25519, mix_protocol, serialization, sphinx]
import
  logos_delivery/conf/kernel_conf,
  logos_delivery/waku/[
    waku,
    waku_core,
    waku_mix,
    net/net_config,
    node/mix_relay_routes,
    node/relay_reservations,
    node/waku_node {.all.},
    node/waku_node/lightpush,
    node/waku_node/relay,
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
  NoRelayRouteWarning = "Mix has no relay route for its replies"
  UnusableRouteWarning = "Mix cannot use a relay route for its replies"

type
  CredentialRef = ref object
    value: ReplyCredential

  RelayResolver = ref object of MockResolver
    ## Knows only `RelayName`, and counts its lookups.
    lookups: int
    gate: AsyncEvent ## Holds each answer, when it is not nil.

method resolveIp*(
    self: RelayResolver, address: string, port: Port, domain: Domain = Domain.AF_UNSPEC
): Future[seq[TransportAddress]] {.
    async: (raises: [CancelledError, TransportAddressError])
.} =
  self.lookups.inc()
  if not self.gate.isNil():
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
  return withMix(
    allowAllAddresses = false,
    proc(conf: var KernelConf) {.gcsafe, raises: [].} =
      conf.nodeConf.transport.circuitRelayMaxRelays = maxRelays
      conf.nodeConf.transport.extMultiAddrs = routes.mapIt($it),
  )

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
      client = true, setOptions = withMix(allowAllAddresses = false)
    )
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[sender, relay])
    let node = sender.node
    let direct = sender.selfHop()
    check:
      direct == Opt.some(node.switch.peerInfo.addrs[0])
      node.mixHopReady()

    await sender.reserveOn(relay)
    let relayed = Opt.some(relay.routes()[0])
    checkUntilTimeout:
      sender.selfHop() == relayed
    check:
      node.wakuMix.selfHopUsable()
      not node.mixHopReady()

    node.setNodeReachability(NetworkReachability.Reachable)
    check sender.selfHop() == direct
    node.setNodeReachability(NetworkReachability.NotReachable)
    check sender.selfHop() == relayed

    await node.switch.disconnect(relay.peerId())
    checkUntilTimeout:
      sender.selfHop() == direct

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
    check sender.node.switch.selectMixRoutes(ranked.reversed()) == ranked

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

  asyncTest "a configured relay route is a reply route without a connection":
    let relay = newPeerId()
    let route = relay.routeOver("/ip4/" & RelayIp & "/tcp/4001")
    for configured in [route, relay.routeOver(DnsRelay & "/tcp/4001")]:
      let sender =
        await newLoopbackWaku(setOptions = withConfiguredRoutes(@[configured]))
      sender.useResolver(RelayIp)
      await startNodes(@[sender])
      defer:
        await stopNodes(@[sender])
      let warnings = countLogs(UnusableRouteWarning)
      defer:
        warnings.stop()
      check sender.selfHop() != Opt.some(route)
      sender.node.setNodeReachability(NetworkReachability.NotReachable)
      check:
        sender.selfHop() == Opt.some(route)
        warnings.count == 0

  asyncTest "a lookup that fails runs again until it finds the relay":
    let relay = newPeerId()
    let configured = relay.routeOver(DnsRelay & "/tcp/4001")
    let sender = await newLoopbackWaku(setOptions = withConfiguredRoutes(@[configured]))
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
    let sender = await newLoopbackWaku(setOptions = withConfiguredRoutes(@[configured]))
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
    let sender = await newLoopbackWaku(setOptions = withConfiguredRoutes(@[configured]))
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

  asyncTest "a node does no lookup of its own name for its Mix replies":
    ## The hosts file of a node can map its name to a loopback address.
    let named = address(DnsRelay & "/tcp/4001")
    let sender = await newLoopbackWaku(
      setOptions = withMix(
        allowAllAddresses = false,
        proc(conf: var KernelConf) {.gcsafe, raises: [].} =
          conf.announceOnly($named),
      )
    )
    let resolver = sender.useResolver("127.0.0.2")
    await startNodes(@[sender])
    defer:
      await stopNodes(@[sender])
    check:
      sender.node.announcedAddresses == @[named]
      sender.selfHop() == Opt.some(sender.node.switch.addressManager.boundAddrs[0])
      resolver.lookups == 0

  asyncTest "a relay with a reservation comes before a configured route without one":
    let relay = await newLoopbackWaku(externalAddress = true)
    let configured = newPeerId().routeOver("/ip4/93.184.216.34/tcp/4001")
    let sender = await newLoopbackWaku(
      client = true, setOptions = withConfiguredRoutes(@[configured])
    )
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[sender, relay])

    await sender.notifyReachability(NetworkReachability.NotReachable)
    check sender.selfHop() == Opt.some(configured)

    await sender.reserveOn(relay)
    checkUntilTimeout:
      sender.selfHop() == Opt.some(relay.routes()[0])

    await sender.node.switch.disconnect(relay.peerId())
    checkUntilTimeout:
      sender.selfHop() == Opt.some(configured)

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

    # The relay of the first route is down.
    node.setNodeReachability(NetworkReachability.NotReachable)
    check sender.selfHop() == Opt.some(first)
    await sender.connect(relay)
    node.copyCommittedAddresses()
    check sender.selfHop() == Opt.some(reserved)

    # The reservation supplies only the route that is configured already.
    let before = node.announcedAddresses
    await sender.reserveOn(relay)
    check:
      sender.selfHop() == Opt.some(reserved)
      node.announcedAddresses.toHashSet() == before.toHashSet()

    # The relay of the first route is up, but it gives no reservation.
    await sender.connect(other)
    node.copyCommittedAddresses()
    check sender.selfHop() == Opt.some(reserved)

    # AutoRelay puts the route of its relay first in the announced addresses.
    check node.announcedAddresses.filterIt(it.isCircuitRelayMA()) == @[reserved, first]
    await node.switch.disconnect(other.peerId())
    await node.switch.disconnect(relay.peerId())
    checkUntilTimeout:
      sender.reservations.relays().len == 0
    # The order of the operator decides now.
    check sender.selfHop() == Opt.some(first)

  asyncTest "a reservation selects the reply route in a fixed list of addresses":
    ## With `--ext-multiaddr-only`, a reservation changes no announced address.
    let relay = await newLoopbackWaku(externalAddress = true)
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
    check sender.selfHop() == Opt.some(first)
    await sender.reserveOn(relay)
    check:
      sender.selfHop() == Opt.some(reserved)
      sender.node.announcedAddresses == @[first, reserved]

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
      client = true, setOptions = withMix(allowAllAddresses = false)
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
        allowAllAddresses = false,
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
    let mounted = await node.mountMix(DefaultClusterId, mixKeys.privateKey, @[])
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
    let relay = await newLoopbackWaku(externalAddress = true)
    let sender = await newLoopbackWaku(
      client = true, setOptions = withMix(allowAllAddresses = false)
    )
    await startNodes(@[relay, sender])
    defer:
      await stopNodes(@[sender, relay])
    let node = sender.node
    let relayed = Opt.some(relay.routes()[0])
    let noRoute = countLogs(NoRelayRouteWarning)
    defer:
      noRoute.stop()
    let unusable = countLogs(UnusableRouteWarning)
    defer:
      unusable.stop()

    # AutoNAT reports the node before AutoRelay gets the reservation.
    await sender.reserveOn(relay)
    checkUntilTimeout:
      sender.selfHop() == relayed
    check node.relaySearch.isNil()

    # A stop drops the route, but a switch that stops announces no addresses.
    let hops = countLogs("Mix self hop set")
    defer:
      hops.stop()
    await stopNodes(@[sender])
    check:
      hops.count == 0
      node.relaySearch.isNil()
      noRoute.count == 0
      unusable.count == 0

  asyncTest "a relay route or a reachable node ends the wait for a relay":
    let relay = await newLoopbackWaku(externalAddress = true)
    let sender = await newLoopbackWaku(
      client = true, setOptions = withMix(allowAllAddresses = false)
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
      client = true, setOptions = withMix(allowAllAddresses = false)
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

  asyncTest "a node without an address for its Mix replies does not wait for a relay":
    let anyInterface = parseIpAddress("0.0.0.0")
    let sender = await newLoopbackWaku(
      client = true,
      setOptions = withMix(
        allowAllAddresses = false,
        proc(conf: var KernelConf) {.gcsafe, raises: [].} =
          conf.nodeConf.transport.address = anyInterface,
      ),
    )
    await startNodes(@[sender])
    defer:
      await stopNodes(@[sender])
    let node = sender.node
    await sender.notifyReachability(NetworkReachability.NotReachable)
    require not node.relaySearch.isNil()

    # Mix cannot encode a name.
    node.switch.localPeerInfo.publishAddrs(@[address("/dns4/node.test/tcp/30303")])
    check:
      node.wakuMix.selfHopMissing()
      node.relaySearch.isNil()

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
      client = true, setOptions = withMix(allowAllAddresses = false)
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

  asyncTest "one warning tells that Mix cannot use the configured relay route":
    let configured = newPeerId().routeOver(DnsRelay & "/tcp/4001")
    let relay = await newLoopbackWaku(externalAddress = true)
    let sender = await newLoopbackWaku(
      client = true, setOptions = withConfiguredRoutes(@[configured])
    )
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
