{.used.}

import std/[algorithm, importutils, net, sequtils, sets, strutils, tables]
import
  chronos,
  metrics,
  results,
  testutils/unittests,
  eth/p2p/discoveryv5/enr,
  libp2p/[
    address_manager, extended_peer_record, multiaddress, peerid, peerinfo, switch, wire
  ],
  libp2p/protocols/connectivity/autonat/types as autonat_types,
  libp2p/protocols/connectivity/relay/client,
  libp2p/protocols/service_discovery,
  libp2p/protocols/service_discovery/types as sd_types,
  libp2p/services/autorelayservice
import
  logos_delivery/conf/kernel_conf,
  logos_delivery/waku/[
    waku {.all.},
    waku_core/codecs,
    waku_enr,
    discovery/peer_discovery_interface,
    discovery/self_advertisement,
    discovery/signed_service_record,
    discovery/waku_discv5,
    net/net_config,
    net/relay_route,
    node/circuit_relay_client,
    node/delivery_dialer {.all.},
    node/enr_addresses,
    node/peer_manager,
    node/reachability_service,
    node/relay_reservations {.all.},
    node/relay_routes {.all.},
    node/waku_node {.all.},
    requests/node_state_requests,
    rln/rln_plugin,
  ],
  ../testlib/[circuit_relay, log_counter, testasync, wakucore, wakunode]

privateAccess(Waku)
privateAccess(AutoRelayService)
privateAccess(ReachabilityService)
privateAccess(RelayReservations)

type Relays = Table[PeerId, seq[MultiAddress]]

proc shortRoutes(relay: PeerId, count: int): seq[MultiAddress] =
  ## Different routes with public addresses, all shorter than a real one.
  return (1 .. count).toSeq().mapIt(relay.routeOver("/ip4/1.1.1." & $it & "/tcp/1"))

proc silentRelays(relays: varargs[PeerId]): Relays =
  ## Relays that announce no address of their own.
  var addressesOf: Relays
  for relay in relays:
    addressesOf[relay] = @[]
  return addressesOf

proc totalSize(routes: seq[MultiAddress]): int =
  return routes.foldl(a + b.data.buffer.len, 0)

proc multiaddrsOf(record: enr.Record): seq[MultiAddress] =
  return record.toTyped().get().multiaddrs().get(@[])

proc signedAddresses(waku: Waku): seq[MultiAddress] =
  ## The addresses in the record that this node signed for service discovery.
  let advert = waku.node.wakuKademlia.protocol.advertiser.providedAdverts.getOrDefault(
    LogosDeliveryServiceId.hashServiceId()
  )
  let record = SignedExtendedPeerRecord.decode(advert.bytes).valueOr:
    return @[]
  return record.data.addresses.mapIt(it.address)

proc backendAddresses(waku: Waku, peerId: PeerId): Result[seq[MultiAddress], string] =
  ## What an external discovery backend gets for the node with this ID.
  return GetNodeDiscoveryAddresses.request(waku.brokerCtx, peerId)

proc clientReservations(): float64 =
  {.cast(gcsafe).}:
    return logos_delivery_circuit_relay_client_reservations.value()

proc withKademlia(conf: var KernelConf) {.gcsafe, raises: [].} =
  conf.networkConf.discovery.kademlia = true

proc withOneRelay(conf: var KernelConf) {.gcsafe, raises: [].} =
  conf.nodeConf.transport.circuitRelayMaxRelays = 1

proc holdUpdates(waku: Waku, isHeld: proc(): bool {.gcsafe, raises: [].}): AsyncEvent =
  ## While `isHeld`, each update of the addresses waits for the event.
  ## Without a router that answers UPnP, a real update also takes some seconds.
  let released = newAsyncEvent()
  let mapper: AddressMapper = proc(
      addrs: seq[MultiAddress]
  ): Future[seq[MultiAddress]] {.async: (raises: [CancelledError]).} =
    if isHeld():
      await released.wait()
    return addrs
  waku.node.switch.addressManager.addMapper(mapper, AddrSource.Upnp)
  return released

suite "Relay Route Selection":
  test "only a route over a given relay is selected":
    let (used, stranger) = (newPeerId(), newPeerId())
    let route = used.routeOver("/ip4/93.184.216.34/tcp/4001")
    let selected =
      selectRelayRoutes(stranger.shortRoutes(20) & route, silentRelays(used))
    check selected == @[route]

  test "a relay has two routes and the public addresses come first":
    let relay = newPeerId()
    let lan = relay.routeOver("/ip4/10.0.0.1/tcp/4001")
    let quic = relay.routeOver("/ip4/93.184.216.34/udp/4001/quic-v1")
    let tcp = relay.routeOver("/ip4/93.184.216.34/tcp/4001")
    let dns = relay.routeOver("/dns4/relay.example.org/tcp/4001")
    let relays = silentRelays(relay)
    check:
      selectRelayRoutes([lan, quic, tcp, quic, tcp], relays) == @[tcp, quic]
      selectRelayRoutes([lan, dns], relays) == @[dns, lan]

  test "a route that its relay announces comes before a false route":
    let relay = newPeerId()
    let announced = "/ip4/10.0.0.1/tcp/4001"
    let relays: Relays = {relay: @[address(announced)]}.toTable()
    let falseRoutes = relay.shortRoutes(20)
    check selectRelayRoutes(falseRoutes & relay.routeOver(announced), relays) ==
      @[relay.routeOver(announced), falseRoutes[0]]

  test "a relay with many routes leaves room for the other relay":
    let (greedy, modest) = (newPeerId(), newPeerId())
    let many = greedy.shortRoutes(20)
    let one = modest.routeOver("/dns4/a-relay-with-a-long-name.example.org/tcp/4001")
    var relays = silentRelays(modest)
    relays[greedy] = (1 .. 20).toSeq().mapIt(address("/ip4/1.1.1." & $it & "/tcp/1"))
    check selectRelayRoutes(many & one, relays) == @[many[0], one, many[1]]

  test "a short name of a relay does not come before the IP address of another relay":
    let (hostile, honest) = (newPeerId(), newPeerId())
    let short = hostile.routeOver("/dns4/a/tcp/1")
    let route = honest.routeOver("/ip4/93.184.216.34/tcp/4001")
    let relays: Relays = {
      hostile: @[address("/dns4/a/tcp/1")],
      honest: @[address("/ip4/93.184.216.34/tcp/4001")],
    }.toTable()
    check:
      short.data.buffer.len < route.data.buffer.len
      selectRelayRoutes([short, route], relays) == @[route, short]

    # The same applies to the two routes of one relay.
    let own = honest.routeOver("/dns4/a/tcp/1")
    check selectRelayRoutes([own, route], silentRelays(honest)) == @[route, own]

  test "the size of its routes does not give a relay an earlier turn":
    let relays = @[newPeerId(), newPeerId()].sortedByIt($it)
    let (short, long) = ("/ip4/1.1.1.1/tcp/1", "/ip4/1.1.1.1/udp/1/quic-v1")
    for (first, second) in [(short, long), (long, short)]:
      let routes = @[relays[0].routeOver(first), relays[1].routeOver(second)]
      check:
        routes[0].data.buffer.len != routes[1].data.buffer.len
        selectRelayRoutes(routes.reversed(), silentRelays(relays)) == routes

  test "a reserved or a multicast address of a relay is not a public one":
    let relay = newPeerId()
    let named = relay.routeOver("/dns4/relay.example.org/tcp/4001")
    for ip in ["240.0.0.1", "224.0.0.1", "192.0.2.1", "169.254.1.1", "100.64.0.1"]:
      let route = relay.routeOver("/ip4/" & ip & "/tcp/1")
      check selectRelayRoutes([route, named], silentRelays(relay)) == @[named, route]

  test "a relay route needs an address that a peer can dial":
    let relay = newPeerId()
    let dialable = [
      "/ip4/1.2.3.4/tcp/80", "/ip6/2606:2800:220:1::1/tcp/80",
      "/dns4/relay.example.org/tcp/443/wss", "/ip4/1.2.3.4/tcp/80/ws",
      "/ip4/1.2.3.4/udp/80/quic-v1", "/dns/relay.example.org/tcp/80",
    ]
    let others = [
      "/dnsaddr/relay.example.org", "/dnsaddr/relay.example.org/tcp/80",
      "/dns4/relay.example.org", "/ip4/1.2.3.4", "/ip4/1.2.3.4/udp/80",
      "/ip4/1.2.3.4/udp/80/quic", "/ip4/1.2.3.4/tcp/0", "/ip4/0.0.0.0/tcp/80",
      "/ip6/::/tcp/80", "/ip4/0.0.0.0/udp/80/quic-v1",
    ]
    for text in dialable:
      check relay.routeOver(text).splitRelayRoute() ==
        Opt.some((relay: relay, address: address(text)))
    for text in others:
      check relay.routeOver(text).splitRelayRoute().isNone()

  test "a route without an address of the relay is dropped":
    let relay = newPeerId()
    let unusable = [
      address("/p2p/" & $relay & "/p2p-circuit"),
      relay.routeOver("/ip4/0.0.0.0/tcp/4001"),
      relay.routeOver("/ip4/93.184.216.34/tcp/0"),
      relay.routeOver("/ip4/1.1.1.1/tcp/1/p2p/" & $newPeerId() & "/p2p-circuit"),
    ]
    check selectRelayRoutes(unusable, silentRelays(relay)).len == 0

  test "a route that does not name its relay is dropped":
    let (relay, tcpHost) = (newPeerId(), "/ip4/1.2.3.4/tcp/4001")
    let malformed = [
      address(tcpHost & "/ws/p2p-circuit"),
      address("/ip4/1.2.3.4/udp/4001/quic-v1/ws/p2p-circuit"),
      address(tcpHost & "/p2p/" & $relay & "/ws/p2p-circuit"),
    ]
    check:
      relay.routeOver(tcpHost).splitRelayRoute() ==
        Opt.some((relay: relay, address: address(tcpHost)))
      malformed.allIt(it.splitRelayRoute().isNone())
      selectRelayRoutes(malformed, silentRelays(relay)).len == 0

  test "a direct address has a network transport and no relay or path":
    let direct = [
      "/ip4/1.2.3.4/tcp/80", "/ip6/2001:db8::1/udp/4001/quic-v1",
      "/dns4/node.example.org/tcp/443/wss", "/dnsaddr/node.example.org",
    ]
    let others = [
      "/ip4/1.2.3.4/tcp/80/unix/x/p2p-circuit",
      "/ip4/1.2.3.4/udp/80/memorytransport/x/p2p-circuit",
      "/ip4/1.2.3.4/tcp/80/p2p/" & $newPeerId() & "/p2p-circuit",
      "/unix/x",
      "/ip4/1.2.3.4",
    ]
    check:
      direct.allIt(address(it).isDirectAddress())
      not others.anyIt(address(it).isDirectAddress())

  test "the number of routes has a limit":
    var
      relays: Relays
      routes: seq[MultiAddress]
    for _ in 0 .. MaxRelayRoutes:
      let relay = newPeerId()
      relays[relay] = @[]
      routes.add(relay.shortRoutes(1))
    check:
      routes.len == MaxRelayRoutes + 1
      selectRelayRoutes(routes, relays).len == MaxRelayRoutes

  test "a route above the size limit leaves the room to a shorter one":
    let (small, large) = (newPeerId(), newPeerId())
    proc namedRoute(nameSize: int): MultiAddress =
      return large.routeOver("/dns4/" & "a".repeat(nameSize) & "/tcp/4001")

    let shorter = small.shortRoutes(2)
    let room = MaxRelayRoutesSize - shorter[0].data.buffer.len
    let nameSize = 200 + room - namedRoute(200).data.buffer.len
    let (fitting, tooLong) = (namedRoute(nameSize), namedRoute(nameSize + 1))
    let relays = silentRelays(small, large)
    check:
      @[shorter[0], fitting].totalSize() == MaxRelayRoutesSize
      selectRelayRoutes(shorter & tooLong, relays) == shorter
      selectRelayRoutes(shorter & fitting, relays) == @[shorter[0], fitting]

  test "the largest set of routes fits in a signed service record":
    let key = generateSecp256k1Key()
    var
      relays: Relays
      routes: seq[MultiAddress]
    for _ in 0 ..< MaxRelayRoutes:
      let relay = newPeerId()
      relays[relay] = @[]
      routes.add(relay.routeOver("/dns4/" & "a".repeat(79) & "/tcp/4001"))
    let selected = selectRelayRoutes(routes, relays)
    let peerInfo = PeerInfo.newSignedPeerInfo(key, selected).get()
    let record = signedServiceRecord(
        peerInfo,
        key,
        selected,
        LogosDeliveryServiceId,
        newSeq[byte](MaxServiceDataSize),
        @[DiscoveredService(id: "/mix/1.0.0", data: newSeq[byte](32))],
      )
      .get()
    check:
      selected.totalSize() == MaxRelayRoutesSize
      record.len <= MaxXPRSize

  test "a dial goes to the second relay before it tries the first one again":
    let (first, second) = (newPeerId(), newPeerId())
    let quic = first.routeOver("/ip4/1.1.1.1/udp/4001/quic-v1")
    let tcp = first.routeOver("/ip4/1.1.1.1/tcp/4001")
    let otherQuic = second.routeOver("/ip4/1.1.1.2/udp/4001/quic-v1")
    let otherTcp = second.routeOver("/ip4/1.1.1.2/tcp/4001")
    let direct = address("/ip4/10.0.0.1/tcp/4001")
    let destination = "/p2p/" & $newPeerId()
    proc withDestination(routes: seq[MultiAddress]): seq[MultiAddress] =
      return routes.mapIt(address($it & destination))

    let known = @[tcp, otherTcp, quic, otherQuic]
    let sorted = @[quic, otherQuic, otherTcp, tcp]
    check:
      sortQuicFirst(known) == sorted
      sortQuicFirst(known.withDestination()) == sorted.withDestination()
      sortQuicFirst(@[quic, tcp, otherQuic]) == @[quic, otherQuic, tcp]
      sortQuicFirst(@[quic, direct, otherTcp]) == @[direct, quic, otherTcp]
      sortQuicFirst(@[tcp, direct, quic]) == @[direct, quic, tcp]
      sortQuicFirst(@[tcp, otherTcp]) == @[tcp, otherTcp]

suite "Relay Routes in the ENR":
  let
    key = generateSecp256k1Key()
    direct = address("/ip4/93.184.216.34/tcp/4001")
    route = newPeerId().routeOver("/ip4/93.184.216.35/tcp/4001")
    baseline: EnrBaseline =
      (ip: Opt.some(parseIpAddress("93.184.216.34")), tcp: Opt.some(Port(4001)))

  proc newRecord(shardCount = 1): enr.Record =
    var builder = EnrBuilder.init(key)
    let shards =
      RelayShards(clusterId: 0, shardIds: (0'u16 ..< shardCount.uint16).toSeq())
    builder.withWakuRelaySharding(shards).expect("sharding field")
    builder.withIpAddressAndPorts(udpPort = Opt.some(Port(9000)))
    return builder.build().get()

  test "a relay only record has no direct endpoint and keeps the UDP port":
    var record = newRecord()
    record
      .updateEnrAddresses(key, @[direct, route], baseline, preferRelayOnly = true)
      .expect("update")
    let typed = record.toTyped().get()
    check:
      record.multiaddrsOf() == @[route]
      typed.ip().isNone()
      typed.tcp().isNone()
      typed.udp() == Opt.some(9000'u16)

  test "a relay only record keeps the host that discv5 learned":
    let learned: DiscoveryEndpoint =
      (ip: parseIpAddress("93.184.216.36"), udp: Port(9001))
    var record = newRecord()
    record
      .updateEnrAddresses(
        key, @[direct, route], baseline, Opt.some(learned), preferRelayOnly = true
      )
      .expect("update")
    let typed = record.toTyped().get()
    check:
      record.multiaddrsOf() == @[route]
      typed.ip() == Opt.some([93'u8, 184, 216, 36])
      typed.tcp().isNone()
      typed.udp() == Opt.some(9001'u16)

  test "a record without room for a route keeps the direct address":
    var record = newRecord(shardCount = 50)
    record
      .updateEnrAddresses(key, @[direct, route], baseline, preferRelayOnly = true)
      .expect("update")
    let typed = record.toTyped().get()
    check:
      record.multiaddrsOf() == @[direct]
      typed.ip() == Opt.some([93'u8, 184, 216, 34])
      typed.tcp() == Opt.some(4001'u16)

  test "a record with room for one route has the IP address and not a short name":
    let (hostile, honest) = (newPeerId(), newPeerId())
    let honestRoute = honest.routeOver("/ip4/93.184.216.35/tcp/4001")
    let routes = @[hostile.routeOver("/dns4/a/tcp/1"), honestRoute]
    let selected = selectRelayRoutes(routes, silentRelays(hostile, honest))
    var record = newRecord(shardCount = 22)
    record.updateEnrAddresses(key, selected, baseline, preferRelayOnly = true).expect(
      "update"
    )
    check record.multiaddrsOf() == @[honestRoute]

  test "a record has no route that hides in a path":
    var record = newRecord()
    let hidden = address("/ip4/1.2.3.4/tcp/80/unix/x/p2p-circuit")
    record.updateEnrAddresses(key, @[hidden, direct], baseline).expect("update")
    check:
      not hidden.isCircuitRelayMA()
      record.multiaddrsOf() == @[direct]

  test "only a change signs a new record":
    var record = newRecord()
    record.updateEnrAddresses(key, @[direct], baseline).expect("update")
    let first = record
    record.updateEnrAddresses(key, @[direct], baseline).expect("update")
    check record == first

    record.updateEnrAddresses(key, @[route, direct], baseline).expect("update")
    check:
      record.seqNum == first.seqNum + 1
      record.multiaddrsOf() == @[route, direct]

procSuite "Circuit Relay Client Discovery":
  asyncTest "a node behind NAT publishes its relay route and keeps the relay":
    let relay = await newLoopbackWaku(externalAddress = true)
    let client = await newLoopbackWaku(
      externalAddress = true,
      client = true,
      setOptions = proc(conf: var KernelConf) =
        conf.nodeConf.transport.forceReachability = Opt.some(ForceReachability.Private)
        conf.withKademlia(),
    )
    await startNodes(@[relay, client])
    defer:
      await stopNodes(@[client, relay])
    let node = client.node
    check node.discoveryAddresses() == node.switch.peerInfo.addrs

    await client.connect(relay)
    checkUntilTimeout:
      relay.peerId() in client.reservations.reservedRelayPeers
      client.signedAddresses() == relay.routes()
    let typed = node.enr.toTyped().get()
    check:
      node.discoveryAddresses() == relay.routes()
      node.enr.multiaddrsOf() == relay.routes()
      typed.ip().isNone()
      typed.tcp().isNone()
      node.peerManager.isProtected(relay.peerId())
      client.reservations.lastReservationAddrs == relay.routes()
      clientReservations() == 1.0

    await stopNodes(@[client])
    check:
      client.reservations.lastReservationAddrs.len == 0
      client.reservations.reservedRelayPeers.len == 0
      not node.peerManager.isProtected(relay.peerId())
      clientReservations() == 0.0

  asyncTest "a reservation report without a change adds no info line":
    let relay = await newLoopbackWaku(externalAddress = true)
    let client = await newLoopbackWaku(hop = false, client = true)
    await startNodes(@[relay, client])
    defer:
      await stopNodes(@[client, relay])
    await client.reserveOn(relay)

    let changes = countLogs("Circuit relay reservation changed")
    defer:
      changes.stop()
    # AutoRelay reports the same routes again after each failed reservation.
    let report = client.reservations.autoRelayService.onReservation
    report(relay.routes())
    check changes.count == 0
    report(@[])
    report(@[])
    check changes.count == atInfo(1)

  asyncTest "only a report with different relays updates the addresses of the node":
    ## AutoRelay also reports each failed reservation, which can occur each 5 s.
    let relay = await newLoopbackWaku(externalAddress = true)
    let client = await newLoopbackWaku(hop = false, client = true)
    await startNodes(@[relay, client])
    defer:
      await stopNodes(@[client, relay])
    await client.reserveOn(relay)

    var updates = 0
    client.reservations.onRelaysSynced = proc() {.gcsafe, raises: [].} =
      updates.inc()
    let autoRelay = client.reservations.autoRelayService
    autoRelay.onReservation(relay.routes())
    check updates == 0
    autoRelay.relayAddresses.clear()
    autoRelay.onReservation(@[])
    check updates == 1

  asyncTest "a false relay cannot push a real relay out of the published records":
    let relay = await newLoopbackWaku(externalAddress = true)
    let hostile = await newLoopbackWaku(hop = false)
    let client =
      await newLoopbackWaku(hop = false, client = true, setOptions = withKademlia)
    let falseRoutes =
      hostile.peerId().shortRoutes(20) & newPeerId().shortRoutes(20) &
      relay.peerId().shortRoutes(20)
    # A reservation has addresses without the circuit part.
    let falseAddresses = falseRoutes.mapIt(it[0 .. 2].get())
    hostile.mountFalseRelay(
      proc(): seq[MultiAddress] {.gcsafe, raises: [].} =
        falseAddresses
    )
    await startNodes(@[relay, hostile, client])
    defer:
      await stopNodes(@[client, hostile, relay])

    await client.connect(hostile)
    await client.connect(relay)
    await client.notifyReachability(NetworkReachability.NotReachable)
    let node = client.node
    # libp2p keeps only the first addresses of a reservation.
    let ownRoutes = hostile.peerId().shortRoutes(MaxReservationAddrs)
    checkUntilTimeout:
      node.announcedAddresses.toHashSet() >= (ownRoutes & relay.routes()).toHashSet()
      client.signedAddresses() == node.discoveryAddresses()

    let published = node.discoveryAddresses()
    check:
      relay.routes()[0] in published
      relay.routes()[0] in node.enr.multiaddrsOf()
      # One route of the real relay, and two of the hostile one.
      published.len == 1 + MaxRoutesPerRelay
      extractRelayPeerIds(published).toHashSet() ==
        [relay.peerId(), hostile.peerId()].toHashSet()

  asyncTest "a relay that names other connected relays cannot push out a real relay":
    # The addresses have the same size, so the peer IDs decide the order of the routes.
    # The real relay has the highest peer ID, so its route is the last one.
    let keys = newSeqWith(MaxRelayRoutes + 2, generateSecp256k1Key()).sortedByIt(
        $PeerId.init(it).get()
      )
    proc nodeWith(index: int, isRelay = true): Future[Waku] =
      return newLoopbackWaku(
        externalAddress = isRelay,
        hop = isRelay,
        setOptions = proc(conf: var KernelConf) =
          conf.nodeConf.nodeKey = Opt.some(keys[index]),
      )

    var others: seq[Waku]
    for index in 0 ..< MaxRelayRoutes:
      let other = await nodeWith(index)
      others.add(other)
    let hostile = await nodeWith(MaxRelayRoutes, isRelay = false)
    let relay = await nodeWith(MaxRelayRoutes + 1)
    let client = await newLoopbackWaku(hop = false, client = true)
    var falseAddresses: seq[MultiAddress]
    hostile.mountFalseRelay(
      proc(): seq[MultiAddress] {.gcsafe, raises: [].} =
        falseAddresses
    )
    await startNodes(others & @[hostile, relay, client])
    defer:
      await stopNodes(@[client, relay, hostile] & others)
    # A reservation has addresses without the circuit part.
    falseAddresses = (others & hostile).mapIt(it.routes()[0][0 .. 2].get())

    # The client knows only these two when AutoRelay selects its relays.
    await client.connect(hostile)
    await client.connect(relay)
    await client.notifyReachability(NetworkReachability.NotReachable)
    let reserved = [hostile.peerId(), relay.peerId()].toHashSet()
    checkUntilTimeout:
      reserved <= client.reservations.reservedRelayPeers

    for other in others:
      await client.connect(other)
    let published = client.node.discoveryAddresses()
    check:
      relay.routes()[0] in published
      extractRelayPeerIds(published).toHashSet() == reserved

  asyncTest "a relay can open a circuit before AutoRelay reports its reservation":
    let relay = await newLoopbackWaku(externalAddress = true)
    let client = await newLoopbackWaku(hop = false, client = true)
    let dialer = await newLoopbackWaku(hop = false)
    await startNodes(@[relay, client, dialer])
    let autoRelay = client.reservations.autoRelayService
    proc hasReservation(): bool {.gcsafe, raises: [].} =
      return autoRelay.getAddresses().len > 0

    let released = client.holdUpdates(hasReservation)
    defer:
      released.fire()
      await stopNodes(@[dialer, client, relay])
    await client.connect(relay)
    await client.notifyReachability(NetworkReachability.NotReachable)
    checkUntilTimeout:
      hasReservation()

    await dialer.connectThrough(relay, client)
    check:
      dialer.node.switch.isConnected(client.peerId())
      client.reservations.reservedRelayPeers.len == 0

  asyncTest "a relay can open no circuit after AutoRelay starts its stop":
    let relay = await newLoopbackWaku(externalAddress = true)
    let client = await newLoopbackWaku(hop = false, client = true)
    await startNodes(@[relay, client])
    defer:
      await stopNodes(@[client, relay])
    await client.reserveOn(relay)
    let relayClient = client.findRelayClient()
    check relayClient.allowInboundStop(relay.peerId())
    let released = client.holdUpdates(
      proc(): bool {.gcsafe, raises: [].} =
        true
    )

    # The stop waits for the update of the addresses, and the relay is gone already.
    let stopping = client.notifyReachability(NetworkReachability.Reachable)
    checkUntilTimeout:
      client.reservations.autoRelayService.getAddresses().len == 0
    check:
      not stopping.finished()
      not relayClient.allowInboundStop(relay.peerId())
      client.reservations.reservedRelayPeers.len == 0
      client.reservations.lastReservationAddrs.len == 0

    released.fire()
    await stopping

  asyncTest "a peer that a relay only names cannot open a STOP stream":
    let relay = await newLoopbackWaku(externalAddress = true)
    let named = await newLoopbackWaku(hop = false)
    let client = await newLoopbackWaku(hop = false, client = true)
    await startNodes(@[relay, named, client])
    defer:
      await stopNodes(@[client, named, relay])
    await client.connect(named)
    await client.reserveOn(relay)

    let falseRoute = named.peerId().routeOver("/ip4/127.0.0.1/tcp/1")
    client.reservations.autoRelayService.relayAddresses[relay.peerId()] = @[falseRoute]
    let relayClient = client.findRelayClient()
    check:
      relayClient.allowInboundStop(relay.peerId())
      not relayClient.allowInboundStop(named.peerId())

  asyncTest "a route over an unknown relay changes no published record":
    let waku = await newLoopbackWaku(client = true)
    await startNodes(@[waku])
    defer:
      await stopNodes(@[waku])
    let node = waku.node
    let (record, published) = (node.enr, node.discoveryAddresses())
    var adverts = 0
    let listening = AdvertChangedEvent.listenIt(node.advertCtx):
      adverts.inc()
    let listener = listening.get()
    defer:
      await AdvertChangedEvent.dropListener(node.advertCtx, listener)

    # AutoRelay adds `/p2p-circuit` to the text of an address, and a path takes it.
    let hidden = address("/ip4/1.2.3.4/tcp/80/unix/x/p2p-circuit")
    let localPeerInfo = node.switch.localPeerInfo
    let routes = newPeerId().shortRoutes(1) & hidden
    localPeerInfo.publishAddrs(localPeerInfo.peerAddrs & routes)
    check:
      hidden in node.announcedAddresses
      node.enr == record
      node.discoveryAddresses() == published

    let direct = address("/ip4/93.184.216.34/tcp/4001")
    localPeerInfo.publishAddrs(localPeerInfo.peerAddrs & direct)
    checkUntilTimeout:
      adverts > 0
    check:
      adverts == 1
      node.discoveryAddresses() == published & direct

  asyncTest "a node without a relay client ignores the number of relays":
    let waku = await newLoopbackWaku(
      setOptions = proc(conf: var KernelConf) =
        conf.nodeConf.transport.circuitRelayMaxRelays = -1
    )
    await startNodes(@[waku])
    await stopNodes(@[waku])
    check waku.node.relayReservations.isNil()

  asyncTest "a service dial uses a relay route and the relay mesh does not":
    let relay = await newLoopbackWaku(externalAddress = true)
    let client = await newLoopbackWaku(hop = false, client = true)
    let dialer = await newLoopbackWaku(hop = false)
    await startNodes(@[relay, client, dialer])
    defer:
      await stopNodes(@[dialer, client, relay])
    await client.reserveOn(relay)

    let clientId = client.peerId()
    let peerManager = dialer.node.peerManager
    let failedDials = dialer.node.switch.peerStore[NumberFailedConnBook]
    peerManager.initialBackoffInSec = 0
    proc fillMesh(addrs: seq[MultiAddress]) {.async.} =
      let peer = RemotePeerInfo.init(clientId, addrs, Opt.some(client.node.enr))
      peerManager.addPeer(peer)
      await peerManager.connectToRelayPeers()
      await peerManager.manageRelayPeers()

    await fillMesh(relay.routes())
    check:
      failedDials[clientId] == 0
      not dialer.node.switch.isConnected(clientId)

    # Identify gives the private addresses of a peer behind NAT too.
    await fillMesh(address("/ip4/127.0.0.1/tcp/1") & relay.routes())
    check:
      failedDials[clientId] >= 2
      not dialer.node.switch.isConnected(clientId)

    let stream = await peerManager.dialPeer(clientId, WakuMetadataCodec)
    check:
      stream.isSome()
      dialer.node.switch.isConnected(clientId)

  asyncTest "a reconnect to a saved relay peer uses no relay route":
    let relay = await newLoopbackWaku(externalAddress = true)
    let client = await newLoopbackWaku(hop = false, client = true)
    let dialer = await newLoopbackWaku(hop = false)
    await startNodes(@[relay, client, dialer])
    defer:
      await stopNodes(@[dialer, client, relay])
    await client.reserveOn(relay)

    let clientId = client.peerId()
    let peerManager = dialer.node.peerManager
    let failedDials = dialer.node.switch.peerStore[NumberFailedConnBook]
    proc reconnectTo(addrs: seq[MultiAddress], codec: ProtoCodec) {.async.} =
      # The peers of the last run have the origin `Cache`.
      let peer = RemotePeerInfo.init(clientId, addrs, protocols = @[codec])
      peerManager.addPeer(peer, origin = PeerOrigin.Cache)
      await peerManager.reconnectPeers(codec)

    await reconnectTo(relay.routes(), WakuRelayCodec)
    check:
      failedDials[clientId] == 0
      not dialer.node.switch.isConnected(clientId)

    # The direct address does not work, and the relay route after it gets no dial.
    await reconnectTo(address("/ip4/127.0.0.1/tcp/1") & relay.routes(), WakuRelayCodec)
    check:
      failedDials[clientId] > 0
      not dialer.node.switch.isConnected(clientId)

    # A service protocol works over a circuit.
    dialer.node.switch.peerStore[ConnectionBook][clientId] = NotConnected
    await reconnectTo(relay.routes(), WakuStoreCodec)
    check dialer.node.switch.isConnected(clientId)

  asyncTest "a relay route does not hide the external address of a node":
    let route = newPeerId().routeOver("/ip4/93.184.216.34/tcp/4001")
    let waku = await newLoopbackWaku(
      externalAddress = true,
      client = true,
      setOptions = proc(conf: var KernelConf) =
        conf.nodeConf.transport.extMultiAddrs = @[$route],
    )
    await startNodes(@[waku])
    defer:
      await stopNodes(@[waku])
    let node = waku.node
    let published = node.discoveryAddresses()
    check:
      published.anyIt(it.isDirectAddress())
      node.enr.multiaddrsOf() == published

    # The node takes no reservation on a relay, so its own address must stay.
    await waku.notifyReachability(NetworkReachability.NotReachable)
    check:
      node.nodeReachability == NetworkReachability.NotReachable
      waku.reservations.isNil()
      node.discoveryAddresses() == published
      node.enr.multiaddrsOf() == published

  asyncTest "a configured relay route follows STOP permission in every record":
    let relay = await newLoopbackWaku(externalAddress = true)
    await startNodes(@[relay])
    defer:
      await stopNodes(@[relay])
    let route = relay.routes()[0]
    let waku = await newLoopbackWaku(
      client = true,
      setOptions = proc(conf: var KernelConf) =
        conf.nodeConf.transport.extMultiAddrs = @[$route]
        conf.withKademlia(),
    )
    await startNodes(@[waku])
    defer:
      await stopNodes(@[waku])
    let node = waku.node
    let direct = node.switch.peerInfo.addrs
    let rendezvousRecord = node.getWakuPeerRecordGetter(waku.conf.networkConf.clusterId)
    checkUntilTimeout:
      waku.signedAddresses() == direct
    check:
      route notin direct
      route notin node.enr.multiaddrsOf()
      rendezvousRecord().addresses == direct
      waku.backendAddresses(waku.peerId()).get() == direct

    await waku.reserveOn(relay)
    checkUntilTimeout:
      waku.signedAddresses() == @[route]
    check:
      node.enr.multiaddrsOf() == @[route]
      rendezvousRecord().addresses == @[route]
      waku.backendAddresses(waku.peerId()).get() == @[route]

    await node.switch.disconnect(relay.peerId())
    checkUntilTimeout:
      node.switch.peerAddrs == direct
      waku.signedAddresses() == direct
      route notin node.enr.multiaddrsOf()
      rendezvousRecord().addresses == direct
      waku.backendAddresses(waku.peerId()).get() == direct

  asyncTest "a node that runs gives its addresses only for its own peer ID":
    let waku = await newLoopbackWaku()
    await startNodes(@[waku])
    let
      announced = waku.node.announcedAddresses
      own = waku.backendAddresses(waku.peerId())
      foreign = waku.backendAddresses(newPeerId())
    await stopNodes(@[waku])
    check:
      own.get(@[]) == announced
      foreign.isErr()
      waku.backendAddresses(waku.peerId()).isErr()

  asyncTest "the live discv5 record has only the reserved route behind NAT":
    let relay = await newLoopbackWaku(externalAddress = true)
    await startNodes(@[relay])
    defer:
      await stopNodes(@[relay])
    let route = relay.routes()[0]
    let waku = await newLoopbackWaku(
      client = true,
      setOptions = proc(conf: var KernelConf) =
        conf.nodeConf.transport.extMultiAddrs = @[$route]
        conf.networkConf.discovery.discv5 = true,
    )
    await startNodes(@[waku])
    defer:
      await stopNodes(@[waku])
    let localNode = waku.wakuDiscv5.protocol.localNode
    check route notin localNode.record.multiaddrsOf()

    await waku.reserveOn(relay)
    check:
      localNode.record.multiaddrsOf() == @[route]
      localNode.record == waku.node.enr

  asyncTest "a stop ends the DNS and the ENR loop before it stops the node":
    let waku = await newLoopbackWaku(
      setOptions = proc(conf: var KernelConf) =
        conf.networkConf.discovery.discv5 = true
    )
    await startNodes(@[waku])
    waku.dnsRetryLoopHandle = waku.startDnsDiscoveryRetryLoop()
    let loops = @[waku.dnsRetryLoopHandle, waku.enrReconcileLoopHandle]
    check loops.allIt(not it.isNil() and not it.finished())

    var haveEnded = false
    # The node calls this during its stop.
    let atNodeStop = proc(): Future[void] {.async.} =
      haveEnded = loops.allIt(it.finished())
    waku.node.rlnPlugin = Opt.some(RlnPlugin(name: "stop order", stop: atNodeStop))
    await stopNodes(@[waku])
    check:
      haveEnded
      waku.dnsRetryLoopHandle.isNil()
      waku.enrReconcileLoopHandle.isNil()
      waku.wakuDiscv5.isNil()

  asyncTest "a start that fails ends the DNS loop":
    # No interface has this address, so the bind fails.
    let unassigned = parseIpAddress("192.0.2.1")
    let waku = await newLoopbackWaku(
      setOptions = proc(conf: var KernelConf) =
        conf.nodeConf.transport.address = unassigned
        conf.nodeConf.transport.tcpPort = Port(60000)
    )
    let loop = waku.startDnsDiscoveryRetryLoop()
    waku.dnsRetryLoopHandle = loop
    let started = await waku.start()
    check:
      started.isErr()
      loop.finished()
      waku.dnsRetryLoopHandle.isNil()

  asyncTest "a restart gives the ENR a higher sequence number than discv5 used":
    ## A peer ignores a record with a lower number than the one it has.
    let waku = await newLoopbackWaku(
      setOptions = proc(conf: var KernelConf) =
        conf.networkConf.discovery.discv5 = true
    )
    await startNodes(@[waku])
    # discv5 writes its own record, and the node does not have it yet.
    let discv5 = waku.wakuDiscv5
    let clusterId = waku.conf.networkConf.clusterId
    for shard in 5'u16 .. 9'u16:
      let topic = $RelayShard(clusterId: clusterId, shardId: shard)
      check discv5.updateShards(@[topic], add = true).isOk()
    let last = discv5.protocol.localNode.record.seqNum
    require waku.node.enr.seqNum < last

    await stopNodes(@[waku])
    check waku.node.enr.seqNum == last
    await startNodes(@[waku])
    defer:
      await stopNodes(@[waku])
    check:
      waku.wakuDiscv5 != discv5
      waku.node.enr.seqNum > last

  asyncTest "a bare node without a relay client never publishes a configured route":
    let route = newPeerId().routeOver("/ip4/93.184.216.34/tcp/4001")
    let node = newTestWakuNode(
      generateSecp256k1Key(), parseIpAddress("127.0.0.1"), extMultiAddrs = @[route]
    )
    await node.start()
    defer:
      await node.stop()
    check route notin node.enr.multiaddrsOf()
    node.setNodeReachability(NetworkReachability.NotReachable)
    check:
      route notin node.enr.multiaddrsOf()
      route notin node.discoveryAddresses()
      route notin node.switch.peerAddrs
