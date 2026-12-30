{.used.}

import
  std/[importutils, sequtils, sets, tables],
  testutils/unittests,
  chronos,
  metrics,
  libp2p/[address_manager, builders],
  libp2p/muxers/muxer,
  libp2p/protocols/connectivity/autonat/types as autonat_v1_types,
  libp2p/protocols/connectivity/autonatv2/client as autonat_v2_client,
  libp2p/protocols/connectivity/autonatv2/server as autonat_v2_server,
  libp2p/protocols/connectivity/autonatv2/types as autonat_v2_types,
  libp2p/protocols/connectivity/autonatv2/verifier,
  libp2p/protocols/connectivity/relay/[client, relay],
  libp2p/services/hpservice
import libp2p/protocols/connectivity/autonatv2/service {.all.} as autonat_v2_service
import libp2p/peerstore {.all.}
import libp2p/protocols/connectivity/autonat/service {.all.} as autonat_v1_service
import logos_delivery/waku/discovery/autonat_service {.all.}
import
  logos_delivery/waku/[
    waku,
    net/net_config,
    node/node_telemetry,
    node/peer_manager,
    node/waku_switch,
    waku_core/topics,
    waku_metadata,
    waku_node,
  ],
  ../testlib/[common, futures, log_counter, testasync, wakucore, wakunode]

privateAccess(AddressManager)
privateAccess(AutonatService)
privateAccess(AutonatV2Client)
privateAccess(ConnManager)
privateAccess(peerstore.BasePeerBook)
privateAccess(AutonatV2Service)
privateAccess(AutonatV2Verifier)
privateAccess(DualAutonatService)

const
  TestDialTimeout = chronos.seconds(2)
  LanAddresses = [
    "/ip4/192.168.1.5/tcp/4001", "/ip4/100.64.0.5/tcp/4001",
    "/ip4/169.254.0.5/tcp/4001", "/ip4/127.0.0.1/tcp/4001", "/ip6/fd00::5/tcp/4001",
  ]

type
  AutonatStub = ref object of LPProtocol
    ## An AutoNAT server that counts its requests and always gives the same answer.
    requests: int

  UpdateHold = ref object
    ## Holds the next address update that a start or a stop of AutoNAT v2 makes.
    armed: bool
    release: AsyncEvent

proc loopbackAddr(suffix: string): MultiAddress =
  return MultiAddress.init("/ip4/127.0.0.1" & suffix).get()

proc newDual(noResultDelay = DefaultNoResultDelay): DualAutonatService =
  ## A service that waits only a short time before it stops AutoNAT v2.
  let dual = DualAutonatService.new(rng(), noResultDelay)
  dual.v2StopGrace = chronos.milliseconds(300)
  return dual

proc newNode(maxIn = -1, maxOut = -1): Switch =
  ## The switch of a production node, with TCP and QUIC on loopback.
  return newWakuSwitch(
    rng = rng(),
    quicAddress = Opt.some(loopbackAddr("/udp/0/quic-v1")),
    maxIn = maxIn,
    maxOut = maxOut,
    circuitRelay = RelayClient.new(),
  )

proc newPeer(autonatV2 = false): Switch =
  ## A peer with TCP and QUIC, and with an AutoNAT v2 server that also dials loopback.
  var builder = SwitchBuilder
    .new()
    .withRng(rng())
    .withPrivateKey(generateSecp256k1Key())
    .withAddresses(@[loopbackAddr("/tcp/0"), loopbackAddr("/udp/0/quic-v1")])
    .withTcpTransport()
    .withQuicTransport()
    .withYamux()
    .withNoise()
    .withCircuitRelay(RelayClient.new())
  if autonatV2:
    let config =
      AutonatV2Config.new(dialTimeout = TestDialTimeout, allowPrivateAddresses = true)
    builder = builder.withAutonatV2Server(config)
  return builder.build()

proc newV2Peers(count: int): seq[Switch] =
  return newSeqWith(count, newPeer(autonatV2 = true))

proc mountAutonatStub(
    peer: Switch, status = autonat_v1_types.ResponseStatus.Ok
): AutonatStub =
  ## An AutoNAT v1 server that dials nothing, and answers that it dialed back.
  let stub = AutonatStub(codecs: @[AutonatCodec])
  stub.handler = proc(
      stream: Stream, proto: ProtoCodec
  ) {.async: (raises: [CancelledError]).} =
    stub.requests.inc()
    let answer = AutonatMsg(
      msgType: Opt.some(MsgType.DialResponse),
      response: Opt.some(
        AutonatDialResponse(
          status: Opt.some(status), ma: Opt.some(loopbackAddr("/tcp/1"))
        )
      ),
    )
    try:
      discard await stream.readLp(1024)
      await stream.writeLp(answer.encode())
    except LPStreamError:
      discard
    finally:
      await stream.close()
  peer.mount(stub)
  return stub

proc mountFirewalledV2(peer: Switch, gate: AsyncEvent = nil): AutonatStub =
  ## An AutoNAT v2 server that cannot dial any address.
  ## It waits for `gate` before it answers.
  let stub = AutonatStub(codecs: @[AutonatV2DialRequestCodec])
  stub.handler = proc(
      stream: Stream, proto: ProtoCodec
  ) {.async: (raises: [CancelledError]).} =
    stub.requests.inc()
    let answer = AutonatV2Msg(
      oneof: AutonatV2MsgOneof(
        kind: MsgKind.DialResponse,
        dialResponse: DialResponse(
          status: autonat_v2_types.ResponseStatus.Ok,
          addrIdx: Opt.some(0.AddrIdx),
          dialStatus: Opt.some(DialStatus.EDialError),
        ),
      )
    )
    try:
      discard await stream.readLp(AutonatV2MsgLpSize)
      if not gate.isNil():
        await gate.wait()
      await stream.writeLp(answer.encode())
    except LPStreamError:
      discard
    finally:
      await stream.close()
  peer.mount(stub)
  return stub

proc mountV2Verifier(node: Switch): AutonatV2Verifier =
  ## The verifier that the node uses while AutoNAT v2 runs, with no service running.
  let service = newDual().autonatV2Service
  service.configure(node)
  node.mount(service.client)
  return service.verifier

proc id(switch: Switch): PeerId =
  return switch.peerInfo.peerId

proc tcpAddrs(switch: Switch): seq[MultiAddress] =
  return switch.addressManager.boundAddrs.filterIt(it.isP2pTcpAddress())

proc quicAddrs(switch: Switch): seq[MultiAddress] =
  return switch.addressManager.boundAddrs.filterIt(it.isQuicAddress())

proc addBoundAddr(node: Switch, address: string) =
  ## Adds a listen address that no transport of the node has.
  let manager = node.addressManager
  manager.setBoundAddrs(manager.boundAddrs & MultiAddress.init(address).get())

proc openConnection(node, peer: Switch, addrs: seq[MultiAddress]) {.async.} =
  await node.connect(peer.id(), addrs, reuseConnection = false)

proc supportsV2(node, peer: Switch): bool =
  ## True when `node` knows that `peer` has an AutoNAT v2 server.
  return AutonatV2DialRequestCodec in node.peerStore[ProtoBook][peer.id()]

proc connectV2(node: Switch, peers: seq[Switch], quic = false) {.async.} =
  ## Dials each peer, and waits until the node knows its AutoNAT v2 server.
  for peer in peers:
    let addrs =
      if quic:
        peer.quicAddrs()
      else:
        peer.tcpAddrs()
    await node.openConnection(peer, addrs)
  checkUntilTimeout:
    peers.allIt(node.supportsV2(it))

proc newFastV1Service(): AutonatService =
  ## The AutoNAT v1 service of a node, with a short time between two checks.
  let service = newDual().autonatService
  service.scheduleInterval = Opt.some(chronos.milliseconds(20))
  return service

proc usesAutonatV2(node: Switch): bool =
  return not node.addressManager.verifier.isNil()

proc setRemoteAddr(node, peer: Switch, address: string) =
  ## Gives the outbound connection to `peer` a different remote address.
  let muxer = node.connManager.selectMuxer(peer.id(), Direction.Out)
  muxer.connection.observedAddr = Opt.some(MultiAddress.init(address).get())

proc checkAddresses(node: Switch) {.async.} =
  ## Runs one check of all the addresses with AutoNAT v2.
  let manager = node.addressManager
  checkUntilTimeout:
    not manager.verifying
  manager.triggerVerification()
  checkUntilTimeout:
    not manager.verifying

proc addConfirmedAddr(node: Switch): Future[MultiAddress] {.async.} =
  ## Adds an address that peers observed and that AutoNAT v2 confirmed.
  ## libp2p takes this multicast address for a public one, and TCP cannot dial it.
  let address = MultiAddress.init("/ip4/239.255.0.1/tcp/4001").get()
  node.addressManager.add(address, AddrSource.Identify)
  node.addressManager.update(address, AddrState.Confirmed)
  await node.refreshAddresses()
  return address

proc addUpdateHold(node: Switch): UpdateHold =
  let hold = UpdateHold(release: newAsyncEvent())
  node.addressManager.addMapper(
    proc(
        addrs: seq[MultiAddress]
    ): Future[seq[MultiAddress]] {.async: (raises: [CancelledError]).} =
      # A start and a stop of AutoNAT v2 update the addresses without a verifier.
      if hold.armed and not node.usesAutonatV2():
        hold.armed = false
        await hold.release.wait()
      return addrs,
    AddrSource.Listen,
  )
  return hold

proc disconnectHandlers(node: Switch): int =
  return node.connManager.connEvents[ConnEventKind.Disconnected].len

proc protoBookHandlers(node: Switch): int =
  return BasePeerBook(node.peerStore[ProtoBook]).changeHandlers.len

proc startAll(switches: seq[Switch]) {.async.} =
  await allFutures(switches.mapIt(it.start()))

proc stopAll(switches: seq[Switch]) {.async.} =
  await allFutures(switches.mapIt(it.stop()))

procSuite "Dual-Stack AutoNAT":
  asyncTest "AutoNAT v1 does not ask a peer that is connected over a relay":
    let
      relay = newWakuSwitch(rng = rng(), circuitRelay = Relay.new())
      relayClient = RelayClient.new()
      node = newWakuSwitch(rng = rng(), circuitRelay = relayClient)
      peer = newPeer()
      stub = peer.mountAutonatStub()
    await startAll(@[relay, node, peer])
    defer:
      await stopAll(@[relay, node, peer])

    await peer.openConnection(relay, relay.tcpAddrs())
    let peerRelayClient =
      RelayClient(peer.ms.handlers.filterIt(it.protocol of RelayClient)[0].protocol)
    discard await peerRelayClient.reserve(relay.id(), relay.tcpAddrs())
    let route = MultiAddress
      .init($relay.tcpAddrs()[0] & "/p2p/" & $relay.id() & "/p2p-circuit")
      .get()
    await node.openConnection(peer, @[route])
    let answer = await newDual().autonatService.askPeer(node, peer.id())
    check:
      answer == NetworkReachability.Unknown
      stub.requests == 0

  asyncTest "AutoNAT v1 does not ask a peer in the local network":
    let (node, peer) = (newNode(), newPeer())
    let stub = peer.mountAutonatStub()
    await startAll(@[node, peer])
    defer:
      await stopAll(@[node, peer])
    await node.openConnection(peer, peer.tcpAddrs())
    let v1 = newDual().autonatService

    # The node also listens on an address that is not on loopback.
    node.addBoundAddr("/ip4/192.168.1.2/tcp/4001")
    for address in LanAddresses:
      node.setRemoteAddr(peer, address)
      let answer = await v1.askPeer(node, peer.id())
      check answer == NetworkReachability.Unknown
    check stub.requests == 0

    node.setRemoteAddr(peer, "/ip4/93.184.216.34/tcp/4001")
    let answer = await v1.askPeer(node, peer.id())
    check:
      answer == NetworkReachability.Reachable
      stub.requests == 1

  asyncTest "peers on one public IP address do not outvote a different address":
    let
      (node, honest, liars) = (newNode(), newPeer(), newSeqWith(3, newPeer()))
      honestStub = honest.mountAutonatStub(autonat_v1_types.ResponseStatus.DialError)
      liarStubs = liars.mapIt(it.mountAutonatStub())
      v1 = newFastV1Service()
    await startAll(@[node, honest] & liars)
    defer:
      await v1.stop(node)
      await stopAll(@[node, honest] & liars)
    await node.openConnection(honest, honest.tcpAddrs())
    node.setRemoteAddr(honest, "/ip4/93.184.216.35/tcp/4001")
    for liar in liars:
      await node.openConnection(liar, liar.tcpAddrs())
      node.setRemoteAddr(liar, "/ip4/93.184.216.34/tcp/4001")
    var results: seq[NetworkReachability]
    discard v1.reachabilityObservers.add(
      proc(
          reachability: NetworkReachability,
          confidence: Opt[float],
          dialBackAddr: Opt[MultiAddress],
      ) {.async: (raises: [CancelledError]).} =
        results.add(reachability)
    )

    await v1.start(node)
    checkUntilTimeout:
      honestStub.requests >= 10
    check:
      results.len == 0
      # The present check can have one of the two answers.
      liarStubs.mapIt(it.requests).foldl(a + b) in
        honestStub.requests - 1 .. honestStub.requests + 1

  asyncTest "the peers on one public IP address give AutoNAT v1 a result":
    let
      (node, peers, v1) = (newNode(), newSeqWith(2, newPeer()), newFastV1Service())
      stubs =
        peers.mapIt(it.mountAutonatStub(autonat_v1_types.ResponseStatus.DialError))
    await startAll(node & peers)
    defer:
      await v1.stop(node)
      await stopAll(node & peers)
    for peer in peers:
      await node.openConnection(peer, peer.tcpAddrs())
      node.setRemoteAddr(peer, "/ip4/93.184.216.34/tcp/4001")

    await v1.start(node)
    checkUntilTimeout:
      v1.networkReachability == NetworkReachability.NotReachable
    # The other peer answers when the one that answered last leaves.
    await node.disconnect(peers[0].id())
    let requests = stubs[1].requests
    checkUntilTimeout:
      stubs[1].requests > requests

  asyncTest "AutoNAT v2 also verifies QUIC with peers that are all on QUIC":
    let (node, peers) = (newNode(), newV2Peers(2))
    let verifier = node.mountV2Verifier()
    await startAll(node & peers)
    defer:
      await stopAll(node & peers)

    await node.connectV2(peers, quic = true)
    let tcpState = await verifier.verify(node.tcpAddrs()[0])
    let quicState = await verifier.verify(node.quicAddrs()[0])
    check:
      tcpState == Opt.some(AddrState.Confirmed)
      quicState == Opt.some(AddrState.Confirmed)

  asyncTest "AutoNAT v2 verifies QUIC with peers that are on TCP":
    let (node, peers) = (newNode(), newV2Peers(2))
    let verifier = node.mountV2Verifier()
    await startAll(node & peers)
    defer:
      await stopAll(node & peers)

    await node.connectV2(peers)
    let state = await verifier.verify(node.quicAddrs()[0])
    check state == Opt.some(AddrState.Confirmed)

  asyncTest "AutoNAT v2 also verifies TCP with peers that are all on the listen port":
    let (node, peers) = (newNode(), newV2Peers(2))
    let verifier = node.mountV2Verifier()
    await startAll(node & peers)
    defer:
      await stopAll(node & peers)

    # The TCP transport of a node behind a NAT dials from its listen port.
    for transport in node.transports:
      transport.networkReachability = NetworkReachability.NotReachable
    await node.connectV2(peers)
    let tcpState = await verifier.verify(node.tcpAddrs()[0])
    let quicState = await verifier.verify(node.quicAddrs()[0])
    check:
      tcpState == Opt.some(AddrState.Confirmed)
      quicState == Opt.some(AddrState.Confirmed)

  asyncTest "AutoNAT v2 uses the answer that two of three peers give":
    for (firewalled, expected) in [(1, AddrState.Confirmed), (2, AddrState.Unreachable)]:
      let
        node = newNode()
        verifier = node.mountV2Verifier()
        firewalledPeers = newSeqWith(firewalled, newPeer())
        peers = firewalledPeers & newV2Peers(3 - firewalled)
      for peer in firewalledPeers:
        discard peer.mountFirewalledV2()
      await startAll(node & peers)
      defer:
        await stopAll(node & peers)

      await node.connectV2(peers)
      let state = await verifier.verify(node.tcpAddrs()[0])
      check state == Opt.some(expected)

  asyncTest "AutoNAT v2 ignores a peer that gives no answer":
    proc closeStream(
        stream: Stream, proto: ProtoCodec
    ) {.async: (raises: [CancelledError]).} =
      await stream.close()

    let (node, broken) = (newNode(), newPeer())
    let verifier = node.mountV2Verifier()
    broken.mount(LPProtocol.new(@[AutonatV2DialRequestCodec], closeStream))
    let peers = broken & newV2Peers(2)
    await startAll(node & peers)
    defer:
      await stopAll(node & peers)

    await node.connectV2(peers)
    let state = await verifier.verify(node.tcpAddrs()[0])
    check state == Opt.some(AddrState.Confirmed)

  asyncTest "AutoNAT v2 does not ask a peer that also dialed the node":
    let
      node = newNode()
      verifier = node.mountV2Verifier()
      peers = newSeqWith(2, newPeer())
      stubs = peers.mapIt(it.mountFirewalledV2())
    await startAll(node & peers)
    defer:
      await stopAll(node & peers)

    await node.connectV2(peers)
    await peers[0].openConnection(node, node.tcpAddrs())
    checkUntilTimeout:
      node.connManager.connCount(peers[0].id()) == 2
    for address in [node.tcpAddrs()[0], node.quicAddrs()[0]]:
      let state = await verifier.verify(address)
      check state.isNone()
    check stubs.mapIt(it.requests) == @[0, 0]

  asyncTest "AutoNAT v2 does not ask a peer in the local network":
    let
      (node, peers) = (newNode(), newSeqWith(2, newPeer()))
      verifier = node.mountV2Verifier()
      stubs = peers.mapIt(it.mountFirewalledV2())
    await startAll(node & peers)
    defer:
      await stopAll(node & peers)
    await node.connectV2(peers)
    let tested = MultiAddress.init("/ip4/93.184.216.33/tcp/4001").get()

    # The node also listens on an address that is not on loopback.
    node.addBoundAddr("/ip4/192.168.1.2/tcp/4001")
    for address in LanAddresses:
      for peer in peers:
        node.setRemoteAddr(peer, address)
      let state = await verifier.verify(tested)
      check:
        state.isNone()
        not node.needsV2()

    # Two peers must give an answer, so one public peer is not sufficient.
    node.setRemoteAddr(peers[0], "/ip4/93.184.216.34/tcp/4001")
    let onePeerState = await verifier.verify(tested)
    check:
      onePeerState.isNone()
      not node.needsV2()
      stubs.mapIt(it.requests) == @[0, 0]

    node.setRemoteAddr(peers[1], "/ip4/93.184.216.35/tcp/4001")
    let twoPeerState = await verifier.verify(tested)
    check:
      twoPeerState == Opt.some(AddrState.Unreachable)
      node.needsV2()
      stubs.mapIt(it.requests) == @[1, 1]

  asyncTest "one AutoNAT v2 peer gives no result":
    let (node, firewalled) = (newNode(), newPeer())
    let verifier = node.mountV2Verifier()
    let stub = firewalled.mountFirewalledV2()
    await startAll(@[node, firewalled])
    defer:
      await stopAll(@[node, firewalled])

    await node.connectV2(@[firewalled])
    let state = await verifier.verify(node.tcpAddrs()[0])
    check:
      state.isNone()
      stub.requests == 0

  asyncTest "two AutoNAT v2 peers that do not agree give no result":
    let (node, firewalled) = (newNode(), newPeer())
    let verifier = node.mountV2Verifier()
    discard firewalled.mountFirewalledV2()
    let peers = firewalled & newV2Peers(1)
    await startAll(node & peers)
    defer:
      await stopAll(node & peers)

    await node.connectV2(peers)
    let state = await verifier.verify(node.tcpAddrs()[0])
    check state.isNone()

  asyncTest "AutoNAT v2 asks only the peers of its quorum and asks them together":
    let
      node = newNode()
      verifier = node.mountV2Verifier()
      peers = newSeqWith(4, newPeer())
      gate = newAsyncEvent()
      stubs = peers.mapIt(it.mountFirewalledV2(gate))
    await startAll(node & peers)
    defer:
      # The switch of a peer waits for its open handlers when it stops.
      gate.fire()
      await stopAll(node & peers)

    await node.connectV2(peers)
    let verifying = verifier.verify(node.tcpAddrs()[0])
    checkUntilTimeout:
      stubs.mapIt(it.requests).foldl(a + b) == V2Quorum
    check not verifying.finished()
    gate.fire()
    let state = await verifying
    check:
      state == Opt.some(AddrState.Unreachable)
      stubs.mapIt(it.requests).foldl(a + b) == V2Quorum

  asyncTest "AutoNAT v2 does not wait for a peer after two equal answers":
    let
      node = newNode()
      verifier = node.mountV2Verifier()
      peers = newSeqWith(3, newPeer())
      gate = newAsyncEvent()
      silent = peers[0].mountFirewalledV2(gate)
    for peer in peers[1 .. ^1]:
      discard peer.mountFirewalledV2()
    await startAll(node & peers)
    defer:
      # The switch of a peer waits for its open handlers when it stops.
      gate.fire()
      await stopAll(node & peers)

    await node.connectV2(peers)
    let state = await verifier.verify(node.tcpAddrs()[0]).wait(FUTURE_TIMEOUT_MEDIUM)
    check:
      state == Opt.some(AddrState.Unreachable)
      # The verifier selects its first two peers at random.
      silent.requests <= 1
    # A request to the silent peer ends too.
    checkUntilTimeout:
      verifier.client.expectedNonces.len == 0

  asyncTest "AutoNAT v2 waits a short time for the end of the dial-back connections":
    for (closesDialBack, connections) in [(true, 1), (false, 2)]:
      let
        node = newNode()
        verifier = node.mountV2Verifier()
        peers = newSeqWith(2, newPeer())
        gate = newAsyncEvent()
        stubs = peers.mapIt(it.mountFirewalledV2(gate))
      await startAll(node & peers)
      defer:
        # The switch of a peer waits for its open handlers when it stops.
        gate.fire()
        await stopAll(node & peers)

      await node.connectV2(peers)
      let verifying = verifier.verify(node.tcpAddrs()[0])
      checkUntilTimeout:
        stubs.allIt(it.requests == 1)
      # The stubs dial nothing, so the test opens the dial-back connections.
      for peer in peers:
        await peer.openConnection(node, node.tcpAddrs())
      checkUntilTimeout:
        peers.allIt(node.connManager.connCount(it.id()) == 2)

      proc closeAfterAnswers(servers: seq[Switch]) {.async.} =
        while verifier.client.expectedNonces.len > 0:
          await stepsAsync(1)
        for server in servers:
          await node.connManager.selectMuxer(server.id(), Direction.In).close()

      # A server closes its dial-back connection after its answer.
      let closing = closeAfterAnswers(
        if closesDialBack:
          peers
        else:
          @[]
      )
      gate.fire()
      let state = await verifying.wait(FUTURE_TIMEOUT_MEDIUM)
      check:
        state == Opt.some(AddrState.Unreachable)
        peers.allIt(node.connManager.connCount(it.id()) == connections)
      await closing

  asyncTest "AutoNAT v2 keeps one incoming slot free while it asks its peers":
    for limits in [(1, 0, 0), (2, 1, 2), (3, 2, 2)]:
      let
        (slots, together, total) = limits
        node = newNode(maxIn = slots, maxOut = 10)
        verifier = node.mountV2Verifier()
        peers = newSeqWith(3, newPeer())
        gate = newAsyncEvent()
        stubs = peers.mapIt(it.mountFirewalledV2(gate))
      proc requests(): int =
        return stubs.mapIt(it.requests).foldl(a + b)

      await startAll(node & peers)
      defer:
        # The switch of a peer waits for its open handlers when it stops.
        gate.fire()
        await stopAll(node & peers)

      await node.connectV2(peers)
      let verifying = verifier.verify(node.tcpAddrs()[0])
      checkUntilTimeout:
        requests() == together
      gate.fire()
      let state = await verifying.wait(FUTURE_TIMEOUT_MEDIUM)
      check:
        state.isSome() == (total > 0)
        requests() == total

  asyncTest "AutoNAT v2 asks one peer of each public IP address":
    for (first, second, isOneVote) in [
      ("/ip4/93.184.216.34/tcp/4001", "/ip4/93.184.216.34/udp/4002/quic-v1", true),
      ("/ip4/93.184.216.34/tcp/4001", "/ip6/::ffff:93.184.216.34/tcp/4001", true),
      ("/ip4/93.184.216.34/tcp/4001", "/ip4/93.184.216.35/tcp/4001", false),
      # The first 56 bits of an IPv6 address are its group.
      ("/ip6/2606:2800:220:1::1/tcp/4001", "/ip6/2606:2800:220:ff::1/tcp/4001", true),
      ("/ip6/2606:2800:220:1::1/tcp/4001", "/ip6/2606:2800:220:100::1/tcp/4001", false),
      # On a node that listens only on loopback, each peer has its own vote.
      ("/ip4/127.0.0.1/tcp/4001", "/ip4/127.0.0.1/tcp/4002", false),
    ]:
      let
        (node, peers) = (newNode(), newV2Peers(2))
        verifier = node.mountV2Verifier()
      await startAll(node & peers)
      defer:
        await stopAll(node & peers)

      await node.connectV2(peers)
      node.setRemoteAddr(peers[0], first)
      node.setRemoteAddr(peers[1], second)
      let state = await verifier.verify(node.tcpAddrs()[0])
      check state.isNone() == isOneVote

  asyncTest "AutoNAT v2 keeps its result after one failed check":
    let
      (node, open) = (newNode(), newV2Peers(2))
      firewalled = newSeqWith(2, newPeer())
      dual = newDual()
      manager = node.addressManager
      peers = open & firewalled
    for peer in firewalled:
      discard peer.mountFirewalledV2()
    node.services.add(dual)
    await startAll(node & peers)
    defer:
      await stopAll(node & peers)
    let addresses = node.tcpAddrs() & node.quicAddrs()

    await node.connectV2(open)
    checkUntilTimeout:
      manager.confirmedAddrs() == addresses
    await node.connectV2(firewalled)
    for peer in open:
      await node.disconnect(peer.id())
    await node.checkAddresses()
    check:
      manager.confirmedAddrs() == addresses
      dual.reachabilityObservers.lastReachability == NetworkReachability.Reachable

    # A new start of the service also starts the count of the failures again.
    await dual.stop(node)
    await dual.start(node)
    checkUntilTimeout:
      node.usesAutonatV2()
      not manager.verifying
    check:
      manager.confirmedAddrs() == addresses
      dual.reachabilityObservers.lastReachability == NetworkReachability.Reachable

    await node.checkAddresses()
    check:
      manager.confirmedAddrs().len == 0
      dual.reachabilityObservers.lastReachability == NetworkReachability.NotReachable

  asyncTest "AutoNAT v2 starts with two outbound peers that support it":
    let
      node = newNode()
      dual = newDual()
      (v1Peer, inboundPeer) = (newPeer(), newPeer(autonatV2 = true))
      v2Peers = newV2Peers(2)
      peers = @[v1Peer, inboundPeer] & v2Peers
    node.services.add(dual)
    await startAll(node & peers)
    defer:
      await stopAll(node & peers)

    await node.openConnection(v1Peer, v1Peer.tcpAddrs())
    await inboundPeer.openConnection(node, node.tcpAddrs())
    await node.connectV2(v2Peers[0 .. 0])
    checkUntilTimeout:
      node.peerStore[ProtoBook][v1Peer.id()].len > 0
      node.supportsV2(inboundPeer)
    check:
      dual.syncFut.isNil()
      not node.usesAutonatV2()

    await node.connectV2(v2Peers[1 .. 1])
    checkUntilTimeout:
      node.usesAutonatV2()

  asyncTest "AutoNAT v2 needs peers on two public IP addresses":
    let
      (node, peers) = (newNode(), newV2Peers(3))
      dual = newDual()
    await startAll(node & peers)
    defer:
      await dual.stop(node)
      await stopAll(node & peers)

    await node.connectV2(peers[0 .. 1])
    for peer in peers[0 .. 1]:
      node.setRemoteAddr(peer, "/ip4/93.184.216.34/tcp/4001")
    await dual.start(node)
    check dual.syncFut.isNil()

    await node.connectV2(peers[2 .. 2])
    checkUntilTimeout:
      node.usesAutonatV2()
    await node.disconnect(peers[2].id())
    checkUntilTimeout:
      not node.usesAutonatV2()
    check peers[0 .. 1].allIt(node.isConnected(it.id()))

  asyncTest "a dial-back from a private address does not stop AutoNAT v2":
    let
      (node, peers) = (newNode(), newV2Peers(2))
      dual = newDual()
    await startAll(node & peers)
    defer:
      await dual.stop(node)
      await stopAll(node & peers)
    await node.connectV2(peers)
    for i, peer in peers:
      node.setRemoteAddr(peer, "/ip4/93.184.216." & $(34 + i) & "/tcp/4001")
    # The node also listens on an address that is not on loopback.
    # The system refuses each TCP connection to this one, and sends no packet.
    node.addBoundAddr("/ip4/239.255.0.1/tcp/4001")

    # The dial-backs come from loopback, as they come from the bridge with Docker.
    # The grace has the length of a production node.
    dual.v2StopGrace = V2StopGrace
    let v2 = dual.autonatV2Service
    await dual.start(node)
    checkUntilTimeout:
      dual.reachabilityObservers.lastReachability == NetworkReachability.Reachable
    let verifier = node.addressManager.verifier
    check not verifier.isNil()
    await node.checkAddresses()
    check:
      node.addressManager.verifier == verifier
      v2.running
      not dual.autonatService.running

  asyncTest "AutoNAT v2 can start while the switch reports an event":
    let
      node = newNode()
      dual = newDual()
      peers = newSeqWith(2, newPeer())
    node.services.add(dual)
    await startAll(node & peers)
    defer:
      await stopAll(node & peers)

    # The start adds its own handler of the event that this handler gets.
    node.addPeerEventHandler(
      proc(peerId: PeerId, event: PeerEvent) {.async: (raises: [CancelledError]).} =
        let protocols = node.peerStore[ProtoBook][peerId]
        node.peerStore[ProtoBook][peerId] = protocols & AutonatV2DialRequestCodec,
      PeerEventKind.Identified,
    )
    await node.connectV2(peers)
    checkUntilTimeout:
      node.usesAutonatV2()

  asyncTest "AutoNAT v2 does not start with peers that are connected over a relay":
    let
      relay = newWakuSwitch(rng = rng(), circuitRelay = Relay.new())
      node = newWakuSwitch(rng = rng(), circuitRelay = RelayClient.new())
      dual = newDual()
      peers = newV2Peers(2)
    node.services.add(dual)
    await startAll(@[relay, node] & peers)
    defer:
      await stopAll(@[relay, node] & peers)

    for peer in peers:
      await peer.openConnection(relay, relay.tcpAddrs())
      let relayClient =
        RelayClient(peer.ms.handlers.filterIt(it.protocol of RelayClient)[0].protocol)
      discard await relayClient.reserve(relay.id(), relay.tcpAddrs())
      let route = MultiAddress
        .init($relay.tcpAddrs()[0] & "/p2p/" & $relay.id() & "/p2p-circuit")
        .get()
      await node.openConnection(peer, @[route])
    checkUntilTimeout:
      peers.allIt(node.supportsV2(it))
    check:
      dual.syncFut.isNil()
      not node.usesAutonatV2()

  asyncTest "AutoNAT v2 starts with peers that are already connected":
    let
      node = newNode()
      dual = newDual()
      (peers, latePeer) = (newV2Peers(2), newPeer(autonatV2 = true))
    await startAll(@[node, latePeer] & peers)
    defer:
      await stopAll(@[node, latePeer] & peers)

    await node.connectV2(peers)
    await dual.start(node)
    checkUntilTimeout:
      node.usesAutonatV2()

    await dual.stop(node)
    check not node.usesAutonatV2()
    await node.connectV2(@[latePeer])
    check:
      dual.syncFut.isNil()
      not node.usesAutonatV2()

  asyncTest "two AutoNAT v2 peers verify the TCP address and the QUIC address":
    let
      (node, peers) = (newNode(), newV2Peers(2))
      dual = newDual()
    node.services.add(dual)
    await startAll(node & peers)
    defer:
      await stopAll(node & peers)

    await node.connectV2(peers)
    checkUntilTimeout:
      node.addressManager.confirmedAddrs() == node.tcpAddrs() & node.quicAddrs()

  asyncTest "AutoNAT v1 decides again when an AutoNAT v2 peer leaves":
    let
      (node, peers) = (newNode(), newV2Peers(2))
      dual = newDual()
    node.services.add(dual)
    await startAll(node & peers)
    defer:
      await stopAll(node & peers)
    proc lastResult(): NetworkReachability =
      return dual.reachabilityObservers.lastReachability

    check dual.autonatService.running
    await node.connectV2(peers)
    checkUntilTimeout:
      lastResult() == NetworkReachability.Reachable
      not dual.autonatService.running

    await node.disconnect(peers[0].id())
    checkUntilTimeout:
      dual.autonatService.running
    check:
      not node.usesAutonatV2()
      lastResult() == NetworkReachability.Reachable
    await dual.autonatService.reachabilityObservers.notify(
      NetworkReachability.NotReachable, Opt.some(1.0)
    )
    check:
      lastResult() == NetworkReachability.NotReachable
      node.addressManager.candidates().allIt(it.state == AddrState.Unverified)

    # AutoNAT v2 gives its result again, although the result is the same as before.
    await node.connectV2(peers[0 .. 0])
    checkUntilTimeout:
      lastResult() == NetworkReachability.Reachable

  asyncTest "a confirmed address stays announced until AutoNAT v1 has a result":
    let
      (node, peers) = (newNode(), newV2Peers(2))
      dual = newDual()
      v1 = dual.autonatService.reachabilityObservers
    node.services.add(dual)
    await startAll(node & peers)
    defer:
      await stopAll(node & peers)
    proc lastResult(): NetworkReachability =
      return dual.reachabilityObservers.lastReachability

    await node.connectV2(peers)
    checkUntilTimeout:
      lastResult() == NetworkReachability.Reachable
    let address = await node.addConfirmedAddr()
    check address in node.peerInfo.addrs

    await node.disconnect(peers[0].id())
    checkUntilTimeout:
      not dual.v2Running
      dual.syncFut.finished()
    check:
      not node.usesAutonatV2()
      lastResult() == NetworkReachability.Reachable
      address in node.peerInfo.addrs

    # An observer of the result can use the addresses of the node at once.
    var addrsOfResult: seq[MultiAddress]
    discard dual.reachabilityObservers.add(
      proc(
          reachability: NetworkReachability,
          confidence: Opt[float],
          dialBackAddr: Opt[MultiAddress],
      ) {.async: (raises: [CancelledError]).} =
        addrsOfResult = node.peerInfo.addrs
    )
    await v1.notify(NetworkReachability.NotReachable, Opt.some(1.0))
    check:
      lastResult() == NetworkReachability.NotReachable
      addrsOfResult == node.tcpAddrs() & node.quicAddrs()
      node.peerInfo.addrs == addrsOfResult

  asyncTest "a confirmed address stays announced when AutoNAT v2 starts again":
    let
      (node, peers) = (newNode(), newV2Peers(3))
      dual = newDual()
      v1 = dual.autonatService.reachabilityObservers
    node.services.add(dual)
    await startAll(node & peers)
    defer:
      await stopAll(node & peers)
    proc lastResult(): NetworkReachability =
      return dual.reachabilityObservers.lastReachability

    await node.connectV2(peers[0 .. 1])
    checkUntilTimeout:
      lastResult() == NetworkReachability.Reachable
    let address = await node.addConfirmedAddr()
    await node.disconnect(peers[0].id())
    checkUntilTimeout:
      not dual.v2Running

    await node.connectV2(peers[2 .. 2])
    checkUntilTimeout:
      node.usesAutonatV2()
      dual.syncFut.finished()
    check:
      lastResult() == NetworkReachability.Reachable
      address in node.peerInfo.addrs

    await node.disconnect(peers[2].id())
    checkUntilTimeout:
      not dual.v2Running
      dual.syncFut.finished()
    check address in node.peerInfo.addrs
    await v1.notify(NetworkReachability.NotReachable, Opt.some(1.0))
    check:
      lastResult() == NetworkReachability.NotReachable
      address notin node.peerInfo.addrs

  asyncTest "the node logs one notice when AutoNAT has peers and no result":
    for (hasPeer, hasResult, expected) in [
      (true, false, 1), (true, true, 0), (false, false, 0)
    ]:
      let
        (node, peer) = (newNode(), newPeer())
        dual = newDual(noResultDelay = chronos.milliseconds(50))
        notices = countLogs("AutoNAT has no result yet")
      await startAll(@[node, peer])
      defer:
        notices.stop()
        await dual.stop(node)
        await stopAll(@[node, peer])

      if hasPeer:
        await node.openConnection(peer, peer.tcpAddrs())
      await dual.start(node)
      if hasResult:
        await dual.autonatService.reachabilityObservers.notify(
          NetworkReachability.NotReachable, Opt.some(1.0)
        )
      checkUntilTimeout:
        dual.noResultNotice.finished()
      check notices.count == atInfo(expected)

  asyncTest "a stop ends the wait for the notice":
    let
      (node, peer) = (newNode(), newPeer())
      dual = newDual()
    await startAll(@[node, peer])
    defer:
      await stopAll(@[node, peer])
    await node.openConnection(peer, peer.tcpAddrs())
    let notices = countLogs("AutoNAT has no result yet")
    defer:
      notices.stop()

    await dual.start(node)
    let notice = dual.noResultNotice
    check not notice.finished()
    await dual.stop(node)
    check:
      notice.cancelled()
      notices.count == 0

  asyncTest "AutoNAT v1 decides again when an AutoNAT v2 peer also dials the node":
    let
      (node, peers) = (newNode(), newV2Peers(3))
      dual = newDual()
    node.services.add(dual)
    await startAll(node & peers)
    defer:
      await stopAll(node & peers)
    await node.connectV2(peers[0 .. 1])
    checkUntilTimeout:
      dual.reachabilityObservers.lastReachability == NetworkReachability.Reachable
      not node.addressManager.verifying
      peers[0 .. 1].allIt(node.connManager.connCount(it.id()) == 1)

    # The two connections stay open, so this is not a dial-back.
    await peers[0].openConnection(node, node.tcpAddrs())
    checkUntilTimeout:
      dual.autonatService.running
    check:
      not node.usesAutonatV2()
      node.connManager.connCount(peers[0].id()) == 2

    # A different peer takes its place.
    await node.connectV2(peers[2 .. 2])
    checkUntilTimeout:
      node.usesAutonatV2()
      not dual.autonatService.running

  asyncTest "an inbound connection that closes in time does not stop AutoNAT v2":
    let
      (node, peers) = (newNode(), newV2Peers(2))
      dual = newDual()
    dual.v2StopGrace = FUTURE_TIMEOUT_LONG
    await startAll(node & peers)
    defer:
      await dual.stop(node)
      await stopAll(node & peers)
    await node.connectV2(peers)
    dual.v2Running = true
    dual.started = true

    # The service has too few peers while the inbound connection is open.
    await peers[0].openConnection(node, node.tcpAddrs())
    let lacksPeers = dual.lacksV2Peers(node)
    let inbound = node.connManager.selectMuxer(peers[0].id(), Direction.In)
    check:
      not inbound.isNil()
      not node.needsV2()
      not lacksPeers.finished()
    await inbound.close()
    dual.peersChanged.fire()
    let isUnneeded = await lacksPeers.wait(FUTURE_TIMEOUT_MEDIUM)
    check:
      node.needsV2()
      not isUnneeded

  asyncTest "a stop removes each handler that the start added":
    let (node, dual) = (newNode(), newDual())
    await node.start()
    defer:
      await node.stop()
    let handlersBefore = (node.disconnectHandlers(), node.protoBookHandlers())
    for _ in 0 ..< 2:
      await dual.start(node)
      check:
        node.disconnectHandlers() == handlersBefore[0] + 1
        node.protoBookHandlers() == handlersBefore[1] + 1
        dual.autonatService.reachabilityObservers.len == 1
        dual.autonatV2Service.reachabilityObservers.len == 1
      await dual.stop(node)
      check:
        (node.disconnectHandlers(), node.protoBookHandlers()) == handlersBefore
        dual.autonatService.reachabilityObservers.len == 0
        dual.autonatV2Service.reachabilityObservers.len == 0

  asyncTest "a second start and a second stop do nothing":
    let
      node = newNode()
      dual = newDual()
      stops = countLogs("Stopping AutonatService")
    await node.start()
    defer:
      stops.stop()
      await node.stop()
    let handlersBefore = node.disconnectHandlers()

    # A stop of a service that did not start also does nothing.
    await dual.stop(node)
    check stops.count == 0

    await dual.start(node)
    let notice = dual.noResultNotice
    await dual.start(node)
    check:
      dual.noResultNotice == notice
      node.disconnectHandlers() == handlersBefore + 1

    await dual.stop(node)
    await dual.stop(node)
    check:
      stops.count == atInfo(1)
      notice.finished()
      node.disconnectHandlers() == handlersBefore

  asyncTest "the next start works after a start that fails":
    let
      node = newNode()
      dual = newDual()
      client = dual.autonatV2Service.client
      codecs = client.codecs
    await node.start()
    defer:
      await dual.stop(node)
      await node.stop()

    let handlersBefore = node.disconnectHandlers()
    # The switch refuses a protocol without a codec.
    client.codecs = @[]
    expect LPError:
      await dual.start(node)
    check:
      not dual.started
      dual.noResultNotice.isNil()
      node.disconnectHandlers() == handlersBefore

    client.codecs = codecs
    await dual.start(node)
    check:
      dual.started
      not dual.noResultNotice.isNil()
      node.disconnectHandlers() == handlersBefore + 1

  asyncTest "the next start works after a cancelled start":
    let
      node = newNode()
      dual = newDual()
    await node.start()
    let hold = node.addUpdateHold()
    defer:
      hold.release.fire()
      await dual.stop(node)
      await node.stop()

    let handlersBefore = node.disconnectHandlers()
    let mappersBefore = node.addressManager.mapperSources()
    # The start of AutoNAT v1 waits for the addresses.
    hold.armed = true
    let starting = dual.start(node)
    checkUntilTimeout:
      not hold.armed
    starting.cancelSoon()
    # A cancelled start also waits for the end of that update.
    hold.release.fire()
    let hasEnded = await allFutures(starting).withTimeout(FUTURE_TIMEOUT)
    check:
      hasEnded
      starting.cancelled()
      not dual.started
      dual.noResultNotice.isNil()
      node.disconnectHandlers() == handlersBefore
      node.addressManager.mapperSources() == mappersBefore

    await dual.start(node)
    check:
      dual.started
      not dual.autonatService.scheduleHandle.isNil()
      node.disconnectHandlers() == handlersBefore + 1

  asyncTest "a cancelled stop still stops AutoNAT v1 and v2 and forgets the result":
    let
      (node, peers) = (newNode(), newV2Peers(2))
      dual = newDual()
    await startAll(node & peers)
    let hold = node.addUpdateHold()
    defer:
      hold.release.fire()
      await stopAll(node & peers)
    await node.connectV2(peers)
    await dual.start(node)
    checkUntilTimeout:
      node.usesAutonatV2()
      dual.syncFut.finished()
    await dual.onV2Result(NetworkReachability.Reachable)
    check dual.reachabilityObservers.lastReachability == NetworkReachability.Reachable

    # The stop of AutoNAT v2 waits for the addresses.
    hold.armed = true
    let stopping = dual.stop(node)
    checkUntilTimeout:
      not hold.armed
    let cancelled = stopping.cancelAndWait()

    # The last step also waits for them, while the cancel is open.
    hold.armed = true
    hold.release.fire()
    hold.release.clear()
    checkUntilTimeout:
      not hold.armed
    # `stepsAsync` does not wake an event loop without a timer.
    for _ in 0 ..< 10:
      await idleAsync()
    hold.release.fire()
    await cancelled
    check:
      not node.usesAutonatV2()
      dual.autonatService.scheduleHandle.isNil()
      dual.reachabilityObservers.lastReachability == NetworkReachability.Unknown

  asyncTest "a switch that starts again uses AutoNAT v2 again":
    let
      (node, peers) = (newNode(), newV2Peers(2))
      dual = newDual()
    node.services.add(dual)
    await startAll(node & peers)
    defer:
      await stopAll(node & peers)
    let handlersBefore = node.disconnectHandlers()
    await node.connectV2(peers)
    checkUntilTimeout:
      dual.reachabilityObservers.lastReachability == NetworkReachability.Reachable

    await node.stop()
    check:
      not node.usesAutonatV2()
      dual.reachabilityObservers.lastReachability == NetworkReachability.Unknown

    await node.start()
    check:
      not node.usesAutonatV2()
      node.peerInfo.protocols.count(AutonatV2DialBackCodec) == 1
      node.disconnectHandlers() == handlersBefore
    # AutoNAT v1 decides, because no result of AutoNAT v2 is left.
    await dual.autonatService.reachabilityObservers.notify(
      NetworkReachability.NotReachable, Opt.some(1.0)
    )
    check dual.reachabilityObservers.lastReachability == NetworkReachability.NotReachable

    await node.connectV2(peers)
    checkUntilTimeout:
      dual.reachabilityObservers.lastReachability == NetworkReachability.Reachable

  asyncTest "a stop of the switch ends a start and a stop of AutoNAT v2 that wait":
    let
      (node, peers) = (newNode(), newV2Peers(2))
      dual = newDual()
    node.services.add(dual)
    await startAll(node & peers)
    defer:
      await stopAll(node & peers)
    var hold = node.addUpdateHold()

    # The start waits for the addresses before it sets the verifier.
    hold.armed = true
    await node.connectV2(peers)
    checkUntilTimeout:
      dual.v2Running
      not hold.armed
    let held = dual.syncFut
    await node.stop()
    check:
      held.finished()
      not dual.v2Running
      not node.usesAutonatV2()

    # A stop also removes the mapper of the hold.
    await node.start()
    hold = node.addUpdateHold()
    await node.connectV2(peers)
    checkUntilTimeout:
      node.usesAutonatV2()
      dual.syncFut.finished()

    # The stop waits for the addresses after it removes the verifier.
    hold.armed = true
    let disconnected = node.disconnect(peers[0].id())
    checkUntilTimeout:
      not node.usesAutonatV2()
      not hold.armed
    let heldAgain = dual.syncFut
    check not heldAgain.finished()
    await node.stop()
    await disconnected
    check:
      heldAgain.finished()
      not dual.v2Running

  asyncTest "AutoNAT v2 stops when a peer leaves during its start":
    let
      (node, peers) = (newNode(), newV2Peers(2))
      dual = newDual()
    node.services.add(dual)
    await startAll(node & peers)
    let hold = node.addUpdateHold()
    defer:
      hold.release.fire()
      await stopAll(node & peers)

    hold.armed = true
    await node.connectV2(peers)
    checkUntilTimeout:
      dual.v2Running
      not hold.armed
    let disconnected = node.disconnect(peers[0].id())
    checkUntilTimeout:
      not node.isConnected(peers[0].id())
    check not dual.syncFut.finished()

    hold.release.fire()
    await disconnected
    await dual.syncFut.wait(FUTURE_TIMEOUT_MEDIUM)
    check:
      not dual.v2Running
      not node.usesAutonatV2()

  asyncTest "the node gets the AutoNAT result with and without a relay client":
    for relayClient in [false, true]:
      var conf = defaultTestKernelConf()
      conf.nodeConf.transport.circuitRelayClient = relayClient
      let waku = (await Waku.new(conf)).expect("Waku.new")
      let services = waku.node.switch.services
      let observers =
        if relayClient:
          HPService(services.filterIt(it of HPService)[0]).reachabilityObservers()
        else:
          DualAutonatService(services.filterIt(it of DualAutonatService)[0]).reachabilityObservers
      check waku.node.nodeReachability == NetworkReachability.Unknown
      await observers.notify(NetworkReachability.Reachable, Opt.some(1.0))
      check waku.node.nodeReachability == NetworkReachability.Reachable

  asyncTest "a node without Mix also shows its reachability in a log line and a gauge":
    proc shownReachability(): seq[NetworkReachability] =
      var shown: seq[NetworkReachability]
      for state in NetworkReachability:
        if logos_delivery_node_reachability.value([$state]) == 1:
          shown.add(state)
      return shown

    let
      node = newTestWakuNode(generateSecp256k1Key(), parseIpAddress("127.0.0.1"))
      changes = countLogs("Reachability changed")
    defer:
      changes.stop()
    for _ in 0 ..< 2:
      let countBefore = changes.count
      await node.start()
      check shownReachability() == @[NetworkReachability.Unknown]
      for (reachability, count) in [
        (NetworkReachability.NotReachable, 1),
        (NetworkReachability.NotReachable, 1),
        (NetworkReachability.Reachable, 2),
      ]:
        node.setNodeReachability(reachability)
        check:
          shownReachability() == @[reachability]
          changes.count == countBefore + atInfo(count)

      await node.stop()
      check:
        node.nodeReachability == NetworkReachability.Unknown
        shownReachability() == @[NetworkReachability.Unknown]

  asyncTest "a node finds its reachability with AutoNAT v2 servers and keeps them":
    proc shardZero(): seq[uint16] {.gcsafe, raises: [].} =
      return @[DefaultShardId]

    let
      node = newTestWakuNode(generateSecp256k1Key(), parseIpAddress("127.0.0.1"))
      dual = newDual()
      servers = newV2Peers(2)
      server = servers[0]
      metadata = WakuMetadata.new(DefaultClusterId, shardZero)
      answerMetadata = metadata.handler
    var metadataRequests = 0
    metadata.handler = proc(
        stream: Stream, proto: ProtoCodec
    ) {.async: (raises: [CancelledError]).} =
      metadataRequests.inc()
      await answerMetadata(stream, proto)
    server.mount(metadata)
    node.mountMetadata(DefaultClusterId, @[DefaultShardId]).expect("metadata mounted")
    node.switch.services.add(dual)
    await allFutures(node.start(), startAll(servers))
    defer:
      await allFutures(node.stop(), stopAll(servers))

    await node.switch.connectV2(servers)
    checkUntilTimeout:
      dual.reachabilityObservers.lastReachability == NetworkReachability.Reachable
    check node.switch.addressManager.confirmedAddrs().anyIt(it.isP2pTcpAddress())

    # The dial-back was a second connection, and the node checks the peer again on it.
    checkUntilTimeout:
      metadataRequests >= 2
      node.switch.connManager.connCount(server.id()) == 1
    check:
      node.switch.isConnected(server.id())
      node.switch.peerStore.peerExists(server.id())

  asyncTest "a configured address stays announced when AutoNAT v2 cannot reach it":
    # libp2p takes this multicast address for a public one.
    # The system refuses each TCP connection to it, and sends no packet.
    let external = parseIpAddress("239.255.0.1")
    let configured = MultiAddress.init(external, tcpProtocol, Port(4001))
    for (extIp, extMultiAddrs) in [
      (Opt.some(external), newSeq[MultiAddress]()), (Opt.none(IpAddress), @[configured])
    ]:
      let
        node = newTestWakuNode(
          generateSecp256k1Key(),
          parseIpAddress("127.0.0.1"),
          extIp = extIp,
          extMultiAddrs = extMultiAddrs,
          quicEnabled = false,
        )
        dual = newDual()
        servers = newV2Peers(2)
        manager = node.switch.addressManager
      node.switch.services.add(dual)
      await allFutures(node.start(), startAll(servers))
      defer:
        await allFutures(node.stop(), stopAll(servers))
      let
        announced = node.announcedAddresses
        external = announced.filterIt(it.getIp() == Opt.some(external))
      check external.len == 1

      # The first server cannot dial the address, and one server gives no result.
      await node.switch.connectV2(servers[0 .. 0])
      check:
        dual.syncFut.isNil()
        dual.reachabilityObservers.lastReachability == NetworkReachability.Unknown

      await node.switch.connectV2(servers[1 .. 1])
      checkUntilTimeout:
        manager.candidates().filterIt(it.state == AddrState.Unreachable).mapIt(
          it.address
        ) == external
      check:
        node.switch.peerInfo.addrs == announced
        node.announcedAddresses == announced

  asyncTest "a late AutoNAT v1 result while v2 runs does not wipe v2 verdicts":
    let
      node = newNode()
      dual = newDual()
      servers = newV2Peers(2)
    node.services.add(dual)
    await allFutures(node.start(), startAll(servers))
    defer:
      await allFutures(node.stop(), stopAll(servers))

    await node.connectV2(servers)
    checkUntilTimeout:
      dual.v2Running
      dual.reachabilityObservers.lastReachability == NetworkReachability.Reachable
    let confirmedBefore = node.addressManager.confirmedAddrs()
    require confirmedBefore.len > 0

    await dual.onV1Result(node, NetworkReachability.NotReachable, Opt.some(1.0))
    check:
      node.addressManager.confirmedAddrs() == confirmedBefore
      dual.reachabilityObservers.lastReachability == NetworkReachability.Reachable
