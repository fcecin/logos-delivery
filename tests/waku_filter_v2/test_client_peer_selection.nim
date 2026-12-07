{.used.}

import std/sequtils, results, chronos, testutils/unittests
import libp2p/protocols/protocol, libp2p/stream/connection
import
  logos_delivery/waku/node/peer_manager,
  logos_delivery/waku/waku_core,
  logos_delivery/waku/waku_filter_v2/[client, common, protocol, rpc, rpc_codec],
  ../testlib/[common, wakucore, testasync, futures],
  ./waku_filter_utils

suite "Waku Filter Client peer selection":
  var
    clientSwitch {.threadvar.}: Switch
    peerManager {.threadvar.}: PeerManager
    client {.threadvar.}: WakuFilterClient
    serverSwitches {.threadvar.}: seq[Switch]
    serverFilters {.threadvar.}: seq[WakuFilter]

  proc addServer(
      connected: bool, shards: seq[PubsubTopic] = @[]
  ): Future[RemotePeerInfo] {.async.} =
    let serverSwitch = newTestSwitch()
    let wf = await newTestWakuFilter(serverSwitch)
    await serverSwitch.start()
    serverSwitches.add(serverSwitch)
    serverFilters.add(wf)
    let server = serverSwitch.peerInfo.toRemotePeerInfo()
    server.protocols = @[WakuFilterSubscribeCodec]
    clientSwitch.peerStore.addPeer(server)
    if shards.len > 0:
      clientSwitch.peerStore[ShardBook][server.peerId] =
        shards.mapIt(RelayShard.parse(it).tryGet().shardId)
    if connected:
      check await peerManager.connectPeer(server)
    return server

  proc addRespondingServer(
      connected: bool, statusCode: uint32, statusDesc: string
  ): Future[RemotePeerInfo] {.async.} =
    proc errorHandler(
        conn: Connection, proto: string
    ) {.async: (raises: [CancelledError]).} =
      try:
        let raw = await conn.readLp(int(DefaultMaxSubscribeSize))
        let req = FilterSubscribeRequest.decode(raw).valueOr:
          return
        let resp = FilterSubscribeResponse(
          requestId: req.requestId,
          statusCode: statusCode,
          statusDesc: Opt.some(statusDesc),
        )
        await conn.writeLP(resp.encode())
        await conn.closeWithEOF()
      except LPStreamError:
        discard

    let serverSwitch = newTestSwitch()
    serverSwitch.mount(
      LPProtocol.new(codecs = @[WakuFilterSubscribeCodec], handler = errorHandler)
    )
    await serverSwitch.start()
    serverSwitches.add(serverSwitch)
    let server = serverSwitch.peerInfo.toRemotePeerInfo()
    server.protocols = @[WakuFilterSubscribeCodec]
    clientSwitch.peerStore.addPeer(server)
    if connected:
      check await peerManager.connectPeer(server)
    return server

  proc addSilentServer(connected: bool): Future[RemotePeerInfo] {.async.} =
    proc silentHandler(
        conn: Connection, proto: string
    ) {.async: (raises: [CancelledError]).} =
      try:
        discard await conn.readLp(int(DefaultMaxSubscribeSize))
        await sleepAsync(FUTURE_TIMEOUT_LONG)
      except LPStreamError:
        discard

    let serverSwitch = newTestSwitch()
    serverSwitch.mount(
      LPProtocol.new(codecs = @[WakuFilterSubscribeCodec], handler = silentHandler)
    )
    await serverSwitch.start()
    serverSwitches.add(serverSwitch)
    let server = serverSwitch.peerInfo.toRemotePeerInfo()
    server.protocols = @[WakuFilterSubscribeCodec]
    clientSwitch.peerStore.addPeer(server)
    if connected:
      check await peerManager.connectPeer(server)
    return server

  proc addPeerAt(address: string, shards: seq[PubsubTopic] = @[]): RemotePeerInfo =
    let peer = RemotePeerInfo.init(
      PeerId.init(generateSecp256k1Key()).tryGet(),
      @[MultiAddress.init(address).tryGet()],
      protocols = @[WakuFilterSubscribeCodec],
    )
    clientSwitch.peerStore.addPeer(peer)
    if shards.len > 0:
      clientSwitch.peerStore[ShardBook][peer.peerId] =
        shards.mapIt(RelayShard.parse(it).tryGet().shardId)
    return peer

  proc addUnreachablePeer(shards: seq[PubsubTopic] = @[]): RemotePeerInfo =
    return addPeerAt("/ip4/127.0.0.1/tcp/1", shards)

  proc selectMany(
      count: int, shard: Opt[PubsubTopic] = Opt.none(PubsubTopic)
  ): seq[PeerId] =
    var selected: seq[PeerId]
    for _ in 0 ..< count:
      let peer = client.selectPeer(shard).valueOr:
        continue
      selected.add(peer.peerId)
    return selected

  asyncSetup:
    serverSwitches = @[]
    serverFilters = @[]
    clientSwitch = newTestSwitch()
    peerManager = PeerManager.new(clientSwitch)
    client = WakuFilterClient.new(peerManager, rng())
    await client.start()
    clientSwitch.mount(client)
    await clientSwitch.start()

  asyncTeardown:
    await allFutures(serverFilters.mapIt(it.stop()))
    await client.stop()
    await allFutures(serverSwitches.mapIt(it.stop()) & @[clientSwitch.stop()])

  asyncTest "selectPeer and selectPeers return connected peers before peers with no connection":
    let server = await addServer(connected = true)
    for _ in 0 ..< 3:
      discard addUnreachablePeer()
    check selectMany(20) == repeat(server.peerId, 20)
    let ranked = client.selectPeers()
    check ranked.len == 4 and ranked[0].peerId == server.peerId

  asyncTest "selectPeer alternates after a server error and clears on successful subscribe":
    let server = await addServer(connected = true)
    let unreachable = addUnreachablePeer()
    let origHandler = serverFilters[0].handler
    proc overloadedHandler(
        conn: Connection, proto: string
    ) {.async: (raises: [CancelledError]).} =
      try:
        let raw = await conn.readLp(int(DefaultMaxSubscribeSize))
        let req = FilterSubscribeRequest.decode(raw).valueOr:
          return
        let resp = FilterSubscribeResponse(
          requestId: req.requestId,
          statusCode: FilterSubscribeErrorKind.SERVICE_UNAVAILABLE.uint32,
          statusDesc: Opt.some("overloaded"),
        )
        await conn.writeLP(resp.encode())
        await conn.closeWithEOF()
      except LPStreamError:
        discard

    serverFilters[0].handler = overloadedHandler
    var selected: seq[PeerId]
    for _ in 0 ..< 4:
      let peer = client.selectPeer().get()
      selected.add(peer.peerId)
      discard await client.subscribe(peer, DefaultPubsubTopic, DefaultContentTopic)
    check selected ==
      @[server.peerId, unreachable.peerId, server.peerId, unreachable.peerId]

    # Recovering `server` and succeeding on `subscribe` must clear `server`'s
    # failure record so `server` is preferred over `unreachable` again.
    serverFilters[0].handler = origHandler
    check (await client.subscribe(server, DefaultPubsubTopic, DefaultContentTopic)).isOk()
    check selectMany(20) == repeat(server.peerId, 20)

  asyncTest "BAD_REQUEST and NOT_FOUND do not demote a healthy connected peer":
    let server = await addServer(connected = true)
    discard addUnreachablePeer()
    # Empty contentTopics -> 400 BAD_REQUEST; ping before subscribing -> 404 NOT_FOUND.
    let badReq =
      await client.subscribe(server, DefaultPubsubTopic, newSeq[ContentTopic]())
    let notFound = await client.ping(server)
    check:
      badReq.isErr() and badReq.error.kind == FilterSubscribeErrorKind.BAD_REQUEST
      notFound.isErr() and notFound.error.kind == FilterSubscribeErrorKind.NOT_FOUND
      selectMany(20) == repeat(server.peerId, 20)

  asyncTest "4xx rejection from a freshly dialed peer clears its pre-dial marker":
    let server = await addServer(connected = false)
    discard addUnreachablePeer()
    let notFound = await client.ping(server)
    check:
      notFound.isErr() and notFound.error.kind == FilterSubscribeErrorKind.NOT_FOUND
      # Now connected and its fresh pre-dial marker was cleared: must beat unreachable.
      selectMany(20) == repeat(server.peerId, 20)

  asyncTest "non-positive explicit timeout does not demote a healthy connected peer":
    let server = await addServer(connected = true)
    discard addUnreachablePeer()
    let res = await client.subscribe(
      server,
      DefaultPubsubTopic,
      @[DefaultContentTopic],
      timeout = Opt.some(ZeroDuration),
    )
    check:
      res.isErr() and res.error.kind == FilterSubscribeErrorKind.SERVICE_UNAVAILABLE
      selectMany(20) == repeat(server.peerId, 20)

  asyncTest "SUBSCRIBER_PING OK does not clear an existing SUBSCRIBE failure record":
    let server = await addServer(connected = true)
    let healthyOther = await addServer(connected = true)
    # Subscribe `server` first so subsequent `ping` returns 200 OK.
    check (await client.subscribe(server, DefaultPubsubTopic, DefaultContentTopic)).isOk()

    let origHandler = serverFilters[0].handler
    proc failSubscribeOnly(
        conn: Connection, proto: string
    ) {.async: (raises: [CancelledError]).} =
      try:
        let raw = await conn.readLp(int(DefaultMaxSubscribeSize))
        let req = FilterSubscribeRequest.decode(raw).valueOr:
          return
        if req.filterSubscribeType == FilterSubscribeType.SUBSCRIBE:
          let resp = FilterSubscribeResponse(
            requestId: req.requestId,
            statusCode: FilterSubscribeErrorKind.SERVICE_UNAVAILABLE.uint32,
            statusDesc: Opt.some("max criteria"),
          )
          await conn.writeLP(resp.encode())
          await conn.closeWithEOF()
      except LPStreamError:
        discard

    serverFilters[0].handler = failSubscribeOnly
    check (await client.subscribe(server, DefaultPubsubTopic, DefaultContentTopic)).isErr()
    serverFilters[0].handler = origHandler

    # Ping succeeds (200 OK), yet `server` must stay demoted behind `healthyOther`.
    check (await client.ping(server)).isOk()
    check selectMany(20) == repeat(healthyOther.peerId, 20)

  asyncTest "UNSUBSCRIBE and UNSUBSCRIBE_ALL neither clear nor record failures":
    let server = await addServer(connected = true)
    let healthyOther = await addServer(connected = true)
    let failing = await addRespondingServer(
      connected = true,
      FilterSubscribeErrorKind.SERVICE_UNAVAILABLE.uint32,
      "unavailable",
    )
    let unreachable = addUnreachablePeer()

    # 1. Failed UNSUBSCRIBE / UNSUBSCRIBE_ALL must not demote `failing`.
    let unsubErr =
      await client.unsubscribe(failing, DefaultPubsubTopic, DefaultContentTopic)
    let unsubAllErr = await client.unsubscribeAll(failing)
    check:
      unsubErr.isErr()
      unsubAllErr.isErr()
      # `failing` was never demoted by unsubscribe errors, so it remains ahead of `unreachable`.
      failing.peerId in client.selectPeers().mapIt(it.peerId)[0 .. 2]
      unreachable.peerId == client.selectPeers()[^1].peerId

    # 2. Failed SUBSCRIBE demotes `failing` behind `unreachable` (FallbackTier.NotConnected),
    # and a subsequent failed UNSUBSCRIBE on `unreachable` must not flip the fallback turn.
    check (await client.subscribe(server, DefaultPubsubTopic, DefaultContentTopic)).isOk()
    check (await client.subscribe(failing, DefaultPubsubTopic, DefaultContentTopic)).isErr()
    check client.selectPeers()[^1].peerId == failing.peerId
    check (
      await client.unsubscribe(unreachable, DefaultPubsubTopic, DefaultContentTopic)
    ).isErr()
    check client.selectPeers()[^1].peerId == failing.peerId

    # Make `server` time out on subscribe, then succeed on unsubscribe: failure record stays.
    let origHandler = serverFilters[0].handler
    let releaseReq = newAsyncEvent()
    defer:
      releaseReq.fire()
    proc silentOnce(
        conn: Connection, proto: string
    ) {.async: (raises: [CancelledError]).} =
      try:
        discard await conn.readLp(int(DefaultMaxSubscribeSize))
        await releaseReq.wait()
      except LPStreamError:
        discard

    serverFilters[0].handler = silentOnce
    client.filterRequestTimeout = FUTURE_TIMEOUT_SHORT
    check (await client.subscribe(server, DefaultPubsubTopic, DefaultContentTopic)).isErr()
    serverFilters[0].handler = origHandler
    client.filterRequestTimeout = FUTURE_TIMEOUT
    check (await client.unsubscribe(server, DefaultPubsubTopic, DefaultContentTopic)).isOk()
    check selectMany(20) == repeat(healthyOther.peerId, 20)

  asyncTest "subscribe and ping timeouts demote a silent connected peer":
    let silentSub = await addSilentServer(connected = true)
    let silentPing = await addSilentServer(connected = true)
    let healthy = await addServer(connected = true)
    client.filterRequestTimeout = FUTURE_TIMEOUT_SHORT

    check (await client.subscribe(silentSub, DefaultPubsubTopic, DefaultContentTopic)).isErr()
    check (await client.ping(silentPing, FUTURE_TIMEOUT_SHORT)).isErr()
    check selectMany(20) == repeat(healthy.peerId, 20)

  asyncTest "cancelling an in-flight subscribe to a connected peer writes no failure record":
    ## Shutdown or shard-drop cancellation must propagate `CancelledError` without
    ## demoting the connected peer behind unreachable peers.
    let requestReceived = newFuture[void]("request received")
    proc slowHandler(
        conn: Connection, proto: string
    ) {.async: (raises: [CancelledError]).} =
      try:
        discard await conn.readLp(int(DefaultMaxSubscribeSize))
        if not requestReceived.finished():
          requestReceived.complete()
        await sleepAsync(FUTURE_TIMEOUT_LONG)
      except LPStreamError:
        discard

    let slowSwitch = newTestSwitch()
    slowSwitch.mount(
      LPProtocol.new(codecs = @[WakuFilterSubscribeCodec], handler = slowHandler)
    )
    await slowSwitch.start()
    serverSwitches.add(slowSwitch)
    let slowPeer = slowSwitch.peerInfo.toRemotePeerInfo()
    slowPeer.protocols = @[WakuFilterSubscribeCodec]
    clientSwitch.peerStore.addPeer(slowPeer)
    check await peerManager.connectPeer(slowPeer)
    discard addUnreachablePeer()

    client.filterRequestTimeout = FUTURE_TIMEOUT_LONG
    let subFut = client.subscribe(slowPeer, DefaultPubsubTopic, DefaultContentTopic)
    check await requestReceived.withTimeout(FUTURE_TIMEOUT)
    check await subFut.cancelAndWait().join().withTimeout(FUTURE_TIMEOUT)
    check subFut.cancelled()
    check selectMany(20) == repeat(slowPeer.peerId, 20)

  asyncTest "subscribe records a peer with no connection before the dial completes":
    let accepted = newAsyncEvent()
    var held: seq[StreamTransport]
    proc mute(server: StreamServer, client: StreamTransport) {.async: (raises: []).} =
      held.add(client)
      accepted.fire()

    let listener = createStreamServer(initTAddress("127.0.0.1:0"), mute, {ReuseAddr})
    listener.start()
    defer:
      for transport in held:
        await transport.closeWait()
      listener.stop()
      await listener.closeWait()

    let dialed = addPeerAt("/ip4/127.0.0.1/tcp/" & $listener.localAddress().port)
    let other = addUnreachablePeer()

    let subFut = client.subscribe(dialed, DefaultPubsubTopic, DefaultContentTopic)
    check await accepted.wait().withTimeout(FUTURE_TIMEOUT)
    check selectMany(20) == repeat(other.peerId, 20)
    await subFut.cancelAndWait()
