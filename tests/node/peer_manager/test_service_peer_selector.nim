{.used.}

import std/[sequtils, sets], results, chronos, testutils/unittests, libp2p/crypto/crypto
import libp2p/protocols/protocol

import
  logos_delivery/waku/waku_core,
  logos_delivery/waku/node/peer_manager/peer_manager,
  logos_delivery/waku/node/peer_manager/service_peer_selector,
  ../../testlib/[wakucore, testasync]

const TestCodec = "/waku/test/selector/1.0.0"

suite "ServicePeerSelector":
  var
    clientSwitch {.threadvar.}: Switch
    peerManager {.threadvar.}: PeerManager
    selector {.threadvar.}: ServicePeerSelector
    serverSwitches {.threadvar.}: seq[Switch]

  proc addServer(
      connected: bool, shards: seq[PubsubTopic] = @[]
  ): Future[RemotePeerInfo] {.async.} =
    let serverSwitch = newTestSwitch()
    proc noopHandler(
        conn: Connection, proto: string
    ) {.async: (raises: [CancelledError]).} =
      await conn.close()

    serverSwitch.mount(LPProtocol.new(codecs = @[TestCodec], handler = noopHandler))
    await serverSwitch.start()
    serverSwitches.add(serverSwitch)
    let server = serverSwitch.peerInfo.toRemotePeerInfo()
    server.protocols = @[TestCodec]
    clientSwitch.peerStore.addPeer(server)
    if shards.len > 0:
      clientSwitch.peerStore[ShardBook][server.peerId] =
        shards.mapIt(RelayShard.parse(it).tryGet().shardId)
    if connected:
      check await peerManager.connectPeer(server)
    return server

  proc addUnconnectedPeer(shards: seq[PubsubTopic] = @[]): RemotePeerInfo =
    let peer = RemotePeerInfo.init(
      PeerId.init(generateSecp256k1Key()).tryGet(),
      @[MultiAddress.init("/ip4/127.0.0.1/tcp/1").tryGet()],
      protocols = @[TestCodec],
    )
    clientSwitch.peerStore.addPeer(peer)
    if shards.len > 0:
      clientSwitch.peerStore[ShardBook][peer.peerId] =
        shards.mapIt(RelayShard.parse(it).tryGet().shardId)
    return peer

  proc selectMany(
      count: int, shard: Opt[PubsubTopic] = Opt.none(PubsubTopic)
  ): seq[PeerId] =
    var selected: seq[PeerId]
    for _ in 0 ..< count:
      let peer = selector.selectPeer(shard).valueOr:
        continue
      selected.add(peer.peerId)
    return selected

  asyncSetup:
    serverSwitches = @[]
    clientSwitch = newTestSwitch()
    peerManager = PeerManager.new(clientSwitch)
    selector = ServicePeerSelector.init(peerManager, TestCodec)
    await clientSwitch.start()

  asyncTeardown:
    await allFutures(serverSwitches.mapIt(it.stop()) & @[clientSwitch.stop()])

  asyncTest "selectPeer returns the service slot peer":
    let slotted = addUnconnectedPeer()
    peerManager.addServicePeer(slotted, TestCodec)
    discard await addServer(connected = true)
    check:
      selector.hasPeer()
      selectMany(20) == repeat(slotted.peerId, 20)

  asyncTest "selectPeer prefers unfailed connected peers over not-connected peers":
    let server = await addServer(connected = true)
    for _ in 0 ..< 3:
      discard addUnconnectedPeer()
    check selectMany(20) == repeat(server.peerId, 20)

  asyncTest "selectPeer alternates fallback turns between failed connected and not-connected peers":
    let connected = await addServer(connected = true)
    let unconnected = addUnconnectedPeer()

    check selectMany(5) == repeat(connected.peerId, 5)
    selector.recordFailure(connected.peerId)
    check selectMany(5) == repeat(unconnected.peerId, 5)
    selector.recordFailure(unconnected.peerId)
    check selectMany(5) == repeat(connected.peerId, 5)
    selector.recordFailure(connected.peerId)
    check selectMany(5) == repeat(unconnected.peerId, 5)

  asyncTest "recordSuccess on another peer does not clobber fallback turn-taking":
    let shard0 = "/waku/2/rs/0/0"
    let shard1 = "/waku/2/rs/0/1"
    let healthy = await addServer(connected = true, shards = @[shard0])
    let failing = await addServer(connected = true, shards = @[shard1])
    let unconnected = addUnconnectedPeer(shards = @[shard1])

    selector.recordFailure(failing.peerId)
    selector.recordFailure(unconnected.peerId)
    # Next turn on shard1 is `failing`. A healthy request on shard0 must not flip it.
    selector.recordSuccess(healthy.peerId)
    check selectMany(5, Opt.some(shard1)) == repeat(failing.peerId, 5)

  asyncTest "selectPeer returns oldest failure first among failed connected peers":
    let first = await addServer(connected = true)
    let second = await addServer(connected = true)
    selector.recordFailure(first.peerId)
    await sleepAsync(chronos.milliseconds(2))
    selector.recordFailure(second.peerId)
    check selectMany(5) == repeat(first.peerId, 5)

    await sleepAsync(chronos.milliseconds(2))
    selector.recordFailure(first.peerId)
    check selectMany(5) == repeat(second.peerId, 5)

  asyncTest "selectPeer returns unfailed not-connected peer before failed ones, then oldest failure first":
    let first = addUnconnectedPeer()
    let second = addUnconnectedPeer()
    selector.recordFailure(first.peerId)
    check selectMany(20) == repeat(second.peerId, 20)

    await sleepAsync(chronos.milliseconds(2))
    selector.recordFailure(second.peerId)
    check selectMany(20) == repeat(first.peerId, 20)

  asyncTest "recordAttemptStart spreads concurrent attempts across not-connected and failed connected peers without touching healthy peers":
    let healthy = await addServer(connected = true)
    let otherConnected = await addServer(connected = true)
    let unconnected = addUnconnectedPeer()

    # Healthy connected peer is untouched by `recordAttemptStart`.
    let healthyMark = selector.recordAttemptStart(healthy.peerId)
    selector.recordAttemptOutcome(healthyMark, AttemptOutcome.Neutral)
    check healthy.peerId in selectMany(20)

    # Not-connected peer gets a fresh pre-dial marker cleared by Neutral when no
    # newer failure intervened, and a second concurrent start gets no fresh mark.
    let unconnected2 = addUnconnectedPeer()
    let freshMark = selector.recordAttemptStart(unconnected.peerId)
    let secondMark = selector.recordAttemptStart(unconnected.peerId)
    selector.recordAttemptOutcome(secondMark, AttemptOutcome.Neutral)
    # `secondMark` was not fresh, so `unconnected` stays marked behind `unconnected2`.
    selector.recordFailure(healthy.peerId)
    selector.recordFailure(otherConnected.peerId)
    check selectMany(5) == repeat(unconnected2.peerId, 5)
    # Clearing via `freshMark` succeeds when timestamp still matches, but a newer
    # failure prevents stale `freshMark` from wiping it.
    await sleepAsync(chronos.milliseconds(2))
    selector.recordFailure(unconnected.peerId)
    selector.recordAttemptOutcome(freshMark, AttemptOutcome.Neutral)
    selector.recordFailure(healthy.peerId)
    # `unconnected` still has its newer failure record, so `unconnected2` stays ahead.
    check selectMany(5) == repeat(unconnected2.peerId, 5)

    # Already-failed connected peers rotate immediately on `recordAttemptStart`,
    # bumping the probed peer's timestamp behind other failed connected peers.
    selector.recordFailure(healthy.peerId)
    await sleepAsync(chronos.milliseconds(2))
    selector.recordFailure(otherConnected.peerId)
    selector.recordFailure(unconnected2.peerId)
    check selectMany(5) == repeat(healthy.peerId, 5)
    await sleepAsync(chronos.milliseconds(2))
    discard selector.recordAttemptStart(healthy.peerId)
    # Concurrent fallback caller moves to not-connected instead of piling onto `healthy`.
    check selectMany(5) == repeat(unconnected.peerId, 5)
    # Once not-connected fails, `otherConnected` is now older than `healthy`.
    selector.recordFailure(unconnected.peerId)
    check selectMany(5) == repeat(otherConnected.peerId, 5)

  asyncTest "recordAttemptStart treats expired failure records as inactive":
    selector.failedPeerTtl = chronos.milliseconds(150)
    let connected = await addServer(connected = true)
    let disconnected = addUnconnectedPeer()
    let otherDisconnected = addUnconnectedPeer()

    selector.recordFailure(connected.peerId)
    selector.recordFailure(disconnected.peerId)
    await sleepAsync(chronos.milliseconds(200))

    # Without calling `selectPeer` first, `recordAttemptStart` must not resurrect
    # the expired failure on `connected` or deny a fresh pre-dial mark on `disconnected`.
    let connMark = selector.recordAttemptStart(connected.peerId)
    selector.recordAttemptOutcome(connMark, AttemptOutcome.Neutral)
    check selectMany(20) == repeat(connected.peerId, 20)

    let dialMark = selector.recordAttemptStart(disconnected.peerId)
    selector.recordAttemptOutcome(dialMark, AttemptOutcome.Neutral)
    # Demote `connected` and `otherDisconnected` so only `disconnected` is unfailed.
    selector.recordFailure(connected.peerId)
    selector.recordFailure(otherDisconnected.peerId)
    selector.recordFailure(connected.peerId)
    check selectMany(20) == repeat(disconnected.peerId, 20)

  asyncTest "recordSuccess clears a failure record and restores connected preference":
    let server = await addServer(connected = true)
    discard addUnconnectedPeer()
    selector.recordFailure(server.peerId)
    selector.recordSuccess(server.peerId)
    check selectMany(20) == repeat(server.peerId, 20)

  asyncTest "failure records expire after failedPeerTtl so transiently failed peers re-enter":
    selector.failedPeerTtl = chronos.milliseconds(150)
    let transient = await addServer(connected = true)
    let steady = await addServer(connected = true)
    selector.recordFailure(transient.peerId)
    check selectMany(20) == repeat(steady.peerId, 20)

    await sleepAsync(chronos.milliseconds(200))
    check transient.peerId in selectMany(40)

  asyncTest "selectPeer deletes stale failure records when a peer leaves the peer store":
    let failed = addUnconnectedPeer()
    discard addUnconnectedPeer()
    selector.recordFailure(failed.peerId)
    clientSwitch.peerStore.del(failed.peerId)
    discard selector.selectPeer()
    clientSwitch.peerStore.addPeer(failed)
    check failed.peerId in selectMany(20)

  asyncTest "selectPeer retains failure records for exclusive peers":
    let exclusive = RemotePeerInfo.init(
      PeerId.init(generateSecp256k1Key()).tryGet(),
      @[MultiAddress.init("/ip4/127.0.0.1/tcp/1").tryGet()],
      protocols = @[TestCodec],
    )
    let other = RemotePeerInfo.init(
      PeerId.init(generateSecp256k1Key()).tryGet(),
      @[MultiAddress.init("/ip4/127.0.0.1/tcp/1").tryGet()],
      protocols = @[TestCodec],
    )
    peerManager.exclusivePeers[TestCodec] = @[exclusive, other]
    selector.recordFailure(exclusive.peerId)
    check selectMany(20) == repeat(other.peerId, 20)

  asyncTest "selectPeer and hasPeer filter by shard":
    let shard0 = "/waku/2/rs/0/0"
    let shard1 = "/waku/2/rs/0/1"
    let shard2 = "/waku/2/rs/0/2"
    let peer0 = await addServer(connected = true, shards = @[shard0])
    let peer1 = await addServer(connected = true, shards = @[shard1])
    check:
      selector.hasPeer(Opt.some(shard0))
      selector.hasPeer(Opt.some(shard1))
      not selector.hasPeer(Opt.some(shard2))
      selectMany(10, Opt.some(shard0)) == repeat(peer0.peerId, 10)
      selectMany(10, Opt.some(shard1)) == repeat(peer1.peerId, 10)
      selector.selectPeer(Opt.some(shard2)).isNone()

  asyncTest "selectPeer and hasPeer skip excluded peers including the service slot":
    let slotted = addUnconnectedPeer()
    peerManager.addServicePeer(slotted, TestCodec)
    let discovered = await addServer(connected = true)
    let exclSlot = toHashSet([slotted.peerId])
    let exclAll = toHashSet([slotted.peerId, discovered.peerId])
    check:
      selector.hasPeer(exclude = exclSlot)
      not selector.hasPeer(exclude = exclAll)
      selector.selectPeer().get().peerId == slotted.peerId
      selector.selectPeer(exclude = exclSlot).get().peerId == discovered.peerId
      selector.selectPeer(exclude = exclAll).isNone()

  asyncTest "selectPeers prefer tie-breaker only prioritizes unfailed connected peers":
    let preferred = await addServer(connected = true)
    let healthyOther = await addServer(connected = true)
    let disconnectedPreferred = addUnconnectedPeer()
    let preferSet = toHashSet([preferred.peerId, disconnectedPreferred.peerId])

    let beforeFail = selector.selectPeers(prefer = preferSet)
    check beforeFail.mapIt(it.peerId) ==
      @[preferred.peerId, healthyOther.peerId, disconnectedPreferred.peerId]

    selector.recordFailure(preferred.peerId)
    let afterFail = selector.selectPeers(prefer = preferSet)
    check afterFail.mapIt(it.peerId) ==
      @[healthyOther.peerId, disconnectedPreferred.peerId, preferred.peerId]
