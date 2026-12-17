## Throwaway local repro & causal-isolation lab for v0.42.0-rc.0 DST regression.
## Runs on throwaway branch `exp/repro-rc0-store-idontwant`.
##
## Subcommands:
##   exp1  - Deterministic forced-saturation proofs of the 4 PR 4850 x PR 3572 bugs
##   exp2  - 44-node (40 Core + 4 Store) real WakuRelay factorial matrix with
##           synthetic LAN physics & microsecond IDONTWANT race profiling
##   all   - Both exp1 and exp2

import
  std/[os, strutils, strformat, sequtils, tables, sets, random],
  results,
  chronos,
  libp2p/[
    switch,
    peerid,
    peerstore,
    multistream,
    muxers/muxer,
    connmanager,
    stream/connection,
    repro_hooks,
  ],
  libp2p/protocols/protocol,
  libp2p/protocols/pubsub/[pubsub, gossipsub, pubsubpeer],
  logos_delivery/waku/[waku_core, waku_node, waku_relay, node/peer_manager],
  ../../tests/testlib/[wakucore, wakunode, testutils]

const
  TestPubsubTopic = "/waku/2/rs/0/0"
  TestContentTopic = ContentTopic("/dst/1/messaging/proto")

proc makeNode(
    idx: int, maxConns: int, quicEnabled = false
): Future[WakuNode] {.async.} =
  let
    key = generateSecp256k1Key()
    ipStr = "127.0.1." & $((idx mod 250) + 1)
    node = newTestWakuNode(
      key,
      bindIp = parseIpAddress(ipStr),
      bindPort = Port(0),
      maxConnections = maxConns,
      quicEnabled = quicEnabled,
      clusterId = 0'u16,
      subscribeShards = @[0'u16],
    )
  node.peerManager.colocationLimit = 0
  discard node.mountMetadata(0'u16, @[0'u16])
  (await node.mountRelay()).isOkOr:
    raiseAssert "mountRelay failed: " & $error
  node.subscribe((kind: SubscriptionKind.PubsubSub, topic: TestPubsubTopic), nil).isOkOr:
    raiseAssert "subscribe failed: " & $error
  await node.start()
  node

proc waitCond(
    cond: proc(): bool {.gcsafe, raises: [CatchableError].},
    timeoutMs = 8000,
    pollMs = 25,
): Future[bool] {.async.} =
  let deadline = Moment.fromNow(chronos.milliseconds(timeoutMs))
  while Moment.now() < deadline:
    if cond():
      return true
    await sleepAsync(chronos.milliseconds(pollMs))
  return cond()

proc stopNodes(nodes: seq[WakuNode]) {.async.} =
  var futs: seq[Future[void]]
  for n in nodes:
    if not n.isNil:
      futs.add(n.stop())
  if futs.len > 0:
    await allFutures(futs)

proc getRelayMeshPeerIds(node: WakuNode, topic: string): HashSet[PeerId] =
  result = initHashSet[PeerId]()
  if node.wakuRelay.isNil:
    return
  GossipSub(node.wakuRelay).mesh.withValue(topic, peers):
    for p in peers[]:
      result.incl(p.peerId)

proc getRelayTopicPeerCount(node: WakuNode, topic: string): int =
  if node.wakuRelay.isNil:
    return 0
  GossipSub(node.wakuRelay).gossipsub.withValue(topic, peers):
    return peers[].len
  0

proc getAllStreamProtos(node: WakuNode, peerId: PeerId): seq[string] =
  for muxer in node.switch.connManager.getConnections().getOrDefault(peerId):
    for s in muxer.getStreams():
      if not s.isClosed:
        result.add(s.protocol)

# =============================================================================
# EXPERIMENT 1: Deterministic forced-saturation proofs of PR 4850 x PR 3572 bugs
# =============================================================================

proc runExp1A_FifoMeshEviction() {.async.} =
  echo "\n--- [Exp 1A] PR 4850 Store FIFO conveyor belt evicts live GossipSub mesh peers ---"
  resetExp1Hooks()

  # maxConnections=24 -> maxRelayPeers=12, outTarget=4, inTarget=8, headroom=1 -> cap=13
  let store = await makeNode(1, maxConns = 24, quicEnabled = false)
  store.peerManager.evictionGrace = chronos.milliseconds(400)
  var cores: seq[WakuNode]
  var allNodes = @[store]
  defer:
    await stopNodes(allNodes)

  let storeInfo = store.switch.peerInfo.toRemotePeerInfo()
  let storePid = store.switch.peerInfo.peerId

  reproIsPeerInMeshCb = proc(nodePid, remotePid: PeerId): bool {.gcsafe, raises: [].} =
    if nodePid != storePid:
      return false
    {.cast(gcsafe).}:
      return remotePid in getRelayMeshPeerIds(store, TestPubsubTopic)

  # Connect 10 "established" Core peers (all dial Store -> Direction.In on Store)
  for i in 0 ..< 10:
    let c = await makeNode(10 + i, maxConns = 40, quicEnabled = false)
    cores.add(c)
    allNodes.add(c)
    discard await c.peerManager.connectPeer(storeInfo)

  let meshReady = await waitCond(
    proc(): bool =
      let (inP, _) = store.peerManager.connectedPeers(WakuRelayCodec)
      inP.len >= 10 and getRelayMeshPeerIds(store, TestPubsubTopic).len >= 5,
    timeoutMs = 10000,
  )
  doAssert meshReady,
    "Self-test failed: Store did not reach 10 inbound relay peers and >=5 mesh peers"

  let initialMesh = getRelayMeshPeerIds(store, TestPubsubTopic)
  # Wait past evictionGrace so the 10 established peers are evictable
  await sleepAsync(chronos.milliseconds(500))

  # Now 3 newcomers dial Store (pushes inRelayPeers from 10 -> 13, inside cap=13; age < evictionGrace)
  var newcomers: seq[WakuNode]
  for i in 0 ..< 3:
    let nc = await makeNode(30 + i, maxConns = 40, quicEnabled = false)
    newcomers.add(nc)
    allNodes.add(nc)
    discard await nc.peerManager.connectPeer(storeInfo)

  let satReady = await waitCond(
    proc(): bool =
      let (inP, _) = store.peerManager.connectedPeers(WakuRelayCodec)
      inP.len == 13,
    timeoutMs = 8000,
  )
  doAssert satReady,
    "Self-test failed: Store did not saturate to 13 inbound relay peers"

  # Immediately trigger connectToRelayPeers() while newcomers are still inside evictionGrace (<400ms)
  # pruneInRelayConns(13 - 8 = 5) MUST pick from the 10 established peers (>=5 in mesh -> pigeonhole guarantees >=1 mesh eviction!)
  await store.peerManager.connectToRelayPeers()
  await sleepAsync(chronos.milliseconds(150))

  var newcomersSurviving = 0
  for nc in newcomers:
    if store.switch.isConnected(nc.switch.peerInfo.peerId):
      inc newcomersSurviving

  let meshAfter = getRelayMeshPeerIds(store, TestPubsubTopic)
  echo fmt"  Initial established mesh peers: {initialMesh.len} | Evicted total: {reproEvictedTotal} | Evicted LIVE MESH peers: {reproEvictedMeshPeers} | Newcomers spared: {newcomersSurviving}/3 | Mesh after prune: {meshAfter.len}"
  doAssert reproEvictedTotal == 5,
    fmt"Expected 5 evictions (13 - 8), got {reproEvictedTotal}"
  doAssert newcomersSurviving == 3,
    fmt"Expected all 3 newcomers spared by evictionGrace, got {newcomersSurviving}"
  doAssert reproEvictedMeshPeers >= 1,
    fmt"Expected >=1 live mesh peer evicted by FIFO conveyor belt, got {reproEvictedMeshPeers}"

  # Control check: verify reproProtectMeshOnPrune=true prevents evicting live mesh peers
  let meshBeforeControl = getRelayMeshPeerIds(store, TestPubsubTopic)
  reproEvictedTotal = 0
  reproEvictedMeshPeers = 0
  reproProtectMeshOnPrune = true
  # Add 3 more newcomers and wait past grace for remaining established peers
  await sleepAsync(chronos.milliseconds(450))
  for i in 0 ..< 3:
    let nc = await makeNode(40 + i, maxConns = 40, quicEnabled = false)
    allNodes.add(nc)
    discard await nc.peerManager.connectPeer(storeInfo)
  discard await waitCond(
    proc(): bool =
      store.peerManager.connectedPeers(WakuRelayCodec)[0].len >= 10,
    timeoutMs = 5000,
  )
  await store.peerManager.connectToRelayPeers()
  await sleepAsync(chronos.milliseconds(150))
  echo fmt"  [Control reproProtectMeshOnPrune=true] Mesh before: {meshBeforeControl.len} | Evicted total: {reproEvictedTotal} | Evicted mesh: {reproEvictedMeshPeers}"
  doAssert reproEvictedMeshPeers == 0,
    "Control failed: mesh peer evicted despite protection"
  echo "  [PASS] Exp 1A self-tests + bug proof verified!"

proc runExp1B_MeshsubEscapeHatch(
    rejectsBeforeFree: int, expectedCodec: string
) {.async.} =
  echo ""
  echo fmt"--- [Exp 1B] /meshsub/* escape hatch (reject {rejectsBeforeFree} -> expect {expectedCodec}) ---"
  resetExp1Hooks()

  # Disable optimistic multistream to simulate pre-Identify race (or v2.5.1 / c0c54c3)
  reproDisableOptimistic = true

  # maxConnections=24 -> maxRelayPeers=12, headroom=1 -> cap=13
  let store = await makeNode(1, maxConns = 24, quicEnabled = false)
  store.peerManager.evictionGrace = chronos.milliseconds(50)
  store.peerManager.idleConnTimeout = chronos.milliseconds(50)
  var allNodes = @[store]
  defer:
    await stopNodes(allNodes)

  let storeInfo = store.switch.peerInfo.toRemotePeerInfo()
  let storePid = store.switch.peerInfo.peerId

  # Fill all 13 incoming relay stream slots on Store
  var donors: seq[WakuNode]
  for i in 0 ..< 13:
    let d = await makeNode(50 + i, maxConns = 40, quicEnabled = false)
    donors.add(d)
    allNodes.add(d)
    discard await d.peerManager.connectPeer(storeInfo)

  let full = await waitCond(
    proc(): bool =
      store.peerManager.connectedPeers(WakuRelayCodec)[0].len == 13,
    timeoutMs = 10000,
  )
  doAssert full, "Self-test failed: Store did not reach 13/13 inbound relay streams"

  let victim = await makeNode(70, maxConns = 40, quicEnabled = false)
  allNodes.add(victim)
  let victimPid = victim.switch.peerInfo.peerId
  doAssert not store.wakuRelay.canAcceptIncoming(victimPid),
    "Self-test failed: Store should reject incoming relay stream at 13/13"

  # Arm deterministic barrier: after `rejectsBeforeFree` reserveIncoming failures for victim,
  # release 1 incoming stream slot right on Store's WakuRelay budget so the NEXT codec succeeds!
  let donorPid = donors[0].switch.peerInfo.peerId
  reproBarrierTarget = Opt.some(victimPid)
  reproBarrierRejectsRemaining = rejectsBeforeFree
  reproBarrierReleaseCb = proc() {.gcsafe, raises: [].} =
    {.cast(gcsafe).}:
      LPProtocol(store.wakuRelay).releaseIncoming(donorPid)

  # Victim dials Store (with trySelect proposing [WakuRelayCodec, /meshsub/1.3.0, 1.2.0, 1.1.0, 1.0.0])
  discard await victim.peerManager.connectPeer(storeInfo)

  let admitted = await waitCond(
    proc(): bool =
      for (pid, proto) in reproAdmittedCodecs:
        if pid == victimPid and proto == expectedCodec:
          return true
      false,
    timeoutMs = 8000,
  )
  doAssert reproBarrierFiredCount == 1,
    fmt"Self-test failed: barrier should fire exactly once, got {reproBarrierFiredCount}"
  doAssert admitted,
    fmt"Self-test failed: victim not admitted on {expectedCodec}; admitted={reproAdmittedCodecs}"

  # Wait past grace & idleConnTimeout and verify ALL three failure invariants
  await sleepAsync(chronos.milliseconds(200))
  let (inRelayPeers, _) = store.peerManager.connectedPeers(WakuRelayCodec)
  let countedByPm = victimPid in inRelayPeers
  let hasOther = store.peerManager.hasStreamOtherThan(victimPid, WakuRelayCodec)
  let victimProtosOnStore = getAllStreamProtos(store, victimPid)

  # Also check victim's PubSubPeer codec for Store
  var storeCodecOnVictim = ""
  GossipSub(victim.wakuRelay).peers.withValue(storePid, psp):
    storeCodecOnVictim = psp[].codec

  # Run pruneIdleConns + connectToRelayPeers -> victim MUST survive because hasStreamOtherThan == true!
  await store.peerManager.pruneIdleConns(WakuRelayCodec)
  await store.peerManager.connectToRelayPeers()
  await sleepAsync(chronos.milliseconds(150))
  let survivedPruning = store.switch.isConnected(victimPid)

  echo fmt"  Barrier fired: {reproBarrierFiredCount} | Store streams for victim: {victimProtosOnStore} | Victim->Store PubSubPeer.codec: {storeCodecOnVictim}"
  echo fmt"  Counted by connectedPeers(WakuRelayCodec): {countedByPm} | hasStreamOtherThan: {hasOther} | Survived pruning: {survivedPruning}"

  doAssert not countedByPm,
    "Expected victim to be UNCOUNTED by connectedPeers(WakuRelayCodec)"
  doAssert hasOther,
    "Expected hasStreamOtherThan(victim, WakuRelayCodec) == true (eviction immunity)"
  doAssert survivedPruning,
    "Expected victim to survive both pruneIdleConns and manageRelayPeers"

  if expectedCodec == "/meshsub/1.1.0":
    # Verify IDONTWANT is actually disabled from victim -> store!
    doAssert storeCodecOnVictim == "/meshsub/1.1.0",
      fmt"Expected victim's PubSubPeer(store).codec == /meshsub/1.1.0, got {storeCodecOnVictim}"
    # Disconnect remaining donors on Store and clear prune backoff so Store accepts victim's GRAFT
    for d in donors:
      if store.switch.isConnected(d.switch.peerInfo.peerId):
        await store.switch.disconnect(d.switch.peerInfo.peerId)
    GossipSub(store.wakuRelay).backingOff.clear()
    GossipSub(victim.wakuRelay).backingOff.clear()
    # Add a third relay peer connected to victim that publishes a 2KB message (> 512B IDONTWANT threshold)
    let sender = await makeNode(75, maxConns = 40, quicEnabled = false)
    allNodes.add(sender)
    discard
      await sender.peerManager.connectPeer(victim.switch.peerInfo.toRemotePeerInfo())
    let meshOk = await waitCond(
      proc(): bool =
        let m = getRelayMeshPeerIds(victim, TestPubsubTopic)
        storePid in m and sender.switch.peerInfo.peerId in m,
      timeoutMs = 10000,
    )
    doAssert meshOk,
      fmt"Self-test failed: victim mesh={getRelayMeshPeerIds(victim, TestPubsubTopic).len}, storeMesh={getRelayMeshPeerIds(store, TestPubsubTopic).len}"
    reproNodeRole[victimPid] = "victim"
    reproNodeRole[storePid] = "store"
    resetExp2Stats()
    reproProfilerEnabled = true
    let bigPayload = newSeq[byte](2048)
    let msg =
      WakuMessage(payload: bigPayload, contentTopic: TestContentTopic, timestamp: 1)
    discard await sender.wakuRelay.publish(TestPubsubTopic, msg)
    await sleepAsync(chronos.milliseconds(400))
    reproProfilerEnabled = false
    let idwSentByVictim = reproRoleStats.getOrDefault("victim", RoleStats()).idwSent
    let idwRecvByStore = reproRoleStats.getOrDefault("store", RoleStats()).idwRecv
    let storeGotMsg = reproRoleStats.getOrDefault("store", RoleStats()).msgsUnique
    echo fmt"  [IDONTWANT downgrade check] Victim mesh={getRelayMeshPeerIds(victim, TestPubsubTopic).len} | storeGotMsg={storeGotMsg} | victim idwSent={idwSentByVictim} | store idwRecv={idwRecvByStore}"
    doAssert storeGotMsg >= 1,
      "Self-test failed: Store did not even receive the 2KB relayed message!"
    doAssert idwRecvByStore == 0,
      fmt"Expected 0 IDONTWANT received by Store over /meshsub/1.1.0, got {idwRecvByStore}"

  echo fmt"  [PASS] Exp 1B ({expectedCodec}) self-tests + bug proof verified!"

proc runExp1C_OptimisticFlapAndFreeSlots() {.async.} =
  echo "\n--- [Exp 1C & 1D] PR 4850 x PR 3572 selectOptimistic flap + freeRelaySlots dead idle dial ---"
  resetExp1Hooks()

  # Default v0.42.0-rc.0: optimistic multistream ENABLED!
  reproDisableOptimistic = false

  let store = await makeNode(1, maxConns = 24, quicEnabled = false)
  store.peerManager.evictionGrace = chronos.milliseconds(50)
  var allNodes = @[store]
  defer:
    await stopNodes(allNodes)

  let storeInfo = store.switch.peerInfo.toRemotePeerInfo()
  let storePid = store.switch.peerInfo.peerId

  # Fill all 13 slots on Store
  for i in 0 ..< 13:
    let d = await makeNode(80 + i, maxConns = 40, quicEnabled = false)
    allNodes.add(d)
    discard await d.peerManager.connectPeer(storeInfo)

  let full = await waitCond(
    proc(): bool =
      store.peerManager.connectedPeers(WakuRelayCodec)[0].len == 13,
    timeoutMs = 10000,
  )
  doAssert full, "Self-test failed: Store not at 13/13"

  # Victim already knows Store supports WakuRelayCodec in ProtoBook (normal post-Identify state)
  let victim = await makeNode(95, maxConns = 40, quicEnabled = false)
  allNodes.add(victim)
  victim.switch.peerStore[ProtoBook][storePid] = @[WakuRelayCodec]

  discard await victim.peerManager.connectPeer(storeInfo)

  # Wait for at least 2 optimistic rejections & StreamOpened/StreamClosed flaps
  let flapped = await waitCond(
    proc(): bool =
      reproOptimisticRejections >= 2 and
        reproStreamOpenedCount.getOrDefault(storePid, 0) >= 2 and
        reproStreamClosedCount.getOrDefault(storePid, 0) >= 2,
    timeoutMs = 8000,
  )
  echo fmt"  [1C selectOptimistic flap] optimisticRejections={reproOptimisticRejections} | StreamOpened={reproStreamOpenedCount.getOrDefault(storePid, 0)} | StreamClosed={reproStreamClosedCount.getOrDefault(storePid, 0)}"
  doAssert flapped, "Self-test failed: expected >=2 selectOptimistic rejection flaps"

  # --- 1D: freeRelaySlots overcount when evictPeer skips active store request (or asyncSpawn races) ---
  await victim.switch.disconnect(storePid)
  await sleepAsync(chronos.milliseconds(100))

  # Mark ALL 13 inbound relay peers on Store as having an active store request!
  let (inPeers13, _) = store.peerManager.connectedPeers(WakuRelayCodec)
  doAssert inPeers13.len == 13
  for p in inPeers13:
    store.peerManager.addActiveStoreRequest(p)

  # Add a fresh disconnected candidate into Store's peerStore
  let cand = await makeNode(96, maxConns = 40, quicEnabled = false)
  allNodes.add(cand)
  let candInfo = cand.switch.peerInfo.toRemotePeerInfo()
  let candPid = cand.switch.peerInfo.peerId
  store.peerManager.addPeer(candInfo)
  store.switch.peerStore[ProtoBook][candPid] = @[WakuRelayCodec]

  await sleepAsync(chronos.milliseconds(100)) # ensure all 13 are > evictionGrace
  reproEvictedSkippedActiveStore = 0

  # Run connectToRelayPeers(): pruneInRelayConns(13 - 8 = 5) skips ALL 5 (active store request)
  # yet returns connsToPrune=5 -> freeRelaySlots = 12 - 13 + 5 = 4 > 0 -> Store dials cand while at 13/13!
  await store.peerManager.connectToRelayPeers()
  await sleepAsync(chronos.milliseconds(400))

  let candConnected = store.switch.isConnected(candPid)
  let candRelayStreams =
    getAllStreamProtos(store, candPid).filterIt(it == WakuRelayCodec).len
  echo fmt"  [1D freeRelaySlots dead dial] skippedActiveStore={reproEvictedSkippedActiveStore} | candConnected={candConnected} | candRelayStreams={candRelayStreams} | storeInRelayPeers={store.peerManager.connectedPeers(WakuRelayCodec)[0].len}"
  doAssert reproEvictedSkippedActiveStore >= 5,
    fmt"Self-test failed: expected >=5 skipped evictions, got {reproEvictedSkippedActiveStore}"
  doAssert candConnected,
    "Expected Store to dial candidate due to freeRelaySlots overcount"
  doAssert candRelayStreams == 0,
    fmt"Expected 0 Relay streams on dead idle connection, got {candRelayStreams}"
  echo "  [PASS] Exp 1C & 1D self-tests + bug proofs verified!"

# =============================================================================
# EXPERIMENT 2: 44-Node (40 Core + 4 Store) Real WakuRelay Factorial Matrix
# =============================================================================

type Scenario = object
  name: string
  payloadBytes: int
  lanOneWayUs: int
  lanJitterUs: int
  lanBytesPerMs: int
  floodPacingUsPerPeer: int
  preValidateJitterUs: int
  coreExtraStallUs: int
  storeExtraStallUs: int
  midValidateDelayUs: int
  perNodePeerOrder: bool
  storePublishFraction: float
  churnStoreDuringRun: bool

proc runExp2_FactorialMatrix(comboOnly = false) {.async.} =
  echo "\n================================================================================"
  echo "[Exp 2] 44-Node (40 Core + 4 Store) Real WakuRelay + Synthetic LAN Factorial Lab"
  echo "================================================================================"
  resetExp1Hooks()

  const
    NumCore = 40
    NumStore = 4
    CoreTargetDeg = 8 # ~18% of 44 nodes (DST: ~60/510 = 12%)
    StoreTargetDeg = 18 # ~41% of 44 nodes (DST: ~100/510 = 20%, ~2x Core!)
    NumMsgs = 50

  var
    cores: seq[WakuNode]
    stores: seq[WakuNode]
    allNodes: seq[WakuNode]
  defer:
    await stopNodes(allNodes)

  var rng = initRand(0xDEADBEEF'i64)

  echo fmt"Booting {NumCore} Core + {NumStore} Store real WakuNodes..."
  for i in 0 ..< NumCore:
    let n = await makeNode(i, maxConns = 80, quicEnabled = false)
    cores.add(n)
    allNodes.add(n)
    reproNodeRole[n.switch.peerInfo.peerId] = "core"
    reproNodeOrderSalts[n.switch.peerInfo.peerId] = rng.next()

  for i in 0 ..< NumStore:
    let n = await makeNode(NumCore + i, maxConns = 80, quicEnabled = false)
    stores.add(n)
    allNodes.add(n)
    reproNodeRole[n.switch.peerInfo.peerId] = "store"
    reproNodeOrderSalts[n.switch.peerInfo.peerId] = rng.next()

  # Wire fixed deterministic graph:
  # - Every Core node dials CoreTargetDeg/2 random peers (so undirected avg Core degree ~ 8-9)
  # - Every Store node gets dialed by StoreTargetDeg distinct Core nodes (~18 relay peers per Store)
  # - Store nodes also connect in a ring/clique with each other
  var edges = initHashSet[(int, int)]()
  proc connectPair(a, b: int) {.async.} =
    if a == b:
      return
    let key = (min(a, b), max(a, b))
    if key in edges:
      return
    edges.incl(key)
    let targetInfo = allNodes[b].switch.peerInfo.toRemotePeerInfo()
    discard await allNodes[a].peerManager.connectPeer(targetInfo)

  # Wire Store -> Core FIRST so Store builds a full D=6 mesh alongside Core nodes (matching DST's ~6 mesh on both)
  for sIdx in 0 ..< NumStore:
    let storeNodeIdx = NumCore + sIdx
    var order = toSeq(0 ..< NumCore)
    rng.shuffle(order)
    for k in 0 ..< StoreTargetDeg:
      await connectPair(order[k], storeNodeIdx)

  # Ring across all Core nodes for guaranteed connectivity
  for i in 0 ..< NumCore:
    await connectPair(i, (i + 1) mod NumCore)

  # Random Core-Core edges (~CoreTargetDeg average degree)
  for i in 0 ..< NumCore:
    var added = 0
    var attempts = 0
    while added < (CoreTargetDeg div 2) - 1 and attempts < 40:
      inc attempts
      let j = rng.rand(NumCore - 1)
      let key = (min(i, j), max(i, j))
      if i != j and key notin edges:
        await connectPair(i, j)
        inc added

  # Wait until all 44 nodes have converged GossipSub topic peers + meshes (D=6)
  echo "Waiting for GossipSub meshes to converge across all 44 nodes..."
  let converged = await waitCond(
    proc(): bool =
      for n in allNodes:
        if getRelayMeshPeerIds(n, TestPubsubTopic).len < 4:
          return false
      true,
    timeoutMs = 20000,
    pollMs = 200,
  )
  # Extra 2 heartbeats so meshes settle at D=6
  await sleepAsync(chronos.milliseconds(2500))

  var coreRelays, coreMeshes, storeRelays, storeMeshes: seq[int]
  for n in cores:
    coreRelays.add(getRelayTopicPeerCount(n, TestPubsubTopic))
    coreMeshes.add(getRelayMeshPeerIds(n, TestPubsubTopic).len)
  for n in stores:
    storeRelays.add(getRelayTopicPeerCount(n, TestPubsubTopic))
    storeMeshes.add(getRelayMeshPeerIds(n, TestPubsubTopic).len)

  proc avg(xs: seq[int]): float =
    var s = 0
    for x in xs:
      s += x
    float(s) / float(max(1, xs.len))

  echo fmt"Topology ready (converged={converged}): Core avg relay={avg(coreRelays):.1f} mesh={avg(coreMeshes):.2f} | Store avg relay={avg(storeRelays):.1f} mesh={avg(storeMeshes):.2f}"
  doAssert avg(storeRelays) > avg(coreRelays) * 1.4,
    "Self-test failed: Store nodes do not have hub-node relay peer asymmetry"

  var scenarios = @[
    Scenario(
      name: "S0a_Clean_rc0_50KB_AA1",
      payloadBytes: 50_000,
      lanOneWayUs: 1500,
      lanJitterUs: 200,
      lanBytesPerMs: 25_000,
      floodPacingUsPerPeer: 200,
      perNodePeerOrder: true,
    ),
    Scenario(
      name: "S1a_Clean_rc0_1KB_AA1",
      payloadBytes: 1024,
      lanOneWayUs: 1500,
      lanJitterUs: 200,
      lanBytesPerMs: 25_000,
      floodPacingUsPerPeer: 100,
      perNodePeerOrder: true,
    ),
    Scenario(
      name: "S2_GlobalHash_v251_50KB",
      payloadBytes: 50_000,
      lanOneWayUs: 1500,
      lanJitterUs: 200,
      lanBytesPerMs: 25_000,
      floodPacingUsPerPeer: 200,
      perNodePeerOrder: false,
    ),
    Scenario(
      name: "S3_GlobalHash_v251_1KB",
      payloadBytes: 1024,
      lanOneWayUs: 1500,
      lanJitterUs: 200,
      lanBytesPerMs: 25_000,
      floodPacingUsPerPeer: 100,
      perNodePeerOrder: false,
    ),
    Scenario(
      name: "S4_RdvJitter_8ms_50KB",
      payloadBytes: 50_000,
      lanOneWayUs: 1500,
      lanJitterUs: 200,
      lanBytesPerMs: 25_000,
      floodPacingUsPerPeer: 200,
      preValidateJitterUs: 8000,
      perNodePeerOrder: true,
    ),
    Scenario(
      name: "S5_RdvJitter_8ms_1KB",
      payloadBytes: 1024,
      lanOneWayUs: 1500,
      lanJitterUs: 200,
      lanBytesPerMs: 25_000,
      floodPacingUsPerPeer: 100,
      preValidateJitterUs: 8000,
      perNodePeerOrder: true,
    ),
    Scenario(
      name: "S6a_StoreStall_8ms_50KB",
      payloadBytes: 50_000,
      lanOneWayUs: 1500,
      lanJitterUs: 200,
      lanBytesPerMs: 25_000,
      floodPacingUsPerPeer: 200,
      storeExtraStallUs: 8000,
      perNodePeerOrder: true,
    ),
    Scenario(
      name: "S6b_CoreStall_8ms_50KB",
      payloadBytes: 50_000,
      lanOneWayUs: 1500,
      lanJitterUs: 200,
      lanBytesPerMs: 25_000,
      floodPacingUsPerPeer: 200,
      coreExtraStallUs: 8000,
      perNodePeerOrder: true,
    ),
    Scenario(
      name: "S7_MidVal_3ms_50KB",
      payloadBytes: 50_000,
      lanOneWayUs: 1500,
      lanJitterUs: 200,
      lanBytesPerMs: 25_000,
      floodPacingUsPerPeer: 200,
      midValidateDelayUs: 3000,
      perNodePeerOrder: true,
    ),
    Scenario(
      name: "S8_StoreLP_1third_50KB",
      payloadBytes: 50_000,
      lanOneWayUs: 1500,
      lanJitterUs: 200,
      lanBytesPerMs: 25_000,
      floodPacingUsPerPeer: 200,
      perNodePeerOrder: true,
      storePublishFraction: 0.33,
    ),
    Scenario(
      name: "S0b_Clean_rc0_50KB_AA2",
      payloadBytes: 50_000,
      lanOneWayUs: 1500,
      lanJitterUs: 200,
      lanBytesPerMs: 25_000,
      floodPacingUsPerPeer: 200,
      perNodePeerOrder: true,
    ),
    Scenario(
      name: "S1b_Clean_rc0_1KB_AA2",
      payloadBytes: 1024,
      lanOneWayUs: 1500,
      lanJitterUs: 200,
      lanBytesPerMs: 25_000,
      floodPacingUsPerPeer: 100,
      perNodePeerOrder: true,
    ),
    Scenario(
      name: "S9_StoreChurn_4850_50KB",
      payloadBytes: 50_000,
      lanOneWayUs: 1500,
      lanJitterUs: 200,
      lanBytesPerMs: 25_000,
      floodPacingUsPerPeer: 200,
      perNodePeerOrder: true,
      churnStoreDuringRun: true,
    ),
  ]
  if comboOnly:
    scenarios = @[
      Scenario(
        name: "C1_v041_Jitter+NoLP_1KB",
        payloadBytes: 1024,
        lanOneWayUs: 1500,
        lanJitterUs: 200,
        lanBytesPerMs: 25_000,
        floodPacingUsPerPeer: 100,
        preValidateJitterUs: 8000,
        perNodePeerOrder: false,
        storePublishFraction: 0.01,
      ),
      Scenario(
        name: "C2_NoJitter_Only_1KB",
        payloadBytes: 1024,
        lanOneWayUs: 1500,
        lanJitterUs: 200,
        lanBytesPerMs: 25_000,
        floodPacingUsPerPeer: 100,
        preValidateJitterUs: 0,
        perNodePeerOrder: true,
        storePublishFraction: 0.01,
      ),
      Scenario(
        name: "C3_StoreLP_Only_1KB",
        payloadBytes: 1024,
        lanOneWayUs: 1500,
        lanJitterUs: 200,
        lanBytesPerMs: 25_000,
        floodPacingUsPerPeer: 100,
        preValidateJitterUs: 8000,
        perNodePeerOrder: false,
        storePublishFraction: 0.33,
      ),
      Scenario(
        name: "C4_v042_NoJit+LP_1KB",
        payloadBytes: 1024,
        lanOneWayUs: 1500,
        lanJitterUs: 200,
        lanBytesPerMs: 25_000,
        floodPacingUsPerPeer: 100,
        preValidateJitterUs: 0,
        perNodePeerOrder: true,
        storePublishFraction: 0.33,
      ),
      Scenario(
        name: "C5_v041_Jitter+NoLP_50KB",
        payloadBytes: 50_000,
        lanOneWayUs: 1500,
        lanJitterUs: 200,
        lanBytesPerMs: 25_000,
        floodPacingUsPerPeer: 200,
        preValidateJitterUs: 8000,
        perNodePeerOrder: false,
        storePublishFraction: 0.01,
      ),
      Scenario(
        name: "C6_v042_NoJit+LP_50KB",
        payloadBytes: 50_000,
        lanOneWayUs: 1500,
        lanJitterUs: 200,
        lanBytesPerMs: 25_000,
        floodPacingUsPerPeer: 200,
        preValidateJitterUs: 0,
        perNodePeerOrder: true,
        storePublishFraction: 0.33,
      ),
      Scenario(
        name: "C7_v042_+StoreStall_50KB",
        payloadBytes: 50_000,
        lanOneWayUs: 1500,
        lanJitterUs: 200,
        lanBytesPerMs: 25_000,
        floodPacingUsPerPeer: 200,
        preValidateJitterUs: 0,
        storeExtraStallUs: 5000,
        perNodePeerOrder: true,
        storePublishFraction: 0.33,
      ),
    ]

  echo ""
  echo "Scenario                  | CoreCpy | StorCpy | CoreIDW | StorIDW | CanQ  | Late% | LateP50us | Deliv%"
  echo "--------------------------+---------+---------+---------+---------+-------+-------+-----------+-------"

  var msgCounter = 0'i64
  for sc in scenarios:
    resetExp2Stats()
    reproRng = initRand(0x12345678'i64)
    reproWireSimEnabled = true
    reproLanOneWayUs = sc.lanOneWayUs
    reproLanJitterUs = sc.lanJitterUs
    reproLanBytesPerMs = sc.lanBytesPerMs
    reproFloodPacingUsPerPeer = sc.floodPacingUsPerPeer
    reproPreValidateJitterUs = sc.preValidateJitterUs
    reproMidValidateDelayUs = sc.midValidateDelayUs
    reproPerNodePeerOrder = sc.perNodePeerOrder
    reproPreValidateNodeExtraUs.clear()
    if sc.coreExtraStallUs > 0:
      for n in cores:
        reproPreValidateNodeExtraUs[n.switch.peerInfo.peerId] = sc.coreExtraStallUs
    if sc.storeExtraStallUs > 0:
      for n in stores:
        reproPreValidateNodeExtraUs[n.switch.peerInfo.peerId] = sc.storeExtraStallUs
    reproProfilerEnabled = true

    var pubRng = initRand(0x77777777'i64)
    var payload = newSeq[byte](sc.payloadBytes)

    for m in 0 ..< NumMsgs:
      inc msgCounter
      let targetUnique = (m + 1) * (NumCore + NumStore - 1)
      # Stamp unique 8-byte header so every message has a distinct msgId
      for b in 0 ..< 8:
        payload[b] = byte((msgCounter shr (b * 8)) and 0xFF)
      let msg = WakuMessage(
        payload: payload, contentTopic: TestContentTopic, timestamp: msgCounter
      )
      let sender =
        if sc.storePublishFraction > 0.0 and pubRng.rand(1.0) < sc.storePublishFraction:
          stores[pubRng.rand(NumStore - 1)]
        else:
          cores[pubRng.rand(NumCore - 1)]
      discard await sender.wakuRelay.publish(TestPubsubTopic, msg)

      # Wait for 100% delivery of message m before sending m+1 (eliminates cross-message spillover, matches DST 1/s!)
      discard await waitCond(
        proc(): bool =
          let c = reproRoleStats.getOrDefault("core", RoleStats()).msgsUnique
          let s = reproRoleStats.getOrDefault("store", RoleStats()).msgsUnique
          c + s >= targetUnique,
        timeoutMs = 3000,
        pollMs = 10,
      )
      # Brief drain for trailing duplicates & IDONTWANTs of this message
      await sleepAsync(chronos.milliseconds(40))

      if sc.churnStoreDuringRun and (m mod 5 == 4):
        # Simulate PR 4850 FIFO Store churn: disconnect 1 established mesh peer on each Store and reconnect a different Core peer
        for sIdx in 0 ..< NumStore:
          let st = stores[sIdx]
          let meshIds = toSeq(getRelayMeshPeerIds(st, TestPubsubTopic))
          if meshIds.len > 0:
            let dropPid = meshIds[0]
            await st.switch.disconnect(dropPid)
            for c in cores:
              if not st.switch.isConnected(c.switch.peerInfo.peerId) and
                  c.switch.peerInfo.peerId != dropPid:
                discard
                  await c.peerManager.connectPeer(st.switch.peerInfo.toRemotePeerInfo())
                break

    # Full drain before closing scenario so zero frames spill into next scenario
    await sleepAsync(chronos.milliseconds(500))
    reproProfilerEnabled = false
    reproWireSimEnabled = false

    # Self-test assertions that our forced mocks/injectors actually fired!
    doAssert reproWireDelaysApplied > 0, fmt"{sc.name}: wire delay hook never fired!"
    doAssert reproOrderAppliedCount > 0, fmt"{sc.name}: peer ordering hook never fired!"
    if sc.preValidateJitterUs > 0 or sc.coreExtraStallUs > 0 or sc.storeExtraStallUs > 0:
      doAssert reproPreValidateStallsApplied > 0,
        fmt"{sc.name}: pre-validate stall never fired!"
    if sc.midValidateDelayUs > 0:
      doAssert reproMidValidateDelaysApplied > 0,
        fmt"{sc.name}: mid-validate delay never fired!"

    let
      cs = reproRoleStats.getOrDefault("core", RoleStats())
      ss = reproRoleStats.getOrDefault("store", RoleStats())
      coreTotal = cs.msgsUnique + cs.msgsDup
      storeTotal = ss.msgsUnique + ss.msgsDup
      # Publisher doesn't receive its own message over RPC; expected unique across 44 nodes = 43 * NumMsgs
      expectedTotalUnique = (NumCore + NumStore - 1) * NumMsgs
      actualTotalUnique = cs.msgsUnique + ss.msgsUnique
      delivPct = 100.0 * float(actualTotalUnique) / float(expectedTotalUnique)
      coreCopiesPerMsg =
        if cs.msgsUnique > 0:
          float(coreTotal) / float(cs.msgsUnique)
        else:
          0.0
      storeCopiesPerMsg =
        if ss.msgsUnique > 0:
          float(storeTotal) / float(ss.msgsUnique)
        else:
          0.0
      coreIdwPerMsg = float(cs.idwSavedPreRelay) / float(NumCore * NumMsgs)
      storeIdwPerMsg = float(ss.idwSavedPreRelay) / float(NumStore * NumMsgs)
      totalCanQ = cs.idwCancelledQueued + ss.idwCancelledQueued
      totalIdwRecv = cs.idwRecv + ss.idwRecv
      totalLate = cs.idwLate + ss.idwLate
      latePct =
        if totalIdwRecv > 0:
          100.0 * float(totalLate) / float(totalIdwRecv)
        else:
          0.0
      allLateUs = cs.idwLateUs & ss.idwLateUs
      lateP50 = percentileUs(allLateUs, 0.50)

    echo fmt"{sc.name:<25} | {coreCopiesPerMsg:>7.2f} | {storeCopiesPerMsg:>7.2f} | {coreIdwPerMsg:>7.2f} | {storeIdwPerMsg:>7.2f} | {totalCanQ:>5} | {latePct:>5.1f} | {lateP50:>9} | {delivPct:>5.1f}%"

  echo "================================================================================"
  echo "[PASS] Exp 2 factorial matrix + all mock/injector self-tests completed!"

proc main() {.async.} =
  let mode =
    if paramCount() >= 1:
      paramStr(1)
    else:
      "all"
  if mode in ["exp1", "all", "verify"]:
    await runExp1A_FifoMeshEviction()
    await runExp1B_MeshsubEscapeHatch(1, "/meshsub/1.3.0")
    await runExp1B_MeshsubEscapeHatch(3, "/meshsub/1.1.0")
    await runExp1C_OptimisticFlapAndFreeSlots()
  if mode in ["exp2", "all"]:
    await runExp2_FactorialMatrix(comboOnly = false)
  elif mode in ["combo", "verify"]:
    await runExp2_FactorialMatrix(comboOnly = true)

waitFor main()
