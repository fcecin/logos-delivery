{.used.}

import
  std/net,
  chronos,
  metrics,
  results,
  stew/byteutils,
  testutils/unittests,
  libp2p/[multiaddress, peerid, switch, wire],
  libp2p/protocols/connectivity/autonat/types as autonat_types,
  libp2p/protocols/connectivity/relay/relay_metrics,
  libp2p_mix/[curve25519, mix_metrics, pool]
import
  logos_delivery/waku/[
    waku,
    waku_core,
    waku_node,
    waku_mix,
    factory/waku_conf,
    factory/conf_builder/conf_builder,
    net/reachability,
    node/health_monitor/node_health_monitor,
    node/peer_manager,
    persistency/persistency,
  ],
  ../testlib/[mix_peers, testasync, wakucore, wakunode]

const NumMixCores = 4

proc relayConnSuccessCount(): float64 {.gcsafe.} =
  {.cast(gcsafe).}:
    try:
      libp2p_relay_connections.value(["success"])
    except KeyError:
      0.0

proc mixExitCount(): float64 {.gcsafe.} =
  {.cast(gcsafe).}:
    try:
      mix_messages_recvd.value(["Exit"])
    except KeyError:
      0.0

proc testRelayWakuConf(
    relay = true,
    lightPush = false,
    mix = false,
    mixAllowAll = false,
    circuitRelayClient = true,
    circuitRelayHop = true,
    dcutr = true,
    forceReachability = Opt.none(ForceReachability),
    limitDurationSec = 600'u32,
    limitDataBytes = 2097152'u64,
): WakuConf =
  var builder = WakuConfBuilder.init()
  builder.withNodeKey(generateSecp256k1Key())
  builder.withP2pListenAddress(parseIpAddress("127.0.0.1"))
  builder.withP2pTcpPort(Port(0))
  builder.withNatStrategy("none")
  builder.withLocalStoragePath(InMemoryStoragePath)
  builder.withMaxConnections(50)
  builder.withRelayServiceRatio("50:50")
  builder.withClusterId(DefaultClusterId)
  builder.withSubscribeShards(@[DefaultShardId])
  builder.withRelay(relay)
  builder.withLightPush(lightPush)
  builder.withRendezvous(false)
  builder.withCircuitRelayClient(circuitRelayClient)
  builder.withCircuitRelayHop(circuitRelayHop)
  builder.withCircuitRelayLimitDurationSec(limitDurationSec)
  builder.withCircuitRelayLimitDataBytes(limitDataBytes)
  builder.withDcutr(dcutr)
  if forceReachability.isSome():
    builder.withForceReachability(forceReachability.get())
  if mix:
    builder.mixConf.withEnabled(true)
    builder.mixConf.withAllowAllAddresses(mixAllowAll)
  builder.quicConf.withEnabled(false)
  builder.build().valueOr:
    raiseAssert "failed to build test WakuConf: " & error

suite "Mix over circuit relay":
  asyncTest "not reachable node prefers circuit relay self hop and refreshes on drop":
    let relayWaku = (
      await Waku.new(
        testRelayWakuConf(
          relay = true,
          circuitRelayClient = false,
          dcutr = false,
          forceReachability = Opt.some(ForceReachability.Public),
        )
      )
    ).valueOr:
      raiseAssert "relayWaku Waku.new failed: " & error
    let senderWaku = (
      await Waku.new(
        testRelayWakuConf(
          relay = false,
          mix = true,
          mixAllowAll = true,
          circuitRelayClient = true,
          dcutr = false,
          forceReachability = Opt.some(ForceReachability.Private),
        )
      )
    ).valueOr:
      raiseAssert "senderWaku Waku.new failed: " & error

    let s1 = await relayWaku.start()
    let s2 = await senderWaku.start()
    require s1.isOk()
    require s2.isOk()
    defer:
      let e2 = await senderWaku.stop()
      let e1 = await relayWaku.stop()
      check:
        e1.isOk()
        e2.isOk()

    let relayPid = relayWaku.node.switch.peerInfo.peerId
    await senderWaku.node.switch.connect(relayPid, relayWaku.node.switch.peerInfo.addrs)

    # Once reserved, a NotReachable sender picks the circuit-relay route as its Mix self-hop.
    checkUntilTimeout:
      senderWaku.node.wakuMix.selfHop().isSome()
      senderWaku.node.wakuMix.selfHop().get().isCircuitRelayMA()

    # Flipping to Reachable restores the direct address as self-hop; back to NotReachable picks circuit.
    senderWaku.node.setMixReachability(NetworkReachability.Reachable)
    check:
      senderWaku.node.wakuMix.selfHop().isSome()
      not senderWaku.node.wakuMix.selfHop().get().isCircuitRelayMA()

    senderWaku.node.setMixReachability(NetworkReachability.NotReachable)
    check:
      senderWaku.node.wakuMix.selfHop().isSome()
      senderWaku.node.wakuMix.selfHop().get().isCircuitRelayMA()

    # Dropping the relay connection drops the reservation and refreshes the self-hop off the stale relay.
    await senderWaku.node.switch.disconnect(relayPid)
    checkUntilTimeout:
      senderWaku.node.wakuMix.selfHop().isSome()
      not senderWaku.node.wakuMix.selfHop().get().isCircuitRelayMA()

  asyncTest "nat sender receives mix lightpush surb reply over circuit relay":
    let relayWaku = (
      await Waku.new(
        testRelayWakuConf(
          relay = true,
          circuitRelayClient = false,
          dcutr = false,
          forceReachability = Opt.some(ForceReachability.Public),
        )
      )
    ).valueOr:
      raiseAssert "relayWaku Waku.new failed: " & error

    var coreWakus: seq[Waku]
    for i in 0 ..< NumMixCores:
      let core = (
        await Waku.new(
          testRelayWakuConf(
            relay = true,
            lightPush = true,
            mix = true,
            mixAllowAll = true,
            circuitRelayClient = false,
            circuitRelayHop = false,
            dcutr = false,
            forceReachability = Opt.some(ForceReachability.Public),
          )
        )
      ).valueOr:
        raiseAssert "core Waku.new failed: " & error
      coreWakus.add(core)

    # NAT'd edge sender: forces private reachability and disables DCUtR so the
    # SURB reply must traverse the circuit relay hop server.
    let senderWaku = (
      await Waku.new(
        testRelayWakuConf(
          relay = false,
          mix = true,
          mixAllowAll = true,
          circuitRelayClient = true,
          dcutr = false,
          forceReachability = Opt.some(ForceReachability.Private),
        )
      )
    ).valueOr:
      raiseAssert "senderWaku Waku.new failed: " & error

    let startRelay = await relayWaku.start()
    require startRelay.isOk()
    for core in coreWakus:
      let startCore = await core.start()
      require startCore.isOk()
    let startSender = await senderWaku.start()
    require startSender.isOk()
    defer:
      let stopSender = await senderWaku.stop()
      check stopSender.isOk()
      for core in coreWakus:
        let stopCore = await core.stop()
        check stopCore.isOk()
      let stopRelay = await relayWaku.stop()
      check stopRelay.isOk()

    # Subscribe cores to the default shard so Lightpush relay publish succeeds.
    for core in coreWakus:
      proc coreHandler(topic: PubsubTopic, msg: WakuMessage): Future[void] {.async.} =
        discard

      let subRes =
        core.node.subscribe((kind: PubsubSub, topic: DefaultPubsubTopic), coreHandler)
      require subRes.isOk()

    # Populate each core's and the sender's Mix pool with the 4 public cores only.
    # None of the cores know the sender's direct listen address.
    var corePeers: seq[RemotePeerInfo]
    for core in coreWakus:
      let mixKey = core.node.wakuMix.currentMixPubKey().expect("core mix key")
      corePeers.add(
        RemotePeerInfo.init(
          core.node.peerInfo.peerId,
          core.node.peerInfo.addrs,
          mixPubKey = Opt.some(mixKey),
        )
      )
    for i, core in coreWakus:
      for j, peer in corePeers:
        if j != i:
          core.node.peerManager.addTestMixPeer(peer)
    for peer in corePeers:
      senderWaku.node.peerManager.addTestMixPeer(peer)

    # Connect the sender to the hop relay and wait for its circuit self-hop.
    let relayPid = relayWaku.node.switch.peerInfo.peerId
    await senderWaku.node.switch.connect(relayPid, relayWaku.node.switch.peerInfo.addrs)
    checkUntilTimeout:
      senderWaku.node.wakuMix.selfHop().isSome()
      senderWaku.node.wakuMix.selfHop().get().isCircuitRelayMA()

    let exitPeer = corePeers[0]
    let relayConnsBefore = relayConnSuccessCount()
    # A single publish can pick the same core as both forward entry hop and last
    # reply hop (reusing the sender's direct connection). Retry with fresh core
    # connections until a reply hop dials the sender over the circuit relay.
    var observedRelayedReply = false
    for attempt in 0 ..< 16:
      let exitsBefore = mixExitCount()
      let msg = WakuMessage(
        payload: toBytes("mix-over-circuit-relay-" & $attempt),
        contentTopic: "/mix-circuit/1/probe/proto",
        version: 2,
        timestamp: getNowInNanosecondTime(),
      )
      let pubRes = await senderWaku.node.lightpushPublish(
        Opt.some(DefaultPubsubTopic), msg, Opt.some(exitPeer), mixify = true
      )
      check:
        pubRes.isOk()
        mixExitCount() - exitsBefore >= 1.0
      if relayConnSuccessCount() > relayConnsBefore:
        observedRelayedReply = true
        break
      for core in coreWakus:
        let corePid = core.node.switch.peerInfo.peerId
        if senderWaku.node.switch.isConnected(corePid):
          await senderWaku.node.switch.disconnect(corePid)
    check observedRelayedReply

  asyncTest "relayed mix hop is excluded after failed punch and restored on upgrade or ttl":
    let node = newTestWakuNode(
      generateSecp256k1Key(), parseIpAddress("127.0.0.1"), Port(0), quicEnabled = false
    )
    let mixKeys = generateKeyPair().expect("mix key pair")
    let mountRes = await node.mountMix(
      DefaultClusterId,
      mixKeys.privateKey,
      @[],
      allowAllAddresses = true,
      keyRotation = true,
    )
    require mountRes.isOk()
    await node.start()
    let hm = NodeHealthMonitor.new(node)
    let hmRes = hm.startHealthMonitor()
    require hmRes.isOk()
    defer:
      await hm.stopHealthMonitor()
      await node.stop()

    node.wakuMix.relayedHopTtl = 150.milliseconds

    # Add 5 Mix hops (MinMixPoolSize + 1) so excluding one keeps a usable pool.
    var hopIds: seq[PeerId]
    for i in 0 ..< MinMixPoolSize + 1:
      let key = generateSecp256k1Key()
      let pid = PeerId.init(key).tryGet()
      let hopMixKeys = generateKeyPair().expect("mix key pair")
      let maddr =
        MultiAddress.init("/ip4/203.0.113." & $(i + 1) & "/tcp/30303").tryGet()
      node.peerManager.addTestMixPeer(
        RemotePeerInfo.init(pid, @[maddr], mixPubKey = Opt.some(hopMixKeys.publicKey))
      )
      hopIds.add(pid)

    check node.wakuMix.poolSize() == MinMixPoolSize + 1

    # Excluding one hop succeeds when poolSize > MinMixPoolSize and preserves key age.
    let target = hopIds[0]
    let staleBefore = node.wakuMix.nodePool.staleAt(target)
    require staleBefore.isSome()
    let baseTime = Moment.now()
    node.wakuMix.excludeRelayedHop(target, now = baseTime)
    check:
      node.wakuMix.nodePool.get(target).isNone()
      node.wakuMix.poolSize() == MinMixPoolSize
      node.wakuMix.nodePool.staleAt(target) == staleBefore

    # Excluding a second hop is refused so the pool never drops below MinMixPoolSize.
    node.wakuMix.excludeRelayedHop(hopIds[1], now = baseTime)
    check:
      node.wakuMix.nodePool.get(hopIds[1]).isSome()
      node.wakuMix.poolSize() == MinMixPoolSize

    # A direct upgrade restores the excluded hop immediately without resetting staleAt.
    node.wakuMix.restoreRelayedHop(target)
    check:
      node.wakuMix.nodePool.get(target).isSome()
      node.wakuMix.poolSize() == MinMixPoolSize + 1
      node.wakuMix.nodePool.staleAt(target) == staleBefore

    # Health monitor wakes on schedule to prune the cooldown and restore the hop.
    node.wakuMix.excludeRelayedHop(target)
    check node.wakuMix.nodePool.get(target).isNone()
    checkUntilTimeout:
      node.wakuMix.nodePool.get(target).isSome()
      node.wakuMix.poolSize() == MinMixPoolSize + 1
      node.wakuMix.nextRelayedHopRestore().isNone()
      node.wakuMix.nodePool.staleAt(target) == staleBefore
