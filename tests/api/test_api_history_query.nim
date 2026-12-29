{.used.}

import std/[algorithm, sequtils, sets, strutils]
import chronos, results, stew/byteutils, testutils/unittests, brokers/broker_context
import
  logos_delivery,
  logos_delivery/messaging/messaging_client_lifecycle,
  logos_delivery/messaging/api/history_query {.all.},
  logos_delivery/waku/
    [waku_core, waku_node, node/peer_manager, waku_archive/driver, api/publish],
  logos_delivery/waku/waku_store/client,
  ../testlib/[testasync, wakucore, wakunode, wakunodeconf],
  ../waku_archive/archive_utils

const
  HistoryTopic = ContentTopic("/test/1/history-query/proto")
  OtherTopic = ContentTopic("/test/1/history-other/proto")
  OneHour = chronos.hours(1).nanos
  OneDay = chronos.days(1).nanos
  BaseTime = Timestamp(1_700_000_000_000_000_000'i64)

type
  TestStore = object
    node: WakuNode
    driver: ArchiveDriver
    peer: RemotePeerInfo

  HistoryTestEnv = ref object
    store: TestStore
    client: LogosDelivery
    pubsubTopic: PubsubTopic

  FailoverEnv = ref object
    badStore: TestStore
    goodStore: TestStore
    client: LogosDelivery
    goodHash: WakuMessageHash
    badHits: int

proc startTestStore(shard: uint16): Future[TestStore] {.async.} =
  var node: WakuNode
  var driver: ArchiveDriver
  lockNewGlobalBrokerContext:
    node = newTestWakuNode(generateSecp256k1Key(), quicEnabled = false)
    driver = newSqliteArchiveDriver()
    node.mountArchive(driver).expect("mountArchive")
    node.mountMetadata(TestClusterId, @[shard]).expect("mountMetadata")
    await node.mountStore()
    await node.start()
  return TestStore(node: node, driver: driver, peer: node.peerInfo.toRemotePeerInfo())

proc stopTestStore(store: TestStore) {.async.} =
  await store.node.stop()
  let closeDriver = await store.driver.close()
  check closeDriver.isOk()

proc startEdgeClient(
    numShards: uint16 = 2'u16, extraShards: seq[uint16] = @[]
): Future[LogosDelivery] {.async.} =
  var conf = defaultTestNodeConf(LogosDeliveryMode.Edge, numShards)
  conf.kernel.quicSupport = false
  conf.kernel.extraListenShards = extraShards
  var client: LogosDelivery
  lockNewGlobalBrokerContext:
    client = (await LogosDelivery.new(conf)).expect("LogosDelivery.new")
  (await client.start()).expect("LogosDelivery.start")
  return client

proc connectStorePeer(
    client: LogosDelivery, store: TestStore, shard: uint16
) {.async.} =
  client.waku.node.peerManager.addPeer(store.peer)
  await client.waku.node.connectToNodes(@[store.peer])
  let peerStore = client.waku.node.peerManager.switch.peerStore
  checkUntilTimeout:
    WakuStoreCodec in peerStore[ProtoBook][store.peer.peerId] and
      peerStore.getPeer(store.peer.peerId).supportsShard(TestClusterId, shard)

proc findTopicForShard(
    client: LogosDelivery, prefix: string, shardId: uint16
): ContentTopic =
  let want = RelayShard(clusterId: TestClusterId, shardId: shardId).toPubsubTopic()
  for i in 0 ..< 64:
    let candidate = ContentTopic("/" & prefix & "-" & $i & "/1/chat/proto")
    if client.waku.resolvePubsubTopic(candidate).valueOr("") == want:
      return candidate
  doAssert false, "no content topic resolved to shard " & $shardId

proc putStoreMsg(
    driver: ArchiveDriver,
    shard: PubsubTopic,
    payload: string,
    ts: Timestamp,
    topic: ContentTopic = HistoryTopic,
): Future[WakuMessageHash] {.async.} =
  let msg = fakeWakuMessage(payload = payload.toBytes(), contentTopic = topic, ts = ts)
  let msgHash = computeMessageHash(shard, msg)
  let inserted = (await driver.put(msgHash, shard, msg)).expect("put archived message")
  check inserted
  return msgHash

proc setupFailoverEnv(): Future[FailoverEnv] {.async.} =
  let badStore = await startTestStore(0'u16)
  let goodStore = await startTestStore(0'u16)
  let shard0 = RelayShard(clusterId: TestClusterId, shardId: 0'u16).toPubsubTopic()
  let goodHash =
    await putStoreMsg(goodStore.driver, shard0, "authentic", BaseTime + 100)
  # This row has its own hash, and it is no answer to a query for `HistoryTopic`.
  # It is also no answer to a lookup of the hash of the authentic message.
  let spoofedMsg = fakeWakuMessage(
    payload = "spoofed".toBytes(), contentTopic = OtherTopic, ts = BaseTime + 100
  )
  let spoofedHash = computeMessageHash(shard0, spoofedMsg)
  let env = FailoverEnv(badStore: badStore, goodStore: goodStore, goodHash: goodHash)
  badStore.node.wakuStore.requestHandler = proc(
      req: StoreQueryRequest
  ): Future[StoreQueryResult] {.async, gcsafe.} =
    inc env.badHits
    return ok(
      StoreQueryResponse(
        messages: @[
          WakuMessageKeyValue(
            messageHash: spoofedHash,
            message: Opt.some(spoofedMsg),
            pubsubTopic: Opt.some(shard0),
          )
        ]
      )
    )
  env.client = await startEdgeClient(2'u16)
  # Connect only badStore first so rankStorePeers tries it before failing over.
  env.client.waku.node.peerManager.addPeer(goodStore.peer)
  await env.client.connectStorePeer(badStore, 0'u16)
  return env

proc teardown(env: FailoverEnv) {.async.} =
  let closeClient = await env.client.close()
  check closeClient.isOk()
  await env.goodStore.stopTestStore()
  await env.badStore.stopTestStore()

proc setupHistoryEnv(
    mode = LogosDeliveryMode.Core, numShards: uint16 = 1'u16
): Future[HistoryTestEnv] {.async.} =
  let store = await startTestStore(0'u16)
  var conf = defaultTestNodeConf(mode, numShards)
  conf.kernel.quicSupport = false
  conf.kernel.storenode = $store.peer.addrs[0] & "/p2p/" & $store.peer.peerId

  var client: LogosDelivery
  lockNewGlobalBrokerContext:
    client = (await LogosDelivery.new(conf)).expect("LogosDelivery.new")
  (await client.start()).expect("LogosDelivery.start")

  let pubsubTopic = client.waku.resolvePubsubTopic(HistoryTopic).expect("resolve shard")
  return HistoryTestEnv(store: store, client: client, pubsubTopic: pubsubTopic)

proc teardown(env: HistoryTestEnv) {.async.} =
  let closeClient = await env.client.close()
  check closeClient.isOk()
  await env.store.stopTestStore()

proc putArchived(
    env: HistoryTestEnv,
    payload: string,
    ts: Timestamp,
    topic: ContentTopic = HistoryTopic,
): Future[WakuMessageHash] {.async.} =
  return await putStoreMsg(env.store.driver, env.pubsubTopic, payload, ts, topic)

proc makeKv(
    shard: PubsubTopic,
    payload: string,
    ts: Timestamp,
    topic: ContentTopic = HistoryTopic,
): WakuMessageKeyValue =
  let msg = fakeWakuMessage(payload = payload.toBytes(), contentTopic = topic, ts = ts)
  return WakuMessageKeyValue(
    messageHash: computeMessageHash(shard, msg),
    message: Opt.some(msg),
    pubsubTopic: Opt.some(shard),
  )

suite "Messaging API queryHistory":
  test "validateHistoryQuery checks topic UTF-8 bounds and cursor":
    let validRange = TimeRange(startTime: BaseTime, endTime: BaseTime + OneHour)
    let noCursor = Opt.none(HistoryCursor)
    var validHash: WakuMessageHash
    validHash[0] = 1'u8

    check:
      validateHistoryQuery(HistoryTopic, validRange, noCursor).isOk()
      validateHistoryQuery(
        HistoryTopic, TimeRange(startTime: 0, endTime: MaxHistoryQueryRange), noCursor
      )
        .isOk()
      validateHistoryQuery(
        HistoryTopic,
        TimeRange(startTime: Timestamp.high - 10, endTime: Timestamp.high),
        noCursor,
      )
        .isOk()
      validateHistoryQuery(
        HistoryTopic,
        validRange,
        Opt.some(HistoryCursor(timestamp: Timestamp(0), messageHash: validHash)),
      )
        .isOk()
      validateHistoryQuery(
        HistoryTopic,
        validRange,
        Opt.some(HistoryCursor(timestamp: BaseTime, messageHash: validHash)),
      )
        .isOk()

    for (topic, tr, cur, want) in [
      (ContentTopic(""), validRange, noCursor, "contentTopic must not be empty"),
      (
        ContentTopic("/app/1/\xFF/proto"),
        validRange,
        noCursor,
        "contentTopic is not valid UTF-8",
      ),
      (
        HistoryTopic,
        TimeRange(startTime: -1, endTime: OneHour),
        noCursor,
        "startTime must not be negative",
      ),
      (
        HistoryTopic,
        TimeRange(startTime: BaseTime, endTime: BaseTime),
        noCursor,
        "endTime must be after startTime",
      ),
      (
        HistoryTopic,
        TimeRange(startTime: BaseTime, endTime: BaseTime - 1),
        noCursor,
        "endTime must be after startTime",
      ),
      (
        HistoryTopic,
        TimeRange(startTime: BaseTime, endTime: BaseTime + MaxHistoryQueryRange + 1),
        noCursor,
        "time range exceeds",
      ),
      (
        HistoryTopic,
        validRange,
        Opt.some(HistoryCursor(timestamp: -1, messageHash: validHash)),
        "cursor timestamp must not be negative",
      ),
      (
        HistoryTopic,
        validRange,
        Opt.some(HistoryCursor(timestamp: BaseTime, messageHash: EmptyWakuMessageHash)),
        "cursor messageHash must not be empty",
      ),
    ]:
      check want in validateHistoryQuery(topic, tr, cur).errorOr("")

  asyncTest "pages oldest first across 20 messages same timestamp startTime 0 and no live events":
    let env = await setupHistoryEnv()
    defer:
      await env.teardown()

    var liveEvents = 0
    let onLive = proc(event: MessageReceivedEvent) {.async: (raises: []).} =
      inc liveEvents
    let listener = MessageReceivedEvent.listen(env.client.waku.brokerCtx, onLive).expect(
        "listen MessageReceivedEvent"
      )
    defer:
      await MessageReceivedEvent.dropListener(env.client.waku.brokerCtx, listener)

    # Zero-timestamp message verifies startTime = 0 works without skipping.
    let h0 = await env.putArchived("m0", Timestamp(0))
    let pZero = (
      await env.client.messagingClient.queryHistory(
        HistoryTopic, TimeRange(startTime: Timestamp(0), endTime: Timestamp(100))
      )
    ).expect("queryHistory at startTime 0")
    check:
      pZero.messages.mapIt(it.messageHash) == @[h0]
      pZero.cursor.isNone()

    # 22 messages including a same-timestamp pair, plus another topic and endTime.
    var expected: seq[tuple[ts: Timestamp, msgHash: WakuMessageHash]]
    for i in 0 ..< 22:
      let ts =
        if i == 1:
          BaseTime + 100 # ties with i == 0
        else:
          BaseTime + 100 + Timestamp(i * 10)
      let h = await env.putArchived("msg-" & $i, ts)
      expected.add((ts, h))
    expected.sort do(a, b: tuple[ts: Timestamp, msgHash: WakuMessageHash]) -> int:
      cmpStoreOrder(a.ts, a.msgHash, b.ts, b.msgHash)

    let _ = await env.putArchived("other", BaseTime + 150, OtherTopic)
    let _ = await env.putArchived("exclusive-end", BaseTime + OneHour)

    let tr = TimeRange(startTime: BaseTime, endTime: BaseTime + OneHour)
    let page1 =
      (await env.client.messagingClient.queryHistory(HistoryTopic, tr)).expect("page1")
    check:
      page1.messages.len == int(HistoryPageSize)
      page1.cursor.isSome()
      page1.messages.mapIt(it.messageHash) ==
        expected[0 ..< int(HistoryPageSize)].mapIt(it.msgHash)

    let page2 = (
      await env.client.messagingClient.queryHistory(HistoryTopic, tr, page1.cursor)
    ).expect("page2")
    check:
      page2.messages.mapIt(it.messageHash) ==
        expected[int(HistoryPageSize) .. ^1].mapIt(it.msgHash)
      page2.cursor.isNone()
      liveEvents == 0

    # Cursor at endTime returns empty; cursor before startTime resumes at startTime.
    let atEnd = (
      await env.client.messagingClient.queryHistory(
        HistoryTopic,
        tr,
        Opt.some(HistoryCursor(timestamp: tr.endTime, messageHash: expected[0].msgHash)),
      )
    ).expect("cursor at end")
    let beforeStart = (
      await env.client.messagingClient.queryHistory(
        HistoryTopic,
        tr,
        Opt.some(
          HistoryCursor(timestamp: BaseTime - 1, messageHash: expected[0].msgHash)
        ),
      )
    ).expect("cursor before start")
    check:
      atEnd.messages.len == 0
      atEnd.cursor.isNone()
      beforeStart.messages.mapIt(it.messageHash) == page1.messages.mapIt(it.messageHash)

    # Multi-day pagination across 24h windows (exact 20-row window + cross-window page).
    const MultiDayTopic = ContentTopic("/test/1/history-query/multiday")
    var mdHashes: seq[WakuMessageHash]
    for i in 0 ..< int(HistoryPageSize):
      mdHashes.add(
        await env.putArchived("d0-" & $i, BaseTime + 100 + Timestamp(i), MultiDayTopic)
      )
    for i in 0 ..< 5:
      mdHashes.add(
        await env.putArchived(
          "d1-" & $i, BaseTime + OneDay + 100 + Timestamp(i), MultiDayTopic
        )
      )
    for i in 0 ..< 18:
      mdHashes.add(
        await env.putArchived(
          "d20-" & $i, BaseTime + 20 * OneDay + 100 + Timestamp(i), MultiDayTopic
        )
      )
    let _ = await env.putArchived("d21", BaseTime + 21 * OneDay, MultiDayTopic)

    let mdRange = TimeRange(startTime: BaseTime, endTime: BaseTime + 21 * OneDay)
    let md1 = (await env.client.messagingClient.queryHistory(MultiDayTopic, mdRange)).expect(
      "md1"
    )
    let md2 = (
      await env.client.messagingClient.queryHistory(MultiDayTopic, mdRange, md1.cursor)
    ).expect("md2")
    let md3 = (
      await env.client.messagingClient.queryHistory(MultiDayTopic, mdRange, md2.cursor)
    ).expect("md3")
    check:
      md1.messages.mapIt(it.messageHash) == mdHashes[0 ..< 20]
      md1.cursor.isSome()
      md2.messages.mapIt(it.messageHash) == mdHashes[20 ..< 40]
      md2.cursor.isSome()
      md3.messages.mapIt(it.messageHash) == mdHashes[40 .. ^1]
      md3.cursor.isNone()

    # >20 messages at one identical timestamp + 19-row tie burst after a cursor.
    const SameTsTopic = ContentTopic("/test/1/history-query/samets")
    var sameTsHashes: seq[WakuMessageHash]
    for i in 0 ..< 23:
      sameTsHashes.add(await env.putArchived("tie-" & $i, BaseTime + 500, SameTsTopic))
    sameTsHashes.sort do(a, b: WakuMessageHash) -> int:
      cmp(a, b)
    let st1 =
      (await env.client.messagingClient.queryHistory(SameTsTopic, tr)).expect("st1")
    let st2 = (
      await env.client.messagingClient.queryHistory(SameTsTopic, tr, st1.cursor)
    ).expect("st2")
    check:
      st1.messages.mapIt(it.messageHash) == sameTsHashes[0 ..< 20]
      st2.messages.mapIt(it.messageHash) == sameTsHashes[20 .. ^1]
      st2.cursor.isNone()

    const BurstTopic = ContentTopic("/test/1/history-query/burst")
    for i in 0 ..< 18:
      let _ =
        await env.putArchived("b-pre-" & $i, BaseTime + 10 + Timestamp(i), BurstTopic)
    for i in 0 ..< 2:
      let _ = await env.putArchived("b-t0-" & $i, BaseTime + 100, BurstTopic)
    var burstT1: seq[WakuMessageHash]
    for i in 0 ..< 19:
      burstT1.add(await env.putArchived("b-t1-" & $i, BaseTime + 101, BurstTopic))
    burstT1.sort do(a, b: WakuMessageHash) -> int:
      cmp(a, b)
    let burstLast = await env.putArchived("b-t2", BaseTime + 102, BurstTopic)
    let bp1 =
      (await env.client.messagingClient.queryHistory(BurstTopic, tr)).expect("bp1")
    let bp2 = (
      await env.client.messagingClient.queryHistory(BurstTopic, tr, bp1.cursor)
    ).expect("bp2")
    check:
      bp1.messages.len == 20
      bp2.messages.mapIt(it.messageHash) == burstT1 & @[burstLast]
      bp2.cursor.isNone()

  asyncTest "resumes statelessly when failover Store peer lacks cursor row":
    let storeA = await startTestStore(0'u16)
    let storeB = await startTestStore(0'u16)
    defer:
      await storeB.stopTestStore()
      await storeA.stopTestStore()

    let shard0 = RelayShard(clusterId: TestClusterId, shardId: 0'u16).toPubsubTopic()
    var hashes: seq[WakuMessageHash]
    for i in 0 ..< 41:
      let ts = BaseTime + 100 + Timestamp(i * 10)
      let h = await putStoreMsg(storeA.driver, shard0, "a-" & $i, ts)
      hashes.add(h)
      if i >= int(HistoryPageSize):
        # Store B holds 21 rows after page 1's cursor row, omitting the cursor row.
        let _ = await putStoreMsg(storeB.driver, shard0, "a-" & $i, ts)

    let client = await startEdgeClient(1'u16)
    defer:
      let closeClient = await client.close()
      check closeClient.isOk()
    await client.connectStorePeer(storeA, 0'u16)

    let tr = TimeRange(startTime: BaseTime, endTime: BaseTime + OneHour)
    let p1 = (await client.messagingClient.queryHistory(HistoryTopic, tr)).expect("p1")
    check:
      p1.messages.mapIt(it.messageHash) == hashes[0 ..< int(HistoryPageSize)]
      p1.cursor.isSome()

    # Stop storeA and connect storeB (21 rows left, cursor row absent).
    await storeA.node.stop()
    checkUntilTimeout:
      not client.waku.node.switch.isConnected(storeA.peer.peerId)
    await client.connectStorePeer(storeB, 0'u16)

    let p2 = (await client.messagingClient.queryHistory(HistoryTopic, tr, p1.cursor)).expect(
      "p2 failover"
    )
    check:
      p2.messages.mapIt(it.messageHash) ==
        hashes[int(HistoryPageSize) ..< 2 * int(HistoryPageSize)]
      p2.cursor.isSome()

    let p3 = (await client.messagingClient.queryHistory(HistoryTopic, tr, p2.cursor)).expect(
      "p3 tail"
    )
    check:
      p3.messages.mapIt(it.messageHash) == @[hashes[^1]]
      p3.cursor.isNone()

    # Dropping a tail row on decode escalates the follow-up scan limit cleanly.
    var shortCalls = 0
    var followLimit = Opt.none(uint64)
    let row0 = makeKv(shard0, "s0", BaseTime + 10)
    let rowDropped = makeKv(shard0, "s1-dropped", BaseTime + 20)
    let row2 = makeKv(shard0, "s2", BaseTime + 30)
    storeB.node.wakuStore.requestHandler = proc(
        req: StoreQueryRequest
    ): Future[StoreQueryResult] {.async, gcsafe.} =
      inc shortCalls
      if shortCalls == 1:
        return ok(
          StoreQueryResponse(
            messages: @[row0], paginationCursor: Opt.some(rowDropped.messageHash)
          )
        )
      followLimit = req.paginationLimit
      return ok(StoreQueryResponse(messages: @[row0, row2]))
    let shortPage =
      (await client.messagingClient.queryHistory(HistoryTopic, tr)).expect("short page")
    check:
      shortPage.messages.mapIt(it.messageHash) == @[row0.messageHash, row2.messageHash]
      shortCalls == 2
      followLimit == Opt.some(MaxPageSize)

  asyncTest "merges extraListenShards and caps stateless scan pages":
    let store0 = await startTestStore(0'u16)
    let store1 = await startTestStore(1'u16)
    defer:
      await store1.stopTestStore()
      await store0.stopTestStore()

    let client = await startEdgeClient(2'u16, extraShards = @[1'u16])
    defer:
      let closeClient = await client.close()
      check closeClient.isOk()

    let topic = client.findTopicForShard("merge", 0'u16)
    let shard0 = RelayShard(clusterId: TestClusterId, shardId: 0'u16).toPubsubTopic()
    let shard1 = RelayShard(clusterId: TestClusterId, shardId: 1'u16).toPubsubTopic()

    var expected: seq[WakuMessageHash]
    for i in 0 ..< 24:
      let ts = BaseTime + 100 + Timestamp(i * 10)
      let driver = if (i mod 2) == 0: store0.driver else: store1.driver
      let shard = if (i mod 2) == 0: shard0 else: shard1
      expected.add(await putStoreMsg(driver, shard, "m-" & $i, ts, topic))

    await client.connectStorePeer(store0, 0'u16)
    await client.connectStorePeer(store1, 1'u16)

    let tr = TimeRange(startTime: BaseTime, endTime: BaseTime + OneHour)
    let p1 = (await client.messagingClient.queryHistory(topic, tr)).expect("p1")
    check:
      p1.messages.mapIt(it.messageHash) == expected[0 ..< int(HistoryPageSize)]
      p1.cursor.isSome()

    let p2 =
      (await client.messagingClient.queryHistory(topic, tr, p1.cursor)).expect("p2")
    check:
      p2.messages.mapIt(it.messageHash) == expected[int(HistoryPageSize) .. ^1]
      p2.cursor.isNone()

    # Cap stateless scans when a peer returns only rows <= activeCursor at scanStart.
    var capRows: seq[WakuMessageKeyValue]
    for i in 0 ..< MaxStatelessScanPagesPerWindow:
      capRows.add(makeKv(shard0, "tie-" & $i, BaseTime + 50, topic))
    capRows.sort do(a, b: WakuMessageKeyValue) -> int:
      cmp(a.messageHash, b.messageHash)
    var highHash: WakuMessageHash
    for b in highHash.mitems():
      b = 0xFF'u8
    check cmp(capRows[^1].messageHash, highHash) < 0

    var capCalls = 0
    var allFollowupsPaged = true
    store0.node.wakuStore.requestHandler = proc(
        req: StoreQueryRequest
    ): Future[StoreQueryResult] {.async, gcsafe.} =
      if capCalls > 0 and req.paginationCursor.isNone():
        allFollowupsPaged = false
      let idx = min(capCalls, capRows.high)
      inc capCalls
      let kv = capRows[idx]
      return ok(
        StoreQueryResponse(messages: @[kv], paginationCursor: Opt.some(kv.messageHash))
      )
    let capErr = (
      await client.messagingClient.queryHistory(
        topic,
        tr,
        Opt.some(HistoryCursor(timestamp: BaseTime + 50, messageHash: highHash)),
      )
    ).errorOr("")
    check:
      "stateless scan page limit" in capErr
      capCalls == MaxStatelessScanPagesPerWindow
      allFollowupsPaged

  asyncTest "fails over from a Store peer that answers with another topic and fails closed on wrong shard":
    let env = await setupFailoverEnv()
    defer:
      await env.teardown()

    let tr = TimeRange(startTime: BaseTime, endTime: BaseTime + OneHour)
    let res = (await env.client.messagingClient.queryHistory(HistoryTopic, tr)).expect(
      "failover"
    )
    check:
      env.badHits == 1
      res.messages.mapIt(it.messageHash) == @[env.goodHash]

    await env.client.connectStorePeer(env.goodStore, 0'u16)
    let shard1Topic = env.client.findTopicForShard("shard1", 1'u16)
    let hitsBefore = env.badHits
    let wrongShardErr =
      (await env.client.messagingClient.queryHistory(shard1Topic, tr)).errorOr("")
    check:
      "no store peer available for shard" in wrongShardErr
      env.badHits == hitsBefore

  asyncTest "gives no failure to a Store peer that does not have the cursor row of another peer":
    let env = await setupFailoverEnv()
    defer:
      await env.teardown()

    let shard0 = RelayShard(clusterId: TestClusterId, shardId: 0'u16).toPubsubTopic()
    # Only the bad store peer has this row, and the scan uses it as its cursor.
    let made = makeKv(shard0, "made up", BaseTime)
    env.badStore.node.wakuStore.requestHandler = proc(
        req: StoreQueryRequest
    ): Future[StoreQueryResult] {.async, gcsafe.} =
      inc env.badHits
      if req.paginationCursor.isNone():
        return ok(
          StoreQueryResponse(
            messages: @[made], paginationCursor: Opt.some(made.messageHash)
          )
        )
      # The good store peer gets the query with the cursor.
      return err(StoreError(kind: ErrorCode.SERVICE_UNAVAILABLE))

    let res = await env.client.messagingClient.queryHistory(
      HistoryTopic, TimeRange(startTime: BaseTime, endTime: BaseTime + OneHour)
    )
    check:
      "cursor not found" in res.errorOr("")
      env.badHits == 2
      env.client.waku.node.wakuStoreClient.backoffOf(env.goodStore.peer.peerId) ==
        ZeroDuration

  asyncTest "refuses a page with a row before its cursor":
    let env = await setupHistoryEnv()
    defer:
      await env.teardown()

    var low = makeKv(env.pubsubTopic, "t1", BaseTime)
    var high = makeKv(env.pubsubTopic, "t2", BaseTime)
    if cmp(low.messageHash, high.messageHash) > 0:
      swap(low, high)
    var calls = 0
    env.store.node.wakuStore.requestHandler = proc(
        req: StoreQueryRequest
    ): Future[StoreQueryResult] {.async, gcsafe.} =
      inc calls
      if calls == 1:
        return ok(
          StoreQueryResponse(
            messages: @[high], paginationCursor: Opt.some(high.messageHash)
          )
        )
      return ok(StoreQueryResponse(messages: @[low]))

    let res = await env.client.messagingClient.queryHistory(
      HistoryTopic, TimeRange(startTime: BaseTime, endTime: BaseTime + OneHour)
    )
    check:
      calls == 2
      "store row not past cursor" in res.errorOr("")
      # The cursor row can come from another store peer, so this is no failure.
      env.client.waku.node.wakuStoreClient.backoffOf(env.store.peer.peerId) ==
        ZeroDuration

  asyncTest "leaves out the rows whose hash is not the hash of their message":
    let env = await setupHistoryEnv()
    defer:
      await env.teardown()

    proc changedKv(payload: string, ts: Timestamp): WakuMessageKeyValue =
      ## The row of a store node that changed the message after it made the hash.
      var kv = makeKv(env.pubsubTopic, payload, ts)
      kv.message = Opt.some(
        fakeWakuMessage(
          payload = ("changed " & payload).toBytes(),
          contentTopic = HistoryTopic,
          ts = ts,
        )
      )
      return kv

    let changed1 = changedKv("c1", BaseTime + 10)
    let changed2 = changedKv("c2", BaseTime + 20)
    let good = makeKv(env.pubsubTopic, "good", BaseTime + 30)
    var requests: seq[StoreQueryRequest]
    env.store.node.wakuStore.requestHandler = proc(
        req: StoreQueryRequest
    ): Future[StoreQueryResult] {.async, gcsafe.} =
      requests.add(req)
      if requests.len == 1:
        # This page has only changed rows, and it says that more rows follow.
        return ok(
          StoreQueryResponse(
            messages: @[changed1, changed2],
            paginationCursor: Opt.some(changed2.messageHash),
          )
        )
      return ok(StoreQueryResponse(messages: @[changed2, good]))

    let res = await env.client.messagingClient.queryHistory(
      HistoryTopic, TimeRange(startTime: BaseTime, endTime: BaseTime + OneHour)
    )
    check:
      res.isOk()
      requests.len == 2
      env.client.waku.node.wakuStoreClient.backoffOf(env.store.peer.peerId) ==
        ZeroDuration
    if res.isOk() and requests.len == 2:
      check:
        res.get().messages.mapIt(it.messageHash) == @[good.messageHash]
        res.get().cursor.isNone()
        # The scan steps with the last changed row.
        requests[1].startTime == Opt.some(BaseTime + 20)

  asyncTest "leaves out the rows at the end time that an older Store node gives":
    let env = await setupHistoryEnv()
    defer:
      await env.teardown()

    let endTime = BaseTime + OneHour
    let inRange = makeKv(env.pubsubTopic, "in", BaseTime + 10)
    let atEnd = makeKv(env.pubsubTopic, "end", endTime)
    var calls = 0
    env.store.node.wakuStore.requestHandler = proc(
        req: StoreQueryRequest
    ): Future[StoreQueryResult] {.async, gcsafe.} =
      inc calls
      return ok(
        StoreQueryResponse(
          messages: @[inRange, atEnd], paginationCursor: Opt.some(atEnd.messageHash)
        )
      )

    let res = await env.client.messagingClient.queryHistory(
      HistoryTopic, TimeRange(startTime: BaseTime, endTime: endTime)
    )
    check:
      res.isOk()
      calls == 1
    if res.isOk():
      check:
        res.get().messages.mapIt(it.messageHash) == @[inRange.messageHash]
        res.get().cursor.isNone()

  asyncTest "stop then start cancels blocked query without leaking CancelledError":
    let env = await setupHistoryEnv()
    defer:
      await env.teardown()

    let entered = newAsyncEvent()
    let release = newAsyncEvent()
    env.store.node.wakuStore.requestHandler = proc(
        req: StoreQueryRequest
    ): Future[StoreQueryResult] {.async, gcsafe.} =
      entered.fire()
      await release.wait()
      return ok(StoreQueryResponse())
    defer:
      release.fire()

    let tr = TimeRange(startTime: BaseTime, endTime: BaseTime + OneHour)

    # External cancel propagates CancelledError while node stays started.
    let extFut = env.client.messagingClient.queryHistory(HistoryTopic, tr)
    let extReached = await entered.wait().withTimeout(chronos.seconds(5))
    check extReached
    if not extReached:
      return
    await extFut.cancelAndWait()
    check extFut.cancelled()

    # Stopping actively cancels the blocked RPC before release fires.
    entered.clear()
    let stopFut = env.client.messagingClient.queryHistory(HistoryTopic, tr)
    let stopReached = await entered.wait().withTimeout(chronos.seconds(5))
    check stopReached
    if not stopReached:
      return
    let staleEpoch = env.client.messagingClient.historyStopEpoch
    await env.client.messagingClient.stop()
    let stopSettled = await stopFut.join().withTimeout(chronos.seconds(2))
    check stopSettled
    if not stopSettled:
      return
    check "node is not started" in stopFut.read().errorOr("")

    # Stale stopEpoch is rejected after restart even with started == true.
    release.fire()
    env.client.messagingClient.start().expect("restart messagingClient")
    var staleHits = 0
    env.store.node.wakuStore.requestHandler = proc(
        req: StoreQueryRequest
    ): Future[StoreQueryResult] {.async, gcsafe.} =
      inc staleHits
      return ok(StoreQueryResponse())
    let abaErr = (
      await env.client.messagingClient.runTrackedStoreQuery(
        StoreQueryRequest(includeData: true), staleEpoch, @[env.pubsubTopic]
      )
    ).errorOr("")
    check:
      "node is not started" in abaErr
      staleHits == 0

    # Queries after restart succeed cleanly.
    let afterRestart = (await env.client.messagingClient.queryHistory(HistoryTopic, tr)).expect(
      "after restart"
    )
    check afterRestart.messages.len == 0

suite "Messaging API queryMessage":
  test "validateQueryMessageHashes checks bounds UTF-8 empty hashes and dedup":
    var h1, h2: WakuMessageHash
    h1[0] = 1'u8
    h2[0] = 2'u8

    var tooMany = newSeq[WakuMessageHash](MaxQueryMessageHashes + 1)
    for i in 0 ..< tooMany.len:
      tooMany[i][0] = uint8((i mod 255) + 1)
      tooMany[i][1] = uint8(i div 255)

    let dedupRes =
      validateQueryMessageHashes(@[h1, h2, h1], Opt.none(ContentTopic)).expect("dedup")
    check:
      dedupRes.unique == @[h1, h2]
      dedupRes.requested == [h1, h2].toHashSet()
      validateQueryMessageHashes(
        tooMany[0 ..< MaxQueryMessageHashes], Opt.none(ContentTopic)
      )
        .isOk()
      "empty" in
        validateQueryMessageHashes(newSeq[WakuMessageHash](), Opt.none(ContentTopic))
        .errorOr("")
      "exceeds" in
        validateQueryMessageHashes(tooMany, Opt.none(ContentTopic)).errorOr("")
      "empty" in
        validateQueryMessageHashes(@[h1, EmptyWakuMessageHash], Opt.none(ContentTopic))
        .errorOr("")
      "contentTopic" in
        validateQueryMessageHashes(@[h1], Opt.some(ContentTopic(""))).errorOr("")
      "UTF-8" in
        validateQueryMessageHashes(@[h1], Opt.some(ContentTopic("\xFF\xFE"))).errorOr(
          ""
        )

  asyncTest "fetches single and batch messages by hash without live events":
    let env = await setupHistoryEnv()
    defer:
      await env.teardown()

    var emitted = 0
    let onLive = proc(event: MessageReceivedEvent) {.async: (raises: []).} =
      inc emitted
    let listener = MessageReceivedEvent.listen(env.client.waku.brokerCtx, onLive).expect(
        "listen MessageReceivedEvent"
      )
    defer:
      await MessageReceivedEvent.dropListener(env.client.waku.brokerCtx, listener)

    let h0 = await env.putArchived("hash-msg-0", BaseTime + 1_000)
    let h1 = await env.putArchived("hash-msg-1", BaseTime + 2_000)
    var missingHash: WakuMessageHash
    missingHash[0] = 0xAB'u8

    let foundNoTopic = (await env.client.messagingClient.queryMessage(h0)).expect(
      "queryMessage no topic"
    )
    let foundWithTopic = (
      await env.client.messagingClient.queryMessage(h0, Opt.some(HistoryTopic))
    ).expect("queryMessage with topic")
    let missingRes = (
      await env.client.messagingClient.queryMessage(missingHash, Opt.some(HistoryTopic))
    ).expect("queryMessage missing")
    let batchRes = (
      await env.client.messagingClient.queryMessages(
        @[h0, missingHash, h1, h0], Opt.some(HistoryTopic)
      )
    ).expect("queryMessages batch")
    let emptyHashErr =
      (await env.client.messagingClient.queryMessage(EmptyWakuMessageHash)).errorOr("")
    let badTopic = await env.client.messagingClient.queryMessage(
      h0, Opt.some(ContentTopic("not-a-topic"))
    )

    check:
      foundNoTopic.isSome()
      foundWithTopic.isSome()
      missingRes.isNone()
      batchRes.mapIt((it.messageHash, string.fromBytes(it.message.payload))).toHashSet() ==
        [(h0, "hash-msg-0"), (h1, "hash-msg-1")].toHashSet()
      "must not be empty" in emptyHashErr
      badTopic.isErr()
      emitted == 0
    if foundNoTopic.isSome():
      check string.fromBytes(foundNoTopic.get().payload) == "hash-msg-0"
    if foundWithTopic.isSome():
      check string.fromBytes(foundWithTopic.get().payload) == "hash-msg-0"

    (await env.client.stop()).expect("stop")
    let stoppedInvalidErr =
      (await env.client.messagingClient.queryMessage(EmptyWakuMessageHash)).errorOr("")
    check "node is not started" in stoppedInvalidErr

  asyncTest "routes queryMessage by shard and searches extraListenShards":
    let store0 = await startTestStore(0'u16)
    defer:
      await store0.stopTestStore()
    let store1 = await startTestStore(1'u16)
    defer:
      await store1.stopTestStore()

    var shard0Queries = 0
    var shard1Queries = 0
    var lastShard0Limit = Opt.none(uint64)
    var lastShard1Limit = Opt.none(uint64)
    var lastShard1Hashes: seq[WakuMessageHash]
    let orig0 = store0.node.wakuStore.requestHandler
    store0.node.wakuStore.requestHandler = proc(
        req: StoreQueryRequest
    ): Future[StoreQueryResult] {.async, gcsafe.} =
      inc shard0Queries
      lastShard0Limit = req.paginationLimit
      return await orig0(req)
    let orig1 = store1.node.wakuStore.requestHandler
    store1.node.wakuStore.requestHandler = proc(
        req: StoreQueryRequest
    ): Future[StoreQueryResult] {.async, gcsafe.} =
      inc shard1Queries
      lastShard1Limit = req.paginationLimit
      lastShard1Hashes = req.messageHashes
      return await orig1(req)

    let client = await startEdgeClient(2'u16, @[0'u16, 1'u16])
    defer:
      let closeClient = await client.close()
      check closeClient.isOk()
    await client.connectStorePeer(store0, 0'u16)
    await client.connectStorePeer(store1, 1'u16)

    let shard0Pubsub =
      RelayShard(clusterId: TestClusterId, shardId: 0'u16).toPubsubTopic()
    let shard1Pubsub =
      RelayShard(clusterId: TestClusterId, shardId: 1'u16).toPubsubTopic()
    let shard0Topic = client.findTopicForShard("msg0", 0'u16)
    let shard1Topic = client.findTopicForShard("msg1", 1'u16)

    let hOn0 = await putStoreMsg(
      store0.driver, shard0Pubsub, "on-shard-0", BaseTime + 6_000, shard0Topic
    )
    let hOn1 = await putStoreMsg(
      store1.driver, shard1Pubsub, "on-shard-1", BaseTime + 5_000, shard1Topic
    )

    # Primary shard resolves hOn1 and exits early without querying extra shard 0.
    let res = (await client.messagingClient.queryMessage(hOn1, Opt.some(shard1Topic))).expect(
      "queryMessage shard 1"
    )
    check:
      res.isSome()
      shard0Queries == 0
      shard1Queries == 1
    if res.isSome():
      check string.fromBytes(res.get().payload) == "on-shard-1"

    # Batch on shard0Topic deduplicates shard 0 and narrows pending on shard 1.
    let extraBatch = (
      await client.messagingClient.queryMessages(@[hOn0, hOn1], Opt.some(shard0Topic))
    ).expect("queryMessages extraListenShards")
    check:
      extraBatch.mapIt(it.messageHash).toHashSet() == [hOn0, hOn1].toHashSet()
      shard0Queries == 1
      lastShard0Limit == Opt.some(2'u64)
      lastShard1Limit == Opt.some(1'u64)
      lastShard1Hashes == @[hOn1]

  asyncTest "queryMessages leaves out a row whose hash is not the hash of its message":
    let env = await setupHistoryEnv()
    defer:
      await env.teardown()

    let good = makeKv(env.pubsubTopic, "good", BaseTime + 10)
    # The row of a store node that changed the message after it made the hash.
    var changed = makeKv(env.pubsubTopic, "sent", BaseTime + 20)
    changed.message = Opt.some(
      fakeWakuMessage(
        payload = "changed".toBytes(), contentTopic = HistoryTopic, ts = BaseTime + 20
      )
    )
    var calls = 0
    env.store.node.wakuStore.requestHandler = proc(
        req: StoreQueryRequest
    ): Future[StoreQueryResult] {.async, gcsafe.} =
      inc calls
      var rows: seq[WakuMessageKeyValue]
      for row in [good, changed]:
        if row.messageHash in req.messageHashes:
          rows.add(row)
      return ok(StoreQueryResponse(messages: rows))

    let client = env.client.messagingClient
    let both = await client.queryMessages(@[good.messageHash, changed.messageHash])
    let single = await client.queryMessage(changed.messageHash)
    check:
      both.isOk()
      single.isOk()
      calls == 2
      env.client.waku.node.wakuStoreClient.backoffOf(env.store.peer.peerId) ==
        ZeroDuration
    if both.isOk() and single.isOk():
      check:
        both.get().mapIt(it.messageHash) == @[good.messageHash]
        single.get().isNone()

  asyncTest "queryMessages leaves out a row whose pubsub topic took bytes of the payload":
    let env = await setupHistoryEnv()
    defer:
      await env.teardown()

    let sent = makeKv(env.pubsubTopic, "NOT approved", BaseTime + 10)
    # The hash is the same, because it has no mark between the two fields.
    let moved = makeKv(env.pubsubTopic & "NOT ", "approved", BaseTime + 10)
    check moved.messageHash == sent.messageHash
    env.store.node.wakuStore.requestHandler = proc(
        req: StoreQueryRequest
    ): Future[StoreQueryResult] {.async, gcsafe.} =
      return ok(StoreQueryResponse(messages: @[moved]))

    let client = env.client.messagingClient
    let ofShard = await client.queryMessage(sent.messageHash, Opt.some(HistoryTopic))
    let ofAnyShard = await client.queryMessage(sent.messageHash)
    check:
      ofShard.isOk()
      ofAnyShard.isOk()
    if ofShard.isOk() and ofAnyShard.isOk():
      check:
        ofShard.get().isNone()
        ofAnyShard.get().isNone()

  asyncTest "fails over from a Store peer that answers with another hash and fails closed on wrong shard":
    let env = await setupFailoverEnv()
    defer:
      await env.teardown()

    let msgOpt = (
      await env.client.messagingClient.queryMessage(
        env.goodHash, Opt.some(HistoryTopic)
      )
    ).expect("failover to good store")
    check:
      msgOpt.isSome()
      env.badHits == 1
    if msgOpt.isSome():
      check string.fromBytes(msgOpt.get().payload) == "authentic"

    await env.client.connectStorePeer(env.goodStore, 0'u16)
    let shard1Topic = env.client.findTopicForShard("missing-msg", 1'u16)
    let noShardPeerErr = (
      await env.client.messagingClient.queryMessage(env.goodHash, Opt.some(shard1Topic))
    ).errorOr("")
    check "no store peer available for shard" in noShardPeerErr
