{.used.}

import std/[sequtils, strutils]
import chronos, results, stew/byteutils, testutils/unittests, brokers/broker_context
import
  logos_delivery,
  logos_delivery/messaging/[messaging_client, messaging_client_lifecycle],
  logos_delivery/messaging/api/history_query {.all.},
  logos_delivery/waku/
    [waku_core, waku_node, waku_archive/driver, waku_store/common, api/publish],
  ../testlib/[wakucore, wakunode, wakunodeconf],
  ../waku_archive/archive_utils

static:
  doAssert MessagingClient is MessagingApi

const
  HistoryTopic = ContentTopic("/test/1/history-query/proto")
  OtherTopic = ContentTopic("/test/1/history-other/proto")
  OneHour = chronos.hours(1).nanos
  OneDay = chronos.days(1).nanos
  BaseTime = Timestamp(1_700_000_000_000_000_000'i64)

type HistoryTestEnv = ref object
  storeNode: WakuNode
  archiveDriver: ArchiveDriver
  client: LogosDelivery
  pubsubTopic: PubsubTopic

proc setupHistoryEnv(
    mode = LogosDeliveryMode.Core, numShards: uint16 = 1'u16
): Future[HistoryTestEnv] {.async.} =
  var storeNode: WakuNode
  var driver: ArchiveDriver
  lockNewGlobalBrokerContext:
    storeNode = newTestWakuNode(generateSecp256k1Key(), quicEnabled = false)
    driver = newSqliteArchiveDriver()
    storeNode.mountArchive(driver).expect("mountArchive")
    storeNode.mountMetadata(TestClusterId, @[0'u16]).expect("mountMetadata")
    await storeNode.mountStore()
    await storeNode.start()

  let storePeer = storeNode.peerInfo.toRemotePeerInfo()
  var conf = defaultTestNodeConf(mode, numShards)
  conf.kernel.quicSupport = false
  conf.kernel.storenode = $storePeer.addrs[0] & "/p2p/" & $storePeer.peerId

  var client: LogosDelivery
  lockNewGlobalBrokerContext:
    client = (await LogosDelivery.new(conf)).expect("LogosDelivery.new")
  (await client.start()).expect("LogosDelivery.start")

  let pubsubTopic = client.waku.resolvePubsubTopic(HistoryTopic).expect("resolve shard")
  return HistoryTestEnv(
    storeNode: storeNode,
    archiveDriver: driver,
    client: client,
    pubsubTopic: pubsubTopic,
  )

proc teardown(env: HistoryTestEnv) {.async.} =
  let closeClient = await env.client.close()
  check closeClient.isOk()
  await env.storeNode.stop()
  let closeDriver = await env.archiveDriver.close()
  check closeDriver.isOk()

proc putArchived(
    env: HistoryTestEnv, payload: string, ts: Timestamp, contentTopic = HistoryTopic
): Future[WakuMessageHash] {.async.} =
  let msg =
    fakeWakuMessage(payload = payload.toBytes(), contentTopic = contentTopic, ts = ts)
  let msgHash = computeMessageHash(env.pubsubTopic, msg)
  let inserted =
    (await env.archiveDriver.put(msgHash, env.pubsubTopic, msg)).expect("archive put")
  doAssert inserted
  return msgHash

proc makeKv(
    pubsubTopic: PubsubTopic,
    payload: string,
    ts: Timestamp,
    contentTopic = HistoryTopic,
): WakuMessageKeyValue =
  let msg =
    fakeWakuMessage(payload = payload.toBytes(), contentTopic = contentTopic, ts = ts)
  let msgHash = computeMessageHash(pubsubTopic, msg)
  return WakuMessageKeyValue(
    messageHash: msgHash, message: Opt.some(msg), pubsubTopic: Opt.some(pubsubTopic)
  )

suite "Messaging API queryHistory":
  test "validateHistoryQuery checks bounds UTF-8 and cursor":
    let validRange = TimeRange(startTime: BaseTime, endTime: BaseTime + OneDay)
    let thirtyDays =
      TimeRange(startTime: BaseTime, endTime: BaseTime + MaxHistoryQueryRange)
    let highEdge = TimeRange(startTime: Timestamp.high - 10, endTime: Timestamp.high)
    let zeroStart = TimeRange(startTime: Timestamp(0), endTime: Timestamp(1))
    check:
      validateHistoryQuery(
        HistoryTopic, validRange, Opt.none(WakuMessageHash), DefaultHistoryPageSize
      )
        .isOk()
      validateHistoryQuery(
        HistoryTopic, thirtyDays, Opt.none(WakuMessageHash), MaxHistoryPageSize
      )
        .isOk()
      validateHistoryQuery(
        HistoryTopic, highEdge, Opt.none(WakuMessageHash), DefaultHistoryPageSize
      )
        .isOk()
      validateHistoryQuery(
        HistoryTopic, zeroStart, Opt.none(WakuMessageHash), DefaultHistoryPageSize
      )
        .isOk()
      "contentTopic" in
        validateHistoryQuery(
          ContentTopic(""),
          validRange,
          Opt.none(WakuMessageHash),
          DefaultHistoryPageSize,
        )
        .errorOr("")
      "UTF-8" in
        validateHistoryQuery(
          ContentTopic("/app/1/\xFF/proto"),
          validRange,
          Opt.none(WakuMessageHash),
          DefaultHistoryPageSize,
        )
        .errorOr("")
      "startTime" in
        validateHistoryQuery(
          HistoryTopic,
          TimeRange(startTime: -1, endTime: 10),
          Opt.none(WakuMessageHash),
          DefaultHistoryPageSize,
        )
        .errorOr("")
      "endTime" in
        validateHistoryQuery(
          HistoryTopic,
          TimeRange(startTime: BaseTime, endTime: BaseTime),
          Opt.none(WakuMessageHash),
          DefaultHistoryPageSize,
        )
        .errorOr("")
      "30 days" in
        validateHistoryQuery(
          HistoryTopic,
          TimeRange(startTime: BaseTime, endTime: BaseTime + MaxHistoryQueryRange + 1),
          Opt.none(WakuMessageHash),
          DefaultHistoryPageSize,
        )
        .errorOr("")
      "cursor" in
        validateHistoryQuery(
          HistoryTopic,
          validRange,
          Opt.some(EmptyWakuMessageHash),
          DefaultHistoryPageSize,
        )
        .errorOr("")
      "pageSize" in
        validateHistoryQuery(HistoryTopic, validRange, Opt.none(WakuMessageHash), 0'u64)
        .errorOr("")
      "pageSize" in
        validateHistoryQuery(
          HistoryTopic, validRange, Opt.none(WakuMessageHash), MaxHistoryPageSize + 1
        )
        .errorOr("")

  test "validateHistoryWindowRows rejects malformed or spoofed Store responses":
    let shard = RelayShard(clusterId: TestClusterId, shardId: 0'u16).toPubsubTopic()
    let otherShard =
      RelayShard(clusterId: TestClusterId, shardId: 1'u16).toPubsubTopic()
    let wStart = BaseTime
    let wEnd = BaseTime + OneHour
    let noCursor = Opt.none(WakuMessageHash)

    let kv1 = makeKv(shard, "a", wStart + 10)
    let kv2 = makeKv(shard, "b", wStart + 20)
    let kv3 = makeKv(shard, "c", wStart + 30)
    let noTs = Opt.none(Timestamp)

    # Valid ordered page with matching cursor succeeds.
    check validateHistoryWindowRows(
      shard,
      HistoryTopic,
      wStart,
      wEnd,
      noCursor,
      noCursor,
      noTs,
      2,
      StoreQueryResponse(
        messages: @[kv1, kv2], paginationCursor: Opt.some(kv2.messageHash)
      ),
    )
      .isOk()

    # Valid partial page (dropped last row on decode) with forward cursor succeeds.
    check validateHistoryWindowRows(
      shard,
      HistoryTopic,
      wStart,
      wEnd,
      noCursor,
      noCursor,
      noTs,
      3,
      StoreQueryResponse(
        messages: @[kv1, kv2], paginationCursor: Opt.some(kv3.messageHash)
      ),
    )
      .isOk()

    # Partial page with cursor pointing to an earlier row fails.
    check "earlier row" in
      validateHistoryWindowRows(
        shard,
        HistoryTopic,
        wStart,
        wEnd,
        noCursor,
        noCursor,
        noTs,
        3,
        StoreQueryResponse(
          messages: @[kv1, kv2], paginationCursor: Opt.some(kv1.messageHash)
        ),
      )
      .errorOr("")

    # Warm cursor rejects a same-timestamp first row whose hash is lower.
    let sameA = makeKv(shard, "same-a", wStart)
    let sameB = makeKv(shard, "same-b", wStart)
    let (lowKv, highKv) =
      if cmp(sameA.messageHash, sameB.messageHash) < 0:
        (sameA, sameB)
      else:
        (sameB, sameA)
    check "out of order" in
      validateHistoryWindowRows(
        shard,
        HistoryTopic,
        wStart,
        wEnd,
        Opt.some(highKv.messageHash),
        Opt.some(highKv.messageHash),
        Opt.some(wStart),
        2,
        StoreQueryResponse(messages: @[lowKv]),
      )
      .errorOr("")
    check validateHistoryWindowRows(
      shard,
      HistoryTopic,
      wStart,
      wEnd,
      Opt.some(lowKv.messageHash),
      Opt.some(lowKv.messageHash),
      Opt.some(wStart),
      2,
      StoreQueryResponse(messages: @[highKv]),
    )
      .isOk()

    # Too many rows.
    check "more messages" in
      validateHistoryWindowRows(
        shard,
        HistoryTopic,
        wStart,
        wEnd,
        noCursor,
        noCursor,
        noTs,
        1,
        StoreQueryResponse(messages: @[kv1, kv2]),
      )
      .errorOr("")

    # Empty message hash.
    var badEmptyHash = kv1
    badEmptyHash.messageHash = EmptyWakuMessageHash
    check "empty message hash" in
      validateHistoryWindowRows(
        shard,
        HistoryTopic,
        wStart,
        wEnd,
        noCursor,
        noCursor,
        noTs,
        2,
        StoreQueryResponse(messages: @[badEmptyHash]),
      )
      .errorOr("")

    # Missing message body.
    var missingBody = kv1
    missingBody.message = Opt.none(WakuMessage)
    check "without a message" in
      validateHistoryWindowRows(
        shard,
        HistoryTopic,
        wStart,
        wEnd,
        noCursor,
        noCursor,
        noTs,
        2,
        StoreQueryResponse(messages: @[missingBody]),
      )
      .errorOr("")

    # Wrong pubsubTopic.
    var wrongShard = kv1
    wrongShard.pubsubTopic = Opt.some(otherShard)
    check "pubsub topic mismatch" in
      validateHistoryWindowRows(
        shard,
        HistoryTopic,
        wStart,
        wEnd,
        noCursor,
        noCursor,
        noTs,
        2,
        StoreQueryResponse(messages: @[wrongShard]),
      )
      .errorOr("")

    # Wrong contentTopic.
    let wrongTopic = makeKv(shard, "x", wStart + 10, OtherTopic)
    check "content topic mismatch" in
      validateHistoryWindowRows(
        shard,
        HistoryTopic,
        wStart,
        wEnd,
        noCursor,
        noCursor,
        noTs,
        2,
        StoreQueryResponse(messages: @[wrongTopic]),
      )
      .errorOr("")

    # Spoofed payload under real messageHash (cryptographic hash mismatch).
    var tampered = kv1
    tampered.message = Opt.some(
      fakeWakuMessage(
        payload = "spoofed".toBytes(), contentTopic = HistoryTopic, ts = wStart + 10
      )
    )
    check "hash mismatch" in
      validateHistoryWindowRows(
        shard,
        HistoryTopic,
        wStart,
        wEnd,
        noCursor,
        noCursor,
        noTs,
        2,
        StoreQueryResponse(messages: @[tampered]),
      )
      .errorOr("")

    # Outside time range (timestamp == wEnd is exclusive).
    let atEnd = makeKv(shard, "late", wEnd)
    check "outside requested time range" in
      validateHistoryWindowRows(
        shard,
        HistoryTopic,
        wStart,
        wEnd,
        noCursor,
        noCursor,
        noTs,
        2,
        StoreQueryResponse(messages: @[atEnd]),
      )
      .errorOr("")

    # Out-of-order timestamps and duplicate same-timestamp hashes.
    check "out of order" in
      validateHistoryWindowRows(
        shard,
        HistoryTopic,
        wStart,
        wEnd,
        noCursor,
        noCursor,
        noTs,
        2,
        StoreQueryResponse(messages: @[kv2, kv1]),
      )
      .errorOr("")
    check "out of order" in
      validateHistoryWindowRows(
        shard,
        HistoryTopic,
        wStart,
        wEnd,
        noCursor,
        noCursor,
        noTs,
        2,
        StoreQueryResponse(messages: @[kv1, kv1]),
      )
      .errorOr("")

    # Re-delivering activeCursor or original inputCursor on a later window.
    check "repeats cursor" in
      validateHistoryWindowRows(
        shard,
        HistoryTopic,
        wStart,
        wEnd,
        Opt.some(kv1.messageHash),
        Opt.some(kv1.messageHash),
        noTs,
        2,
        StoreQueryResponse(messages: @[kv1]),
      )
      .errorOr("")
    check "repeats cursor" in
      validateHistoryWindowRows(
        shard,
        HistoryTopic,
        wStart,
        wEnd,
        Opt.some(kv1.messageHash),
        noCursor,
        noTs,
        2,
        StoreQueryResponse(messages: @[kv1]),
      )
      .errorOr("")

    # Empty page with cursor, empty cursor, cursor echo, and wrong full-page cursor.
    check "empty but claims more" in
      validateHistoryWindowRows(
        shard,
        HistoryTopic,
        wStart,
        wEnd,
        noCursor,
        noCursor,
        noTs,
        2,
        StoreQueryResponse(messages: @[], paginationCursor: Opt.some(kv1.messageHash)),
      )
      .errorOr("")
    check "empty cursor" in
      validateHistoryWindowRows(
        shard,
        HistoryTopic,
        wStart,
        wEnd,
        noCursor,
        noCursor,
        noTs,
        2,
        StoreQueryResponse(
          messages: @[kv1], paginationCursor: Opt.some(EmptyWakuMessageHash)
        ),
      )
      .errorOr("")
    check "did not advance" in
      validateHistoryWindowRows(
        shard,
        HistoryTopic,
        wStart,
        wEnd,
        Opt.some(kv2.messageHash),
        Opt.some(kv2.messageHash),
        noTs,
        2,
        StoreQueryResponse(
          messages: @[kv1], paginationCursor: Opt.some(kv2.messageHash)
        ),
      )
      .errorOr("")
    check "does not match last row" in
      validateHistoryWindowRows(
        shard,
        HistoryTopic,
        wStart,
        wEnd,
        noCursor,
        noCursor,
        noTs,
        1,
        StoreQueryResponse(
          messages: @[kv1], paginationCursor: Opt.some(kv2.messageHash)
        ),
      )
      .errorOr("")

    # Cross-window page cursor validation (empty page, cold echo, earlier row, rewind).
    let client = MessagingClient()
    let row1 = HistoryMessage(messageHash: kv1.messageHash, message: kv1.message.get())
    let row2 = HistoryMessage(messageHash: kv2.messageHash, message: kv2.message.get())
    var coldCursor: WakuMessageHash
    coldCursor[0] = 0xAA'u8
    client.rememberHistoryCursorHint(kv1.messageHash, kv1.message.get().timestamp)
    check:
      "empty but claims more" in
        client
        .validatePageCursor(newSeq[HistoryMessage](), noCursor, kv2.messageHash)
        .errorOr("")
      "did not advance" in
        client
        .validatePageCursor(@[row1, row2], Opt.some(coldCursor), coldCursor)
        .errorOr("")
      "earlier row" in
        client.validatePageCursor(@[row1, row2], noCursor, kv1.messageHash).errorOr("")
      "moved backwards" in
        client.validatePageCursor(@[row2], noCursor, kv1.messageHash).errorOr("")
      client.validatePageCursor(@[row1, row2], noCursor, kv2.messageHash).isOk()
      client.validatePageCursor(@[row1, row2], noCursor, kv3.messageHash).isOk()

  asyncTest "pages an unsubscribed topic oldest first without emitting live events":
    let env = await setupHistoryEnv()
    defer:
      await env.teardown()

    var emitted = 0
    let listener = MessageReceivedEvent
      .listen(
        env.client.waku.brokerCtx,
        proc(event: MessageReceivedEvent) {.async: (raises: []).} =
          inc emitted
        ,
      )
      .expect("listen MessageReceivedEvent")
    defer:
      await MessageReceivedEvent.dropListener(env.client.waku.brokerCtx, listener)

    # Seed 5 messages on HistoryTopic, 1 on OtherTopic, and 2 boundary rows.
    discard await env.putArchived("before-start", BaseTime - 1)
    let h0 = await env.putArchived("msg-0", BaseTime)
    let h1 = await env.putArchived("msg-1", BaseTime + 1_000)
    let h2 = await env.putArchived("msg-2", BaseTime + 2_000)
    let h3 = await env.putArchived("msg-3", BaseTime + 3_000)
    let h4 = await env.putArchived("msg-4", BaseTime + 4_000)
    discard await env.putArchived("other-topic", BaseTime + 1_500, OtherTopic)
    discard await env.putArchived("at-end", BaseTime + OneHour)

    let range = TimeRange(startTime: BaseTime, endTime: BaseTime + OneHour)

    let page1 = (
      await env.client.messagingClient.queryHistory(
        HistoryTopic, range, pageSize = 2'u64
      )
    ).expect("page 1")
    check:
      page1.messages.mapIt(it.messageHash) == @[h0, h1]
      page1.messages.mapIt(string.fromBytes(it.message.payload)) == @["msg-0", "msg-1"]
      page1.cursor == Opt.some(h1)

    let page2 = (
      await env.client.messagingClient.queryHistory(
        HistoryTopic, range, page1.cursor, 2'u64
      )
    ).expect("page 2")
    check:
      page2.messages.mapIt(it.messageHash) == @[h2, h3]
      page2.cursor == Opt.some(h3)

    let page3 = (
      await env.client.messagingClient.queryHistory(
        HistoryTopic, range, page2.cursor, 2'u64
      )
    ).expect("page 3")
    check:
      page3.messages.mapIt(it.messageHash) == @[h4]
      page3.cursor.isNone()
      emitted == 0

    # Warm cursor at endTime returns empty; warm cursor before startTime returns all.
    let pastEnd = (
      await env.client.messagingClient.queryHistory(
        HistoryTopic,
        TimeRange(startTime: BaseTime, endTime: BaseTime + 1_000),
        Opt.some(h1),
      )
    ).expect("cursor past end")
    let afterCursor = (
      await env.client.messagingClient.queryHistory(
        HistoryTopic,
        TimeRange(startTime: BaseTime + 2_000, endTime: BaseTime + OneHour),
        Opt.some(h1),
      )
    ).expect("cursor before start")
    check:
      pastEnd.messages.len == 0
      pastEnd.cursor.isNone()
      afterCursor.messages.mapIt(it.messageHash) == @[h2, h3, h4]

  asyncTest "steps across 21 days with empty windows and warm or cold cursors":
    let env = await setupHistoryEnv(LogosDeliveryMode.Edge)
    defer:
      await env.teardown()

    # Day 0 has 2 messages (exact pageSize); Days 1..18 are empty; Days 19..20 have 3.
    let h0 = await env.putArchived("day0-a", BaseTime + 1_000)
    let h1 = await env.putArchived("day0-b", BaseTime + 2_000)
    let h2 = await env.putArchived("day19-a", BaseTime + 19 * OneDay + 1_000)
    let h3 = await env.putArchived("day19-b", BaseTime + 19 * OneDay + 2_000)
    let h4 = await env.putArchived("day20-a", BaseTime + 20 * OneDay + 5_000)

    let range = TimeRange(startTime: BaseTime, endTime: BaseTime + 21 * OneDay)

    var storeQueries = 0
    let origHandler = env.storeNode.wakuStore.requestHandler
    env.storeNode.wakuStore.requestHandler = proc(
        req: StoreQueryRequest
    ): Future[StoreQueryResult] {.async, gcsafe.} =
      inc storeQueries
      return await origHandler(req)

    # Page 1 fills at the end of Day 0; cursor stays set while Day 1..20 remain.
    let page1 = (
      await env.client.messagingClient.queryHistory(
        HistoryTopic, range, pageSize = 2'u64
      )
    ).expect("page 1")
    check:
      page1.messages.mapIt(it.messageHash) == @[h0, h1]
      page1.cursor == Opt.some(h1)

    # Page 2 starts at Day 0 cursor h1 and steps through empty Days 1..18 to Day 19.
    let page2 = (
      await env.client.messagingClient.queryHistory(
        HistoryTopic, range, page1.cursor, 2'u64
      )
    ).expect("page 2")
    check:
      page2.messages.mapIt(it.messageHash) == @[h2, h3]
      page2.cursor == Opt.some(h3)

    # Warm cursor h3 (Day 19) skips empty Days 0..18 and fetches Day 20 in <= 2 RPCs.
    storeQueries = 0
    let warmPage3 = (
      await env.client.messagingClient.queryHistory(
        HistoryTopic, range, page2.cursor, 2'u64
      )
    ).expect("warm page 3")
    check:
      warmPage3.messages.mapIt(it.messageHash) == @[h4]
      warmPage3.cursor.isNone()
      storeQueries <= 2

    # Clear hints to simulate a cold restart and verify full stateless recovery.
    storeQueries = 0
    env.client.messagingClient.clearHistoryCursorHints()
    let coldPage3 = (
      await env.client.messagingClient.queryHistory(
        HistoryTopic, range, page2.cursor, 2'u64
      )
    ).expect("cold page 3")
    check:
      coldPage3.messages.mapIt(it.messageHash) == @[h4]
      coldPage3.cursor.isNone()
      storeQueries >= 20

  asyncTest "preserves sibling messages sharing the same nanosecond timestamp":
    let env = await setupHistoryEnv()
    defer:
      await env.teardown()

    let sameTs = BaseTime + 10_000
    let ha = await env.putArchived("same-ts-a", sameTs)
    let hb = await env.putArchived("same-ts-b", sameTs)
    let hc = await env.putArchived("same-ts-c", sameTs)
    let inserted = @[ha, hb, hc]
    let range = TimeRange(startTime: BaseTime, endTime: BaseTime + OneHour)

    var collected: seq[WakuMessageHash]
    var cursor = Opt.none(WakuMessageHash)
    var pages = 0
    while true:
      inc pages
      let page = (
        await env.client.messagingClient.queryHistory(
          HistoryTopic, range, cursor, 1'u64
        )
      ).expect("same-ts page")
      for item in page.messages:
        collected.add(item.messageHash)
      if page.cursor.isNone():
        break
      cursor = page.cursor
      require pages <= 5

    check:
      collected.len == inserted.len
      collected.allIt(it in inserted)
      inserted.allIt(it in collected)

  asyncTest "evicts oldest cursor hints past capacity and rejects stopped node":
    var conf = defaultTestNodeConf()
    conf.kernel.quicSupport = false
    var node: LogosDelivery
    lockNewGlobalBrokerContext:
      node = (await LogosDelivery.new(conf)).expect("LogosDelivery.new")
    defer:
      let closeRes = await node.close()
      check closeRes.isOk()

    # Fill past 256-entry FIFO capacity and confirm earliest entry is evicted.
    var firstHash: WakuMessageHash
    firstHash[0] = 1'u8
    node.messagingClient.rememberHistoryCursorHint(firstHash, BaseTime)
    node.messagingClient.rememberHistoryCursorHint(firstHash, BaseTime + 1)
    check node.messagingClient.lookupHistoryCursorHint(firstHash) ==
      Opt.some(BaseTime + 1)

    for i in 2 .. 257:
      var h: WakuMessageHash
      h[0] = uint8(i and 0xFF)
      h[1] = uint8((i shr 8) and 0xFF)
      node.messagingClient.rememberHistoryCursorHint(h, BaseTime + Timestamp(i))

    var lastHash: WakuMessageHash
    lastHash[0] = uint8(257 and 0xFF)
    lastHash[1] = uint8((257 shr 8) and 0xFF)
    check:
      node.messagingClient.lookupHistoryCursorHint(firstHash).isNone()
      node.messagingClient.lookupHistoryCursorHint(lastHash) == Opt.some(BaseTime + 257)

    let range = TimeRange(startTime: BaseTime, endTime: BaseTime + OneHour)
    let beforeStart = await node.messagingClient.queryHistory(HistoryTopic, range)
    check "node is not started" in beforeStart.errorOr("")

    (await node.start()).expect("start")
    let badTopic =
      await node.messagingClient.queryHistory(ContentTopic("not-a-topic"), range)
    check badTopic.isErr()
    let noStore = await node.messagingClient.queryHistory(HistoryTopic, range)
    check "store query failed:" in noStore.errorOr("")

  asyncTest "returns not started and skips cursor cache when stopped mid query":
    let env = await setupHistoryEnv()
    defer:
      await env.teardown()

    let h0 = await env.putArchived("m0", Timestamp(0))
    let h1 = await env.putArchived("m1", Timestamp(100))

    # End-to-end startTime == 0 query succeeds and honors inclusive 0 bound.
    let zeroPage = (
      await env.client.messagingClient.queryHistory(
        HistoryTopic, TimeRange(startTime: Timestamp(0), endTime: Timestamp(1_000))
      )
    ).expect("startTime 0 query")
    check zeroPage.messages.mapIt(it.messageHash) == @[h0, h1]

    # Gate the Store handler so stop runs while queryHistory is awaiting it.
    let entered = newAsyncEvent()
    let release = newAsyncEvent()
    defer:
      release.fire()
    let origHandler = env.storeNode.wakuStore.requestHandler
    env.storeNode.wakuStore.requestHandler = proc(
        req: StoreQueryRequest
    ): Future[StoreQueryResult] {.async, gcsafe.} =
      entered.fire()
      await release.wait()
      return await origHandler(req)

    let inflight = env.client.messagingClient.queryHistory(
      HistoryTopic,
      TimeRange(startTime: Timestamp(0), endTime: Timestamp(1_000)),
      pageSize = 1'u64,
    )
    await entered.wait()
    # Stop MessagingClient while Waku stays up so the ok(resp) arrives post-stop.
    await env.client.messagingClient.stop()
    release.fire()

    let res = await inflight
    check:
      "node is not started" in res.errorOr("")
      env.client.messagingClient.lookupHistoryCursorHint(h0).isNone()
