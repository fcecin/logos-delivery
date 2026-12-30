## Messaging layer API: history query operations.
{.push raises: [].}

import std/[algorithm, sets, strutils, unicode], chronos, results
import
  logos_delivery/api/types,
  logos_delivery/messaging/messaging_client,
  logos_delivery/waku/[waku_core, common/paging],
  logos_delivery/waku/api/[store, subscriptions]

const
  HistoryPageSize*: uint64 = DefaultPageSize
  MaxQueryMessageHashes* = int(MaxPageSize)
  MaxHistoryQueryDays* = 30
  MaxHistoryQueryRange*: Timestamp = chronos.days(MaxHistoryQueryDays).nanos
  MaxStatelessScanPagesPerWindow = 16

func isPastCursor(ts: Timestamp, hash: WakuMessageHash, cursor: HistoryCursor): bool =
  return cmpStoreOrder(ts, hash, cursor.timestamp, cursor.messageHash) > 0

func validateHistoryQuery(
    contentTopic: ContentTopic, timeRange: TimeRange, cursor: Opt[HistoryCursor]
): Result[void, string] =
  if contentTopic.len == 0:
    return err("contentTopic must not be empty")
  if validateUtf8(contentTopic) != -1:
    return err("contentTopic is not valid UTF-8")
  if timeRange.startTime < 0:
    return err("startTime must not be negative")
  if timeRange.endTime <= timeRange.startTime:
    return err("endTime must be after startTime")
  # Overflow-safe check for `endTime - startTime > MaxHistoryQueryRange`.
  if timeRange.startTime <= Timestamp.high - MaxHistoryQueryRange and
      timeRange.endTime > timeRange.startTime + MaxHistoryQueryRange:
    return err("time range exceeds " & $MaxHistoryQueryDays & " days")
  if cursor.isSome():
    let c = cursor.get()
    if c.timestamp < 0:
      return err("cursor timestamp must not be negative")
    if c.messageHash == EmptyWakuMessageHash:
      return err("cursor messageHash must not be empty")
  return ok()

func toHistoryMessages(resp: StoreQueryResponse): seq[HistoryMessage] =
  ## The rows of a response that the Store client checked against its request.
  var rows = newSeqOfCap[HistoryMessage](resp.messages.len)
  for item in resp.messages:
    if item.message.isSome():
      rows.add(
        HistoryMessage(messageHash: item.messageHash, message: item.message.get())
      )
  return rows

proc runTrackedStoreQuery(
    self: MessagingClient,
    req: StoreQueryRequest,
    stopEpoch: uint64,
    shards: seq[PubsubTopic],
): Future[Result[StoreQueryResponse, string]] {.async.} =
  ?self.checkApiAvailability()
  if self.historyStopEpoch != stopEpoch:
    return err("node is not started")

  let rpcFut = self.waku.storeQueryToAny(req, self.historyQueryTimeout, shards)
  self.activeHistoryQueries.add(rpcFut)
  defer:
    let idx = self.activeHistoryQueries.find(rpcFut)
    if idx >= 0:
      self.activeHistoryQueries.delete(idx)

  let respRes =
    try:
      await rpcFut
    except CancelledError as exc:
      if not rpcFut.finished():
        await noCancel rpcFut.cancelAndWait()
      if not self.started or self.historyStopEpoch != stopEpoch:
        return err("node is not started")
      raise exc

  ?self.checkApiAvailability()
  if self.historyStopEpoch != stopEpoch:
    return err("node is not started")
  let resp = respRes.valueOr:
    return err("store query failed: " & error)
  return ok(resp)

func hasOwnHash(pubsubTopic: PubsubTopic, row: HistoryMessage): bool =
  ## A store node can have a row whose hash is not the hash of its message.
  ## The Postgres archive makes one when it cuts a content topic at a NUL byte.
  ## An app does not get such a row.
  return computeMessageHash(pubsubTopic, row.message) == row.messageHash

func nextScanBatchLimit(
    needed, replayedAtScanStart: uint64,
    hasScanCursor, hasWireCursor, prevShortPage, prevZeroProgress: bool,
): uint64 =
  # The largest page comes after a page that was not full or had no new row.
  # The rows at the time of `scanCursor` come again, so the limit has room for them.
  if prevShortPage or prevZeroProgress:
    return MaxPageSize
  if hasScanCursor and not hasWireCursor:
    return min(MaxPageSize, needed + replayedAtScanStart)
  return needed

proc queryHistoryShardWindow(
    self: MessagingClient,
    pubsubTopic: PubsubTopic,
    contentTopic: ContentTopic,
    windowStart, windowEnd: Timestamp,
    activeCursor: Opt[HistoryCursor],
    remaining: uint64,
    stopEpoch: uint64,
): Future[Result[tuple[rows: seq[HistoryMessage], hasMore: bool], string]] {.async.} =
  var shardRows: seq[HistoryMessage]
  var scanStart = windowStart
  var scanCursor = activeCursor
  var wireCursor = Opt.none(WakuMessageHash)
  var replayedAtScanStart = 1'u64
  var prevShortPage = false
  var prevZeroProgress = false
  var pages = 0

  while shardRows.len < int(remaining):
    if pages >= MaxStatelessScanPagesPerWindow:
      return err("store query exceeded stateless scan page limit")
    let needed = remaining - uint64(shardRows.len)
    let batchLimit = nextScanBatchLimit(
      needed,
      replayedAtScanStart,
      scanCursor.isSome(),
      wireCursor.isSome(),
      prevShortPage,
      prevZeroProgress,
    )
    let req = StoreQueryRequest(
      includeData: true,
      pubsubTopic: Opt.some(pubsubTopic),
      contentTopics: @[contentTopic],
      startTime: Opt.some(scanStart),
      endTime: Opt.some(windowEnd),
      paginationCursor: wireCursor,
      paginationForward: PagingDirection.FORWARD,
      paginationLimit: Opt.some(batchLimit),
    )

    let resp = ?await self.runTrackedStoreQuery(req, stopEpoch, @[pubsubTopic])
    var rows = resp.toHistoryMessages()
    inc pages

    # A store node before v0.39.1 also gives the rows at the end time.
    # The rows are in the Store order, so such a row is the end of the window.
    var windowDone = resp.paginationCursor.isNone()
    while rows.len > 0 and rows[^1].message.timestamp >= windowEnd:
      rows.setLen(rows.len - 1)
      windowDone = true

    # The Store client does not know the time of the cursor row.
    # This loop knows it, because a wire cursor is a row at `scanStart`.
    if wireCursor.isSome():
      let stepCursor =
        HistoryCursor(timestamp: scanStart, messageHash: wireCursor.get())
      for row in rows:
        if not isPastCursor(row.message.timestamp, row.messageHash, stepCursor):
          return err("store row not past cursor")

    var added = 0
    for i, row in rows:
      if not pubsubTopic.hasOwnHash(row):
        # The scan still steps with this row, because the store node has it.
        continue
      if scanCursor.isNone() or
          isPastCursor(row.message.timestamp, row.messageHash, scanCursor.get()):
        shardRows.add(row)
        inc added
        if shardRows.len >= int(remaining):
          let hasMore = i + 1 < rows.len or not windowDone
          return ok((rows: shardRows, hasMore: hasMore))

    if windowDone:
      break
    if rows.len == 0:
      return err("store page is empty but claims more")
    prevShortPage = rows.len < int(batchLimit)
    prevZeroProgress = added == 0
    let edge = rows[^1]
    let edgeCursor =
      HistoryCursor(timestamp: edge.message.timestamp, messageHash: edge.messageHash)
    if edge.message.timestamp > scanStart:
      # The store peer that gets the next query can lack the last row.
      # So the next query starts at the time of that row, with no cursor.
      var ties = 0'u64
      for row in rows:
        if row.message.timestamp == edge.message.timestamp:
          inc ties
      scanStart = edge.message.timestamp
      scanCursor = Opt.some(edgeCursor)
      replayedAtScanStart = max(1'u64, ties)
      wireCursor = Opt.none(WakuMessageHash)
    else:
      # Use wireCursor only while stepping through rows sharing scanStart.
      wireCursor = Opt.some(edge.messageHash)

  return ok((rows: shardRows, hasMore: false))

proc queryHistoryWindow(
    self: MessagingClient,
    shards: seq[PubsubTopic],
    contentTopic: ContentTopic,
    windowStart, windowEnd: Timestamp,
    activeCursor: Opt[HistoryCursor],
    remaining: uint64,
    stopEpoch: uint64,
): Future[Result[tuple[rows: seq[HistoryMessage], hasMore: bool], string]] {.async.} =
  if shards.len == 1:
    return await self.queryHistoryShardWindow(
      shards[0],
      contentTopic,
      windowStart,
      windowEnd,
      activeCursor,
      remaining,
      stopEpoch,
    )

  var merged: seq[HistoryMessage]
  var anyShardHasMore = false
  for shard in shards:
    let page = ?await self.queryHistoryShardWindow(
      shard, contentTopic, windowStart, windowEnd, activeCursor, remaining, stopEpoch
    )
    merged.add(page.rows)
    anyShardHasMore = anyShardHasMore or page.hasMore

  merged.sort do(a, b: HistoryMessage) -> int:
    cmpStoreOrder(
      a.message.timestamp, a.messageHash, b.message.timestamp, b.messageHash
    )

  if merged.len > int(remaining):
    anyShardHasMore = true
    merged.setLen(int(remaining))
  return ok((rows: merged, hasMore: anyShardHasMore))

proc queryHistory*(
    self: MessagingClient,
    contentTopic: ContentTopic,
    timeRange: TimeRange,
    cursor = Opt.none(HistoryCursor),
): Future[Result[HistoryPage, string]] {.async.} =
  ## Fetches one oldest-first page of up to `HistoryPageSize` messages.
  ## Starts past `cursor` (`none` by default) when resuming a previous page.
  ## Queries Store directly without Mix and requires no active subscription.
  ?self.checkApiAvailability()
  ?validateHistoryQuery(contentTopic, timeRange, cursor)

  let shards = ?self.waku.resolveContentTopicShards(contentTopic)
  var rangeStart = timeRange.startTime
  var activeCursor = Opt.none(HistoryCursor)
  if cursor.isSome():
    let c = cursor.get()
    if c.timestamp >= timeRange.endTime:
      return ok(HistoryPage(messages: @[], cursor: Opt.none(HistoryCursor)))
    if c.timestamp >= timeRange.startTime:
      rangeStart = c.timestamp
      activeCursor = cursor

  let stopEpoch = self.historyStopEpoch
  var messages: seq[HistoryMessage]

  while rangeStart < timeRange.endTime and messages.len < int(HistoryPageSize):
    let windowEnd =
      if rangeStart <= Timestamp.high - MaxQueryTimeRange:
        min(timeRange.endTime, rangeStart + MaxQueryTimeRange)
      else:
        timeRange.endTime
    let remaining = HistoryPageSize - uint64(messages.len)
    let page = ?await self.queryHistoryWindow(
      shards, contentTopic, rangeStart, windowEnd, activeCursor, remaining, stopEpoch
    )
    messages.add(page.rows)
    if page.hasMore:
      let nextCursor = HistoryCursor(
        timestamp: messages[^1].message.timestamp, messageHash: messages[^1].messageHash
      )
      return ok(HistoryPage(messages: messages, cursor: Opt.some(nextCursor)))

    rangeStart = windowEnd
    activeCursor = Opt.none(HistoryCursor)

    if messages.len >= int(HistoryPageSize) and rangeStart < timeRange.endTime:
      let nextCursor = HistoryCursor(
        timestamp: messages[^1].message.timestamp, messageHash: messages[^1].messageHash
      )
      return ok(HistoryPage(messages: messages, cursor: Opt.some(nextCursor)))

  return ok(HistoryPage(messages: messages, cursor: Opt.none(HistoryCursor)))

func validateQueryMessageHashes(
    messageHashes: openArray[WakuMessageHash], contentTopic: Opt[ContentTopic]
): Result[
    tuple[unique: seq[WakuMessageHash], requested: HashSet[WakuMessageHash]], string
] =
  if messageHashes.len == 0:
    return err("messageHashes must not be empty")
  if messageHashes.len > MaxQueryMessageHashes:
    return err("messageHashes exceeds " & $MaxQueryMessageHashes)
  if contentTopic.isSome():
    let topic = contentTopic.get()
    if topic.len == 0:
      return err("contentTopic must not be empty")
    if validateUtf8(topic) != -1:
      return err("contentTopic is not valid UTF-8")

  var unique = newSeqOfCap[WakuMessageHash](messageHashes.len)
  var requested = initHashSet[WakuMessageHash]()
  for msgHash in messageHashes:
    if msgHash == EmptyWakuMessageHash:
      return err("messageHash must not be empty")
    if msgHash notin requested:
      requested.incl(msgHash)
      unique.add(msgHash)
  return ok((unique: unique, requested: requested))

func isShardTopic(topic: PubsubTopic): bool =
  ## True when `topic` is the exact text of a shard topic.
  # `RelayShard.parse` raises a Defect for a text that is only the prefix.
  if not topic.startsWith("/waku/2/rs/"):
    return false
  let shard = RelayShard.parse(topic).valueOr:
    return false
  return $shard == topic

proc queryMessagesOnce(
    self: MessagingClient,
    hashes: seq[WakuMessageHash],
    shards: seq[PubsubTopic],
    stopEpoch: uint64,
): Future[Result[seq[HistoryMessage], string]] {.async.} =
  let req = StoreQueryRequest(
    includeData: true,
    messageHashes: hashes,
    paginationLimit: Opt.some(uint64(hashes.len)),
  )
  let resp = ?await self.runTrackedStoreQuery(req, stopEpoch, shards)
  var rows = newSeqOfCap[HistoryMessage](resp.messages.len)
  for item in resp.messages:
    let message = item.message.valueOr:
      continue
    let pubsubTopic = item.pubsubTopic.valueOr:
      continue
    let row = HistoryMessage(messageHash: item.messageHash, message: message)
    # The message hash has no mark between the pubsub topic and the payload.
    # So a store peer can move bytes from one to the other and keep the hash.
    let knownTopic =
      if shards.len > 0:
        pubsubTopic in shards
      else:
        pubsubTopic.isShardTopic()
    if knownTopic and pubsubTopic.hasOwnHash(row):
      rows.add(row)
  return ok(rows)

proc queryMessages*(
    self: MessagingClient,
    messageHashes: seq[WakuMessageHash],
    contentTopic = Opt.none(ContentTopic),
): Future[Result[seq[HistoryMessage], string]] {.async.} =
  ## Fetches up to `MaxQueryMessageHashes` messages by message hash.
  ## Pass `contentTopic` for shard-scoped peer selection (`none` by default).
  ## Queries Store directly without Mix and requires no active subscription.
  ## Missing hashes are omitted and result order is not guaranteed.
  ?self.checkApiAvailability()
  let (unique, requested) = ?validateQueryMessageHashes(messageHashes, contentTopic)
  let stopEpoch = self.historyStopEpoch

  if contentTopic.isNone():
    return await self.queryMessagesOnce(unique, @[], stopEpoch)

  let shards = ?self.waku.resolveContentTopicShards(contentTopic.get())
  var pending = unique
  var pendingSet = requested
  var found = newSeqOfCap[HistoryMessage](unique.len)

  for shard in shards:
    let rows = ?await self.queryMessagesOnce(pending, @[shard], stopEpoch)
    for row in rows:
      pendingSet.excl(row.messageHash)
      found.add(row)
    if pendingSet.len == 0:
      break
    if pendingSet.len < pending.len:
      var remaining = newSeqOfCap[WakuMessageHash](pendingSet.len)
      for msgHash in pending:
        if msgHash in pendingSet:
          remaining.add(msgHash)
      pending = remaining

  return ok(found)

proc queryMessage*(
    self: MessagingClient,
    messageHash: WakuMessageHash,
    contentTopic = Opt.none(ContentTopic),
): Future[Result[Opt[WakuMessage], string]] {.async.} =
  ## Fetches a single message by message hash, returning `none` if absent.
  ## Pass `contentTopic` for shard-scoped peer selection (`none` by default).
  let rows = ?await self.queryMessages(@[messageHash], contentTopic)
  if rows.len == 0:
    return ok(Opt.none(WakuMessage))
  return ok(Opt.some(rows[0].message))
