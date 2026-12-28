## Messaging layer API: history query operations.
{.push raises: [].}

import std/unicode, chronos, results
import
  logos_delivery/api/types,
  logos_delivery/messaging/messaging_client,
  logos_delivery/waku/[waku_core, common/paging, waku_store/common],
  logos_delivery/waku/api/[publish, store]

const
  DefaultHistoryPageSize*: uint64 = DefaultPageSize
  MaxHistoryPageSize*: uint64 = MaxPageSize
  MaxHistoryQueryDays* = 30
  MaxHistoryQueryRange*: Timestamp = chronos.days(MaxHistoryQueryDays).nanos

func validateHistoryQuery(
    contentTopic: ContentTopic,
    timeRange: TimeRange,
    cursor: Opt[WakuMessageHash],
    pageSize: uint64,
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
  if cursor.isSome() and cursor.get() == EmptyWakuMessageHash:
    return err("cursor must not be empty")
  if pageSize == 0 or pageSize > MaxHistoryPageSize:
    return err("pageSize must be between 1 and " & $MaxHistoryPageSize)
  return ok()

func validateWindowCursor(
    rows: openArray[HistoryMessage],
    activeCursor: Opt[WakuMessageHash],
    maxRows: int,
    resp: StoreQueryResponse,
): Result[void, string] =
  if resp.paginationCursor.isNone():
    return ok()
  let nextCursor = resp.paginationCursor.get()
  if rows.len == 0:
    return err("store page is empty but claims more")
  if nextCursor == EmptyWakuMessageHash:
    return err("store returned empty cursor")
  if activeCursor.isSome() and nextCursor == activeCursor.get():
    return err("store cursor did not advance")
  if resp.messages.len == maxRows and nextCursor != rows[^1].messageHash:
    return err("store cursor does not match last row")
  for i in 0 ..< rows.len - 1:
    if rows[i].messageHash == nextCursor:
      return err("store cursor points to earlier row")
  return ok()

func validateHistoryWindowRows(
    pubsubTopic: PubsubTopic,
    contentTopic: ContentTopic,
    windowStart, windowEnd: Timestamp,
    inputCursor, activeCursor: Opt[WakuMessageHash],
    cursorKnownTs: Opt[Timestamp],
    maxRows: int,
    resp: StoreQueryResponse,
): Result[seq[HistoryMessage], string] =
  if resp.messages.len > maxRows:
    return err("store returned more messages than requested")

  var rows = newSeqOfCap[HistoryMessage](resp.messages.len)
  var hasPrev = activeCursor.isSome() and cursorKnownTs.isSome()
  var lastTs =
    if hasPrev:
      cursorKnownTs.get()
    else:
      windowStart
  var lastHash: WakuMessageHash =
    if hasPrev:
      activeCursor.get()
    else:
      EmptyWakuMessageHash
  for item in resp.messages:
    if item.messageHash == EmptyWakuMessageHash:
      return err("store row with empty message hash")
    if (activeCursor.isSome() and item.messageHash == activeCursor.get()) or
        (inputCursor.isSome() and item.messageHash == inputCursor.get()):
      return err("store row repeats cursor")
    if item.pubsubTopic != Opt.some(pubsubTopic):
      return err("store row pubsub topic mismatch")
    let msg = item.message.valueOr:
      return err("store row without a message")
    if msg.contentTopic != contentTopic:
      return err("store row content topic mismatch")
    if msg.timestamp < windowStart or msg.timestamp >= windowEnd:
      return err("store row outside requested time range")
    if computeMessageHash(pubsubTopic, msg) != item.messageHash:
      return err("store row message hash mismatch")
    if hasPrev and (
      msg.timestamp < lastTs or
      (msg.timestamp == lastTs and cmp(item.messageHash, lastHash) <= 0)
    ):
      return err("store rows out of order")
    hasPrev = true
    lastTs = msg.timestamp
    lastHash = item.messageHash
    rows.add(HistoryMessage(messageHash: item.messageHash, message: msg))

  ?validateWindowCursor(rows, activeCursor, maxRows, resp)
  return ok(rows)

func resolveHistoryCursorStart(
    self: MessagingClient, timeRange: TimeRange, cursor: Opt[WakuMessageHash]
): tuple[
  done: bool,
  windowStart: Timestamp,
  activeCursor: Opt[WakuMessageHash],
  cursorKnownTs: Opt[Timestamp],
] =
  var windowStart = timeRange.startTime
  var activeCursor = cursor
  var cursorKnownTs = Opt.none(Timestamp)

  if cursor.isSome():
    let hintTs = self.lookupHistoryCursorHint(cursor.get())
    if hintTs.isSome():
      let ts = hintTs.get()
      if ts >= timeRange.endTime:
        return (true, windowStart, Opt.none(WakuMessageHash), Opt.none(Timestamp))
      if ts >= timeRange.startTime:
        windowStart = ts
        cursorKnownTs = Opt.some(ts)
      else:
        # Cursor predates `startTime`, so every row in `timeRange` is after it.
        activeCursor = Opt.none(WakuMessageHash)

  return (false, windowStart, activeCursor, cursorKnownTs)

func validatePageCursor(
    self: MessagingClient,
    messages: openArray[HistoryMessage],
    inputCursor: Opt[WakuMessageHash],
    nextCursor: WakuMessageHash,
): Result[void, string] =
  if messages.len == 0:
    return err("store page is empty but claims more")
  if inputCursor.isSome() and nextCursor == inputCursor.get():
    return err("store cursor did not advance")
  for i in 0 ..< messages.len - 1:
    if messages[i].messageHash == nextCursor:
      return err("store cursor points to earlier row")
  let nextHintTs = self.lookupHistoryCursorHint(nextCursor)
  if nextHintTs.isSome():
    let lastMsg = messages[^1]
    if nextHintTs.get() < lastMsg.message.timestamp or (
      nextHintTs.get() == lastMsg.message.timestamp and
      cmp(nextCursor, lastMsg.messageHash) < 0
    ):
      return err("store cursor moved backwards")
  return ok()

proc queryHistoryWindow(
    self: MessagingClient,
    pubsubTopic: PubsubTopic,
    contentTopic: ContentTopic,
    windowStart, windowEnd: Timestamp,
    inputCursor, activeCursor: Opt[WakuMessageHash],
    cursorKnownTs: Opt[Timestamp],
    remaining: uint64,
): Future[
    Result[tuple[rows: seq[HistoryMessage], cursor: Opt[WakuMessageHash]], string]
] {.async.} =
  let req = StoreQueryRequest(
    includeData: true,
    pubsubTopic: Opt.some(pubsubTopic),
    contentTopics: @[contentTopic],
    startTime: Opt.some(windowStart),
    endTime: Opt.some(windowEnd),
    paginationCursor: activeCursor,
    paginationForward: PagingDirection.FORWARD,
    paginationLimit: Opt.some(remaining),
  )
  let respRes = await self.waku.storeQueryToAny(req, self.historyQueryTimeout)
  ?self.checkApiAvailability()
  let resp = respRes.valueOr:
    return err("store query failed: " & error)
  let rows = ?validateHistoryWindowRows(
    pubsubTopic,
    contentTopic,
    windowStart,
    windowEnd,
    inputCursor,
    activeCursor,
    cursorKnownTs,
    int(remaining),
    resp,
  )
  return ok((rows: rows, cursor: resp.paginationCursor))

proc queryHistory*(
    self: MessagingClient,
    contentTopic: ContentTopic,
    timeRange: TimeRange,
    cursor = Opt.none(WakuMessageHash),
    pageSize: uint64 = DefaultHistoryPageSize,
): Future[Result[HistoryPage, string]] {.async.} =
  ## Fetches up to `pageSize` historical messages (`DefaultHistoryPageSize` by default).
  ## Queries `contentTopic` in `timeRange` (`startTime` inclusive, `endTime` exclusive).
  ## Returns messages oldest first without needing a subscription or live events.
  ## Pass the returned `cursor` with the same `timeRange` to fetch the next page.
  ?self.checkApiAvailability()
  ?validateHistoryQuery(contentTopic, timeRange, cursor, pageSize)

  let pubsubTopic = ?self.waku.resolvePubsubTopic(contentTopic)
  let start = self.resolveHistoryCursorStart(timeRange, cursor)
  if start.done:
    return ok(HistoryPage(messages: @[], cursor: Opt.none(WakuMessageHash)))

  var windowStart = start.windowStart
  var activeCursor = start.activeCursor
  var cursorKnownTs = start.cursorKnownTs
  var messages: seq[HistoryMessage]

  while windowStart < timeRange.endTime and messages.len < int(pageSize):
    ?self.checkApiAvailability()
    # Slice ranges beyond Store's 24h per-RPC limit into consecutive windows.
    let windowEnd =
      if windowStart <= Timestamp.high - MaxQueryTimeRange:
        min(timeRange.endTime, windowStart + MaxQueryTimeRange)
      else:
        timeRange.endTime

    let remaining = pageSize - uint64(messages.len)
    let page = ?await self.queryHistoryWindow(
      pubsubTopic, contentTopic, windowStart, windowEnd, cursor, activeCursor,
      cursorKnownTs, remaining,
    )
    messages.add(page.rows)

    if page.cursor.isSome():
      let nextCursor = page.cursor.get()
      ?self.validatePageCursor(messages, cursor, nextCursor)
      if nextCursor == messages[^1].messageHash:
        self.rememberHistoryCursorHint(nextCursor, messages[^1].message.timestamp)
      return ok(HistoryPage(messages: messages, cursor: Opt.some(nextCursor)))

    windowStart = windowEnd
    if page.rows.len > 0 or
        (cursorKnownTs.isSome() and windowStart > cursorKnownTs.get()):
      activeCursor = Opt.none(WakuMessageHash)
      cursorKnownTs = Opt.none(Timestamp)

    if messages.len >= int(pageSize) and windowStart < timeRange.endTime:
      let nextCursor = messages[^1].messageHash
      self.rememberHistoryCursorHint(nextCursor, messages[^1].message.timestamp)
      return ok(HistoryPage(messages: messages, cursor: Opt.some(nextCursor)))

  return ok(HistoryPage(messages: messages, cursor: Opt.none(WakuMessageHash)))
