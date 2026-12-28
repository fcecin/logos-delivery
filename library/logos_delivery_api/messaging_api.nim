import std/[json]
import chronos, results, ffi
from ../events/json_message_event import `%`
import logos_delivery, logos_delivery/waku/common/base64, ../declare_lib, ../utils

proc logosdelivery_subscribe(
    self: LogosDelivery, contentTopicStr: string
): Future[Result[string, string]] {.ffi.} =
  requireMessaging(self, "Subscribe"):
    return err(errMsg)

  # ContentTopic is just a string type alias
  let contentTopic = ContentTopic(contentTopicStr)

  (await self.messagingClient.subscribe(contentTopic)).isOkOr:
    let errMsg = $error
    return err("Subscribe failed: " & errMsg)

  return ok("")

proc logosdelivery_unsubscribe(
    self: LogosDelivery, contentTopicStr: string
): Future[Result[string, string]] {.ffi.} =
  requireMessaging(self, "Unsubscribe"):
    return err(errMsg)

  # ContentTopic is just a string type alias
  let contentTopic = ContentTopic(contentTopicStr)

  self.messagingClient.unsubscribe(contentTopic).isOkOr:
    let errMsg = $error
    return err("Unsubscribe failed: " & errMsg)

  return ok("")

proc logosdelivery_send(
    self: LogosDelivery, messageJson: string
): Future[Result[string, string]] {.ffi.} =
  requireMessaging(self, "Send"):
    return err(errMsg)

  ## Parse the message JSON and send the message
  var jsonNode: JsonNode
  try:
    jsonNode = parseJson(messageJson)
  except Exception as e:
    return err("Failed to parse message JSON: " & e.msg)

  # Extract content topic
  if not jsonNode.hasKey("contentTopic"):
    return err("Missing contentTopic field")

  # ContentTopic is just a string type alias
  let contentTopic = ContentTopic(jsonNode["contentTopic"].getStr())

  # Extract payload (expect base64 encoded string)
  if not jsonNode.hasKey("payload"):
    return err("Missing payload field")

  let payloadStr = jsonNode["payload"].getStr()
  let payload = base64.decode(Base64String(payloadStr)).valueOr:
    return err("invalid payload format: " & error)

  # Extract ephemeral flag
  let ephemeral = jsonNode.getOrDefault("ephemeral").getBool(false)

  # Create message envelope
  let envelope = MessageEnvelope.init(
    contentTopic = contentTopic, payload = payload, ephemeral = ephemeral
  )

  # Send the message via the messaging layer's own API. The caller gets the hex
  # message hash, which keys every event of the message.
  let msgHash = (await self.messagingClient.send(envelope)).valueOr:
    return err("Send failed: " & $error)

  return ok(msgHash.to0xHex())

proc logosdelivery_max_payload_size(
    self: LogosDelivery, contentTopicStr: string
): Future[Result[string, string]] {.ffi.} =
  ## Returns the largest payload in bytes as a decimal string for a topic.
  ## Callable before `start_node` and after `stop_node`.
  requireMessaging(self, "MaxPayloadSize"):
    return err(errMsg)

  let maxSize = self.messagingClient.maxPayloadSize(ContentTopic(contentTopicStr)).valueOr:
    return err("MaxPayloadSize failed: " & error)

  return ok($maxSize)

func parseHistoryPageOptions(
    node: JsonNode
): Result[tuple[cursor: Opt[WakuMessageHash], pageSize: uint64], string] =
  var cursor = Opt.none(WakuMessageHash)
  if node.hasKey("cursor") and node["cursor"].kind != JNull:
    if node["cursor"].kind != JString:
      return err("invalid cursor field")
    let parsedCursor = node["cursor"].getStr().hexToHash().valueOr:
        return err("invalid cursor hash: " & error)
    cursor = Opt.some(parsedCursor)

  var pageSize = DefaultHistoryPageSize
  if node.hasKey("pageSize") and node["pageSize"].kind != JNull:
    if node["pageSize"].kind != JInt:
      return err("invalid pageSize field")
    let rawPageSize = node["pageSize"].getBiggestInt()
    if rawPageSize <= 0 or rawPageSize > int64(MaxHistoryPageSize):
      return err("pageSize must be between 1 and " & $MaxHistoryPageSize)
    pageSize = uint64(rawPageSize)

  return ok((cursor: cursor, pageSize: pageSize))

proc parseQueryHistoryJson(
    queryJson: string
): Result[
    tuple[
      contentTopic: ContentTopic,
      timeRange: TimeRange,
      cursor: Opt[WakuMessageHash],
      pageSize: uint64,
    ],
    string,
] =
  let node =
    try:
      parseJson(queryJson)
    except CatchableError as e:
      return err("failed to parse history query JSON: " & e.msg)

  if node.kind != JObject:
    return err("history query JSON must be an object")

  if not node.hasKey("contentTopic") or node["contentTopic"].kind != JString:
    return err("missing or invalid contentTopic field")
  let contentTopic = ContentTopic(node["contentTopic"].getStr())

  let startTimeOpt = ?node.getProtoInt64("startTime")
  if startTimeOpt.isNone():
    return err("missing startTime field")
  let endTimeOpt = ?node.getProtoInt64("endTime")
  if endTimeOpt.isNone():
    return err("missing endTime field")

  let opts = ?parseHistoryPageOptions(node)
  return ok(
    (
      contentTopic: contentTopic,
      timeRange: TimeRange(startTime: startTimeOpt.get(), endTime: endTimeOpt.get()),
      cursor: opts.cursor,
      pageSize: opts.pageSize,
    )
  )

func encodeHistoryPage(page: HistoryPage): string =
  var messagesNode = newJArray()
  for item in page.messages:
    messagesNode.add(
      %*{"messageHash": item.messageHash.to0xHex(), "message": %item.message}
    )
  var root = %*{"messages": messagesNode}
  if page.cursor.isSome():
    root["cursor"] = %(page.cursor.get().to0xHex())
  return $root

proc logosdelivery_query_history(
    self: LogosDelivery, queryJson: string
): Future[Result[string, string]] {.ffi.} =
  ## Fetches one page of historical messages for a content topic and time range.
  ## Returns JSON with `messages` oldest first and an optional `cursor`.
  requireMessaging(self, "QueryHistory"):
    return err(errMsg)

  let parsed = parseQueryHistoryJson(queryJson).valueOr:
    return err("QueryHistory failed: " & error)

  let page = (
    await self.messagingClient.queryHistory(
      parsed.contentTopic, parsed.timeRange, parsed.cursor, parsed.pageSize
    )
  ).valueOr:
    return err("QueryHistory failed: " & error)

  return ok(encodeHistoryPage(page))
