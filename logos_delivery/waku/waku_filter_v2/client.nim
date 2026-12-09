import results, libp2p/crypto/crypto
## Waku Filter client for subscribing and receiving filtered messages

{.push raises: [].}

import
  chronicles, chronos, libp2p/protocols/protocol, stew/byteutils, brokers/broker_context

import
  logos_delivery/waku/[node/peer_manager, waku_core, api/events/filter_subscribe_events],
  ./common,
  ./protocol_metrics,
  ./rpc_codec,
  ./rpc

logScope:
  topics = "waku filter client"

const FilterRequestTimeout = chronos.seconds(5)
  ## Default limit for writing a filter request and reading its reply on an opened stream.

const CloseWithEofTimeout = chronos.seconds(1)
  ## Bounds `closeWithEOF` after a reply so a peer that omits FIN cannot stall teardown.

type WakuFilterClient* = ref object of LPProtocol
  brokerCtx: BrokerContext
  rng: crypto.Rng
  peerManager: PeerManager
  pushHandlers: seq[FilterPushHandler]
  filterRequestTimeout: Duration = FilterRequestTimeout
    ## Default RPC timeout on an opened stream, overridable via `timeout` per call.

func generateRequestId(rng: crypto.Rng): string =
  var bytes: array[10, byte]
  rng.generate(bytes)
  return byteutils.toHex(bytes)

proc timeLeft(timeout: Duration, start: Moment): Duration =
  ## Remaining part of `timeout` for a wait that started at `start`.
  if timeout.isInfinite():
    return timeout
  return timeout - (Moment.now() - start)

proc phaseTimeout(
    timeout: Opt[Duration], start: Moment, defaultLimit: Duration
): Duration =
  let limit = timeout.valueOr:
    return defaultLimit
  return timeLeft(limit, start)

proc dialFilterPeer(
    wfc: WakuFilterClient,
    servicePeer: RemotePeerInfo,
    timeout: Opt[Duration],
    start: Moment,
): Future[Result[Connection, FilterSubscribeError]] {.
    async: (raises: [CancelledError])
.} =
  let dialTimeout =
    min(phaseTimeout(timeout, start, DefaultDialTimeout), DefaultDialTimeout)
  if dialTimeout <= ZeroDuration:
    debug "Filter timed out before dial", peerId = shortLog(servicePeer.peerId)
    return err(FilterSubscribeError.serviceUnavailable("Filter timed out before dial"))

  let connOpt =
    try:
      await wfc.peerManager.dialPeer(servicePeer, WakuFilterSubscribeCodec, dialTimeout)
    except CancelledError as exc:
      raise exc
    except CatchableError as exc:
      debug "Filter dial failed", peerId = shortLog(servicePeer.peerId), error = exc.msg
      logos_delivery_filter_errors.inc(labelValues = [dialFailure])
      return err(FilterSubscribeError.badResponse("failed to dialPeer: " & exc.msg))

  let connection = connOpt.valueOr:
    logos_delivery_filter_errors.inc(labelValues = [dialFailure])
    if phaseTimeout(timeout, start, DefaultDialTimeout) <= ZeroDuration:
      debug "Filter dial timed out",
        peerId = shortLog(servicePeer.peerId), dialTimeout = dialTimeout
      return err(
        FilterSubscribeError.serviceUnavailable(
          "Filter dial timed out: " & $servicePeer
        )
      )
    debug "Filter dial failed", peerId = shortLog(servicePeer.peerId)
    return err(FilterSubscribeError.peerDialFailure($servicePeer))

  return ok(connection)

proc sendSubscribeRequest(
    wfc: WakuFilterClient,
    servicePeer: RemotePeerInfo,
    filterSubscribeRequest: FilterSubscribeRequest,
    timeout: Opt[Duration] = Opt.none(Duration),
): Future[FilterSubscribeResult] {.async: (raises: [CancelledError]).} =
  trace "Sending filter subscribe request",
    peerId = shortLog(servicePeer.peerId), filterSubscribeRequest

  let start = Moment.now()
  let connection = (await wfc.dialFilterPeer(servicePeer, timeout, start)).valueOr:
    return err(error)

  var replied = false
  defer:
    if replied:
      if not await noCancel connection.closeWithEOF().withTimeout(CloseWithEofTimeout):
        trace "Filter stream closeWithEOF timed out",
          peerId = shortLog(servicePeer.peerId)
    else:
      await connection.reset()

  let rpcTimeout = phaseTimeout(timeout, start, wfc.filterRequestTimeout)
  if rpcTimeout <= ZeroDuration:
    debug "Filter timed out before write", peerId = shortLog(servicePeer.peerId)
    logos_delivery_filter_errors.inc(labelValues = [writeFailure])
    return err(FilterSubscribeError.serviceUnavailable("Filter timed out before write"))

  let rpcStart = Moment.now()
  try:
    await connection.writeLP(filterSubscribeRequest.encode()).wait(rpcTimeout)
  except AsyncTimeoutError:
    debug "Filter write timed out",
      peerId = shortLog(servicePeer.peerId), timeout = rpcTimeout
    logos_delivery_filter_errors.inc(labelValues = [writeFailure])
    return err(
      FilterSubscribeError.serviceUnavailable(
        "Filter write timed out after: " & $rpcTimeout
      )
    )
  except LPStreamError as exc:
    debug "Filter write failed", peerId = shortLog(servicePeer.peerId), error = exc.msg
    logos_delivery_filter_errors.inc(labelValues = [writeFailure])
    return err(FilterSubscribeError.badResponse("Filter write failed: " & exc.msg))

  let readTimeout = timeLeft(rpcTimeout, rpcStart)
  if readTimeout <= ZeroDuration:
    debug "Filter read timed out",
      peerId = shortLog(servicePeer.peerId), timeout = rpcTimeout
    logos_delivery_filter_errors.inc(labelValues = [readFailure])
    return err(
      FilterSubscribeError.serviceUnavailable(
        "Filter read timed out after: " & $rpcTimeout
      )
    )

  var respBuf: seq[byte]
  try:
    respBuf = await connection.readLp(DefaultMaxSubscribeResponseSize).wait(readTimeout)
  except AsyncTimeoutError:
    debug "Filter read timed out",
      peerId = shortLog(servicePeer.peerId), timeout = rpcTimeout
    logos_delivery_filter_errors.inc(labelValues = [readFailure])
    return err(
      FilterSubscribeError.serviceUnavailable(
        "Filter read timed out after: " & $rpcTimeout
      )
    )
  except LPStreamError as exc:
    debug "Filter read failed", peerId = shortLog(servicePeer.peerId), error = exc.msg
    logos_delivery_filter_errors.inc(labelValues = [readFailure])
    return err(FilterSubscribeError.badResponse("Filter read failed: " & exc.msg))

  replied = true

  let response = FilterSubscribeResponse.decode(respBuf).valueOr:
    trace "Failed to decode filter subscribe response", servicePeer
    logos_delivery_filter_errors.inc(labelValues = [decodeRpcFailure])
    return err(FilterSubscribeError.badResponse(decodeRpcFailure))

  # DOS protection rate limit checks does not know about request id
  if response.statusCode != FilterSubscribeErrorKind.TOO_MANY_REQUESTS.uint32 and
      response.requestId != filterSubscribeRequest.requestId:
    trace "Filter subscribe response requestId mismatch", servicePeer, response
    logos_delivery_filter_errors.inc(labelValues = [requestIdMismatch])
    return err(FilterSubscribeError.badResponse(requestIdMismatch))

  if response.statusCode != 200:
    trace "Filter subscribe error response", servicePeer, response
    logos_delivery_filter_errors.inc(labelValues = [errorResponse])
    let cause =
      if response.statusDesc.isSome():
        response.statusDesc.get()
      else:
        "filter subscribe error"
    return err(FilterSubscribeError.parse(response.statusCode, cause = cause))

  return ok()

proc ping*(
    wfc: WakuFilterClient,
    servicePeer: RemotePeerInfo,
    timeout: Opt[Duration] = Opt.none(Duration),
): Future[FilterSubscribeResult] {.async: (raises: [CancelledError]).} =
  ## Pings `servicePeer` with the optional dial + RPC `timeout` budget.
  debug "Sending ping", peerId = shortLog(servicePeer.peerId)
  let requestId = generateRequestId(wfc.rng)
  let filterSubscribeRequest = FilterSubscribeRequest.ping(requestId)
  return await wfc.sendSubscribeRequest(servicePeer, filterSubscribeRequest, timeout)

proc subscribe*(
    wfc: WakuFilterClient,
    servicePeer: RemotePeerInfo,
    pubsubTopic: PubsubTopic,
    contentTopics: ContentTopic | seq[ContentTopic],
    timeout: Opt[Duration] = Opt.none(Duration),
): Future[FilterSubscribeResult] {.async: (raises: [CancelledError]).} =
  var contentTopicSeq: seq[ContentTopic]
  when contentTopics is seq[ContentTopic]:
    contentTopicSeq = contentTopics
  else:
    contentTopicSeq = @[contentTopics]

  let requestId = generateRequestId(wfc.rng)
  let filterSubscribeRequest = FilterSubscribeRequest.subscribe(
    requestId = requestId, pubsubTopic = pubsubTopic, contentTopics = contentTopicSeq
  )

  ?await wfc.sendSubscribeRequest(servicePeer, filterSubscribeRequest, timeout)

  OnFilterSubscribeEvent.emit(wfc.brokerCtx, pubsubTopic, contentTopicSeq)

  return ok()

proc unsubscribe*(
    wfc: WakuFilterClient,
    servicePeer: RemotePeerInfo,
    pubsubTopic: PubsubTopic,
    contentTopics: ContentTopic | seq[ContentTopic],
    timeout: Opt[Duration] = Opt.none(Duration),
): Future[FilterSubscribeResult] {.async: (raises: [CancelledError]).} =
  var contentTopicSeq: seq[ContentTopic]
  when contentTopics is seq[ContentTopic]:
    contentTopicSeq = contentTopics
  else:
    contentTopicSeq = @[contentTopics]

  let requestId = generateRequestId(wfc.rng)
  let filterSubscribeRequest = FilterSubscribeRequest.unsubscribe(
    requestId = requestId, pubsubTopic = pubsubTopic, contentTopics = contentTopicSeq
  )

  ?await wfc.sendSubscribeRequest(servicePeer, filterSubscribeRequest, timeout)

  OnFilterUnSubscribeEvent.emit(wfc.brokerCtx, pubsubTopic, contentTopicSeq)

  return ok()

proc unsubscribeAll*(
    wfc: WakuFilterClient,
    servicePeer: RemotePeerInfo,
    timeout: Opt[Duration] = Opt.none(Duration),
): Future[FilterSubscribeResult] {.async: (raises: [CancelledError]).} =
  let requestId = generateRequestId(wfc.rng)
  let filterSubscribeRequest =
    FilterSubscribeRequest.unsubscribeAll(requestId = requestId)

  return await wfc.sendSubscribeRequest(servicePeer, filterSubscribeRequest, timeout)

proc registerPushHandler*(wfc: WakuFilterClient, handler: FilterPushHandler) =
  wfc.pushHandlers.add(handler)

proc initProtocolHandler(wfc: WakuFilterClient) =
  proc handler(conn: Connection, proto: string) {.async: (raises: [CancelledError]).} =
    ## Notice that the client component is acting as a server of WakuFilterPushCodec messages
    while not conn.atEof():
      var buf: seq[byte]
      try:
        buf = await conn.readLp(int(DefaultMaxPushSize))
      except CancelledError, LPStreamError:
        debug "Error while reading conn", error = getCurrentExceptionMsg()

      let msgPush = MessagePush.decode(buf).valueOr:
        debug "Failed to decode message push", peerId = conn.peerId, error = $error
        logos_delivery_filter_errors.inc(labelValues = [decodeRpcFailure])
        return

      let msg_hash =
        computeMessageHash(msgPush.pubsubTopic, msgPush.wakuMessage).to0xHex()

      trace "Received message push",
        peerId = conn.peerId,
        msg_hash,
        payload = shortLog(msgPush.wakuMessage.payload),
        pubsubTopic = msgPush.pubsubTopic,
        content_topic = msgPush.wakuMessage.contentTopic,
        conn

      for handler in wfc.pushHandlers:
        asyncSpawn handler(msgPush.pubsubTopic, msgPush.wakuMessage)

      # Protocol specifies no response for now

  wfc.handler = handler
  wfc.codec = WakuFilterPushCodec

proc new*(T: type WakuFilterClient, peerManager: PeerManager, rng: crypto.Rng): T =
  let brokerCtx = globalBrokerContext()
  let wfc = WakuFilterClient(
    brokerCtx: brokerCtx, rng: rng, peerManager: peerManager, pushHandlers: @[]
  )
  wfc.initProtocolHandler()
  return wfc
