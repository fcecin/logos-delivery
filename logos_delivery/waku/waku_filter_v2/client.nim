import results, libp2p/crypto/crypto
## Waku Filter client for subscribing and receiving filtered messages

{.push raises: [].}

import
  std/sets,
  chronicles,
  chronos,
  libp2p/peerid,
  libp2p/protocols/protocol,
  stew/byteutils,
  brokers/broker_context

import
  logos_delivery/waku/[
    node/peer_manager,
    node/peer_manager/service_peer_selector,
    waku_core,
    waku_core/rpc_exchange,
    api/events/filter_subscribe_events,
  ],
  ./common,
  ./protocol_metrics,
  ./rpc_codec,
  ./rpc

logScope:
  topics = "waku filter client"

const FilterRequestTimeout = chronos.seconds(5)
  ## Default limit for writing a filter request and reading its reply on an
  ## opened stream (excludes `DefaultDialTimeout`). Matches `EdgeFilterPingTimeout`
  ## and `FilterOpTimeout` so edge subscriptions rotate promptly off silent peers.

type WakuFilterClient* = ref object of LPProtocol
  brokerCtx: BrokerContext
  rng: crypto.Rng
  peerManager: PeerManager
  pushHandlers: seq[FilterPushHandler]
  filterRequestTimeout*: Duration = FilterRequestTimeout
    ## Mutable for tests; callers can also override the total dial + RPC budget
    ## per call via `timeout`.
  selector: ServicePeerSelector

func generateRequestId(rng: crypto.Rng): string =
  var bytes: array[10, byte]
  rng.generate(bytes)
  return byteutils.toHex(bytes)

proc mapExchangeError(peerId: PeerId, error: RpcExchangeError): FilterSubscribeResult =
  case error.kind
  of RpcExchangeErrorKind.TimedOutBeforeWrite:
    logos_delivery_filter_errors.inc(labelValues = [dialFailure])
    debug "Filter request timed out before writing request",
      peerId = shortLog(peerId), error = error.detail
    return err(
      FilterSubscribeError.serviceUnavailable(
        "Filter request timed out before writing request"
      )
    )
  of RpcExchangeErrorKind.WriteTimedOut, RpcExchangeErrorKind.WriteFailed:
    logos_delivery_filter_errors.inc(labelValues = [writeFailure])
    debug "Filter request failed",
      peerId = shortLog(peerId), phase = "write_request", error = error.detail
    let desc = "Failed to write request to peer: " & error.detail
    if error.kind == RpcExchangeErrorKind.WriteTimedOut:
      return err(FilterSubscribeError.serviceUnavailable(desc))
    return err(FilterSubscribeError.badResponse(desc))
  of RpcExchangeErrorKind.ReadTimedOut, RpcExchangeErrorKind.ReadFailed:
    logos_delivery_filter_errors.inc(labelValues = [readFailure])
    debug "Filter request failed",
      peerId = shortLog(peerId), phase = "read_response", error = error.detail
    let desc = "Failed to read response from peer: " & error.detail
    if error.kind == RpcExchangeErrorKind.ReadTimedOut:
      return err(FilterSubscribeError.serviceUnavailable(desc))
    return err(FilterSubscribeError.badResponse(desc))

proc sendSubscribeRequestImpl(
    wfc: WakuFilterClient,
    servicePeer: RemotePeerInfo,
    filterSubscribeRequest: FilterSubscribeRequest,
    timeout: Opt[Duration] = Opt.none(Duration),
): Future[FilterSubscribeResult] {.async: (raises: [CancelledError]).} =
  trace "Sending filter subscribe request",
    peerId = servicePeer.peerId, filterSubscribeRequest

  let budget = RpcBudget.init(timeout, wfc.filterRequestTimeout)
  let dialTimeout = budget.remainingForDial(DefaultDialTimeout).valueOr:
    debug "Filter request timed out before dial", peerId = shortLog(servicePeer.peerId)
    logos_delivery_filter_errors.inc(labelValues = [dialFailure])
    return err(
      FilterSubscribeError.serviceUnavailable("Filter request timed out before dial")
    )

  let connOpt =
    try:
      await wfc.peerManager.dialPeer(
        servicePeer, WakuFilterSubscribeCodec, dialTimeout = dialTimeout
      )
    except CancelledError as exc:
      raise exc
    except CatchableError as exc:
      trace "Failed to dial filter peer",
        peerId = shortLog(servicePeer.peerId), error = exc.msg
      logos_delivery_filter_errors.inc(labelValues = [dialFailure])
      return err(FilterSubscribeError.badResponse("failed to dialPeer: " & exc.msg))

  let connection = connOpt.valueOr:
    logos_delivery_filter_errors.inc(labelValues = [dialFailure])
    if budget.expired():
      debug "Filter dial timed out", peerId = shortLog(servicePeer.peerId)
      return err(
        FilterSubscribeError.serviceUnavailable(
          "Filter dial timed out: " & $servicePeer
        )
      )
    trace "Failed to dial filter service peer", servicePeer
    return err(FilterSubscribeError.peerDialFailure($servicePeer))

  var decodedReply = false
  defer:
    await finishStream(connection, graceful = decodedReply)

  let rpcTimeout = budget.remainingForRpc()
  if rpcTimeout <= ZeroDuration:
    return mapExchangeError(
      servicePeer.peerId,
      RpcExchangeError(
        kind: RpcExchangeErrorKind.TimedOutBeforeWrite,
        detail: "budget expired before write",
      ),
    )

  let respBuf = (
    await exchangeRpc(
      connection,
      filterSubscribeRequest.encode(),
      DefaultMaxSubscribeResponseSize,
      rpcTimeout,
    )
  ).valueOr:
    return mapExchangeError(servicePeer.peerId, error)

  let response = FilterSubscribeResponse.decode(respBuf).valueOr:
    trace "Failed to decode filter subscribe response", servicePeer
    logos_delivery_filter_errors.inc(labelValues = [decodeRpcFailure])
    return err(FilterSubscribeError.badResponse(decodeRpcFailure))
  decodedReply = true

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

func isClientError(kind: FilterSubscribeErrorKind): bool =
  ## Errors caused by the request or missing subscription rather than the
  ## service peer's health. These must not demote a healthy connected peer.
  return
    kind in {FilterSubscribeErrorKind.BAD_REQUEST, FilterSubscribeErrorKind.NOT_FOUND}

proc sendSubscribeRequest(
    wfc: WakuFilterClient,
    servicePeer: RemotePeerInfo,
    filterSubscribeRequest: FilterSubscribeRequest,
    timeout: Opt[Duration] = Opt.none(Duration),
): Future[FilterSubscribeResult] {.async: (raises: [CancelledError]).} =
  # Already-expired caller budget fails before dialing and must not demote the peer.
  if timeout.isSome() and timeout.get() <= ZeroDuration:
    return
      await wfc.sendSubscribeRequestImpl(servicePeer, filterSubscribeRequest, timeout)

  # Only SUBSCRIBE and SUBSCRIBER_PING measure whether a peer can serve filter
  # traffic; best-effort UNSUBSCRIBE / UNSUBSCRIBE_ALL must neither clear nor
  # write peer health or fallback turn-taking state.
  let isSubscribe =
    filterSubscribeRequest.filterSubscribeType == FilterSubscribeType.SUBSCRIBE
  let tracksHealth =
    isSubscribe or
    filterSubscribeRequest.filterSubscribeType == FilterSubscribeType.SUBSCRIBER_PING
  if not tracksHealth:
    return
      await wfc.sendSubscribeRequestImpl(servicePeer, filterSubscribeRequest, timeout)

  let mark = wfc.selector.recordAttemptStart(servicePeer.peerId)
  let res =
    await wfc.sendSubscribeRequestImpl(servicePeer, filterSubscribeRequest, timeout)
  let outcome =
    if res.isOk():
      # A successful ping only proves an existing subscription is alive, not that
      # the peer can accept new SUBSCRIBE requests (e.g. max criteria on another shard).
      if isSubscribe: AttemptOutcome.Succeeded else: AttemptOutcome.Neutral
    elif isClientError(res.error.kind):
      AttemptOutcome.Neutral
    else:
      AttemptOutcome.Failed
  wfc.selector.recordAttemptOutcome(mark, outcome)
  return res

proc selectPeers*(
    wfc: WakuFilterClient,
    shard: Opt[PubsubTopic] = Opt.none(PubsubTopic),
    exclude: HashSet[PeerId] = default(HashSet[PeerId]),
    prefer: HashSet[PeerId] = default(HashSet[PeerId]),
): seq[RemotePeerInfo] =
  ## Selects filter service peers for `shard`, excluding `exclude` and
  ## prioritizing `prefer` among unfailed connected peers. Does not prepend the
  ## service slot peer. See `ServicePeerSelector.selectPeers`.
  return wfc.selector.selectPeers(shard, exclude, prefer)

proc selectPeer*(
    wfc: WakuFilterClient,
    shard: Opt[PubsubTopic] = Opt.none(PubsubTopic),
    exclude: HashSet[PeerId] = default(HashSet[PeerId]),
): Opt[RemotePeerInfo] =
  ## Selects the filter peer for the next request, skipping `exclude`.
  ## See `ServicePeerSelector.selectPeer`.
  return wfc.selector.selectPeer(shard, exclude)

proc ping*(
    wfc: WakuFilterClient, servicePeer: RemotePeerInfo, timeout = chronos.seconds(0)
): Future[FilterSubscribeResult] {.async: (raises: [CancelledError]).} =
  ## Pings `servicePeer`. `timeout <= ZeroDuration` uses `wfc.filterRequestTimeout`
  ## (kept as `Duration` for signature compatibility).
  debug "Sending ping", servicePeer = shortLog($servicePeer)
  let requestId = generateRequestId(wfc.rng)
  let filterSubscribeRequest = FilterSubscribeRequest.ping(requestId)
  let effectiveTimeout =
    if timeout > ZeroDuration:
      Opt.some(timeout)
    else:
      Opt.none(Duration)
  return await wfc.sendSubscribeRequest(
    servicePeer, filterSubscribeRequest, effectiveTimeout
  )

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
    brokerCtx: brokerCtx,
    rng: rng,
    peerManager: peerManager,
    pushHandlers: @[],
    selector: ServicePeerSelector.init(peerManager, WakuFilterSubscribeCodec),
  )
  wfc.initProtocolHandler()
  return wfc
