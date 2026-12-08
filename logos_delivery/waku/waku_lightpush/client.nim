import libp2p/crypto/crypto
{.push raises: [].}

import std/sets, results, chronicles, chronos, metrics, stew/byteutils
import libp2p/peerid, libp2p/stream/connection
import
  ../waku_core/peers,
  ../waku_core/rpc_exchange,
  ../node/peer_manager,
  ../node/peer_manager/service_peer_selector,
  ../utils/requests,
  ../waku_core,
  ./common,
  ./protocol_metrics,
  ./rpc,
  ./rpc_codec

logScope:
  topics = "waku lightpush client"

const PushRequestTimeout = chronos.seconds(5)
  ## Default limit for writing a request and reading its reply on an opened
  ## stream (excludes `DefaultDialTimeout`). Matches `MixReplyTimeout` and leaves
  ## headroom for retries within `DeliveryWindow` (15 s).

type WakuLightPushClient* = ref object
  rng*: crypto.Rng
  peerManager*: PeerManager
  pushRequestTimeout*: Duration = PushRequestTimeout
    ## Mutable for tests; callers can also override the total dial + RPC budget
    ## per call via `publish(..., timeout = ...)`.
  selector: ServicePeerSelector

proc new*(T: type WakuLightPushClient, peerManager: PeerManager, rng: crypto.Rng): T =
  return WakuLightPushClient(
    peerManager: peerManager,
    rng: rng,
    selector: ServicePeerSelector.init(peerManager, WakuLightPushCodec),
  )

func isClientError(code: LightPushStatusCode): bool =
  ## Errors caused by the message or request rather than the service peer's
  ## health (malformed request, oversized message, RLN proof rejection, or
  ## duplicate message). These must not demote a healthy connected peer.
  return
    code in [
      LightPushErrorCode.BAD_REQUEST, LightPushErrorCode.PAYLOAD_TOO_LARGE,
      LightPushErrorCode.INVALID_MESSAGE,
    ]

## Short log string for peer identifiers (overloads for convenience)
func shortPeerId(peer: PeerId): string =
  shortLog(peer)

func shortPeerId(peer: RemotePeerInfo): string =
  shortLog(peer.peerId)

proc mapExchangeError(
    peerId: string, error: RpcExchangeError, hasConn: bool
): WakuLightPushResult =
  case error.kind
  of RpcExchangeErrorKind.TimedOutBeforeWrite:
    if hasConn:
      logos_delivery_lightpush_v3_errors.inc(labelValues = [writeFailure])
    else:
      logos_delivery_lightpush_v3_errors.inc(labelValues = [dialFailure])
    debug "Lightpush request timed out before writing request",
      peerId = peerId, error = error.detail
    return lightpushResultServiceUnavailable(
      "Lightpush request timed out before writing request",
      PublishLocalErrorCode.DialFailure,
    )
  of RpcExchangeErrorKind.WriteTimedOut, RpcExchangeErrorKind.WriteFailed:
    logos_delivery_lightpush_v3_errors.inc(labelValues = [writeFailure])
    debug "Lightpush request failed",
      peerId = peerId, phase = "write_request", error = error.detail
    let desc = "Failed to write request to peer: " & error.detail
    if error.kind == RpcExchangeErrorKind.WriteTimedOut:
      return lightpushResultServiceUnavailable(
        desc, PublishLocalErrorCode.RequestWriteFailed
      )
    return lightpushResultInternalError(desc, PublishLocalErrorCode.RequestWriteFailed)
  of RpcExchangeErrorKind.ReadTimedOut, RpcExchangeErrorKind.ReadFailed:
    logos_delivery_lightpush_v3_errors.inc(labelValues = [readFailure])
    debug "Lightpush request failed",
      peerId = peerId, phase = "read_response", error = error.detail
    let desc = "Failed to read response from peer: " & error.detail
    if error.kind == RpcExchangeErrorKind.ReadTimedOut:
      return lightpushResultServiceUnavailable(
        desc, PublishLocalErrorCode.ResponseReadFailed
      )
    return lightpushResultInternalError(desc, PublishLocalErrorCode.ResponseReadFailed)

proc sendPushRequest(
    wl: WakuLightPushClient,
    req: LightPushRequest,
    peer: PeerId | RemotePeerInfo,
    conn: Opt[Connection] = Opt.none(Connection),
    timeout: Opt[Duration] = Opt.none(Duration),
): Future[WakuLightPushResult] {.async.} =
  let budget = RpcBudget.init(timeout, wl.pushRequestTimeout)

  let connection = conn.valueOr:
    let dialTimeout = budget.remainingForDial(DefaultDialTimeout).valueOr:
      logos_delivery_lightpush_v3_errors.inc(labelValues = [dialFailure])
      debug "Lightpush request timed out before dial", peerId = shortPeerId(peer)
      return lightpushResultServiceUnavailable(
        "Lightpush request timed out before dial", PublishLocalErrorCode.DialFailure
      )
    (await wl.peerManager.dialPeer(peer, WakuLightPushCodec, dialTimeout = dialTimeout)).valueOr:
      logos_delivery_lightpush_v3_errors.inc(labelValues = [dialFailure])
      if budget.expired():
        debug "Lightpush dial timed out", peerId = shortPeerId(peer)
        return lightpushResultServiceUnavailable(
          "Lightpush dial timed out: " & $peer, PublishLocalErrorCode.DialFailure
        )
      return lighpushErrorResult(
        LightPushErrorCode.NO_PEERS_TO_RELAY,
        dialFailure & ": " & $peer & " is not accessible",
        PublishLocalErrorCode.DialFailure,
      )

  var decodedReply = false
  defer:
    await finishStream(connection, graceful = decodedReply)

  let rpcTimeout = budget.remainingForRpc()
  if rpcTimeout <= ZeroDuration:
    return mapExchangeError(
      shortPeerId(peer),
      RpcExchangeError(
        kind: RpcExchangeErrorKind.TimedOutBeforeWrite,
        detail: "budget expired before write",
      ),
      hasConn = conn.isSome(),
    )

  let buffer = (
    await exchangeRpc(connection, req.encode(), DefaultMaxPushResponseSize, rpcTimeout)
  ).valueOr:
    return mapExchangeError(shortPeerId(peer), error, hasConn = conn.isSome())

  let response = LightpushResponse.decode(buffer).valueOr:
    debug "Failed to decode response"
    logos_delivery_lightpush_v3_errors.inc(labelValues = [decodeRpcFailure])
    return lightpushResultInternalError(
      decodeRpcFailure, PublishLocalErrorCode.ResponseDecodeFailed
    )
  decodedReply = true

  # Rate-limited, oversized and undecodable requests are rejected before the
  # requestId is read, so the service answers with the placeholder id "N/A".
  if response.requestId != req.requestId and
      response.statusCode notin
      [LightPushErrorCode.TOO_MANY_REQUESTS, LightPushErrorCode.PAYLOAD_TOO_LARGE] and
      not (
        response.statusCode == LightPushErrorCode.BAD_REQUEST and
        response.requestId == UnknownRequestId
      ):
    debug "Response failure, requestId mismatch",
      requestId = req.requestId, responseRequestId = response.requestId
    return lightpushResultInternalError(
      "response failure, requestId mismatch",
      PublishLocalErrorCode.ResponseRequestIdMismatch,
    )

  return toPushResult(response)

proc publish*(
    wl: WakuLightPushClient,
    pubSubTopic: Opt[PubsubTopic] = Opt.none(PubsubTopic),
    wakuMessage: WakuMessage,
    dest: Connection | PeerId | RemotePeerInfo,
    timeout: Opt[Duration] = Opt.none(Duration),
): Future[WakuLightPushResult] {.async, gcsafe.} =
  let message = ensureTimestampSet(wakuMessage)

  let msgHash = computeMessageHash(pubSubTopic.get(""), message).to0xHex()

  let peerIdStr =
    when dest is Connection:
      shortPeerId(dest.peerId)
    else:
      shortPeerId(dest)

  debug "Publish",
    myPeerId = wl.peerManager.switch.peerInfo.peerId,
    peerId = peerIdStr,
    msg_hash = msgHash,
    sentTime = getNowInNanosecondTime()

  let request = LightpushRequest(
    requestId: generateRequestId(wl.rng), pubsubTopic: pubSubTopic, message: message
  )

  when dest is Connection:
    # A request on a connection of the caller writes no failure record, because
    # a mix path can fail at a hop.
    let relayPeerCount =
      ?await wl.sendPushRequest(request, dest.peerId, Opt.some(dest), timeout)
  else:
    if timeout.isSome() and timeout.get() <= ZeroDuration:
      # Already-expired caller budget must fail without touching the peer or
      # demoting it in `selector`.
      let relayPeerCount = ?await wl.sendPushRequest(request, dest, timeout = timeout)
      return lightpushSuccessResult(relayPeerCount)
    let peerId = when dest is RemotePeerInfo: dest.peerId else: dest
    let mark = wl.selector.recordAttemptStart(peerId)
    let pushed = await wl.sendPushRequest(request, dest, timeout = timeout)
    let outcome =
      if pushed.isOk():
        AttemptOutcome.Succeeded
      elif isClientError(pushed.error.code):
        AttemptOutcome.Neutral
      else:
        AttemptOutcome.Failed
    wl.selector.recordAttemptOutcome(mark, outcome)
    let relayPeerCount = ?pushed

  return lightpushSuccessResult(relayPeerCount)

proc hasPeer*(
    wl: WakuLightPushClient,
    shard: Opt[PubsubTopic] = Opt.none(PubsubTopic),
    exclude: HashSet[PeerId] = default(HashSet[PeerId]),
): bool =
  ## True when at least one unexcluded lightpush service peer is available for `shard`.
  return wl.selector.hasPeer(shard, exclude)

proc selectPeer*(
    wl: WakuLightPushClient,
    shard: Opt[PubsubTopic] = Opt.none(PubsubTopic),
    exclude: HashSet[PeerId] = default(HashSet[PeerId]),
): Opt[RemotePeerInfo] =
  ## Selects the lightpush peer for the next request, skipping `exclude`.
  ## See `ServicePeerSelector.selectPeer`.
  return wl.selector.selectPeer(shard, exclude)

proc publishToAny*(
    wl: WakuLightPushClient, pubsubTopic: PubsubTopic, wakuMessage: WakuMessage
): Future[WakuLightPushResult] {.async, gcsafe.} =
  ## Like `publish`, but selects a lightpush peer automatically via `selectPeer`.
  let peer = wl.selectPeer().valueOr:
    return lighpushErrorResult(
      LightPushErrorCode.NO_PEERS_TO_RELAY, "no suitable remote peers",
      PublishLocalErrorCode.NoServicePeer,
    )
  return await wl.publish(Opt.some(pubsubTopic), wakuMessage, peer)

proc publishWithConn*(
    wl: WakuLightPushClient,
    pubSubTopic: PubsubTopic,
    message: WakuMessage,
    conn: Connection,
    destPeer: PeerId,
): Future[WakuLightPushResult] {.async, gcsafe.} =
  return await wl.publish(Opt.some(pubSubTopic), message, conn)
