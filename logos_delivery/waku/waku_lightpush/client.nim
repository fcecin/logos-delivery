import libp2p/crypto/crypto
{.push raises: [].}

import results, chronicles, chronos, metrics, stew/byteutils
import libp2p/peerid, libp2p/stream/connection
import
  ../waku_core/peers,
  ../node/peer_manager,
  ../utils/requests,
  ../waku_core,
  ./common,
  ./protocol_metrics,
  ./rpc,
  ./rpc_codec

logScope:
  topics = "waku lightpush client"

const PushRequestTimeout = DefaultDialTimeout
  ## The limit for the write of a request and the read of its reply together.
  ## The node waits for a reply as long as it waits for a connection.

type WakuLightPushClient* = ref object
  rng*: crypto.Rng
  peerManager*: PeerManager
  pushRequestTimeout*: Duration = PushRequestTimeout

proc new*(T: type WakuLightPushClient, peerManager: PeerManager, rng: crypto.Rng): T =
  WakuLightPushClient(peerManager: peerManager, rng: rng)

const RequestFaults = [
  LightPushErrorCode.BAD_REQUEST, LightPushErrorCode.PAYLOAD_TOO_LARGE,
  LightPushErrorCode.INVALID_MESSAGE,
] ## A lightpush peer refuses a request with these codes.

func isRequestFault(error: ErrorStatus): bool =
  ## True for an error of the request, which shows no fault of the peer.
  ## An RLN rejection is not one, because the RLN state of the peer can cause it.
  return
    error.code in RequestFaults and
    error.localErrorCode != PublishLocalErrorCode.RlnRejectedByService

## Short log string for peer identifiers (overloads for convenience)
func shortPeerId(peer: PeerId): string =
  shortLog(peer)

func shortPeerId(peer: RemotePeerInfo): string =
  shortLog(peer.peerId)

proc sendPushRequest(
    wl: WakuLightPushClient,
    req: LightPushRequest,
    peer: PeerId | RemotePeerInfo,
    conn: Opt[Connection] = Opt.none(Connection),
): Future[WakuLightPushResult] {.async.} =
  let connection = conn.valueOr:
    (await wl.peerManager.dialPeer(peer, WakuLightPushCodec)).valueOr:
      logos_delivery_lightpush_v3_errors.inc(labelValues = [dialFailure])
      return lighpushErrorResult(
        LightPushErrorCode.NO_PEERS_TO_RELAY,
        dialFailure & ": " & $peer & " is not accessible",
        PublishLocalErrorCode.DialFailure,
      )

  var receivedReply = false
  defer:
    if receivedReply:
      await connection.closeWithEOF()
    else:
      # `closeWithEOF` waits for the peer, and this peer gave no reply.
      await connection.reset()

  var requestWritten = false
  proc exchange(): Future[seq[byte]] {.
      async: (raises: [CancelledError, LPStreamError])
  .} =
    await connection.writeLP(req.encode())
    requestWritten = true
    return await connection.readLp(DefaultMaxPushResponseSize)

  var buffer: seq[byte]
  try:
    buffer = await exchange().wait(wl.pushRequestTimeout)
    receivedReply = true
  except LPStreamError, AsyncTimeoutError:
    let (phase, code) =
      if requestWritten:
        ("read response from", PublishLocalErrorCode.ResponseReadFailed)
      else:
        ("write request to", PublishLocalErrorCode.RequestWriteFailed)
    let detail = getCurrentExceptionMsg()
    debug "Lightpush request failed", phase = phase, error = detail
    return lightpushResultInternalError("Failed to " & phase & " peer: " & detail, code)

  let response = LightpushResponse.decode(buffer).valueOr:
    debug "Failed to decode response"
    logos_delivery_lightpush_v3_errors.inc(labelValues = [decodeRpcFailure])
    return lightpushResultInternalError(
      decodeRpcFailure, PublishLocalErrorCode.ResponseDecodeFailed
    )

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

  let relayPeerCount =
    when dest is Connection:
      # The connection of the caller can be a mix path, where a hop can fail.
      ?await wl.sendPushRequest(request, dest.peerId, Opt.some(dest))
    else:
      (await wl.sendPushRequest(request, dest)).valueOr:
        if not error.isRequestFault():
          wl.peerManager.recordFailedRequest(
            when dest is PeerId: dest else: dest.peerId
          )
        return err(error)

  return lightpushSuccessResult(relayPeerCount)

proc publishToAny*(
    wl: WakuLightPushClient, pubsubTopic: PubsubTopic, wakuMessage: WakuMessage
): Future[WakuLightPushResult] {.async, gcsafe.} =
  # Like publish, but selects a peer automatically from the peer manager
  let peer = wl.peerManager.selectPeer(WakuLightPushCodec).valueOr:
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
