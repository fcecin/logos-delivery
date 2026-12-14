import libp2p/crypto/crypto
{.push raises: [].}

import std/[algorithm, sequtils, sets, tables]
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

const PushRequestTimeout = chronos.seconds(5)
  ## The limit for the write of a request and the read of its reply together.

type WakuLightPushClient* = ref object
  rng*: crypto.Rng
  peerManager*: PeerManager
  pushRequestTimeout*: Duration = PushRequestTimeout
  failures: Table[PeerId, Moment]
    ## The time of the last failed request to each lightpush peer.
    ## A request that the peer accepts deletes the record of the peer.
  lastPeer: PeerId ## The peer of the last request.

proc new*(T: type WakuLightPushClient, peerManager: PeerManager, rng: crypto.Rng): T =
  WakuLightPushClient(peerManager: peerManager, rng: rng)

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

  when dest is Connection:
    # A request on a connection of the caller writes no failure record, because
    # a mix path can fail at a hop.
    let relayPeerCount = ?await wl.sendPushRequest(request, dest.peerId, Opt.some(dest))
  else:
    let peerId = when dest is RemotePeerInfo: dest.peerId else: dest
    wl.lastPeer = peerId
    if not wl.peerManager.switch.isConnected(peerId):
      # The dial can take `DefaultDialTimeout`, so `publish` writes the record before it.
      # A request that starts in that time then selects another peer.
      wl.failures[peerId] = Moment.now()
    let pushed = await wl.sendPushRequest(request, dest)
    if pushed.isOk():
      wl.failures.del(peerId)
    else:
      wl.failures[peerId] = Moment.now()
    let relayPeerCount = ?pushed

  return lightpushSuccessResult(relayPeerCount)

proc rankPeers(
    wl: WakuLightPushClient, peers: seq[RemotePeerInfo]
): seq[RemotePeerInfo] =
  ## `peers` in the order in which a request tries them.
  ## The connected peers with no failed request are first.
  ## Two groups follow. One has the connected peers with a failed request, and
  ## the other has the peers with no connection. The group of the peer of the last
  ## request is last, so the retries take turns between a peer that fails each
  ## request and a peer that does not answer a dial.
  ## In each group, a peer with no failed request is first, then the oldest failure.
  var preferred, failed, notConnected: seq[RemotePeerInfo]
  for peer in peers:
    if not wl.peerManager.switch.isConnected(peer.peerId):
      notConnected.add(peer)
    elif peer.peerId in wl.failures:
      failed.add(peer)
    else:
      preferred.add(peer)
  # `sort` is stable, and a peer with no failure record has the zero `Moment`.
  let byFailureTime = proc(a, b: RemotePeerInfo): int =
    cmp(wl.failures.getOrDefault(a.peerId), wl.failures.getOrDefault(b.peerId))
  failed.sort(byFailureTime)
  notConnected.sort(byFailureTime)
  if wl.peerManager.switch.isConnected(wl.lastPeer):
    return preferred & notConnected & failed
  return preferred & failed & notConnected

proc deleteStaleFailures(wl: WakuLightPushClient) =
  ## Deletes the failure record of each peer that is no longer a lightpush peer
  ## of this node.
  let peerStore = wl.peerManager.switch.peerStore
  let exclusive = wl.peerManager.exclusivePeers.getOrDefault(WakuLightPushCodec)
  for peerId in toSeq(wl.failures.keys):
    if not peerStore.hasPeer(peerId, WakuLightPushCodec) and
        not exclusive.anyIt(it.peerId == peerId):
      wl.failures.del(peerId)

proc selectPeer*(
    wl: WakuLightPushClient,
    shard: Opt[PubsubTopic] = Opt.none(PubsubTopic),
    exclude: HashSet[PeerId] = initHashSet[PeerId](),
): Opt[RemotePeerInfo] =
  ## The peer for the next request: the service slot peer, or else the first
  ## peer of `rankPeers`. The order is random among the peers that `rankPeers`
  ## does not order. A peer of `exclude` is never selected.
  let slotted = wl.peerManager.slotPeer(WakuLightPushCodec)
  if slotted.isSome() and slotted.get().peerId notin exclude:
    return slotted
  wl.deleteStaleFailures()
  for peer in wl.rankPeers(wl.peerManager.selectPeers(WakuLightPushCodec, shard)):
    if peer.peerId notin exclude:
      return Opt.some(peer)
  return Opt.none(RemotePeerInfo)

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
