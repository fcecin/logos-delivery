import std/sets
import chronicles, chronos, results, metrics, brokers/broker_context
import logos_delivery/waku/waku_core, logos_delivery/waku/waku
import logos_delivery/waku/api/publish
import logos_delivery/messaging/messaging_metrics
from logos_delivery/waku/node/peer_manager import DefaultDialTimeout

import ./[delivery_task, send_processor]

logScope:
  topics = "send service lightpush processor"

const ResendTimeout = chronos.seconds(5)
  ## Bounds one whole resend, from the dial to the reply.

const LightpushExchangeTimeout = DefaultDialTimeout
  ## Bounds the request write and reply after the stream opens.
  ## The node waits for a reply as long as it waits for a connection.

type LightpushSendProcessor* = ref object of BaseSendProcessor
  waku: Waku
  exchangeTimeout: Duration
  resendTimeout: Duration

proc new*(
    T: typedesc[LightpushSendProcessor],
    waku: Waku,
    brokerCtx: BrokerContext,
    exchangeTimeout = LightpushExchangeTimeout,
    resendTimeout = ResendTimeout,
): T =
  return T(
    waku: waku,
    brokerCtx: brokerCtx,
    exchangeTimeout: exchangeTimeout,
    resendTimeout: resendTimeout,
  )

method isValidProcessor*(
    self: LightpushSendProcessor, task: DeliveryTask
): bool {.gcsafe.} =
  return self.waku.lightpushPeerAvailable(task.pubsubTopic)

method canResend*(self: LightpushSendProcessor, task: DeliveryTask): bool {.gcsafe.} =
  return self.waku.selectLightpushPeer(task.pubsubTopic, task.lightpushRelayed).isSome()

proc selectAttemptPeer(
    self: LightpushSendProcessor, task: DeliveryTask
): Opt[RemotePeerInfo] =
  let excluded = task.lightpushFailed + task.lightpushRelayed
  let peer = self.waku.selectLightpushPeer(task.pubsubTopic, excluded)
  if peer.isSome() or task.lightpushFailed.len == 0:
    return peer

  # Every eligible peer failed this message, so a new pass can select them again.
  task.lightpushFailed.clear()
  return self.waku.selectLightpushPeer(task.pubsubTopic, task.lightpushRelayed)

proc markPropagated(task: DeliveryTask, peer: RemotePeerInfo) =
  ## Records that `peer` has the message, so the message is on the network.
  task.state = DeliveryState.SuccessfullyPropagated
  if task.firstPropagatedTime.isNone():
    task.firstPropagatedTime = Opt.some(Moment.now())
  # A resend must reach a node that has not seen the message, so it skips this peer.
  task.lightpushRelayed.incl(peer.peerId)

method resendImpl*(
    self: LightpushSendProcessor, task: DeliveryTask
) {.async: (raises: [CancelledError]).} =
  ## Sends a message that no Store node reported once more. A service node that
  ## has not seen the message, such as a Store node that joined the mesh after the
  ## first propagation, relays it. Relay is not used, as GossipSub drops a message
  ## that it already saw.
  let peer = self.selectAttemptPeer(task).valueOr:
    return
  task.resendCount.inc()
  try:
    # The end of the time cancels the publish, and that resets an open stream.
    let publish = self.waku.lightpushPublishToPeer(task.pubsubTopic, task.msg, peer)
    if not await publish.withTimeout(self.resendTimeout):
      debug "Lightpush resend timed out", msgHash = task.loggedHash()
      task.lightpushFailed.incl(peer.peerId)
      return
    publish.read().isOkOr:
      if error.localErrorCode == PublishLocalErrorCode.SeenByService:
        # The peer has the message, so the next resend goes to another peer.
        debug "Lightpush service already has the message",
          msgHash = task.msgHash.to0xHex()
        task.lightpushRelayed.incl(peer.peerId)
        return
      debug "Lightpush resend failed",
        msgHash = task.loggedHash(), error = error.desc.get($error.code)
      task.lightpushFailed.incl(peer.peerId)
      return
    task.lightpushRelayed.incl(peer.peerId)
    debug "Message resent via Lightpush after a Store miss",
      msgHash = task.msgHash.to0xHex(), resendCount = task.resendCount
  except CancelledError as exc:
    raise exc
  except CatchableError as exc:
    debug "Lightpush resend failed", msgHash = task.loggedHash(), error = exc.msg

method sendImpl*(
    self: LightpushSendProcessor, task: DeliveryTask
): Future[void] {.async.} =
  let peer = self.selectAttemptPeer(task).valueOr:
    task.state = DeliveryState.NextRoundRetry
    return
  task.tryCount.inc()
  debug "Trying message delivery via Lightpush",
    msgHash = task.msgHash.to0xHex(), tryCount = task.tryCount

  # A stop of the send service during the publish must leave `deanonymized` set.
  let wasDeanonymized = task.deanonymized
  task.deanonymized = true
  let published = await self.waku.lightpushPublishToPeer(
    task.pubsubTopic, task.msg, peer, exchangeTimeout = self.exchangeTimeout
  )
  if published.isErr() and published.error.localErrorCode.notSent():
    task.deanonymized = wasDeanonymized
  let numLightpushServers = published.valueOr:
    if error.localErrorCode == PublishLocalErrorCode.SeenByService:
      # The service has the message, so the message is on the network.
      debug "Lightpush service already has the message",
        msgHash = task.msgHash.to0xHex()
      task.markPropagated(peer)
      return
    let errorMessage = error.desc.get($error.code)
    # Added for the logging policy
    logos_delivery_send_attempt_failures.inc(labelValues = ["lightpush"])
    debug "Lightpush send attempt failed",
      msgHash = task.loggedHash(), tryCount = task.tryCount, error = errorMessage

    # The next attempt goes to another peer when the node has one.
    task.lightpushFailed.incl(peer.peerId)

    if error.localErrorCode.isRlnRejection():
      task.parkForRlnProofRefresh(self.waku, error)
      return

    case error.code
    of LightPushErrorCode.BAD_REQUEST, LightPushErrorCode.PAYLOAD_TOO_LARGE,
        LightPushErrorCode.INVALID_MESSAGE, LightPushErrorCode.UNSUPPORTED_PUBSUB_TOPIC:
      task.state = DeliveryState.FailedToDeliver
      task.errorDesc = errorMessage
    else:
      task.state = DeliveryState.NextRoundRetry
    return

  if numLightpushServers > 0:
    debug "Message propagated via Lightpush", msgHash = task.msgHash.to0xHex()
    task.markPropagated(peer)
    # TODO: with a simple retry processor it might be more accurate to say `Sent`
  else:
    # Controversial state, publish says ok but no peer. It should not happen.
    debug "Lightpush publish returned zero peers, the task waits for a retry",
      msgHash = task.loggedHash()
    task.state = DeliveryState.NextRoundRetry

  return
