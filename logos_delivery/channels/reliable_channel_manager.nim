## Reliable Channel API entry point.
##
## Owns the set of `ReliableChannel` instances and exposes lifecycle and
## send/receive operations addressed by `ChannelId`.
##
## See: https://lip.logos.co/messaging/raw/reliable-channel-api.html

import std/[sequtils, tables]
import results
import chronos
import chronicles
import stew/byteutils

import brokers/broker_context

import logos_delivery/api/reliable_channel_manager_api
import logos_delivery/api/messaging_client_api
import logos_delivery/api/conf/channels_conf

import ./reliable_channel

export reliable_channel, channels_conf

type ReliableChannelManager* = ref object ## Implements `ReliableChannelApi`.
  channels*: Table[ChannelId, ReliableChannel] ## read by `channels/api.nim`
  conf*: ReliableChannelManagerConf
  brokerCtx*: BrokerContext
  paused: bool

func isPaused*(self: ReliableChannelManager): bool {.inline.} =
  ## True while the channel manager is paused by `LogosDelivery`.
  self.paused

proc new*(
    T: type ReliableChannelManager,
    conf: ReliableChannelManagerConf,
    brokerCtx: BrokerContext = globalBrokerContext(),
): Result[T, string] =
  if conf.rateLimitEnabled.isSome() or conf.rateLimitEpochPeriodSec.isSome() or
      conf.rateLimitMessagesPerEpoch.isSome():
    warn "channel-level rate-limit config is deprecated and ignored; " &
      "rate limiting moved to the messaging client (MessagingClientConf.rateLimitEnabled et al.)"

  return ok(
    T(
      channels: initTable[ChannelId, ReliableChannel](),
      conf: conf,
      brokerCtx: brokerCtx,
    )
  )

proc start*(self: ReliableChannelManager): Result[void, string] =
  ## Per-channel listeners are installed in `ReliableChannel.new`, so only
  ## deferred subscriptions are left to wire up here.
  # Subscribe channels created before the MessagingSubscribe provider existed.
  if MessagingSubscribe.isProvided(self.brokerCtx):
    for chn in self.channels.values:
      MessagingSubscribe.request(self.brokerCtx, chn.getContentTopic()).isOkOr:
        warn "failed to subscribe channel's content topic",
          channelId = chn.getChannelId(),
          contentTopic = chn.getContentTopic(),
          error = error
  ok()

proc markPaused*(self: ReliableChannelManager) {.gcsafe, raises: [].} =
  ## Rejects new channel creations and channel operations before async pause teardown.
  self.paused = true
  for chn in self.channels.values:
    chn.markPaused()

proc pause*(self: ReliableChannelManager) {.async: (raises: []).} =
  ## Stops every open channel's SDS and segment cleanup loops while paused.
  self.markPaused()
  let channels = toSeq(self.channels.values)
  var futs: seq[Future[void]]
  for chn in channels:
    # Start all pauses before awaiting so each channel cancels timers concurrently.
    futs.add(chn.pause())
  if futs.len > 0:
    await noCancel allFutures(futs)

proc resume*(self: ReliableChannelManager) {.gcsafe, raises: [].} =
  ## Restarts SDS and segment cleanup loops for every open channel.
  self.paused = false
  for chn in self.channels.values:
    chn.resume()

proc stop*(self: ReliableChannelManager) {.async.} =
  ## Stops every channel's SDS background loops. Persisted state survives.
  self.paused = false
  let channels = toSeq(self.channels.values)
  self.channels.clear()
  for chn in channels:
    await chn.stop()
