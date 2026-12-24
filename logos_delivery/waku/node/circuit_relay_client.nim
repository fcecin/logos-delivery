{.push raises: [].}

## The circuit-relay v2 client of a node.
## With it, a node dials a peer through a relay.
## A node behind NAT also gets its reservations and its relayed connections with it.

import
  std/sequtils,
  chronos,
  results,
  libp2p/[multiaddress, muxers/muxer, peerid, peerstore, switch],
  libp2p/protocols/protocol,
  libp2p/protocols/connectivity/relay/[client, utils as relay_utils],
  libp2p/stream/connection
import ../net/relay_route

const
  MaxClientInboundStop* = 128
    ## The STOP streams that a node accepts from all its relays together.
  MaxClientInboundStopPerPeer* = 32

type CircuitRelayClient* = ref object of RelayClient
  allowInboundStop*: RelayStopAllowed
    ## Says which peers can open a STOP stream.
    ## Nil refuses all of them.

proc new*(T: typedesc[CircuitRelayClient]): T =
  let self = client.new(T)
  # `RelayClient` accepts all peers when `allowStop` is nil.
  self.allowStop = proc(peerId: PeerId): bool {.gcsafe, raises: [].} =
    return not self.allowInboundStop.isNil() and self.allowInboundStop(peerId)
  self.setStreamLimits(
    maxIncomingStreamsTotal = MaxClientInboundStop,
    maxIncomingStreamsPerPeer = MaxClientInboundStopPerPeer,
  )
  return self

proc isConnectedHopPeer*(switch: Switch, peerId: PeerId): bool =
  ## True for a peer that this node dialed and that advertises the hop protocol.
  if relay_utils.RelayV2HopCodec notin switch.peerStore[ProtoBook][peerId]:
    return false
  return switch.connManager.getConnections(peerId).valueOr(@[]).anyIt(
      it.connection.transportDir == Direction.Out
    )

proc connectedHopRelays*(switch: Switch, routes: openArray[MultiAddress]): seq[PeerId] =
  ## The relays of `routes` that are connected hop peers, in their order.
  ## A relay supplies its routes, so a route can also name a peer that is no relay.
  return extractRelayPeerIds(routes).filterIt(switch.isConnectedHopPeer(it))

proc countInboundStops*(switch: Switch, peerId: PeerId): int =
  ## The STOP streams that `peerId` has open to this node.
  var count = 0
  for muxer in switch.connManager.getConnections(peerId).valueOr(@[]):
    count.inc(
      muxer.getStreams().countIt(
        it.protocol == relay_utils.RelayV2StopCodec and it.dir == Direction.In and
          not it.closed()
      )
    )
  return count

{.pop.}
