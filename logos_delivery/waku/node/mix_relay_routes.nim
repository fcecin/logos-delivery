{.push raises: [].}

## The relay routes that can end the Mix replies to a node behind NAT.
##
## Mix encodes only a route over an IPv4 address with TCP or QUIC-v1.
## For a relay that announces a DNS name, Mix looks up this address.
## The relay must have a secp256k1 peer ID.

import std/[algorithm, sequtils]
import results
import libp2p/[multiaddress, peerid, peerstore, switch, wire], libp2p/crypto/crypto
import ../net/[net_config, relay_route], ./circuit_relay_client

const MaxMixRelayCandidates* = 8
  ## The number of routes that Mix tries for its replies.
  ## Each route can need a DNS lookup, and Mix does one lookup after the other.

type MixRouteRank = tuple[isUnannounced, isPrivate, isQuic, hasName: bool]
  ## The best route has the lowest rank.

func isMixAddress(address: MultiAddress): bool =
  if DNS6.matchPartial(address) or DNSADDR.matchPartial(address):
    # The lookup of a `/dns6` name gives only IPv6 addresses.
    # The lookup of a `/dnsaddr` name can need many DNS queries.
    return false
  return
    TCP_IP4.match(address) or QUIC_V1_IP4.match(address) or TCP_DNS.match(address) or
    QUIC_V1_DNS.match(address)

func isMixRelay(relay: PeerId): bool =
  ## Each node of this project has a secp256k1 peer ID.
  ## A different libp2p relay can have an Ed25519 one, which Mix cannot encode.
  var key: PublicKey
  return relay.extractPublicKey(key) and key.scheme == PKScheme.Secp256k1

func isMixRoute*(route: MultiAddress): bool =
  ## True for a relay route that Mix can encode, after a lookup of its DNS name.
  let (relay, address) = route.splitRelayRoute().valueOr:
    return false
  return relay.isMixRelay() and address.isMixAddress()

func rank(address: MultiAddress, announced: seq[MultiAddress]): MixRouteRank =
  ## The addresses that the relay announces come first.
  ## Public addresses come next, because other Mix nodes dial the route.
  ## A reply has one route, and the Mix node that dials it can run without QUIC.
  ## Thus TCP comes before QUIC.
  ## An IP address comes before a DNS name, because it needs no lookup.
  return (
    isUnannounced: address notin announced,
    isPrivate: not address.isPublicMA(),
    isQuic: address.isQuicAddress(),
    hasName: DNS.matchPartial(address),
  )

proc selectMixRoutes*(
    switch: Switch, relayed: openArray[MultiAddress]
): seq[MultiAddress] =
  ## The routes over the connected relays of `relayed`, the best one first.
  ## The result has at most `MaxMixRelayCandidates` routes.
  ## The relays take turns, so one relay cannot push out the routes of another relay.
  var candidates: seq[tuple[turn: int, rank: MixRouteRank, route: MultiAddress]]
  for relay in switch.connectedHopRelays(relayed):
    let announced = switch.peerStore[AddressBook][relay]
    var ranked: seq[tuple[rank: MixRouteRank, route: MultiAddress]]
    for route in relayed.routesOver([relay]):
      if route.isMixRoute():
        let (_, address) = route.splitRelayRoute().valueOr:
          continue
        ranked.add((rank: address.rank(announced), route: route))
    for turn, (rank, route) in ranked.sortedByIt(it.rank):
      candidates.add((turn: turn, rank: rank, route: route))
  let ordered = candidates.sortedByIt((it.turn, it.rank)).mapIt(it.route)
  return ordered[0 ..< min(ordered.len, MaxMixRelayCandidates)]
