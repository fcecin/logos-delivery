{.push raises: [].}

## The relay routes that can end the Mix replies to a node behind NAT.
##
## Mix encodes only a route over an IPv4 address with TCP or QUIC-v1.
## For a relay that announces a DNS name, Mix looks up this address.
## The relay must have a secp256k1 peer ID.

import std/[algorithm, sequtils]
import results
import libp2p/[multiaddress, peerid, switch, wire], libp2p/crypto/crypto
import ../net/[net_config, relay_route], ./circuit_relay_client

type MixRouteRank = tuple[isPrivate, isQuic, hasName: bool]
  ## The best route has the lowest rank.

func isMixAddress(address: MultiAddress): bool =
  if DNS6.matchPartial(address):
    # The lookup of such a name gives only IPv6 addresses.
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

func rank(address: MultiAddress): MixRouteRank =
  ## Public addresses come first, because other Mix nodes dial the route.
  ## A reply has one route, and the Mix node that dials it can run without QUIC.
  ## Thus TCP comes before QUIC.
  ## An IP address comes before a DNS name, because it needs no lookup.
  return (
    isPrivate: not address.isPublicMA(),
    isQuic: address.isQuicAddress(),
    hasName: DNS.matchPartial(address),
  )

proc selectMixRoutes*(
    switch: Switch, relayed: openArray[MultiAddress]
): seq[MultiAddress] =
  ## The routes over the connected relays of `relayed`, the best one first.
  var ranked: seq[tuple[rank: MixRouteRank, route: MultiAddress]]
  for route in relayed.routesOver(switch.connectedHopRelays(relayed)):
    if route.isMixRoute():
      let (_, address) = route.splitRelayRoute().valueOr:
        continue
      ranked.add((rank: address.rank(), route: route))
  return ranked.sortedByIt(it.rank).mapIt(it.route)
