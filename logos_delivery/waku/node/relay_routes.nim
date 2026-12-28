{.push raises: [].}

## The relay routes that a node publishes in its discovery records.
##
## A relay chooses the addresses of a reservation, and nim-libp2p does not check them.
## `newReservationStream` drops the addresses that name a different relay.
## A hostile relay can still send many addresses that name itself.

import std/[algorithm, sequtils, sets, tables]
import results
import libp2p/[multiaddress, peerid]
import logos_delivery/conf/node/circuit_relay_conf, ../net/[net_config, relay_route]

const
  MaxRoutesPerRelay = 2
  MaxRelayRoutes = DefaultCircuitRelayMaxRelays * MaxRoutesPerRelay
  MaxRelayRoutesSize = 512
    ## The bytes of all the routes.
    ## A signed service record has at most 1024 bytes.

type
  RouteRank = tuple[isUnannounced, isPrivate, isDns: bool, size: int]
    ## The best route has the lowest rank.
    ## An IP address comes before a DNS name, because a name can be very short.
  RankedRoute = tuple[rank: RouteRank, route: MultiAddress]

func rankedRoutes(
    addrs: openArray[MultiAddress], relays: Table[PeerId, seq[MultiAddress]]
): Table[PeerId, seq[RankedRoute]] =
  ## The usable routes of each relay, the best one first.
  var
    seen: HashSet[MultiAddress]
    routesOf: Table[PeerId, seq[RankedRoute]]
  for route in addrs:
    let (relay, address) = route.splitRelayRoute().valueOr:
      continue
    if relay notin relays or seen.containsOrIncl(route):
      continue
    let rank: RouteRank = (
      isUnannounced: address notin relays.getOrDefault(relay),
      isPrivate: not address.isPublicRelayAddress(),
      isDns: DNS.matchPartial(address),
      size: route.data.buffer.len,
    )
    routesOf.mgetOrPut(relay, @[]).add((rank: rank, route: route))
  for routes in routesOf.mvalues():
    routes = routes.sortedByIt(it.rank)
  return routesOf

func relayOrder(
    relay: PeerId, best: RouteRank
): tuple[isUnannounced, isPrivate, isDns: bool, id: string] =
  ## The place of `relay` among the relays, from the rank of its best route.
  ## A relay selects the size of its routes, so the size has no effect here.
  ## An ENR can have space for only one route, which is the one of the first relay.
  return (best.isUnannounced, best.isPrivate, best.isDns, $relay)

func selectRelayRoutes*(
    addrs: openArray[MultiAddress],
    relays: Table[PeerId, seq[MultiAddress]],
    maxRelays = DefaultCircuitRelayMaxRelays,
): seq[MultiAddress] =
  ## Selects the routes in `addrs` to publish.
  ## `relays` has the permitted relays, each with the addresses that it announces.
  ## The relays take turns, so one relay cannot push out the routes of another relay.
  let routesOf = rankedRoutes(addrs, relays)
  let ordered = toSeq(routesOf.pairs()).sortedByIt(relayOrder(it[0], it[1][0].rank))
  let maxRoutes = max(maxRelays, 1) * MaxRoutesPerRelay
  var
    selected: seq[MultiAddress]
    size = 0
  for turn in 0 ..< MaxRoutesPerRelay:
    for (_, routes) in ordered:
      if turn >= routes.len or selected.len == maxRoutes:
        continue
      let (rank, route) = routes[turn]
      if size + rank.size > MaxRelayRoutesSize:
        continue
      size.inc(rank.size)
      selected.add(route)
  return selected
