{.push raises: [].}

## The circuit-relay reservations of a node behind NAT.
## AutoRelay gets them and renews them.
## This module keeps their relays connected, and accepts STOP streams only from them.

import std/[sequtils, sets, tables]
import
  chronicles,
  metrics,
  libp2p/[multiaddress, peerid, switch],
  libp2p/crypto/crypto,
  libp2p/services/autorelayservice
import ./circuit_relay_client, ./peer_manager

logScope:
  topics = "wakunode waku"

declarePublicGauge logos_delivery_circuit_relay_client_reservations,
  "relays that this node holds a circuit relay reservation on"

type
  OnRelaysSyncedCallback = proc() {.gcsafe, raises: [].}

  RelayReservations* = ref object
    switch: Switch
    peerManager: PeerManager
    autoRelayService*: AutoRelayService
    maxRelays: int
    onRelaysSynced: OnRelaysSyncedCallback
      ## Runs after each change of the relays that AutoRelay reports.
    reservedRelayPeers: HashSet[PeerId]
      ## The relays of the last report from AutoRelay.
      ## The peer manager keeps them connected.
    lastReservationAddrs: seq[MultiAddress]
      ## The relay routes of the last report from AutoRelay.

func inboundStopBudget(maxRelays: int): int =
  ## The STOP streams that the relays divide between them.
  const MaxShares = MaxClientInboundStop div MaxClientInboundStopPerPeer
  return clamp(maxRelays, 1, MaxShares) * MaxClientInboundStopPerPeer

func currentRelays(self: RelayReservations): HashSet[PeerId] =
  return toSeq(self.autoRelayService.reservedRelayAddresses().keys).toHashSet()

func relays*(self: RelayReservations): HashSet[PeerId] =
  ## The relays that this node has a reservation on.
  # AutoRelay updates the addresses of the node before it reports a reservation.
  # That can take some seconds, and a circuit can arrive before the report.
  # At its stop, AutoRelay forgets the relays before the node withdraws their routes.
  return self.currentRelays() + self.reservedRelayPeers

proc allowsInboundStop(self: RelayReservations, peerId: PeerId): bool =
  ## Whether `peerId` can open one more STOP stream to this node.
  let relays = self.relays()
  if peerId notin relays:
    return false
  # The relays that use STOP streams now divide the budget between them.
  # Thus one relay cannot take all the streams.
  let users = relays.countIt(self.switch.countInboundStops(it) > 0)
  let share = inboundStopBudget(self.maxRelays) div max(users, 1)
  return self.switch.countInboundStops(peerId) <= max(share, 1)

proc syncRelays(self: RelayReservations) =
  ## Takes the relays that AutoRelay has now.
  let relays = self.currentRelays()
  if relays == self.reservedRelayPeers:
    return
  for peerId in self.reservedRelayPeers - relays:
    self.peerManager.unprotect(peerId, CircuitRelayProtectionTag)
  for peerId in relays - self.reservedRelayPeers:
    self.peerManager.protect(peerId, CircuitRelayProtectionTag)
  self.reservedRelayPeers = relays
  logos_delivery_circuit_relay_client_reservations.set(relays.len.int64)
  self.onRelaysSynced()

proc onReservation(self: RelayReservations, addresses: seq[MultiAddress]) =
  if addresses != self.lastReservationAddrs:
    info "Circuit relay reservation changed", addrs = $addresses
    self.lastReservationAddrs = addresses
  else:
    # AutoRelay also reports each failed reservation, which can occur each 5 s.
    debug "Circuit relay reservation unchanged", addrs = $addresses
  self.syncRelays()

proc clear*(self: RelayReservations) =
  ## Forgets the relays after the stop of AutoRelay, which AutoRelay does not report.
  self.lastReservationAddrs = @[]
  self.syncRelays()

proc new*(
    T: typedesc[RelayReservations],
    peerManager: PeerManager,
    relayClient: CircuitRelayClient,
    maxRelays: int,
    onRelaysSynced: OnRelaysSyncedCallback,
    rng: Rng,
): T =
  ## Creates the AutoRelay service, which starts only while the node is not reachable.
  ## `relayClient` then accepts the STOP streams of the relays.
  let self = T(
    switch: peerManager.switch,
    peerManager: peerManager,
    maxRelays: maxRelays,
    onRelaysSynced: onRelaysSynced,
  )
  self.autoRelayService = AutoRelayService.new(
    maxRelays,
    relayClient,
    proc(addresses: seq[MultiAddress]) {.gcsafe, raises: [].} =
      self.onReservation(addresses),
    rng,
  )
  relayClient.allowInboundStop = proc(peerId: PeerId): bool {.gcsafe, raises: [].} =
    return self.allowsInboundStop(peerId)
  return self

{.pop.}
