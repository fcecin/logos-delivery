{.push raises: [].}

## The circuit-relay reservations of a node behind NAT.
## AutoRelay gets them and renews them.
## This module keeps their relays connected, and accepts STOP streams only from them.

import std/[sets, tables]
import
  chronicles,
  metrics,
  libp2p/[multiaddress, peerid],
  libp2p/crypto/crypto,
  libp2p/services/autorelayservice
import ./circuit_relay_client, ./peer_manager

logScope:
  topics = "wakunode waku"

declarePublicGauge logos_delivery_circuit_relay_client_reservations,
  "relays that this node holds a circuit relay reservation on"

type
  OnRelaysSyncedCallback* = proc() {.gcsafe, raises: [].}

  RelayReservations* = ref object
    peerManager: PeerManager
    autoRelayService*: AutoRelayService
    onRelaysSynced: OnRelaysSyncedCallback
      ## Runs after each change of the relays that AutoRelay reports.
    reservedRelayPeers: HashSet[PeerId]
      ## The relays of the last report from AutoRelay.
      ## The peer manager keeps them connected.
    lastReservationAddrs: seq[MultiAddress]
      ## The relay routes of the last report from AutoRelay.

func relays*(self: RelayReservations): HashSet[PeerId] =
  ## The relays that this node has a reservation on, without the ones it cannot use.
  # AutoRelay updates the addresses of the node before it reports a reservation.
  # That can take some seconds, and a circuit can arrive before the report.
  # So this reads the relays that AutoRelay has now, and not `reservedRelayPeers`.
  var usable: HashSet[PeerId]
  for peerId, addresses in self.autoRelayService.reservedRelayAddresses():
    # AutoRelay does not report the loss of a relay that gave no address.
    if addresses.len > 0:
      usable.incl(peerId)
  return usable

func hasReservation*(self: RelayReservations, peerId: PeerId): bool =
  ## STOP and address publication must agree even while AutoRelay refreshes addresses.
  return
    not self.isNil() and
    self.autoRelayService.reservedRelayAddresses().getOrDefault(peerId).len > 0

proc syncRelays(self: RelayReservations) =
  ## Takes the relays that AutoRelay has now.
  let relays = self.relays()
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
  let self = T(peerManager: peerManager, onRelaysSynced: onRelaysSynced)
  self.autoRelayService = AutoRelayService.new(
    maxRelays,
    relayClient,
    proc(addresses: seq[MultiAddress]) {.gcsafe, raises: [].} =
      self.onReservation(addresses),
    rng,
  )
  relayClient.allowInboundStop = proc(peerId: PeerId): bool {.gcsafe, raises: [].} =
    return self.hasReservation(peerId)
  return self

{.pop.}
