{.push raises: [].}

## The circuit-relay v2 hop server of a node.
## It runs while the peers in other networks can reach this node.

import
  std/sequtils,
  std/times as std_times,
  chronos,
  chronicles,
  results,
  libp2p/[peerid, peerinfo, switch, wire],
  libp2p/protocols/protocol,
  libp2p/protocols/connectivity/relay/[relay, utils as relay_utils],
  libp2p/protocols/connectivity/autonat/types as autonat_types
import logos_delivery/conf/node/circuit_relay_conf

logScope:
  topics = "waku circuit relay"

const DefaultHopOffReportDelay = chronos.minutes(1)
  ## Three peers give AutoNAT v1 a result, but four must report the public address.
  ## So a node that connects to its first peers can be reachable with no address yet.

type CircuitRelayHopService* = ref object of Service
  conf: CircuitRelayHopConf
  hasExternalAddress: bool
  reachability: NetworkReachability
  hopOffReportDelay: chronos.Duration
  switch: Switch
  hopRelay: Relay ## Nil while the hop server is off.
  addressObserver: PeerInfoObserver
  started: bool
  syncFut: Future[void]
  hopOffReport: Future[void]

proc new*(
    T: typedesc[CircuitRelayHopService],
    conf: CircuitRelayHopConf,
    hasExternalAddress: bool,
): T =
  return T(
    conf: conf,
    hasExternalAddress: hasExternalAddress,
    reachability: NetworkReachability.Unknown,
    hopOffReportDelay: DefaultHopOffReportDelay,
  )

func announcesUsableAddress(self: CircuitRelayHopService): bool =
  ## A reservation gives the announced addresses of this node to the peer that asks.
  ## Without a public one, no peer in a different network can use the reservation.
  ## A node that listens only on loopback serves the peers on its own host.
  if self.switch.peerAddrs.anyIt(it.isPublicMA() and not it.isCircuitRelayMA()):
    return true
  let boundAddrs = self.switch.addressManager.boundAddrs
  return boundAddrs.len > 0 and boundAddrs.allIt(it.isLoopbackMA())

func shouldServe(self: CircuitRelayHopService): bool =
  ## An external address that the operator configured has priority over AutoNAT.
  if self.hasExternalAddress:
    return true
  return
    self.reachability == NetworkReachability.Reachable and self.announcesUsableAddress()

func hopMounted(self: CircuitRelayHopService): bool =
  return not self.hopRelay.isNil()

func hasActiveReservation*(self: CircuitRelayHopService, peerId: PeerId): bool =
  ## Whether `peerId` holds a reservation that this node serves now.
  return not self.hopRelay.isNil() and self.hopRelay.hasReservation(peerId)

proc newHopRelay(self: CircuitRelayHopService): Relay =
  let relay = Relay.new(
    reservationTTL = std_times.initDuration(seconds = self.conf.reservationTtlSec.int64),
    limitDuration = self.conf.limitDurationSec,
    limitData = self.conf.limitDataBytes,
    maxCircuit = self.conf.maxCircuits,
    maxCircuitPerPeer = self.conf.circuitsPerPeer(),
    circuitRelayV1 = false,
  )
  relay.setStreamLimits(
    maxIncomingStreamsTotal = max(self.conf.maxCircuits * 2, 64),
    # Each circuit keeps its stream open, so one more stream lets a peer renew.
    maxIncomingStreamsPerPeer = max(self.conf.circuitsPerPeer(), 8) + 1,
  )
  relay.setup(self.switch)
  return relay

proc mountHop(self: CircuitRelayHopService) {.async: (raises: [CancelledError]).} =
  if self.hopMounted():
    return
  let relay = self.newHopRelay()
  self.hopRelay = relay
  await relay.start()
  self.switch.tryMount(relay).isOkOr:
    raiseAssert "the hop relay has a handler and a codec, and it runs: " & $error
  info "Circuit-relay hop server enabled",
    codec = relay_utils.RelayV2HopCodec,
    limitDurationSec = self.conf.limitDurationSec,
    limitDataBytes = self.conf.limitDataBytes,
    maxCircuits = self.conf.maxCircuits,
    maxCircuitsPerPeer = self.conf.circuitsPerPeer(),
    reservationTtlSec = self.conf.reservationTtlSec

proc unmountHop(self: CircuitRelayHopService) {.async: (raises: []).} =
  if not self.hopMounted():
    return
  let relay = self.hopRelay
  self.hopRelay = nil
  discard self.switch.unmount(relay)
  # The stop also ends the open circuits, and refuses a stream that comes late.
  await relay.stop()
  info "Circuit-relay hop server disabled", codec = relay_utils.RelayV2HopCodec

proc syncState(self: CircuitRelayHopService) {.async: (raises: []).} =
  try:
    while self.started and self.shouldServe() != self.hopMounted():
      if self.shouldServe():
        await self.mountHop()
      else:
        await self.unmountHop()
  except CancelledError:
    return

proc scheduleSync(self: CircuitRelayHopService) =
  if not self.started:
    return
  if not self.syncFut.isNil() and not self.syncFut.finished():
    return
  self.syncFut = self.syncState()

func isReachableWithoutAddress(self: CircuitRelayHopService): bool =
  return
    self.started and self.reachability == NetworkReachability.Reachable and
    not self.shouldServe()

proc reportHopOff(self: CircuitRelayHopService) {.async: (raises: []).} =
  ## A healthy node can also be reachable without an address for a moment.
  ## So the node tells the operator only when this lasts for `hopOffReportDelay`.
  try:
    await sleepAsync(self.hopOffReportDelay)
  except CancelledError:
    return
  if self.isReachableWithoutAddress():
    info "Circuit-relay hop server stays off until this node announces a public " &
      "address or a DNS name"

proc syncHopOffReport(self: CircuitRelayHopService) =
  if self.isReachableWithoutAddress():
    if self.hopOffReport.isNil():
      self.hopOffReport = self.reportHopOff()
  elif not self.hopOffReport.isNil():
    self.hopOffReport.cancelSoon()
    self.hopOffReport = nil

proc onReachabilityChanged*(
    self: CircuitRelayHopService, reachability: NetworkReachability
) =
  if self.reachability == reachability:
    return
  self.reachability = reachability
  self.scheduleSync()
  self.syncHopOffReport()

method start*(
    self: CircuitRelayHopService, switch: Switch
) {.async: (raises: [CancelledError, LPError]).} =
  if self.started:
    return
  self.switch = switch
  self.addressObserver = proc(
      peerInfo: PeerInfo, kind: PeerInfoChangeKind
  ) {.gcsafe, raises: [].} =
    # A mount of the hop server changes the protocols, and that needs no sync.
    if kind != PeerInfoChangeKind.AddressesChanged:
      return
    # AutoNAT can report `Reachable` before this node announces its public address.
    self.scheduleSync()
    self.syncHopOffReport()
  switch.localPeerInfo.addObserver(self.addressObserver)
  self.started = true
  if self.shouldServe():
    await self.mountHop()
  self.syncHopOffReport()

method stop*(
    self: CircuitRelayHopService, switch: Switch
) {.async: (raises: [CancelledError]).} =
  if not self.started:
    return
  self.started = false
  switch.localPeerInfo.removeObserver(self.addressObserver)
  self.addressObserver = nil
  if not self.syncFut.isNil():
    await noCancel self.syncFut.cancelAndWait()
    self.syncFut = nil
  if not self.hopOffReport.isNil():
    await noCancel self.hopOffReport.cancelAndWait()
    self.hopOffReport = nil
  await noCancel self.unmountHop()
  self.reachability = NetworkReachability.Unknown
  self.switch = nil

{.pop.}
