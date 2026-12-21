{.push raises: [].}

import
  std/[sequtils, sets],
  std/times as std_times,
  chronos,
  chronicles,
  metrics,
  results,
  libp2p/[multiaddress, multicodec, peerid, switch, wire],
  libp2p/protocols/connectivity/relay/[relay, utils as relay_utils],
  libp2p/protocols/connectivity/autonat/types as autonat_types
import ../factory/waku_conf, ../net/net_config

logScope:
  topics = "waku circuit relay"

declarePublicGauge logos_delivery_circuit_relay_client_reservations,
  "active circuit-relay reservations held by this node"

func hasConfiguredExternalAddress*(conf: EndpointConf): bool =
  ## True when the operator configured a concrete external endpoint.
  if conf.natStrategy.kind == NatExtIp and not conf.natStrategy.extIp.isWildcard():
    return true
  if conf.dns4DomainName.isSome():
    return true
  conf.extMultiAddrs.anyIt(not it.isCircuitRelayMA() and it.isConcreteEndpoint())

func extractRelayPeerIds*(addresses: openArray[MultiAddress]): seq[PeerId] =
  ## Extracts the unique relay peer IDs from circuit-relay multiaddresses.
  var seen: HashSet[PeerId]
  var peers: seq[PeerId]
  for ma in addresses:
    let parts = ma.len().valueOr:
      continue
    if parts < 2:
      continue
    let last = ma[parts - 1].valueOr:
      continue
    if not CircuitRelay.match(last):
      continue
    let relayPart = ma[parts - 2].valueOr:
      continue
    if relayPart.protoName().get("") != "p2p":
      continue
    let pidStr = relayPart.protoAddress().valueOr:
      continue
    let pid = PeerId.init(pidStr).valueOr:
      continue
    if pid notin seen:
      seen.incl(pid)
      peers.add(pid)
  peers

type CircuitRelayHopService* = ref object of Service
  conf: CircuitRelayHopConf
  hasExternalAddress: bool
  initialReachability: NetworkReachability
  reachability: NetworkReachability
  switch: Switch
  hopRelay: Relay
  hopMounted*: bool
  started: bool
  syncFut: Future[void]

proc new*(
    T: typedesc[CircuitRelayHopService],
    conf: CircuitRelayHopConf,
    hasExternalAddress: bool,
    initialReachability = NetworkReachability.Unknown,
): T =
  T(
    conf: conf,
    hasExternalAddress: hasExternalAddress,
    initialReachability: initialReachability,
    reachability: initialReachability,
  )

func shouldServe*(self: CircuitRelayHopService): bool =
  ## Serves hop only on enabled core nodes proven reachable or with an explicit external address.
  if not self.conf.enabled:
    return false
  case self.reachability
  of NetworkReachability.Reachable: true
  of NetworkReachability.NotReachable: false
  of NetworkReachability.Unknown: self.hasExternalAddress

# TODO: workaround until nim-libp2p removes Relay's Left handler and clears rsvp on stop.
# Reuse one Relay across reachability toggles so anonymous Left handlers never leak.
# Then allocate a fresh Relay in mountHop() and drop the cached hopRelay reuse.
proc ensureHopRelay(self: CircuitRelayHopService, switch: Switch) =
  if not self.hopRelay.isNil():
    return
  self.hopRelay = Relay.new(
    reservationTTL = std_times.initDuration(seconds = self.conf.reservationTtlSec.int64),
    limitDuration = self.conf.limitDurationSec,
    limitData = self.conf.limitDataBytes,
    maxCircuit = self.conf.maxCircuits,
    maxCircuitPerPeer = self.conf.maxCircuitsPerPeer,
    circuitRelayV1 = false,
  )
  self.hopRelay.setup(switch)

# TODO: workaround until nim-libp2p starts protocols mounted after Switch.ms.start().
# Probe Identify's started flag so startup mounts do not call Relay.start() twice.
# Then drop msStarted() and let tryMount() start protocols mounted after switch start.
proc msStarted(switch: Switch): bool =
  ## True once `Switch.start` has started mounted multistream protocols.
  switch.ms.handlers.anyIt(
    not it.protocol.isNil() and "/ipfs/id/1.0.0" in it.protos and it.protocol.started
  )

proc mountHop(
    self: CircuitRelayHopService
): Future[bool] {.async: (raises: [CancelledError]).} =
  if self.hopMounted:
    return true
  if self.switch.isNil():
    return false
  self.ensureHopRelay(self.switch)
  # Switch.start starts mounted protocols after services finish.
  # Runtime mounts after switch start must start the protocol first.
  let startProto = self.switch.msStarted()
  if startProto and not self.hopRelay.started:
    await self.hopRelay.start()
  self.switch.tryMount(self.hopRelay).isOkOr:
    error "Failed to mount circuit-relay hop server", error = $error
    if startProto and self.hopRelay.started:
      await self.hopRelay.stop()
    return false
  self.hopMounted = true
  info "Circuit-relay hop server enabled",
    codec = relay_utils.RelayV2HopCodec,
    limitDurationSec = self.conf.limitDurationSec,
    limitDataBytes = self.conf.limitDataBytes,
    maxCircuits = self.conf.maxCircuits,
    maxCircuitsPerPeer = self.conf.maxCircuitsPerPeer,
    reservationTtlSec = self.conf.reservationTtlSec
  true

proc unmountHop(self: CircuitRelayHopService) {.async: (raises: []).} =
  if self.hopRelay.isNil():
    return
  let wasMounted = self.hopMounted
  if wasMounted:
    self.hopMounted = false
    if not self.switch.isNil() and not self.switch.unmount(self.hopRelay):
      debug "Circuit-relay hop server was not mounted during unmount",
        codec = relay_utils.RelayV2HopCodec
  if self.hopRelay.started:
    await self.hopRelay.stop()
  if wasMounted:
    info "Circuit-relay hop server disabled", codec = relay_utils.RelayV2HopCodec

proc syncState(self: CircuitRelayHopService) {.async: (raises: []).} =
  try:
    while self.started and self.shouldServe() != self.hopMounted:
      if self.shouldServe():
        if not await self.mountHop():
          break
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

proc onReachabilityChanged*(
    self: CircuitRelayHopService, reachability: NetworkReachability
) =
  if self.reachability == reachability:
    return
  self.reachability = reachability
  self.scheduleSync()

method start*(
    self: CircuitRelayHopService, switch: Switch
) {.async: (raises: [CancelledError, LPError]).} =
  if self.started:
    return
  self.switch = switch
  self.started = true
  if self.shouldServe():
    if not await self.mountHop():
      return

method stop*(
    self: CircuitRelayHopService, switch: Switch
) {.async: (raises: [CancelledError]).} =
  if not self.started:
    return
  self.started = false
  if not self.syncFut.isNil():
    await noCancel self.syncFut.cancelAndWait()
    self.syncFut = nil
  await noCancel self.unmountHop()
  self.reachability = self.initialReachability
  self.switch = nil

{.pop.}
