{.push raises: [].}

## Applies the AutoNAT result to a node: its roles, its transports and AutoRelay.

import
  chronos,
  chronicles,
  results,
  libp2p/[multiaddress, switch],
  libp2p/protocols/connectivity/autonat/types as autonat_types,
  libp2p/services/[autorelayservice, reachabilityobservers]
import ../discovery/autonat_service, ../net/reachability

logScope:
  topics = "waku reachability"

type
  OnReachabilityCallback* =
    proc(reachability: NetworkReachability) {.gcsafe, raises: [].}
  OnAutoRelayStoppedCallback = proc() {.gcsafe, raises: [].}

  ReachabilityService* = ref object of Service
    autonatService: DualAutonatService
    autoRelayService: AutoRelayService
    hasExternalAddress: bool
    dcutrEnabled: bool
    forceReachability: Opt[ForceReachability]
    onReachability: OnReachabilityCallback
    onAutoRelayStopped: OnAutoRelayStoppedCallback
    externalUnreachableReported: bool
    statusHandler: reachabilityobservers.ReachabilityHandler
    desiredReachability: Opt[NetworkReachability]
    appliedReachability: Opt[NetworkReachability]
    syncFut: Future[void]
    started: bool

proc new*(
    T: typedesc[ReachabilityService],
    autonatService: DualAutonatService,
    autoRelayService: AutoRelayService = nil,
    hasExternalAddress = false,
    dcutrEnabled = false,
    forceReachability = Opt.none(ForceReachability),
    onReachability: OnReachabilityCallback = nil,
    onAutoRelayStopped: OnAutoRelayStoppedCallback = nil,
): T =
  return T(
    autonatService: autonatService,
    autoRelayService: autoRelayService,
    hasExternalAddress: hasExternalAddress,
    dcutrEnabled: dcutrEnabled,
    forceReachability: forceReachability,
    onReachability: onReachability,
    onAutoRelayStopped: onAutoRelayStopped,
  )

proc notifyReachability(self: ReachabilityService, reachability: NetworkReachability) =
  if not self.onReachability.isNil():
    self.onReachability(reachability)

proc setTransportReachability(
    self: ReachabilityService, switch: Switch, reachability: NetworkReachability
) =
  ## A `NotReachable` TCP transport dials from its listen port, as a hole punch needs.
  ## Without DCUtR, the transports keep `Unknown` and dial from a free port.
  if not self.dcutrEnabled:
    return
  for transport in switch.transports:
    transport.networkReachability = reachability

proc startAutoRelay(
    self: ReachabilityService, switch: Switch
) {.async: (raises: [CancelledError]).} =
  if self.autoRelayService.isNil() or self.autoRelayService.isRunning():
    return
  try:
    await self.autoRelayService.start(switch)
  except LPError as e:
    debug "Could not start AutoRelay", error = e.msg

proc stopAutoRelay(
    self: ReachabilityService, switch: Switch
) {.async: (raises: [CancelledError]).} =
  if self.autoRelayService.isNil() or not self.autoRelayService.isRunning():
    return
  await self.autoRelayService.stop(switch)
  if not self.onAutoRelayStopped.isNil():
    self.onAutoRelayStopped()

proc syncReachability(
    self: ReachabilityService, switch: Switch
) {.async: (raises: [CancelledError]).} =
  ## Applies the newest result, one result at a time.
  while self.started and self.desiredReachability != self.appliedReachability:
    let target = self.desiredReachability.valueOr:
      return
    let isPublic = target == NetworkReachability.Reachable

    if isPublic or self.hasExternalAddress:
      # AutoRelay stops first, so that the callback sees no relay address.
      await self.stopAutoRelay(switch)
      if not self.started:
        return
      if isPublic:
        self.setTransportReachability(switch, target)
      self.notifyReachability(target)
    else:
      # The callback runs first, so that it sees the change before a reservation.
      self.setTransportReachability(switch, target)
      self.notifyReachability(target)
      await self.startAutoRelay(switch)

    self.appliedReachability = Opt.some(target)

proc reportExternalUnreachable(
    self: ReachabilityService, switch: Switch, reachability: NetworkReachability
) =
  ## Logs one time, until AutoNAT reports the configured address as reachable.
  ## AutoNAT v1 tests only the IP address of the outbound connection.
  ## A healthy node with more than one public address can thus get `NotReachable`.
  if not self.hasExternalAddress:
    return
  if reachability == NetworkReachability.Reachable:
    self.externalUnreachableReported = false
  elif not self.externalUnreachableReported:
    self.externalUnreachableReported = true
    notice "Configured external address reported unreachable by AutoNAT. " &
      "A Mix node withdraws its advert, and an enabled hop server keeps running",
      addresses = switch.peerAddrs

proc applyReachability(
    self: ReachabilityService, switch: Switch, reachability: NetworkReachability
) {.async: (raises: [CancelledError]).} =
  self.reportExternalUnreachable(switch, reachability)
  self.desiredReachability = Opt.some(reachability)
  if self.syncFut.isNil() or self.syncFut.finished():
    self.syncFut = self.syncReachability(switch)
  await self.syncFut.join()

method start*(
    self: ReachabilityService, switch: Switch
) {.async: (raises: [CancelledError, LPError]).} =
  if self.started:
    return
  self.started = true

  var isComplete = false
  defer:
    # A start that fails or is cancelled must not block the next start.
    if not isComplete:
      await noCancel self.stop(switch)

  self.forceReachability.ifValue(forced):
    await self.applyReachability(switch, forced.toNetworkReachability())
  else:
    self.statusHandler = proc(
        networkReachability: NetworkReachability,
        confidence: Opt[float],
        dialBackAddr: Opt[MultiAddress],
    ) {.async: (raises: [CancelledError]).} =
      await self.applyReachability(switch, networkReachability)
    if not self.autonatService.reachabilityObservers.add(self.statusHandler):
      debug "Reachability observer already registered"
    await self.autonatService.start(switch)
  isComplete = true

proc shutdown(
    self: ReachabilityService, switch: Switch
) {.async: (raises: [CancelledError]).} =
  if not self.statusHandler.isNil():
    if not self.autonatService.reachabilityObservers.remove(self.statusHandler):
      debug "Reachability observer was not registered"
    self.statusHandler = nil

  await self.autonatService.stop(switch)

  if not self.syncFut.isNil():
    await self.syncFut.cancelAndWait()
    self.syncFut = nil
  self.desiredReachability = Opt.none(NetworkReachability)
  self.appliedReachability = Opt.none(NetworkReachability)
  self.externalUnreachableReported = false

  await self.stopAutoRelay(switch)
  self.setTransportReachability(switch, NetworkReachability.Unknown)

method stop*(
    self: ReachabilityService, switch: Switch
) {.async: (raises: [CancelledError]).} =
  ## A second stop does nothing, so a cancelled one still does all the steps.
  if not self.started:
    return
  self.started = false
  await noCancel self.shutdown(switch)
