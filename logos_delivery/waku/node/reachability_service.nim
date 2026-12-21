{.push raises: [].}

import
  chronos,
  chronicles,
  results,
  libp2p/[multiaddress, switch],
  libp2p/protocols/connectivity/autonat/
    [service as autonat_service, types as autonat_types],
  libp2p/services/[autorelayservice, reachabilityobservers]
import ../net/reachability

logScope:
  topics = "waku reachability"

type
  OnReachabilityCallback* =
    proc(reachability: NetworkReachability) {.gcsafe, raises: [].}
  OnAutoRelayStoppedCallback* = proc() {.gcsafe, raises: [].}

  ReachabilityService* = ref object of Service
    autonatService: AutonatService
    autoRelayService*: AutoRelayService
    forceReachability: Opt[ForceReachability]
    onReachability: OnReachabilityCallback
    onAutoRelayStopped: OnAutoRelayStoppedCallback
    statusHandler: reachabilityobservers.ReachabilityHandler
    desiredReachability: Opt[NetworkReachability]
    appliedReachability: Opt[NetworkReachability]
    syncFut: Future[void]
    started: bool

func toNetworkReachability*(forced: ForceReachability): NetworkReachability =
  case forced
  of ForceReachability.Public: NetworkReachability.Reachable
  of ForceReachability.Private: NetworkReachability.NotReachable

proc new*(
    T: typedesc[ReachabilityService],
    autonatService: AutonatService,
    autoRelayService: AutoRelayService = nil,
    forceReachability = Opt.none(ForceReachability),
    onReachability: OnReachabilityCallback = nil,
    onAutoRelayStopped: OnAutoRelayStoppedCallback = nil,
): T =
  T(
    autonatService: autonatService,
    autoRelayService: autoRelayService,
    forceReachability: forceReachability,
    onReachability: onReachability,
    onAutoRelayStopped: onAutoRelayStopped,
  )

# TODO: workaround until nim-libp2p guards nil runner in AutoRelayService.stop().
# AutoRelayService.start sets running before peerInfo.update() finishes setting runner.
# Keep syncReachability serialization, then drop the noCancel/join stop() crash guard.
proc syncReachability(
    self: ReachabilityService, switch: Switch
) {.async: (raises: []).} =
  while self.started and self.desiredReachability != self.appliedReachability:
    let target = self.desiredReachability.valueOr:
      return
    self.appliedReachability = Opt.some(target)
    for t in switch.transports:
      t.networkReachability = target
    if not self.onReachability.isNil():
      self.onReachability(target)
    if not self.autoRelayService.isNil():
      if target == NetworkReachability.NotReachable and
          not self.autoRelayService.isRunning():
        try:
          await noCancel self.autoRelayService.start(switch)
        except LPError as e:
          error "Unable to start auto-relay service", error = e.msg
      elif target == NetworkReachability.Reachable and self.autoRelayService.isRunning():
        await noCancel self.autoRelayService.stop(switch)
        if not self.onAutoRelayStopped.isNil():
          self.onAutoRelayStopped()

proc applyReachability*(
    self: ReachabilityService, switch: Switch, reachability: NetworkReachability
) {.async: (raises: [CancelledError]).} =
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

  if self.forceReachability.isSome():
    let forced = self.forceReachability.get()
    info "Forcing node reachability", reachability = $forced
    await self.applyReachability(switch, forced.toNetworkReachability())
    return

  self.statusHandler = proc(
      networkReachability: NetworkReachability,
      confidence: Opt[float],
      dialBackAddr: Opt[MultiAddress],
  ) {.async: (raises: [CancelledError]).} =
    if confidence.isSome() or networkReachability == NetworkReachability.Unknown:
      await self.applyReachability(switch, networkReachability)

  if not self.autonatService.reachabilityObservers.add(self.statusHandler):
    debug "Reachability observer already registered"
  await self.autonatService.start(switch)

method stop*(
    self: ReachabilityService, switch: Switch
) {.async: (raises: [CancelledError]).} =
  if not self.started:
    return
  self.started = false

  if not self.statusHandler.isNil():
    if not self.autonatService.reachabilityObservers.remove(self.statusHandler):
      debug "Reachability observer was not registered"
    self.statusHandler = nil

  if self.forceReachability.isNone():
    await self.autonatService.stop(switch)

  if not self.syncFut.isNil():
    await noCancel self.syncFut.join()
    self.syncFut = nil
  self.desiredReachability = Opt.none(NetworkReachability)
  self.appliedReachability = Opt.none(NetworkReachability)

  if not self.autoRelayService.isNil() and self.autoRelayService.isRunning():
    await self.autoRelayService.stop(switch)
    if not self.onAutoRelayStopped.isNil():
      self.onAutoRelayStopped()

{.pop.}
