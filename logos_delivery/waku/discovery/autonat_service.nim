{.push raises: [].}

import std/[sequtils, sets], results
import
  chronos,
  chronicles,
  libp2p/[address_manager, connmanager, peerid, peerstore, switch],
  libp2p/crypto/crypto,
  libp2p/protocols/connectivity/autonat/[client, service, types],
  libp2p/protocols/connectivity/autonatv2/client as autonatv2_client,
  libp2p/protocols/connectivity/autonatv2/service as autonatv2_service,
  libp2p/protocols/connectivity/autonatv2/types as autonatv2_types,
  libp2p/protocols/connectivity/autonatv2/utils as autonatv2_utils

logScope:
  topics = "waku autonat"

const
  AutonatCheckInterval = chronos.seconds(30)
  V1Quorum = 3 ## The last answers of AutoNAT v1, which must all be the same.
  V2Quorum = 2 ## The AutoNAT v2 peers that must give the same answer.
  V2StopGrace = chronos.seconds(5)
    ## A dial-back makes a peer ineligible until its connection closes.
    ## AutoNAT v2 stops only when it has too few peers for all this time.
  DefaultNoResultDelay = 3 * AutonatCheckInterval
    ## AutoNAT v1 needs three answers, and a dial-back that fails can take 15 s.
    ## So a node behind a NAT can get its first result 75 s after its start.

type DualAutonatService* = ref object of Service
  ## Uses AutoNAT v2 while two outbound peers support it, and AutoNAT v1 before that.
  ## Only one of the two versions runs, so the last result is always the valid one.
  ## The peers on one public IP address count as one peer.
  autonatService*: AutonatService
  autonatV2Service: AutonatV2Service
  reachabilityObservers*: ReachabilityObservers
    ## The subscribers of each result that is not `Unknown`.
  v2ClientMounted: bool
  v2Running: bool
  v2StopGrace: Duration
  peersChanged: AsyncEvent ## Fires when the count of the AutoNAT v2 peers can change.
  syncFut: Future[void] ## The last change between AutoNAT v1 and AutoNAT v2.
  noResultDelay: Duration ## The time from a start to `noResultNotice`.
  noResultNotice: Future[void]
  disconnectHandler: ConnEventHandler
  protoBookHandler: PeerBookChangeHandler
  v1Handler, v2Handler: ReachabilityHandler
  started: bool

proc eligibleV2Peers(switch: Switch): seq[PeerId] =
  ## The connected peers that can verify an address of this node with AutoNAT v2.
  ## A peer that dialed this node has a path to it, so its answer proves nothing.
  ## A relayed peer does not know the IP address of this node.
  ## A peer in the local network can be on the same side of the NAT.
  return switch.connectedPeers(Direction.Out).filterIt(
      AutonatV2DialRequestCodec in switch.peerStore[ProtoBook][it] and
        not switch.hasIncomingConn(it) and not switch.hasRelayedConn(it) and
        not switch.isInLocalNetwork(it)
    )

proc needsV2(switch: Switch): bool =
  ## With AutoNAT v2, the node announces a guess only after two peers confirm it.
  ## With fewer peers, that would hide the address that AutoNAT v1 finds.
  return
    switch.eligibleV2Peers().mapIt(switch.voterGroup(it)).toHashSet().len >= V2Quorum

proc getAutonatService(rng: crypto.Rng): AutonatService =
  ## AutoNAT v1 asks other peers to dial this node, and has one state for the node.
  ## All of the last `V1Quorum` answers must be the same.
  ## With fewer groups than `V1Quorum`, the answers of more than one check decide.
  return AutonatService.new(
    autonatClient = AutonatClient.new(),
    rng = rng,
    scheduleInterval = Opt.some(AutonatCheckInterval),
    askNewConnectedPeers = false,
    numPeersToAsk = V1Quorum,
    maxQueueSize = V1Quorum,
    minConfidence = 0.7,
    skipLanPeers = true,
    groupByIp = true,
    skipRelayedPeers = true,
    skipPinholePeers = true,
  )

proc getAutonatV2Service(rng: crypto.Rng): AutonatV2Service =
  ## AutoNAT v2 asks a peer to dial back one address, and has a state for each address.
  ## One peer can give a false answer, so two different peers must agree.
  return AutonatV2Service.new(
    AutonatV2Client.new(rng),
    AutonatV2ServiceConfig.new(
      scheduleInterval = Opt.some(AutonatCheckInterval),
      enableAddressMapper = true,
      enableDialableCandidates = true,
      positiveQuorum = V2Quorum,
      negativeQuorum = V2Quorum,
      skipPinholePeers = false,
      skipLanPeers = true,
    ),
  )

proc notify(
    self: DualAutonatService, reachability: NetworkReachability, confidence: Opt[float]
) {.async: (raises: [CancelledError]).} =
  debug "Peer reachability status",
    networkReachability = reachability, confidence = confidence
  await self.reachabilityObservers.notify(reachability, confidence)

proc dropV2Results(switch: Switch) {.async: (raises: [CancelledError]).} =
  ## AutoNAT v1 decides now, so no address keeps a result of AutoNAT v2.
  let decided =
    switch.addressManager.candidates().filterIt(it.state != AddrState.Unverified)
  if decided.len == 0:
    return
  for candidate in decided:
    switch.addressManager.update(candidate.address, AddrState.Unverified)
  await switch.refreshAddresses()

proc onV1Result(
    self: DualAutonatService,
    switch: Switch,
    reachability: NetworkReachability,
    confidence: Opt[float],
) {.async: (raises: [CancelledError]).} =
  if self.v2Running or confidence.isNone() or reachability == NetworkReachability.Unknown:
    return
  await switch.dropV2Results()
  if not self.started or self.v2Running:
    return
  await self.notify(reachability, confidence)

proc onV2Result(
    self: DualAutonatService, reachability: NetworkReachability
) {.async: (raises: [CancelledError]).} =
  ## AutoNAT v2 reports no confidence.
  if self.v2Running and reachability != NetworkReachability.Unknown:
    await self.notify(reachability, Opt.none(float))

proc new*(
    T: type DualAutonatService, rng: crypto.Rng, noResultDelay = DefaultNoResultDelay
): T =
  ## The node logs one notice when AutoNAT has no result `noResultDelay` after a start.
  return T(
    autonatService: getAutonatService(rng),
    autonatV2Service: getAutonatV2Service(rng),
    reachabilityObservers: ReachabilityObservers.new(),
    v2StopGrace: V2StopGrace,
    peersChanged: newAsyncEvent(),
    noResultDelay: noResultDelay,
  )

proc startV1(
    self: DualAutonatService, switch: Switch
) {.async: (raises: [CancelledError]).} =
  try:
    await self.autonatService.start(switch)
  except LPError as e:
    warn "Could not start AutoNAT v1", error = e.msg

proc startV2(
    self: DualAutonatService, switch: Switch
): Future[bool] {.async: (raises: [CancelledError]).} =
  ## AutoNAT v1 pauses before v2 starts so late v1 results cannot overwrite v2 state.
  self.v2Running = true
  await self.autonatService.stop(switch)
  try:
    await self.autonatV2Service.start(switch)
    return true
  except LPError as e:
    warn "Could not start AutoNAT v2", error = e.msg
    self.v2Running = false
    await self.startV1(switch)
    return false

proc stopV2(
    self: DualAutonatService, switch: Switch
) {.async: (raises: [CancelledError]).} =
  ## AutoNAT v1 decides again, but it has no result yet.
  ## Until then, a confirmed public address stays announced.
  await self.autonatV2Service.stop(switch)
  self.v2Running = false
  await self.startV1(switch)

proc lacksV2Peers(
    self: DualAutonatService, switch: Switch
): Future[bool] {.async: (raises: [CancelledError]).} =
  ## True when AutoNAT v2 has too few peers for all of `v2StopGrace`.
  let deadline = Moment.now() + self.v2StopGrace
  while not switch.needsV2():
    let left = deadline - Moment.now()
    if left <= ZeroDuration:
      return true
    self.peersChanged.clear()
    discard await self.peersChanged.wait().withTimeout(left)
  return false

proc syncV2(
    self: DualAutonatService, switch: Switch
) {.async: (raises: [CancelledError]).} =
  ## Starts or stops AutoNAT v2 until its state agrees with the connected peers.
  # The switch can be in a loop over the event handlers that a start or a stop changes.
  await stepsAsync(1)
  while switch.needsV2() != self.v2Running:
    if not self.v2Running:
      if not await self.startV2(switch):
        break
    elif await self.lacksV2Peers(switch):
      await self.stopV2(switch)

proc scheduleSync(self: DualAutonatService, switch: Switch) =
  ## Call this when a connection closes or when the protocols of a peer change.
  self.peersChanged.fire()
  let isSyncing = not self.syncFut.isNil() and not self.syncFut.finished()
  if self.started and not isSyncing and switch.needsV2() != self.v2Running:
    self.syncFut = self.syncV2(switch)

proc mountV2Client(
    self: DualAutonatService, switch: Switch
) {.async: (raises: [CancelledError, LPError]).} =
  ## The client stays in the switch until the node ends.
  if self.v2ClientMounted:
    return
  let client = self.autonatV2Service.client
  # A switch that runs accepts only a protocol that started.
  await client.start()
  switch.mount(client)
  self.v2ClientMounted = true

proc subscribe(self: DualAutonatService, switch: Switch) =
  self.disconnectHandler = proc(
      peerId: PeerId, event: ConnEvent
  ) {.async: (raises: [CancelledError]).} =
    self.scheduleSync(switch)
  self.protoBookHandler = proc(peerId: PeerId) {.gcsafe, raises: [].} =
    # Each connection runs Identify, so this also comes after a new connection.
    self.scheduleSync(switch)
  self.v1Handler = proc(
      reachability: NetworkReachability,
      confidence: Opt[float],
      dialBackAddr: Opt[MultiAddress],
  ) {.async: (raises: [CancelledError]).} =
    await self.onV1Result(switch, reachability, confidence)
  self.v2Handler = proc(
      reachability: NetworkReachability,
      confidence: Opt[float],
      dialBackAddr: Opt[MultiAddress],
  ) {.async: (raises: [CancelledError]).} =
    await self.onV2Result(reachability)
  switch.addConnEventHandler(self.disconnectHandler, ConnEventKind.Disconnected)
  switch.peerStore[ProtoBook].addHandler(self.protoBookHandler)
  discard self.autonatService.reachabilityObservers.add(self.v1Handler)
  discard self.autonatV2Service.reachabilityObservers.add(self.v2Handler)

proc unsubscribe(self: DualAutonatService, switch: Switch) =
  if not self.disconnectHandler.isNil():
    switch.removeConnEventHandler(self.disconnectHandler, ConnEventKind.Disconnected)
    self.disconnectHandler = nil
  if not self.protoBookHandler.isNil():
    switch.peerStore[ProtoBook].removeHandler(self.protoBookHandler)
    self.protoBookHandler = nil
  if not self.v1Handler.isNil():
    discard self.autonatService.reachabilityObservers.remove(self.v1Handler)
    self.v1Handler = nil
  if not self.v2Handler.isNil():
    discard self.autonatV2Service.reachabilityObservers.remove(self.v2Handler)
    self.v2Handler = nil

proc reportNoResult(
    self: DualAutonatService, switch: Switch
) {.async: (raises: [CancelledError]).} =
  await sleepAsync(self.noResultDelay)
  let outboundPeers = switch.connectedPeers(Direction.Out).len
  if outboundPeers == 0 or
      self.reachabilityObservers.lastReachability != NetworkReachability.Unknown:
    return
  notice "AutoNAT has no result yet, so this node does not know if peers can dial it. " &
    "AutoNAT asks only the peers that have a public IP address and that did not dial " &
    "this node. AutoNAT v2 needs peers on 4 different IP addresses to find an " &
    "address that is not configured. Connect this node to more public peers. If " &
    "peers can dial it, set its public address, for example with --nat=extip:<IP>.",
    outboundPeers = outboundPeers, autonatV2Peers = switch.eligibleV2Peers().len

method start*(
    self: DualAutonatService, switch: Switch
) {.async: (raises: [CancelledError, LPError]).} =
  if self.started:
    return
  self.started = true
  var isComplete = false
  defer:
    # A start that fails or is cancelled must not block the next start.
    if not isComplete:
      await noCancel self.stop(switch)
  await self.mountV2Client(switch)
  await self.autonatService.start(switch)
  self.subscribe(switch)
  isComplete = true
  self.noResultNotice = self.reportNoResult(switch)
  self.scheduleSync(switch)

method stop*(
    self: DualAutonatService, switch: Switch
) {.async: (raises: [CancelledError]).} =
  ## A second stop does nothing, so a cancelled one still does all these steps.
  if not self.started:
    return
  self.started = false
  self.unsubscribe(switch)
  if not self.noResultNotice.isNil():
    await noCancel (move self.noResultNotice).cancelAndWait()
  if not self.syncFut.isNil():
    await noCancel (move self.syncFut).cancelAndWait()
  self.v2Running = false
  await noCancel self.autonatV2Service.stop(switch)
  await noCancel self.autonatService.stop(switch)
  # A stop of AutoNAT v2 that `syncFut` started can end before it updates the addresses.
  await noCancel switch.refreshAddresses()
  self.reachabilityObservers.reset()
