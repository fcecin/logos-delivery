{.push raises: [].}

import
  std/[algorithm, sequtils, tables],
  chronos,
  chronicles,
  metrics,
  results,
  libp2p/[multiaddress, peerid, peerstore, switch, wire],
  libp2p/protocols/connectivity/dcutr/[client, core, server],
  libp2p/protocols/connectivity/relay/relay,
  libp2p/stream/connection

logScope:
  topics = "waku dcutr"

declarePublicCounter logos_delivery_dcutr_punch_attempts,
  "direct connection upgrade attempts over relayed connections", ["role", "method"]

declarePublicCounter logos_delivery_dcutr_punch_results,
  "direct connection upgrade outcomes over relayed connections", ["role", "result"]

const
  DefaultDcutrConnectTimeout* = 15.seconds
  DefaultDcutrCloseGrace* = 2.seconds

type
  OnPunchCallback* = proc(peerId: PeerId) {.gcsafe, raises: [].}

  DcutrService* = ref object of Service
    dcutr: Dcutr
    connectTimeout: Duration
    closeGrace: Duration
    allowPrivateDirectAddrs*: bool
    skipDirectReversal*: bool
    onPunchFailed*: OnPunchCallback
      ## Invoked whenever an upgrade attempt leaves the peer relayed, including
      ## when DCUtR skips because no dialable direct addresses are available.
    onPunchSucceeded*: OnPunchCallback
    identifiedHandler: PeerEventHandler
    inFlight: Table[PeerId, Future[void]]
    activeHandlers: Table[uint64, Future[void]]
    activeReceivers: CountTable[PeerId]
    nextHandlerId: uint64
    directWaiters: Table[PeerId, seq[Future[void]]]
    started: bool

proc new*(
    T: typedesc[DcutrService],
    connectTimeout = DefaultDcutrConnectTimeout,
    closeGrace = DefaultDcutrCloseGrace,
    allowPrivateDirectAddrs = false,
    skipDirectReversal = false,
    onPunchFailed: OnPunchCallback = nil,
    onPunchSucceeded: OnPunchCallback = nil,
): T =
  T(
    connectTimeout: connectTimeout,
    closeGrace: closeGrace,
    allowPrivateDirectAddrs: allowPrivateDirectAddrs,
    skipDirectReversal: skipDirectReversal,
    onPunchFailed: onPunchFailed,
    onPunchSucceeded: onPunchSucceeded,
  )

proc hasDirectConnection*(switch: Switch, peerId: PeerId): bool =
  ## True when the switch holds at least one non-relayed connection to `peerId`.
  switch.connManager.getConnections(peerId).valueOr(@[]).anyIt(
    not it.connection.isRelayed()
  )

func natAddrs(switch: Switch): seq[MultiAddress] =
  ## Addresses advertised to the remote peer during DCUtR, best proof first.
  let manager = switch.addressManager
  let confirmed = manager.confirmedAddrs().filterIt(not it.isCircuitRelayMA())
  if confirmed.len > 0:
    return confirmed

  let observed =
    manager.mostObservedProtosAndPorts().filterIt(not it.isCircuitRelayMA())
  if observed.len > 0:
    return observed

  let announced = switch.peerInfo.addrs.filterIt(not it.isCircuitRelayMA())
  if announced.len > 0:
    return announced

  switch.peerInfo.listenAddrs.mapIt(manager.externalAddrFor(it)).filterIt(
    not it.isCircuitRelayMA()
  )

proc directDialAddrs(
    switch: Switch, peerId: PeerId, allowPrivate: bool
): seq[MultiAddress] =
  ## Live non-relayed addresses for `peerId`, highest confidence first.
  let book = switch.peerStore[AddressBook]
  let live = book[peerId]
  book
    .entries(peerId)
    .filterIt(
      it.address in live and not it.address.isCircuitRelayMA() and
        (allowPrivate or it.address.isPublicMA())
    )
    .sortedByIt(-ord(it.confidence))
    .mapIt(it.address)

proc closeRelayConn(
    self: DcutrService, switch: Switch, peerId: PeerId, relayedConn: RawConn
) {.async: (raises: [CancelledError]).} =
  if self.closeGrace > ZeroDuration:
    await sleepAsync(self.closeGrace)
  if hasDirectConnection(switch, peerId) and not relayedConn.closed():
    await relayedConn.close()

# TODO: workaround until nim-libp2p wakes expectConnection below maxConnsPerPeer.
# ConnManager.storeMuxer only checks expectedConnectionsOverLimit at maxConnsPerPeer.
# Then drop awaitDirectOrFinish and directWaiters, keeping DcutrService and metrics.
proc awaitDirectOrFinish[T](
    self: DcutrService, switch: Switch, peerId: PeerId, fut: Future[T]
) {.async: (raises: [CancelledError]).} =
  ## Wait until `fut` finishes or an inbound direct connection to `peerId` is identified.
  ## Only inbound events wake us so outbound `finishUpgrade` in `fut` is never cancelled.
  if fut.finished() or hasDirectConnection(switch, peerId):
    return

  let directReady = newFuture[void]("dcutr.directReady")
  self.directWaiters.mgetOrPut(peerId, @[]).add(directReady)
  defer:
    self.directWaiters.withValue(peerId, waiters):
      waiters[].keepItIf(it != directReady)
      if waiters[].len == 0:
        self.directWaiters.del(peerId)
    if not directReady.finished():
      directReady.cancelSoon()

  if hasDirectConnection(switch, peerId):
    return

  let futJoin = fut.join()
  try:
    let winner = await race(futJoin, directReady)
    debug "DCUtR direct-upgrade wait finished",
      peerId = shortLog(peerId), directReady = (winner == FutureBase(directReady))
  except ValueError:
    raiseAssert "race called with two futures"
  finally:
    futJoin.cancelSoon()

proc tryStartingDirectConn(
    self: DcutrService, switch: Switch, peerId: PeerId
): Future[bool] {.async: (raises: [CancelledError]).} =
  let addrs = switch.directDialAddrs(peerId, self.allowPrivateDirectAddrs)
  if addrs.len == 0:
    return false

  logos_delivery_dcutr_punch_attempts.inc(labelValues = ["initiator", "direct"])
  debug "Trying direct connection reversal", peerId = shortLog(peerId), addrs = addrs
  let connFut =
    switch.connect(peerId, addrs, forceDial = false, reuseConnection = false)
  try:
    await self.awaitDirectOrFinish(switch, peerId, connFut).wait(self.connectTimeout)
  except AsyncTimeoutError as e:
    debug "Direct connection reversal timed out",
      peerId = shortLog(peerId), error = e.msg, addrs = addrs
  finally:
    if not connFut.finished():
      await noCancel connFut.cancelAndWait()

  if connFut.failed():
    debug "Direct connection reversal failed",
      peerId = shortLog(peerId), error = connFut.error.msg, addrs = addrs

  hasDirectConnection(switch, peerId)

proc upgradeRelayedPeer(
    self: DcutrService, switch: Switch, peerId: PeerId, relayedConn: RawConn
) {.async: (raises: []).} =
  try:
    if not self.skipDirectReversal and await self.tryStartingDirectConn(switch, peerId):
      if not self.started:
        return
      logos_delivery_dcutr_punch_results.inc(labelValues = ["initiator", "direct_ok"])
      debug "Direct connection upgrade succeeded", peerId = shortLog(peerId)
      if not self.onPunchSucceeded.isNil():
        self.onPunchSucceeded(peerId)
      await self.closeRelayConn(switch, peerId, relayedConn)
      return

    if not self.started or hasDirectConnection(switch, peerId):
      return
    if self.activeReceivers.getOrDefault(peerId) > 0:
      debug "Skipping outbound DCUtR sync while inbound DCUtR is active",
        peerId = shortLog(peerId)
      return

    let dcutrClient = DcutrClient.new(connectTimeout = self.connectTimeout)
    logos_delivery_dcutr_punch_attempts.inc(labelValues = ["initiator", "dcutr"])
    let syncFut = dcutrClient.tryStartSync(switch, peerId, switch.natAddrs())
    try:
      await self.awaitDirectOrFinish(switch, peerId, syncFut)
    finally:
      if not syncFut.finished():
        await noCancel syncFut.cancelAndWait()

    if not self.started:
      return

    if hasDirectConnection(switch, peerId):
      logos_delivery_dcutr_punch_results.inc(labelValues = ["initiator", "dcutr_ok"])
      debug "DCUtR hole punch succeeded", peerId = shortLog(peerId)
      if not self.onPunchSucceeded.isNil():
        self.onPunchSucceeded(peerId)
      await self.closeRelayConn(switch, peerId, relayedConn)
      return

    if syncFut.completed():
      let syncRes = syncFut.value
      if syncRes.isOk():
        logos_delivery_dcutr_punch_results.inc(labelValues = ["initiator", "skipped"])
        debug "DCUtR hole punch skipped with no dialable addresses; connection remains relayed",
          peerId = shortLog(peerId)
      else:
        logos_delivery_dcutr_punch_results.inc(labelValues = ["initiator", "failed"])
        debug "DCUtR hole punch failed; connection remains relayed",
          peerId = shortLog(peerId), error = syncRes.error.msg
    else:
      logos_delivery_dcutr_punch_results.inc(labelValues = ["initiator", "failed"])
      debug "DCUtR hole punch failed; connection remains relayed",
        peerId = shortLog(peerId)

    if not self.onPunchFailed.isNil():
      self.onPunchFailed(peerId)
  except CancelledError:
    return

proc handlePeerIdentified(
    self: DcutrService, switch: Switch, peerId: PeerId, event: PeerEvent
) {.async: (raises: [CancelledError]).} =
  if not self.started:
    return
  if not event.initiator and hasDirectConnection(switch, peerId):
    self.directWaiters.withValue(peerId, waiters):
      for waiter in waiters[]:
        if not waiter.finished():
          waiter.complete()
  if peerId in self.inFlight or self.activeReceivers.getOrDefault(peerId) > 0:
    return
  let connections =
    switch.connManager.getConnections(peerId).valueOr(@[]).mapIt(it.connection)
  if connections.len == 0 or connections.anyIt(not it.isRelayed()):
    return
  let incomingRelays = connections.filterIt(it.transportDir == Direction.In)
  if incomingRelays.len == 0:
    return

  let fut = self.upgradeRelayedPeer(switch, peerId, incomingRelays[0])
  self.inFlight[peerId] = fut
  fut.addCallback(
    proc(_: pointer) {.gcsafe, raises: [].} =
      if self.inFlight.getOrDefault(peerId) == fut:
        self.inFlight.del(peerId)
  )

method start*(
    self: DcutrService, switch: Switch
) {.async: (raises: [CancelledError, LPError]).} =
  if self.started:
    return

  let dcutr = Dcutr.new(switch, connectTimeout = self.connectTimeout)
  let innerHandler = dcutr.handler
  dcutr.handler = proc(
      stream: Stream, proto: string
  ) {.async: (raises: [CancelledError]).} =
    if not self.started:
      return
    let peerId = stream.peerId
    let relayedOnly = stream.isRelayed() and not hasDirectConnection(switch, peerId)
    if relayedOnly:
      logos_delivery_dcutr_punch_attempts.inc(labelValues = ["receiver", "dcutr"])
      debug "Handling inbound DCUtR upgrade request", peerId = shortLog(peerId)
      self.activeReceivers.inc(peerId)
    let handleFut = innerHandler(stream, proto)
    self.nextHandlerId.inc()
    let handlerId = self.nextHandlerId
    self.activeHandlers[handlerId] = handleFut
    try:
      if relayedOnly:
        await self.awaitDirectOrFinish(switch, peerId, handleFut)
      else:
        await handleFut
    finally:
      self.activeHandlers.del(handlerId)
      if relayedOnly:
        let remaining = self.activeReceivers.getOrDefault(peerId) - 1
        if remaining <= 0:
          self.activeReceivers.del(peerId)
        else:
          self.activeReceivers[peerId] = remaining
      if not handleFut.finished():
        await noCancel handleFut.cancelAndWait()
    if not self.started:
      return
    if relayedOnly:
      if hasDirectConnection(switch, peerId):
        # The remote initiator closes the relayed connection after its close grace.
        logos_delivery_dcutr_punch_results.inc(labelValues = ["receiver", "dcutr_ok"])
        debug "Inbound DCUtR hole punch succeeded", peerId = shortLog(peerId)
        if not self.onPunchSucceeded.isNil():
          self.onPunchSucceeded(peerId)
      elif peerId in self.inFlight:
        # Crossed simultaneous DCUtR initiation: let the active initiator leg report.
        debug "Ignoring inbound DCUtR abort while outbound upgrade is active",
          peerId = shortLog(peerId)
      else:
        logos_delivery_dcutr_punch_results.inc(labelValues = ["receiver", "failed"])
        debug "Inbound DCUtR hole punch failed; connection remains relayed",
          peerId = shortLog(peerId)
        if not self.onPunchFailed.isNil():
          self.onPunchFailed(peerId)

  await dcutr.start()
  switch.tryMount(dcutr).isOkOr:
    await dcutr.stop()
    raise newException(LPError, $error)
  self.dcutr = dcutr

  self.identifiedHandler = proc(
      peerId: PeerId, event: PeerEvent
  ) {.async: (raises: [CancelledError]).} =
    await self.handlePeerIdentified(switch, peerId, event)

  self.started = true
  switch.connManager.addPeerEventHandler(
    self.identifiedHandler, PeerEventKind.Identified
  )
  info "DCUtR service started", codec = DcutrCodec

method stop*(self: DcutrService, switch: Switch) {.async: (raises: [CancelledError]).} =
  if not self.started:
    return
  self.started = false

  if not self.identifiedHandler.isNil():
    switch.connManager.removePeerEventHandler(
      self.identifiedHandler, PeerEventKind.Identified
    )
    self.identifiedHandler = nil

  let pending = toSeq(self.inFlight.values) & toSeq(self.activeHandlers.values)
  self.inFlight.clear()
  self.activeHandlers.clear()
  self.activeReceivers.clear()
  if pending.len > 0:
    await noCancel allFutures(pending.mapIt(it.cancelAndWait()))

  let waiterLists = toSeq(self.directWaiters.values)
  self.directWaiters.clear()
  for waiters in waiterLists:
    for waiter in waiters:
      if not waiter.finished():
        waiter.cancelSoon()

  if not self.dcutr.isNil():
    if not switch.unmount(self.dcutr):
      debug "DCUtR protocol was not mounted during stop", codec = DcutrCodec
    await self.dcutr.stop()
    self.dcutr = nil

  info "DCUtR service stopped", codec = DcutrCodec

{.pop.}
