{.push raises: [].}

## Replaces relayed connections with direct connections, with DCUtR.

import std/[algorithm, sequtils, sets, tables]
import
  chronos,
  chronicles,
  metrics,
  results,
  libp2p/[multiaddress, peeraddrpolicy, peerid, peerstore, switch, wire],
  libp2p/protocols/protocol,
  libp2p/protocols/connectivity/dcutr/[core, server],
  libp2p/protocols/connectivity/relay/relay,
  libp2p/stream/connection,
  libp2p/transports/transport
import ../net/net_config, ../waku_core/metric_labels, ./prefixed_stream

logScope:
  topics = "waku dcutr"

declarePublicCounter logos_delivery_dcutr_punch_attempts,
  "direct connection upgrade attempts over relayed connections", ["role", "method"]

declarePublicCounter logos_delivery_dcutr_punch_results,
  "direct connection upgrade outcomes over relayed connections",
  ["role", "method", "result"]

const
  DefaultDcutrConnectTimeout = 15.seconds
  DefaultDcutrCloseGrace = 2.seconds
  DefaultDcutrMaxStreamsTotal = 32
  DefaultDcutrMaxStreamsPerPeer = 1
  MaxDcutrDialableAddrs = 8
  MinDialBatchBudget = 100.milliseconds ## The shortest budget of one dial batch.
  OpenRequestCheckInterval = 100.milliseconds
    ## The time between two checks for an open request.
  NoOwnAddress = "this node has no public address"
  NoPeerAddress = "the peer sent no public address"

type
  UpgradeRole {.pure.} = enum
    ## The side of one attempt, with the text of its `role` label.
    Initiator = "initiator"
    Receiver = "receiver"

  UpgradeMethod {.pure.} = enum
    ## The way of one attempt, with the text of its `method` label.
    Direct = "direct"
    HolePunch = "dcutr"

  UpgradeResult {.pure.} = enum
    ## The end of one attempt, with the text of its `result` label.
    Ok = "ok"
    Failed = "failed"
    Skipped = "skipped"

  UpgradeOutcome = object
    result: UpgradeResult
    skipCause: string ## Why a hole punch had no address to dial, for the log.

  OpenRequestProbe = proc(peerId: PeerId): bool {.gcsafe, raises: [].}
    ## Whether a request from or to the peer is open.

  DcutrService* = ref object of Service
    dcutr: Dcutr
    connectTimeout: Duration
    closeGrace: Duration
    addressPolicy: PeerAddressPolicy
    hasOpenRequest: OpenRequestProbe
    skipDirectReversal: bool
    identifiedHandler: PeerEventHandler
    leftHandler: PeerEventHandler
    inFlight: Table[PeerId, Future[void]]
    drainingTasks: Table[uint64, Future[void]]
    activeHandlers: Table[uint64, Future[void]]
    activeReceivers: HashSet[PeerId]
    identifiedConns: Table[PeerId, seq[Connection]]
    pendingIdentifiedCount: Table[PeerId, int]
    nextHandlerId: uint64
    generation: uint64
    directWaiters: Table[PeerId, seq[Future[void]]]
    started: bool

proc openConns(switch: Switch, peerId: PeerId): seq[Connection] =
  return switch.connManager
    .getConnections(peerId)
    .valueOr(@[])
    .mapIt(it.connection)
    .filterIt(not it.closed())

proc directConns(switch: Switch, peerId: PeerId): seq[Connection] =
  ## The open connections to `peerId` that use no relay.
  return switch.openConns(peerId).filterIt(not it.isRelayed())

proc hasIdentifiedDirectConn(self: DcutrService, switch: Switch, peerId: PeerId): bool =
  let identified = self.identifiedConns.getOrDefault(peerId)
  return switch.directConns(peerId).anyIt(it in identified)

proc markIdentifiedDirectConns(self: DcutrService, switch: Switch, peerId: PeerId) =
  let direct = switch.directConns(peerId)
  if direct.len == 0:
    return
  var known = self.identifiedConns.getOrDefault(peerId)
  for conn in direct:
    if conn notin known:
      known.add(conn)
  self.identifiedConns[peerId] = known
  self.pendingIdentifiedCount.del(peerId)

proc canDial(switch: Switch, address: MultiAddress): bool =
  ## False for an address of a disabled transport, for example QUIC.
  return switch.transports.anyIt(it.handles(address))

proc preferDialable(switch: Switch, addrs: seq[MultiAddress]): seq[MultiAddress] =
  ## The addresses that this node can dial, so that no other one takes their place.
  ## Without such an address, all of them stay, because the peer can dial this node.
  let dialable = addrs.filterIt(switch.canDial(it))
  return if dialable.len > 0: dialable else: addrs

func interleaveQuic(addrs: openArray[MultiAddress]): seq[MultiAddress] =
  ## Alternates QUIC and other addresses, and starts with QUIC.
  let quicAddrs = addrs.filterIt(it.isQuicAddress())
  let otherAddrs = addrs.filterIt(not it.isQuicAddress())
  var mixed = newSeqOfCap[MultiAddress](addrs.len)
  for i in 0 ..< max(quicAddrs.len, otherAddrs.len):
    if i < quicAddrs.len:
      mixed.add(quicAddrs[i])
    if i < otherAddrs.len:
      mixed.add(otherAddrs[i])
  return mixed

func isGloballyRoutableDirectMA(ma: MultiAddress): bool =
  ## Rejects DNS, non-public, multicast, site-local, and IPv4-embedded IPv6 addrs.
  if DNS.matchPartial(ma) or not ma.isPublicMA():
    return false
  let taddr = initTAddress(ma).valueOr:
    return false
  case taddr.family
  of AddressFamily.IPv4:
    # Reject multicast (224.0.0.0/4) and reserved (240.0.0.0/4).
    return (taddr.address_v4[0] and 0xe0'u8) != 0xe0'u8
  of AddressFamily.IPv6:
    let b = taddr.address_v6
    if b[0] == 0xff'u8:
      # Multicast (ff00::/8).
      return false
    if b[0] == 0xfe'u8 and (b[1] and 0xc0'u8) == 0xc0'u8:
      # Deprecated site-local (fec0::/10).
      return false
    if b[0] == 0x20'u8 and b[1] == 0x02'u8:
      # 6to4 (2002::/16).
      return false
    if b[0] == 0x00'u8 and b[1] == 0x64'u8 and b[2] == 0xff'u8 and b[3] == 0x9b'u8:
      # NAT64 well-known (64:ff9b::/96) and local-use (64:ff9b:1::/48) prefixes.
      return false
    # Deprecated IPv4-compatible IPv6 (::/96).
    return b[0 .. 11].anyIt(it != 0)
  else:
    return false

proc new*(
    T: typedesc[DcutrService],
    connectTimeout = DefaultDcutrConnectTimeout,
    closeGrace = DefaultDcutrCloseGrace,
    addressPolicy: PeerAddressPolicy = isGloballyRoutableDirectMA,
    hasOpenRequest: OpenRequestProbe = nil,
    skipDirectReversal = false,
): T =
  ## `addressPolicy` selects the addresses that the node dials.
  ## It also selects the addresses that the node sends when it starts a hole punch.
  ## The receiver is the nim-libp2p `Dcutr` server, which answers without this policy.
  ## It sends the observed addresses, or `peerInfo.addrs` when there are none.
  ## A relayed connection stays while `hasOpenRequest` is true for its peer.
  ## With `skipDirectReversal`, an upgrade starts with the hole punch, for tests.
  return T(
    connectTimeout: connectTimeout,
    closeGrace: closeGrace,
    addressPolicy: addressPolicy,
    hasOpenRequest: hasOpenRequest,
    skipDirectReversal: skipDirectReversal,
  )

func isCurrent(self: DcutrService, gen: uint64): bool =
  ## False for the work of a run that `stop` ended.
  return self.started and self.generation == gen

proc recordAttempt(role: UpgradeRole, upgradeMethod: UpgradeMethod) =
  logos_delivery_dcutr_punch_attempts.inc(
    labelValues = [enumLabel(role), enumLabel(upgradeMethod)]
  )

proc recordOutcome(
    role: UpgradeRole,
    upgradeMethod: UpgradeMethod,
    peerId: PeerId,
    outcome: UpgradeOutcome,
) =
  logos_delivery_dcutr_punch_results.inc(
    labelValues = [enumLabel(role), enumLabel(upgradeMethod), enumLabel(outcome.result)]
  )
  debug "DCUtR attempt finished",
    role = $role,
    upgradeMethod = $upgradeMethod,
    peerId = shortLog(peerId),
    result = $outcome.result,
    skipCause = outcome.skipCause

proc punchableAddrs(
    policy: PeerAddressPolicy, addrs: openArray[MultiAddress]
): seq[MultiAddress] =
  let holePunchable =
    try:
      getHolePunchableAddrs(@addrs)
    except LPError:
      return @[]
  return policy.filterAddrs(holePunchable.filterIt(not DNS.matchPartial(it)))

# TODO: workaround until nim-libp2p HPService can replace this service.
# HPService has no handshake timeout, no address policy of its own and no tie-break.
# It also closes the relayed connection after a punch that had no address to dial.
# `natAddrs`, `directDialAddrs` and `closeRelayConns` are its steps with these fixes.
# Then use HPService and keep only the metrics.
proc natAddrs(switch: Switch, policy: PeerAddressPolicy): seq[MultiAddress] =
  ## Hole-punchable addresses advertised during DCUtR, best proof first.
  let manager = switch.addressManager
  for tier in [
    manager.confirmedAddrs(),
    manager.mostObservedProtosAndPorts(),
    switch.peerInfo.addrs,
    switch.peerInfo.listenAddrs.mapIt(manager.externalAddrFor(it)),
  ]:
    let candidates = policy.punchableAddrs(tier.filterIt(not it.isCircuitRelayMA()))
    if candidates.len > 0:
      return candidates
  return @[]

proc answerAddrs(switch: Switch, policy: PeerAddressPolicy): seq[MultiAddress] =
  ## The addresses in the answer of the `Dcutr` server that a remote peer can dial.
  ## The server has no policy, and it stops at the first source that is not empty.
  ## So the answer can have no public address when `natAddrs` finds one.
  let manager = switch.addressManager
  let observed = manager.mostObservedProtosAndPorts()
  let answer =
    if observed.len > 0:
      observed
    elif switch.peerInfo.addrs.len > 0:
      switch.peerInfo.addrs
    else:
      switch.peerInfo.listenAddrs.mapIt(manager.externalAddrFor(it))
  return policy.punchableAddrs(answer)

proc directDialAddrs(
    switch: Switch, peerId: PeerId, policy: PeerAddressPolicy
): seq[MultiAddress] =
  ## Live addresses for `peerId` that this node can dial, highest confidence first.
  ## Relay routes and DNS names stay out.
  let book = switch.peerStore[AddressBook]
  let live = book[peerId]
  var addrs = book
    .entries(peerId)
    .filterIt(
      it.address in live and not it.address.isCircuitRelayMA() and
        not DNS.matchPartial(it.address) and policy.accepts(it.address) and
        switch.canDial(it.address)
    )
    .sortedByIt(-ord(it.confidence))
    .mapIt(it.address)
  if addrs.len > MaxDcutrDialableAddrs:
    addrs.setLen(MaxDcutrDialableAddrs)
  return addrs

proc closeRelayConns(
    self: DcutrService, switch: Switch, peerId: PeerId
) {.async: (raises: [CancelledError]).} =
  if self.closeGrace > ZeroDuration:
    await sleepAsync(self.closeGrace)
  # The close ends each stream of the relayed connection, so an open request ends first.
  while not self.hasOpenRequest.isNil() and self.hasOpenRequest(peerId) and
      self.hasIdentifiedDirectConn(switch, peerId):
    await sleepAsync(OpenRequestCheckInterval)
  if not self.hasIdentifiedDirectConn(switch, peerId):
    return
  for muxer in switch.connManager.getConnections(peerId).valueOr(@[]):
    if muxer.connection.isRelayed() and not muxer.connection.closed():
      await muxer.connection.close()

proc retireInFlight(self: DcutrService, peerId: PeerId): Future[void] =
  ## Removes any in-flight initiator task for `peerId` and tracks it until exit.
  var existing: Future[void]
  if not self.inFlight.pop(peerId, existing) or existing.finished():
    return nil
  self.nextHandlerId.inc()
  let taskId = self.nextHandlerId
  self.drainingTasks[taskId] = existing
  existing.addCallback(
    proc(_: pointer) {.gcsafe, raises: [].} =
      self.drainingTasks.del(taskId)
  )
  return existing

# TODO: workaround until nim-libp2p wakes expectConnection below maxConnsPerPeer.
# ConnManager.storeMuxer only checks expectedConnectionsOverLimit at maxConnsPerPeer.
# Then drop awaitDirectOrFinish and directWaiters, keeping DcutrService and metrics.
proc awaitDirectOrFinish[T](
    self: DcutrService, switch: Switch, peerId: PeerId, fut: Future[T]
) {.async: (raises: [CancelledError]).} =
  ## Wait until `fut` finishes or an inbound direct connection is identified.
  ## Only inbound events wake us so outbound `finishUpgrade` is never cancelled.
  if fut.finished() or self.hasIdentifiedDirectConn(switch, peerId):
    return

  let directReady = newFuture[void]("dcutr.directReady")
  self.directWaiters.mgetOrPut(peerId, @[]).add(directReady)
  defer:
    self.directWaiters.withValue(peerId, waiters):
      waiters[].keepItIf(it != directReady)
      if waiters[].len == 0:
        self.directWaiters.del(peerId)
    directReady.cancelSoon()

  let futJoin = fut.join()
  try:
    discard await race(futJoin, directReady)
    debug "DCUtR direct-upgrade wait finished",
      peerId = shortLog(peerId), directReady = directReady.finished()
  finally:
    futJoin.cancelSoon()

proc dialTransportBatch(
    switch: Switch,
    peerId: PeerId,
    addrs: seq[MultiAddress],
    budget: Duration,
    waitForInboundOnFail: bool,
): Future[Result[void, ref DcutrError]] {.async: (raises: [CancelledError]).} =
  let dialFut = switch.connect(
    peerId, addrs, reuseConnection = false, dir = Direction.In, bypassBackoff = true
  )
  defer:
    await noCancel dialFut.cancelAndWait()

  let deadline = Moment.now() + budget
  try:
    await dialFut.wait(budget)
    return ok()
  except AsyncTimeoutError as e:
    return err(newException(DcutrError, "direct dial attempts timed out", e))
  except DialFailedError as e:
    if not waitForInboundOnFail:
      return err(newException(DcutrError, "direct dial attempts failed", e))
    # Keep punchFut alive so awaitDirectOrFinish wakes once an inbound punch identifies.
    let remaining = deadline - Moment.now()
    if remaining > ZeroDuration:
      await sleepAsync(remaining)
    return err(
      newException(
        DcutrError, "direct dial attempts failed and no inbound connection came", e
      )
    )

# TODO: workaround until nim-libp2p can overlap the dials of one `connect` call.
# `connect` dials its addresses in order, and a QUIC punch ends only with a cancel.
# `dialRanking` overlaps them, but for all the calls of a `Dialer`.
# `DeliveryDialer` keeps it off, because it has its own order.
# Then dial all the addresses in one call.
proc connectDirectly(
    self: DcutrService,
    switch: Switch,
    peerId: PeerId,
    peerDialableAddrs: seq[MultiAddress],
): Future[Result[void, ref DcutrError]] {.async: (raises: [CancelledError]).} =
  let quicAddrs = peerDialableAddrs.filterIt(it.isQuicAddress())
  let otherAddrs = peerDialableAddrs.filterIt(not it.isQuicAddress())
  if quicAddrs.len > 0 and otherAddrs.len > 0:
    let halfBudget = max(self.connectTimeout div 2, MinDialBatchBudget)
    let quicRes = await dialTransportBatch(
      switch, peerId, quicAddrs, halfBudget, waitForInboundOnFail = false
    )
    if quicRes.isOk():
      return ok()
    let remaining = max(self.connectTimeout - halfBudget, MinDialBatchBudget)
    return await dialTransportBatch(
      switch, peerId, otherAddrs, remaining, waitForInboundOnFail = true
    )
  return await dialTransportBatch(
    switch, peerId, peerDialableAddrs, self.connectTimeout, waitForInboundOnFail = true
  )

# TODO: workaround until nim-libp2p DcutrClient has its own address policy and timeouts.
# DcutrClient applies the policy of the whole switch, and that allows private addresses.
# Then call `DcutrClient.tryStartSync` and drop this proc.
proc tryStartDcutrSync(
    self: DcutrService, switch: Switch, peerId: PeerId, addrs: seq[MultiAddress]
): Future[Result[bool, ref DcutrError]] {.async: (raises: [CancelledError]).} =
  ## Runs the DCUtR initiator handshake.
  ## Returns `ok(true)` on dial, and `ok(false)` if the peer sent no public address.
  var stream: Stream
  defer:
    if not stream.isNil():
      await stream.close()

  try:
    stream = await switch.dial(peerId, DcutrCodec).wait(self.connectTimeout)
    await stream.send(MsgType.Connect, addrs).wait(self.connectTimeout)
    let rttStart = Moment.now()
    let rawAnswer = await stream.readLp(1024).wait(self.connectTimeout)
    let connectAnswer = DcutrMsg.decode(rawAnswer).valueOr:
      return
        err(error.toException(DcutrError, "DCUtR initiator received invalid Connect"))
    if connectAnswer.msgType != MsgType.Connect:
      return err(newException(DcutrError, "DCUtR initiator expected Connect response"))

    var peerDialableAddrs =
      switch.preferDialable(self.addressPolicy.punchableAddrs(connectAnswer.addrs))
    if peerDialableAddrs.len == 0:
      return ok(false)

    let halfRtt = (Moment.now() - rttStart) div 2'i64
    # This only lets the new connection pass the limit of connections for each peer.
    # Identify decides when the upgrade is complete.
    let expectedIncoming = switch.connManager.expectDcutrConnection(peerId, In)
    defer:
      await noCancel expectedIncoming.cancelAndWait()

    await stream.send(MsgType.Sync, @[]).wait(self.connectTimeout)
    if halfRtt > ZeroDuration:
      await sleepAsync(halfRtt)

    if peerDialableAddrs.len > MaxDcutrDialableAddrs:
      peerDialableAddrs = peerDialableAddrs[0 ..< MaxDcutrDialableAddrs]
    let dialRes = await self.connectDirectly(switch, peerId, peerDialableAddrs)
    if dialRes.isErr():
      return err(dialRes.error)
    self.markIdentifiedDirectConns(switch, peerId)
    return ok(true)
  except AsyncTimeoutError as e:
    return err(newException(DcutrError, "DCUtR handshake timed out", e))
  except LPError as e:
    return err(newException(DcutrError, "DCUtR handshake failed: " & e.msg, e))

proc tryStartDirectConn(
    self: DcutrService, switch: Switch, peerId: PeerId, gen: uint64
): Future[bool] {.async: (raises: [CancelledError]).} =
  let addrs = switch.directDialAddrs(peerId, self.addressPolicy)
  if addrs.len == 0:
    return false

  recordAttempt(UpgradeRole.Initiator, UpgradeMethod.Direct)
  debug "Trying direct connection reversal", peerId = shortLog(peerId), addrs = addrs
  let connFut =
    switch.connect(peerId, addrs, forceDial = false, reuseConnection = false)
  try:
    await self.awaitDirectOrFinish(switch, peerId, connFut).wait(self.connectTimeout)
  except AsyncTimeoutError as e:
    debug "Direct connection reversal timed out",
      peerId = shortLog(peerId), error = e.msg, addrs = addrs
  finally:
    await noCancel connFut.cancelAndWait()

  if connFut.failed():
    debug "Direct connection reversal failed",
      peerId = shortLog(peerId), error = connFut.error.msg, addrs = addrs

  if not self.isCurrent(gen):
    return false

  if connFut.completed():
    self.markIdentifiedDirectConns(switch, peerId)

  let isDirect = self.hasIdentifiedDirectConn(switch, peerId)
  let outcome =
    UpgradeOutcome(result: if isDirect: UpgradeResult.Ok else: UpgradeResult.Failed)
  recordOutcome(UpgradeRole.Initiator, UpgradeMethod.Direct, peerId, outcome)
  return isDirect

proc startHolePunch(
    self: DcutrService, switch: Switch, peerId: PeerId
): Future[UpgradeOutcome] {.async: (raises: [CancelledError]).} =
  let ownAddrs = switch.natAddrs(self.addressPolicy)
  if ownAddrs.len == 0:
    return UpgradeOutcome(result: UpgradeResult.Skipped, skipCause: NoOwnAddress)

  let punchFut = self.tryStartDcutrSync(switch, peerId, ownAddrs)
  try:
    await self.awaitDirectOrFinish(switch, peerId, punchFut).wait(
      self.connectTimeout * 2
    )
  except AsyncTimeoutError:
    debug "Outbound DCUtR sync timed out", peerId = shortLog(peerId)
  finally:
    await noCancel punchFut.cancelAndWait()

  if self.hasIdentifiedDirectConn(switch, peerId):
    return UpgradeOutcome(result: UpgradeResult.Ok)
  if not punchFut.completed():
    return UpgradeOutcome(result: UpgradeResult.Failed)
  let dialed = punchFut.value.valueOr:
    debug "Outbound DCUtR sync failed", peerId = shortLog(peerId), error = error.msg
    return UpgradeOutcome(result: UpgradeResult.Failed)
  if not dialed:
    return UpgradeOutcome(result: UpgradeResult.Skipped, skipCause: NoPeerAddress)
  return UpgradeOutcome(result: UpgradeResult.Failed)

proc upgradeRelayedPeer(
    self: DcutrService, switch: Switch, peerId: PeerId, gen: uint64
) {.async: (raises: []).} =
  ## Tries a direct dial and then a hole punch.
  ## An attempt that a cancel or a stop ends has no outcome.
  try:
    if not self.skipDirectReversal and await self.tryStartDirectConn(
      switch, peerId, gen
    ):
      await self.closeRelayConns(switch, peerId)
      return

    if not self.isCurrent(gen) or self.hasIdentifiedDirectConn(switch, peerId):
      return
    if peerId in self.activeReceivers:
      debug "Skipping outbound DCUtR sync while inbound DCUtR is active",
        peerId = shortLog(peerId)
      return

    recordAttempt(UpgradeRole.Initiator, UpgradeMethod.HolePunch)
    let outcome = await self.startHolePunch(switch, peerId)
    if not self.isCurrent(gen):
      return
    recordOutcome(UpgradeRole.Initiator, UpgradeMethod.HolePunch, peerId, outcome)
    if outcome.result == UpgradeResult.Ok:
      await self.closeRelayConns(switch, peerId)
  except CancelledError:
    return

# TODO: workaround until the nim-libp2p Dcutr server has a policy and a read timeout.
# This filters the Connect message, and `PrefixedStream` gives it to the server again.
# Then pass the policy to `Dcutr.new` and drop this proc.
proc readFilteredConnect(
    self: DcutrService, switch: Switch, stream: Stream, peerId: PeerId
): Future[Result[seq[byte], UpgradeOutcome]] {.async: (raises: [CancelledError]).} =
  ## The framed Connect message, with only the addresses that `addressPolicy` accepts.
  const Failure = UpgradeOutcome(result: UpgradeResult.Failed)
  let rawConnect =
    try:
      await stream.readLp(1024).wait(self.connectTimeout)
    except AsyncTimeoutError as e:
      debug "Inbound DCUtR Connect read timed out",
        peerId = shortLog(peerId), error = e.msg
      return err(Failure)
    except LPStreamError as e:
      debug "Inbound DCUtR Connect read failed",
        peerId = shortLog(peerId), error = e.msg
      return err(Failure)

  var connectMsg = DcutrMsg.decode(rawConnect).valueOr:
    debug "Inbound DCUtR Connect decode failed", peerId = shortLog(peerId)
    return err(Failure)

  if connectMsg.msgType != MsgType.Connect:
    debug "Inbound DCUtR stream sent unexpected message type",
      peerId = shortLog(peerId), msgType = $connectMsg.msgType
    return err(Failure)

  connectMsg.addrs = self.addressPolicy.punchableAddrs(connectMsg.addrs)
  if connectMsg.addrs.len == 0:
    return err(UpgradeOutcome(result: UpgradeResult.Skipped, skipCause: NoPeerAddress))

  # The server dials one address at a time, in this order, within `connectTimeout`.
  # A dead QUIC address uses `QuicDialTimeout` of it, the limit of `DeliveryDialer`.
  # The first TCP address comes second, so it always gets a turn.
  connectMsg.addrs = switch.preferDialable(connectMsg.addrs).interleaveQuic()
  if connectMsg.addrs.len > MaxDcutrDialableAddrs:
    connectMsg.addrs.setLen(MaxDcutrDialableAddrs)
  return ok(encodePrefixedLp(connectMsg.encode()))

proc forgetPunchedAddr(switch: Switch, peerId: PeerId) =
  ## Identify saved the punched address as the last one that this node dialed.
  ## `getPeer` puts that one first, but the NAT of the peer drops each later dial to it.
  ## The dial would wait for it before it gets to the relay routes.
  switch.peerStore[LastSeenOutboundBook][peerId] = Opt.none(MultiAddress)

proc serveHolePunch(
    self: DcutrService,
    switch: Switch,
    innerHandler: LPProtoHandler,
    stream: Stream,
    proto: string,
    framedConnect: seq[byte],
): Future[UpgradeOutcome] {.async: (raises: [CancelledError]).} =
  let peerId = stream.peerId
  # Without a public address in the answer, the initiator has no address to dial.
  let hasPublicAddrs = switch.answerAddrs(self.addressPolicy).len > 0
  let handleFut = innerHandler(PrefixedStream.new(stream, framedConnect), proto)
  try:
    await self.awaitDirectOrFinish(switch, peerId, handleFut).wait(
      self.connectTimeout * 2
    )
  except AsyncTimeoutError:
    debug "Inbound DCUtR handler timed out", peerId = shortLog(peerId)
  finally:
    await noCancel handleFut.cancelAndWait()

  if self.hasIdentifiedDirectConn(switch, peerId):
    switch.forgetPunchedAddr(peerId)
    # The remote initiator closes the relayed connection after its close grace.
    return UpgradeOutcome(result: UpgradeResult.Ok)
  if not hasPublicAddrs:
    return UpgradeOutcome(result: UpgradeResult.Skipped, skipCause: NoOwnAddress)
  return UpgradeOutcome(result: UpgradeResult.Failed)

proc handleInboundUpgrade(
    self: DcutrService,
    switch: Switch,
    innerHandler: LPProtoHandler,
    stream: Stream,
    proto: string,
) {.async: (raises: [CancelledError]).} =
  let gen = self.generation
  if not self.started:
    await stream.close()
    return

  let peerId = stream.peerId
  if not stream.isRelayed() or self.hasIdentifiedDirectConn(switch, peerId):
    trace "Ignoring inbound DCUtR stream for non-relayed or direct peer",
      peerId = shortLog(peerId)
    await stream.close()
    return

  if peerId in self.activeReceivers:
    debug "Ignoring concurrent inbound DCUtR stream", peerId = shortLog(peerId)
    await stream.close()
    return

  # Resolve crossed simultaneous DCUtR glare deterministically by peer ID order.
  if peerId in self.inFlight and $switch.peerInfo.peerId < $peerId:
    debug "Skipping crossed inbound DCUtR while local initiator wins tie-break",
      peerId = shortLog(peerId)
    await stream.close()
    return

  # Claim activeReceivers before cancelling inFlight so no new initiator spawns.
  self.activeReceivers.incl(peerId)
  defer:
    self.activeReceivers.excl(peerId)

  if peerId in self.inFlight:
    let existing = self.retireInFlight(peerId)
    if not existing.isNil():
      # Wait for the cancelled initiator to release expectDcutrConnection first.
      await noCancel existing.cancelAndWait()
    if not self.isCurrent(gen) or not stream.isRelayed() or peerId in self.inFlight or
        self.hasIdentifiedDirectConn(switch, peerId):
      await stream.close()
      return

  recordAttempt(UpgradeRole.Receiver, UpgradeMethod.HolePunch)
  debug "Handling inbound DCUtR upgrade request", peerId = shortLog(peerId)

  let filtered = await self.readFilteredConnect(switch, stream, peerId)
  if not self.isCurrent(gen):
    await stream.close()
    return
  let framedConnect = filtered.valueOr:
    recordOutcome(UpgradeRole.Receiver, UpgradeMethod.HolePunch, peerId, error)
    await stream.close()
    return

  let outcome =
    await self.serveHolePunch(switch, innerHandler, stream, proto, framedConnect)
  if self.isCurrent(gen):
    recordOutcome(UpgradeRole.Receiver, UpgradeMethod.HolePunch, peerId, outcome)

# TODO: workaround until nim-libp2p names the connection of an Identified event.
# A peer can have a relayed and a direct connection that both wait for Identify.
# Then mark that connection and drop `pendingIdentifiedCount`.
proc recordIdentifiedConns(self: DcutrService, switch: Switch, peerId: PeerId) =
  ## Marks the connections of `peerId` that an Identified event can prove.
  let conns = switch.openConns(peerId)
  if conns.len == 0:
    self.identifiedConns.del(peerId)
    self.pendingIdentifiedCount.del(peerId)
    return

  let known = self.identifiedConns.getOrDefault(peerId).filterIt(it in conns)
  let unmarked = conns.filterIt(it notin known)
  let waitsForBoth =
    unmarked.anyIt(it.isRelayed()) and unmarked.anyIt(not it.isRelayed())
  let eventCount = self.pendingIdentifiedCount.getOrDefault(peerId) + 1
  if waitsForBoth and eventCount < unmarked.len:
    # Each connection gives an event, so only the last event proves all of them.
    self.identifiedConns[peerId] = known
    self.pendingIdentifiedCount[peerId] = eventCount
    return

  self.identifiedConns[peerId] = conns
  self.pendingIdentifiedCount.del(peerId)

proc handlePeerIdentified(
    self: DcutrService, switch: Switch, peerId: PeerId, event: PeerEvent
) {.async: (raises: [CancelledError]).} =
  if not self.started:
    return
  self.recordIdentifiedConns(switch, peerId)
  if not event.initiator and self.hasIdentifiedDirectConn(switch, peerId):
    self.directWaiters.withValue(peerId, waiters):
      for waiter in waiters[]:
        if not waiter.finished():
          waiter.complete()
  if peerId in self.inFlight or peerId in self.activeReceivers:
    return
  let connections =
    switch.connManager.getConnections(peerId).valueOr(@[]).mapIt(it.connection)
  if connections.len == 0 or connections.anyIt(not it.isRelayed()):
    return
  if not connections.anyIt(it.transportDir == Direction.In):
    return

  let gen = self.generation
  let fut = self.upgradeRelayedPeer(switch, peerId, gen)
  self.inFlight[peerId] = fut
  fut.addCallback(
    proc(_: pointer) {.gcsafe, raises: [].} =
      if self.inFlight.getOrDefault(peerId) == fut:
        self.inFlight.del(peerId)
  )

proc handlePeerLeft(
    self: DcutrService, peerId: PeerId
) {.async: (raises: [CancelledError]).} =
  self.identifiedConns.del(peerId)
  self.pendingIdentifiedCount.del(peerId)
  let existing = self.retireInFlight(peerId)
  if not existing.isNil():
    existing.cancelSoon()
  var waiters: seq[Future[void]]
  if self.directWaiters.pop(peerId, waiters):
    for waiter in waiters:
      waiter.cancelSoon()

method start*(
    self: DcutrService, switch: Switch
) {.async: (raises: [CancelledError, LPError]).} =
  if self.started:
    return

  self.generation.inc()
  let dcutr = Dcutr.new(switch, connectTimeout = self.connectTimeout)
  dcutr.setStreamLimits(
    maxIncomingStreamsTotal = DefaultDcutrMaxStreamsTotal,
    maxIncomingStreamsPerPeer = DefaultDcutrMaxStreamsPerPeer,
  )
  let innerHandler = dcutr.handler
  dcutr.handler = proc(
      stream: Stream, proto: string
  ) {.async: (raises: [CancelledError]).} =
    let fut = self.handleInboundUpgrade(switch, innerHandler, stream, proto)
    self.nextHandlerId.inc()
    let handlerId = self.nextHandlerId
    self.activeHandlers[handlerId] = fut
    try:
      await fut
    finally:
      self.activeHandlers.del(handlerId)

  await dcutr.start()
  switch.tryMount(dcutr).isOkOr:
    await dcutr.stop()
    raise error.toException(LPError, "DcutrService could not mount DCUtR")
  self.dcutr = dcutr

  self.identifiedHandler = proc(
      peerId: PeerId, event: PeerEvent
  ) {.async: (raises: [CancelledError]).} =
    await self.handlePeerIdentified(switch, peerId, event)

  self.leftHandler = proc(
      peerId: PeerId, event: PeerEvent
  ) {.async: (raises: [CancelledError]).} =
    await self.handlePeerLeft(peerId)

  self.started = true
  switch.connManager.addPeerEventHandler(
    self.identifiedHandler, PeerEventKind.Identified
  )
  switch.connManager.addPeerEventHandler(self.leftHandler, PeerEventKind.Left)
  info "DCUtR service started", codec = DcutrCodec

method stop*(self: DcutrService, switch: Switch) {.async: (raises: [CancelledError]).} =
  if not self.started:
    return
  self.started = false
  self.generation.inc()

  switch.connManager.removePeerEventHandler(
    self.identifiedHandler, PeerEventKind.Identified
  )
  self.identifiedHandler = nil
  switch.connManager.removePeerEventHandler(self.leftHandler, PeerEventKind.Left)
  self.leftHandler = nil

  let pending =
    toSeq(self.inFlight.values) & toSeq(self.drainingTasks.values) &
    toSeq(self.activeHandlers.values)
  self.inFlight.clear()
  self.drainingTasks.clear()
  self.activeHandlers.clear()
  self.activeReceivers.clear()
  self.identifiedConns.clear()
  self.pendingIdentifiedCount.clear()
  if pending.len > 0:
    await noCancel allFutures(pending.mapIt(it.cancelAndWait()))

  let waiterLists = toSeq(self.directWaiters.values)
  self.directWaiters.clear()
  for waiters in waiterLists:
    for waiter in waiters:
      waiter.cancelSoon()

  if not switch.unmount(self.dcutr):
    debug "DCUtR protocol was not mounted during stop", codec = DcutrCodec
  await self.dcutr.stop()
  self.dcutr = nil

  info "DCUtR service stopped", codec = DcutrCodec
