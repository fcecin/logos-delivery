{.push raises: [].}

import std/sequtils
import chronos, results
import
  libp2p/dial,
  libp2p/dialer,
  libp2p/switch,
  libp2p/peerid,
  libp2p/multiaddress,
  libp2p/wire,
  libp2p/stream/connection,
  libp2p/muxers/muxer,
  libp2p/transports/transport,
  libp2p/transports/quictransport
import ../net/[net_config, relay_route]

export dialer

const QuicDialTimeout* = 3.seconds
  ## Budget for an outgoing quic handshake before libp2p moves on to the next
  ## address. An unreachable quic address otherwise stalls for lsquic's 10s
  ## handshake timeout, which is the peer manager's whole dial budget.

func relayDialOrder(routes: openArray[MultiAddress]): seq[MultiAddress] =
  ## The best route over each relay comes first, and a quic route is the best one.
  ## A relay keeps one quic route when it also has another route to fall back to.
  ## Thus a relay that is down does not delay the first route over another relay.
  ## The first relay can use all the dial time, so its other routes come last.
  var quicLeads, otherLeads: seq[MultiAddress]
  var fallbacks: seq[(Opt[PeerId], seq[MultiAddress])]
  for relay in routes.mapIt(it.relayOf()).deduplicate():
    let own = routes.filterIt(it.relayOf() == relay)
    let quic = own.filterIt(it.isQuicAddress())
    let others = own.filterIt(not it.isQuicAddress())
    # A route without a relay ID can go over any relay, so it does not count here.
    let keptQuic =
      if relay.isSome() and others.len > 0:
        quic[0 ..< min(quic.len, 1)]
      else:
        quic
    let ranked = keptQuic & others
    if quic.len > 0:
      quicLeads.add(ranked[0])
    else:
      otherLeads.add(ranked[0])
    fallbacks.add((relay, ranked[1 .. ^1]))

  let leads = quicLeads & otherLeads
  if leads.len == 0:
    return @[]
  let firstRelay = leads[0].relayOf()
  let ofFirst = fallbacks.filterIt(it[0] == firstRelay)
  let ofOthers = fallbacks.filterIt(it[0] != firstRelay)
  return leads & (ofOthers & ofFirst).mapIt(it[1]).concat()

const LeadingDirectQuic = 2
  ## The direct quic addresses that a dial tries before the other direct transports.
  ## Two cover a LAN and a public address, or an IPv4 and an IPv6 address.
  ## More dead quic addresses could use the whole dial time before tcp is tried.

func sortQuicFirst(addrs: openArray[MultiAddress]): seq[MultiAddress] =
  ## The direct addresses come before all the routes over a relay.
  ## The first `LeadingDirectQuic` direct quic addresses come first.
  ## Then come the other direct transports, and then the other direct quic addresses.
  ## All the direct quic addresses stay, because each one can be the one that works.
  let direct = addrs.filterIt(not it.isCircuitRelayMA())
  let relayed = addrs.filterIt(it.isCircuitRelayMA())
  let quic = direct.filterIt(it.isQuicAddress())
  let leading = min(quic.len, LeadingDirectQuic)
  return
    quic[0 ..< leading] & direct.filterIt(not it.isQuicAddress()) & quic[leading .. ^1] &
    relayDialOrder(relayed)

type QuicDialBudget = ref object of Transport
  ## The dialer's view of the quic transport: bounds the outgoing handshake
  ## only. Identify and metadata then run on an established connection, outside
  ## the budget. The switch keeps the unwrapped transport for listening.
  quic: Transport
  dialTimeout: Duration

method handles*(
    self: QuicDialBudget, address: MultiAddress
): bool {.gcsafe, raises: [].} =
  self.quic.handles(address)

proc withinBudget(
    self: QuicDialBudget,
    dial: Future[RawConn].Raising([transport.TransportError, CancelledError]),
): Future[RawConn] {.async: (raises: [transport.TransportError, CancelledError]).} =
  let timer = sleepAsync(self.dialTimeout)
  try:
    discard await race(dial, timer)
  except CancelledError as e:
    timer.cancelSoon()
    await noCancel dial.cancelAndWait()
    if dial.completed() and not dial.value().isNil():
      await noCancel dial.value().close()
    raise e
  if not dial.finished():
    await noCancel dial.cancelAndWait()
    if dial.completed() and not dial.value().isNil():
      await noCancel dial.value().close()
    raise
      newException(TransportDialError, "quic dial timed out after " & $self.dialTimeout)
  timer.cancelSoon()
  return await dial

method dial*(
    self: QuicDialBudget,
    hostname: string,
    address: MultiAddress,
    peerId: Opt[PeerId] = Opt.none(PeerId),
    dir: Direction = Direction.Out,
): Future[RawConn] {.async: (raises: [transport.TransportError, CancelledError]).} =
  let dial = self.quic.dial(hostname, address, peerId, dir)
  # An inbound-direction dial is DCUtR's hole punch, which loops until DCUtR
  # cancels it.
  if dir != Direction.Out:
    return await dial
  return await self.withinBudget(dial)

method dialEphemeral*(
    self: QuicDialBudget,
    hostname: string,
    address: MultiAddress,
    peerId: Opt[PeerId] = Opt.none(PeerId),
): Future[RawConn] {.async: (raises: [transport.TransportError, CancelledError]).} =
  ## A dial from a new UDP socket, which an AutoNAT dial-back needs.
  # The base method calls `dial`, which shares the socket of the listener.
  return await self.withinBudget(self.quic.dialEphemeral(hostname, address, peerId))

method upgrade*(
    self: QuicDialBudget, conn: RawConn, peerId: Opt[PeerId]
): Future[Muxer] {.async: (raises: [CancelledError, LPError], raw: true).} =
  self.quic.upgrade(conn, peerId)

const DialCancelled = "dial cancelled: the switch is stopping"

type DeliveryDialer* = ref object of Dialer
  ## Logos Delivery dial policy layer. Replaces the switch dialer, so connect
  ## and dial go through here. Dials quic addresses before tcp, and bounds the
  ## quic handshake so tcp is still tried when quic does not answer.
  abortEvent: AsyncEvent

proc install*(
    T: typedesc[DeliveryDialer], switch: Switch, quicDialTimeout = QuicDialTimeout
) =
  let transports = switch.transports.mapIt(
    if it of QuicTransport:
      Transport(QuicDialBudget(quic: it, dialTimeout: quicDialTimeout))
    else:
      it
  )
  let dialer = DeliveryDialer(
    DeliveryDialer.new(
      switch.peerId, switch.connManager, switch.peerStore, transports, switch.ms,
      switch.nameResolver,
    )
  )
  dialer.abortEvent = newAsyncEvent()
  switch.dialer = dialer

proc abortDials*(switch: Switch) =
  ## Fails the dials in flight and the next ones. A protocol that stops with the
  ## switch waits, under `noCancel`, for the dials it started, and a dial to a
  ## peer that stalls outlasts the whole shutdown.
  if switch.dialer of DeliveryDialer:
    DeliveryDialer(switch.dialer).abortEvent.fire()

proc resumeDials*(switch: Switch) =
  if switch.dialer of DeliveryDialer:
    DeliveryDialer(switch.dialer).abortEvent.clear()

proc resetAbandonedStream(
    dial: Future[Stream].Raising([DialFailedError, CancelledError])
) =
  ## Closes any stream returned by a dial that was cancelled or aborted.
  proc resetLater(stream: Stream) {.async: (raises: []).} =
    await noCancel stream.reset()

  if dial.finished():
    if dial.completed() and not dial.value().isNil():
      asyncSpawn resetLater(dial.value())
    return
  dial.addCallback proc(udata: pointer) {.gcsafe, raises: [].} =
    if dial.completed() and not dial.value().isNil():
      asyncSpawn resetLater(dial.value())

proc finishesBeforeAbort(
    self: DeliveryDialer, dial: FutureBase
): Future[bool] {.async: (raises: [CancelledError]).} =
  ## False once `abortDials` ran first, including before the call: the event
  ## then stays set, so the dial is cancelled at once and left to wind down on
  ## its own.
  let aborted = self.abortEvent.wait()
  try:
    discard await race(dial, aborted)
  except CancelledError as e:
    dial.cancelSoon()
    # Wait for inner dial cleanup (such as `dialLock` release) unless shutdown aborts.
    if not dial.finished() and not self.abortEvent.isSet():
      try:
        discard await noCancel race(dial, aborted)
      except CancelledError:
        discard
    aborted.cancelSoon()
    raise e
  aborted.cancelSoon()
  if not dial.finished():
    dial.cancelSoon()
    return false
  return true

method connect*(
    self: DeliveryDialer,
    peerId: PeerId,
    addrs: seq[MultiAddress],
    forceDial = false,
    reuseConnection = true,
    dir = Direction.Out,
    bypassBackoff = false,
) {.async: (raises: [DialFailedError, CancelledError]).} =
  if self.abortEvent.isSet():
    raise newException(DialFailedError, DialCancelled)
  let dial = procCall Dialer(self).connect(
    peerId, sortQuicFirst(addrs), forceDial, reuseConnection, dir, bypassBackoff
  )
  if not await self.finishesBeforeAbort(dial):
    raise newException(DialFailedError, DialCancelled)
  await dial

method dial*(
    self: DeliveryDialer,
    peerId: PeerId,
    addrs: seq[MultiAddress],
    protos: seq[ProtoCodec],
    forceDial = false,
): Future[Stream] {.async: (raises: [DialFailedError, CancelledError]).} =
  if self.abortEvent.isSet():
    raise newException(DialFailedError, DialCancelled)
  let dial = procCall Dialer(self).dial(peerId, sortQuicFirst(addrs), protos, forceDial)
  var finished = false
  try:
    finished = await self.finishesBeforeAbort(dial)
  except CancelledError as e:
    resetAbandonedStream(dial)
    raise e
  if not finished:
    resetAbandonedStream(dial)
    raise newException(DialFailedError, DialCancelled)
  return await dial

method connect*(
    self: DeliveryDialer, address: MultiAddress, allowUnknownPeerId = false
): Future[PeerId] {.async: (raises: [DialFailedError, CancelledError]).} =
  if self.abortEvent.isSet():
    raise newException(DialFailedError, DialCancelled)
  let dial = procCall Dialer(self).connect(address, allowUnknownPeerId)
  if not await self.finishesBeforeAbort(dial):
    raise newException(DialFailedError, DialCancelled)
  return await dial

method dial*(
    self: DeliveryDialer, peerId: PeerId, protos: seq[ProtoCodec]
): Future[Stream] {.async: (raises: [DialFailedError, CancelledError]).} =
  if self.abortEvent.isSet():
    raise newException(DialFailedError, DialCancelled)
  let dial = procCall Dialer(self).dial(peerId, protos)
  var finished = false
  try:
    finished = await self.finishesBeforeAbort(dial)
  except CancelledError as e:
    resetAbandonedStream(dial)
    raise e
  if not finished:
    resetAbandonedStream(dial)
    raise newException(DialFailedError, DialCancelled)
  return await dial
