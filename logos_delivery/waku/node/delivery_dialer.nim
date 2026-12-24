{.push raises: [].}

import std/sequtils
import chronos, results
import
  libp2p/dial,
  libp2p/dialer,
  libp2p/switch,
  libp2p/peerid,
  libp2p/multiaddress,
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

proc sortQuicFirst(addrs: seq[MultiAddress]): seq[MultiAddress] =
  ## Puts one quic address first, and keeps the order of the other addresses.
  ## Each host keeps one quic address when there is something to fall back to.
  ## So a host that lists several dead quic addresses costs one QuicDialTimeout.
  ## A host is the peer itself, or the relay of a circuit relay route.
  ## When the first address goes over a relay, the routes over other relays come next.
  ## The first relay can be down, and a tcp dial to it can use all the dial time.
  let quicAddrs = addrs.filterIt(it.isQuicAddress())
  if quicAddrs.len == 0 or quicAddrs.len == addrs.len:
    return addrs
  let firstRelay = quicAddrs[0].relayOf()
  var
    hosts = @[firstRelay]
    otherRelays, others: seq[MultiAddress]
  for address in addrs:
    let relay = address.relayOf()
    if address.isQuicAddress():
      if relay in hosts:
        continue
      hosts.add(relay)
    if firstRelay.isSome() and relay.isSome() and relay != firstRelay:
      otherRelays.add(address)
    else:
      others.add(address)
  return quicAddrs[0 .. 0] & otherRelays & others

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
  try:
    return await dial.wait(self.dialTimeout)
  except AsyncTimeoutError as e:
    raise newException(
      TransportDialError, "quic dial timed out after " & $self.dialTimeout, e
    )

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
    aborted.cancelSoon()
    raise e
  aborted.cancelSoon()
  if not dial.finished():
    dial.cancelSoon()
    return false
  return true

proc dialOn*(
    dialer: Dialer, muxer: Muxer, protos: seq[ProtoCodec]
): Future[Stream] {.async: (raises: [DialFailedError, CancelledError]).} =
  ## Opens a stream on the connection of `muxer`.
  ## `dial` selects the connection itself.
  try:
    let stream = await muxer.newStream()
    return await dialer.negotiateStream(stream, protos)
  except DialFailedError as e:
    raise e
  except LPError as e:
    raise newException(DialFailedError, "failed dial on the connection: " & e.msg, e)

method connect*(
    self: DeliveryDialer,
    peerId: PeerId,
    addrs: seq[MultiAddress],
    forceDial = false,
    reuseConnection = true,
    dir = Direction.Out,
    bypassBackoff = false,
) {.async: (raises: [DialFailedError, CancelledError]).} =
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
  let dial = procCall Dialer(self).dial(peerId, sortQuicFirst(addrs), protos, forceDial)
  if not await self.finishesBeforeAbort(dial):
    raise newException(DialFailedError, DialCancelled)
  return await dial
