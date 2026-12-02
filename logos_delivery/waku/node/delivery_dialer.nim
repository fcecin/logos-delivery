{.push raises: [].}

import std/[sequtils, strutils, tables]
import chronos, results
import
  libp2p/connmanager,
  libp2p/dial,
  libp2p/dialer,
  libp2p/switch,
  libp2p/peerid,
  libp2p/multiaddress,
  libp2p/stream/connection,
  libp2p/muxers/muxer,
  libp2p/transports/transport,
  libp2p/transports/quictransport

export dialer

const QuicDialTimeout* = 3.seconds
  ## Budget for an outgoing quic handshake before libp2p moves on to the next
  ## address. An unreachable quic address otherwise stalls for lsquic's 10s
  ## handshake timeout, which is the peer manager's whole dial budget.

proc isQuic(ma: MultiAddress): bool =
  "/quic-v1" in $ma

proc sortQuicFirst(addrs: seq[MultiAddress]): seq[MultiAddress] =
  ## Keeps a single quic address when there is something to fall back to, so a
  ## peer listing several dead quic addresses costs one QuicDialTimeout.
  let quicAddrs = addrs.filterIt(it.isQuic())
  let otherAddrs = addrs.filterIt(not it.isQuic())
  if quicAddrs.len > 0 and otherAddrs.len > 0:
    return quicAddrs[0 .. 0] & otherAddrs
  return quicAddrs & otherAddrs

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

method dial*(
    self: QuicDialBudget,
    hostname: string,
    address: MultiAddress,
    peerId: Opt[PeerId] = Opt.none(PeerId),
    dir: Direction = Direction.Out,
): Future[RawConn] {.async: (raises: [transport.TransportError, CancelledError]).} =
  # An inbound-direction dial is DCUtR's hole punch, which loops until DCUtR
  # cancels it.
  if dir != Direction.Out:
    return await self.quic.dial(hostname, address, peerId, dir)
  try:
    return await self.quic.dial(hostname, address, peerId, dir).wait(self.dialTimeout)
  except AsyncTimeoutError as e:
    raise newException(
      TransportDialError, "quic dial timed out after " & $self.dialTimeout, e
    )

method upgrade*(
    self: QuicDialBudget, conn: RawConn, peerId: Opt[PeerId]
): Future[Muxer] {.async: (raises: [CancelledError, LPError], raw: true).} =
  self.quic.upgrade(conn, peerId)

const DialCancelled = "dial cancelled: the switch is stopping"

type LocalDialError* = object of DialFailedError
  ## This node refused or ended the dial, so the failure shows nothing about the peer.

type DeliveryDialer* = ref object of Dialer
  ## Logos Delivery dial policy layer. Replaces the switch dialer, so connect
  ## and dial go through here. Dials quic addresses before tcp, and bounds the
  ## quic handshake so tcp is still tried when quic does not answer.
  ## libp2p reports each failure as a `DialFailedError`.
  ## This layer gives its own type to a failure that this node caused.
  connections: ConnManager
  dialing: Table[PeerId, int] ## The dials in progress for each peer.
  aborted: bool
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
      switch.peerInfo.peerId, switch.connManager, switch.peerStore, transports,
      switch.ms, switch.nameResolver,
    )
  )
  dialer.connections = switch.connManager
  dialer.abortEvent = newAsyncEvent()
  switch.dialer = dialer

proc abortDials*(switch: Switch) =
  ## Fails the dials in flight and the next ones. A protocol that stops with the
  ## switch waits, under `noCancel`, for the dials it started, and a dial to a
  ## peer that stalls outlasts the whole shutdown.
  if switch.dialer of DeliveryDialer:
    let dialer = DeliveryDialer(switch.dialer)
    dialer.aborted = true
    dialer.abortEvent.fire()

proc resumeDials*(switch: Switch) =
  if switch.dialer of DeliveryDialer:
    let dialer = DeliveryDialer(switch.dialer)
    dialer.aborted = false
    dialer.abortEvent.clear()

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

proc checkOutgoingSlot(
    self: DeliveryDialer, peerId: PeerId, forceDial: bool, reuseConnection = true
) {.raises: [LocalDialError].} =
  ## Raises when libp2p would refuse the dial because no outgoing slot is free.
  ## libp2p makes the same check before its first wait, so the two results agree.
  # A dial that waits for another dial of the peer makes its check later.
  if forceDial or self.dialing.getOrDefault(peerId) > 0:
    return
  if reuseConnection and self.connections.connCount(peerId) > 0:
    return
  if self.connections.availableSlots(Direction.Out) == 0:
    raise newException(LocalDialError, "no free outgoing connection slot")

proc countUntilEnd(self: DeliveryDialer, peerId: PeerId, dial: FutureBase) =
  ## Counts a libp2p dial of the peer until it ends.
  ## A dial that this layer stops to wait for ends later, in the background.
  self.dialing.mgetOrPut(peerId, 0).inc()
  proc dialEnded(udata: pointer) {.gcsafe, raises: [].} =
    let left = self.dialing.getOrDefault(peerId) - 1
    if left > 0:
      self.dialing[peerId] = left
    else:
      self.dialing.del(peerId)

  dial.addCallback(dialEnded)

method connect*(
    self: DeliveryDialer,
    peerId: PeerId,
    addrs: seq[MultiAddress],
    forceDial = false,
    reuseConnection = true,
    dir = Direction.Out,
) {.async: (raises: [DialFailedError, CancelledError]).} =
  self.checkOutgoingSlot(peerId, forceDial, reuseConnection)
  let dial = procCall Dialer(self).connect(
    peerId, sortQuicFirst(addrs), forceDial, reuseConnection, dir
  )
  self.countUntilEnd(peerId, dial)
  if not await self.finishesBeforeAbort(dial):
    raise newException(LocalDialError, DialCancelled)
  await dial

method dial*(
    self: DeliveryDialer,
    peerId: PeerId,
    addrs: seq[MultiAddress],
    protos: seq[string],
    forceDial = false,
): Future[Stream] {.async: (raises: [DialFailedError, CancelledError]).} =
  self.checkOutgoingSlot(peerId, forceDial)
  let dial = procCall Dialer(self).dial(peerId, sortQuicFirst(addrs), protos, forceDial)
  self.countUntilEnd(peerId, dial)
  if not await self.finishesBeforeAbort(dial):
    raise newException(LocalDialError, DialCancelled)
  return await dial
