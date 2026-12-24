{.push raises: [].}

## Replaces relayed connections with direct connections, with DCUtR.

import std/[sequtils, tables]
import
  chronos,
  metrics,
  results,
  libp2p/[multiaddress, peeraddrpolicy, peerid, switch, wire],
  libp2p/protocols/connectivity/relay/relay,
  libp2p/services/hpservice,
  libp2p/stream/connection
import ../waku_core/metric_labels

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

  OpenRequestProbe = proc(peerId: PeerId): bool {.gcsafe, raises: [].}
    ## Whether a request from or to the peer is open.

  DcutrService* = ref object of Service
    ## Runs `HPService` with the address policy and the close rule of this node.
    connectTimeout: Duration
    closeGrace: Duration
    addressPolicy: PeerAddressPolicy
    hasOpenRequest: OpenRequestProbe
    holePunching: HPService ## Nil while this service is off.
    identifiedHandler: PeerEventHandler
    leftHandler: PeerEventHandler
    identifiedConns: Table[PeerId, seq[RawConn]]

func toLabel(role: HPUpgradeRole): UpgradeRole =
  case role
  of HPUpgradeRole.Initiator: UpgradeRole.Initiator
  of HPUpgradeRole.Receiver: UpgradeRole.Receiver

func toLabel(methodKind: HPUpgradeMethod): UpgradeMethod =
  case methodKind
  of HPUpgradeMethod.Direct: UpgradeMethod.Direct
  of HPUpgradeMethod.Punch: UpgradeMethod.HolePunch

func toLabel(outcome: HPUpgradeOutcome): UpgradeResult =
  case outcome
  of HPUpgradeOutcome.Ok: UpgradeResult.Ok
  of HPUpgradeOutcome.Skipped: UpgradeResult.Skipped
  of HPUpgradeOutcome.Failed: UpgradeResult.Failed

proc recordUpgradeAttempt(
    peerId: PeerId,
    role: HPUpgradeRole,
    methodKind: HPUpgradeMethod,
    outcome: HPUpgradeOutcome,
) {.gcsafe, raises: [].} =
  ## `HPService` reports an attempt at its end, so both metrics count it then.
  if methodKind == HPUpgradeMethod.Direct and outcome == HPUpgradeOutcome.Skipped:
    # The node has no address of the peer, so it dialed nothing.
    return
  logos_delivery_dcutr_punch_attempts.inc(
    labelValues = [enumLabel(role.toLabel()), enumLabel(methodKind.toLabel())]
  )
  logos_delivery_dcutr_punch_results.inc(
    labelValues = [
      enumLabel(role.toLabel()),
      enumLabel(methodKind.toLabel()),
      enumLabel(outcome.toLabel()),
    ]
  )

proc openConns(switch: Switch, peerId: PeerId): seq[RawConn] =
  return switch.connManager
    .getConnections(peerId)
    .valueOr(@[])
    .mapIt(it.connection)
    .filterIt(not it.closed())

proc hasIdentifiedDirectConn(self: DcutrService, switch: Switch, peerId: PeerId): bool =
  let identified = self.identifiedConns.getOrDefault(peerId)
  return switch.openConns(peerId).anyIt(not it.isRelayed() and it in identified)

proc recordIdentifiedConn(
    self: DcutrService, switch: Switch, peerId: PeerId, conn: RawConn
) =
  ## Marks `conn`, and forgets the connections that closed.
  # Identify can end after the peer left, and then no connection is open.
  let known = self.identifiedConns.getOrDefault(peerId)
  let identified = switch.openConns(peerId).filterIt(it == conn or it in known)
  if identified.len == 0:
    self.identifiedConns.del(peerId)
  else:
    self.identifiedConns[peerId] = identified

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
): T =
  ## `addressPolicy` selects the addresses that the node dials or sends to a peer.
  ## `connectTimeout` limits the dials, and also each step of the DCUtR handshake.
  ## A relayed connection stays while `hasOpenRequest` is true for its peer.
  return T(
    connectTimeout: connectTimeout,
    closeGrace: closeGrace,
    addressPolicy: addressPolicy,
    hasOpenRequest: hasOpenRequest,
  )

proc newHolePunching(self: DcutrService, switch: Switch): HPService =
  ## AutoNAT and AutoRelay have their own service, so this one only does the upgrades.
  proc shouldCloseRelay(conn: RawConn): bool {.gcsafe, raises: [].} =
    # A close before Identify would leave the peer without a connection when it fails.
    # The close also ends each stream of the connection, so an open request ends first.
    return
      self.hasIdentifiedDirectConn(switch, conn.peerId) and
      (self.hasOpenRequest.isNil() or not self.hasOpenRequest(conn.peerId))

  return HPService.new(
    addressPolicy = self.addressPolicy,
    handshakeTimeout = self.connectTimeout,
    connectTimeout = self.connectTimeout,
    # `addressPolicy` alone decides, and the default policy refuses private addresses.
    allowPrivateAddrs = true,
    shouldCloseRelay = shouldCloseRelay,
    onUpgradeAttempt = recordUpgradeAttempt,
    relayCloseGrace = self.closeGrace,
    maxIncomingStreamsTotal = DefaultDcutrMaxStreamsTotal,
    maxIncomingStreamsPerPeer = DefaultDcutrMaxStreamsPerPeer,
  )

proc watchIdentify(self: DcutrService, switch: Switch) =
  self.identifiedHandler = proc(
      peerId: PeerId, event: PeerEvent
  ) {.async: (raises: [CancelledError]).} =
    self.recordIdentifiedConn(switch, peerId, event.conn)

  self.leftHandler = proc(
      peerId: PeerId, event: PeerEvent
  ) {.async: (raises: [CancelledError]).} =
    self.identifiedConns.del(peerId)

  switch.connManager.addPeerEventHandler(
    self.identifiedHandler, PeerEventKind.Identified
  )
  switch.connManager.addPeerEventHandler(self.leftHandler, PeerEventKind.Left)

proc unwatchIdentify(self: DcutrService, switch: Switch) =
  switch.connManager.removePeerEventHandler(
    self.identifiedHandler, PeerEventKind.Identified
  )
  switch.connManager.removePeerEventHandler(self.leftHandler, PeerEventKind.Left)
  self.identifiedHandler = nil
  self.leftHandler = nil
  self.identifiedConns.clear()

method start*(
    self: DcutrService, switch: Switch
) {.async: (raises: [CancelledError, LPError]).} =
  if not self.holePunching.isNil():
    return

  let holePunching = self.newHolePunching(switch)
  self.watchIdentify(switch)
  try:
    await holePunching.start(switch)
    self.holePunching = holePunching
  finally:
    if self.holePunching.isNil():
      self.unwatchIdentify(switch)

method stop*(self: DcutrService, switch: Switch) {.async: (raises: [CancelledError]).} =
  if self.holePunching.isNil():
    return
  let holePunching = self.holePunching
  self.holePunching = nil
  self.unwatchIdentify(switch)
  await holePunching.stop(switch)
