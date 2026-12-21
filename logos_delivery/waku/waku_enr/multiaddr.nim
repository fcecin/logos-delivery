{.push raises: [].}

import
  std/[sequtils, net],
  stew/endians2,
  results,
  eth/common/keys,
  libp2p/[multiaddress, multicodec, peerid, wire],
  libp2p/crypto/[crypto, secp]
import ../common/enr

const MultiaddrEnrField* = "multiaddrs"

func hasP2pComponent(multiaddr: MultiAddress): bool =
  let parts = multiaddr.len().valueOr:
    return false
  for i in 0 ..< parts:
    let part = multiaddr[i].valueOr:
      continue
    if part.protoName().get("") == "p2p":
      return true
  false

func stripPeerId(multiaddr: MultiAddress): MultiAddress =
  ## The final p2p names the node you reach. This record's key already
  ## does that, so a trailing p2p only spends record bytes:
  ## /ip4/1.2.3.4/tcp/60000/p2p/<own-id> becomes /ip4/1.2.3.4/tcp/60000
  ## /ip4/9.9.9.9/tcp/4001/p2p/<relay-id>/p2p-circuit/p2p/<own-id> becomes
  ## /ip4/9.9.9.9/tcp/4001/p2p/<relay-id>/p2p-circuit
  ## An interior p2p names a relay hop and stays: stripping it leaves a
  ## route with no relay to dial.
  let maLen = multiaddr.len().valueOr:
    return multiaddr
  if maLen < 2:
    return multiaddr

  let last = multiaddr[^1].valueOr:
    return multiaddr
  if last.protoName().get("") != "p2p":
    return multiaddr

  return multiaddr[0 .. ^2].valueOr:
    return multiaddr

func compactForEnr(multiaddr: MultiAddress): MultiAddress =
  ## Applies RFC 31 compact encoding: strip a trailing own-peer `/p2p/<id>`,
  ## then strip `/p2p-circuit` from circuit-relay routes so any encoded address
  ## with a `/p2p` component names a relay hop.
  let stripped = stripPeerId(multiaddr)
  let maLen = stripped.len().valueOr:
    return stripped
  if maLen < 2:
    return stripped

  let last = stripped[^1].valueOr:
    return stripped
  if last.protoName().get("") != "p2p-circuit":
    return stripped

  let withoutCircuit = stripped[0 .. ^2].valueOr:
    return stripped
  if not withoutCircuit.hasP2pComponent():
    return stripped
  withoutCircuit

func expandCircuitSuffix(
    multiaddr: MultiAddress, ownPeerId: Opt[PeerId] = Opt.none(PeerId)
): MultiAddress =
  ## Restores `/p2p-circuit` on any decoded multiaddress that carries a relay
  ## `/p2p` component without the suffix. Legacy entries that already include
  ## `/p2p-circuit`, or direct entries ending in this record's own `/p2p/<id>`,
  ## pass through unchanged.
  if multiaddr.isCircuitRelayMA() or not multiaddr.hasP2pComponent():
    return multiaddr
  let maLen = multiaddr.len().valueOr:
    return multiaddr
  if maLen == 0:
    return multiaddr
  let last = multiaddr[^1].valueOr:
    return multiaddr
  if ownPeerId.isSome() and last.protoName().get("") == "p2p":
    let rawPid = last.protoAddress().valueOr:
      return multiaddr
    let parsedPid = PeerId.init(rawPid).valueOr:
      return multiaddr
    if parsedPid == ownPeerId.get():
      return multiaddr
  MultiAddress.init($multiaddr & "/p2p-circuit").valueOr:
    return multiaddr

func encodeRawMultiaddrs(multiaddrs: seq[MultiAddress]): seq[byte] =
  var buffer = newSeq[byte]()
  for multiaddr in multiaddrs:
    let
      raw = multiaddr.data.buffer # binary encoded multiaddr
      size = raw.len.uint16.toBytes(Endianness.bigEndian)
        # size as Big Endian unsigned 16-bit integer

    buffer.add(concat(@size, raw))

  buffer

func encodeMultiaddrs*(multiaddrs: seq[MultiAddress]): seq[byte] =
  encodeRawMultiaddrs(deduplicate(multiaddrs.map(compactForEnr)))

func readBytes(
    rawBytes: seq[byte], numBytes: int, pos: var int = 0
): Result[seq[byte], cstring] =
  ## Attempts to read `numBytes` from a sequence, from
  ## position `pos`. Returns the requested slice or
  ## an error if `rawBytes` boundary is exceeded.
  ##
  ## If successful, `pos` is advanced by `numBytes`
  if rawBytes[pos ..^ 1].len() < numBytes:
    return err("insufficient bytes")

  let slicedSeq = rawBytes[pos ..< pos + numBytes]
  pos += numBytes

  return ok(slicedSeq)

func decodeMultiaddrs(
    buffer: seq[byte], ownPeerId: Opt[PeerId] = Opt.none(PeerId)
): EnrResult[seq[MultiAddress]] =
  ## Parses a `multiaddrs` ENR field according to
  ## https://rfc.vac.dev/spec/31/
  var multiaddrs: seq[MultiAddress]

  var pos = 0
  while pos < buffer.len():
    let addrLenRaw = ?readBytes(buffer, 2, pos)
    let addrLen = uint16.fromBytesBE(addrLenRaw)
    if addrLen == 0:
      # Ensure pos always advances and we don't get stuck in infinite loop
      return err("malformed multiaddr field: invalid length")

    let addrRaw = ?readBytes(buffer, addrLen.int, pos)
    let address = MultiAddress.init(addrRaw).valueOr:
      continue # Not a valid multiaddress

    multiaddrs.add(expandCircuitSuffix(address, ownPeerId))

  return ok(multiaddrs)

# ENR builder extension
func withMultiaddrs*(builder: var EnrBuilder, multiaddrs: seq[MultiAddress]) =
  let compacted = deduplicate(multiaddrs.map(compactForEnr))
  let value = encodeRawMultiaddrs(compacted)
  builder.addFieldPair(MultiaddrEnrField, value)

func withMultiaddrs*(builder: var EnrBuilder, multiaddrs: varargs[MultiAddress]) =
  withMultiaddrs(builder, @multiaddrs)

# ENR record accessors (e.g., Record, TypedRecord, etc.)

func recordPeerId(record: TypedRecord): Opt[PeerId] =
  let rawKey = record.secp256k1.valueOr:
    return Opt.none(PeerId)
  let pubKey = keys.PublicKey.fromRaw(rawKey).valueOr:
    return Opt.none(PeerId)
  let pid = PeerId.init(
    crypto.PublicKey(scheme: Secp256k1, skkey: secp.SkPublicKey(pubKey))
  ).valueOr:
    return Opt.none(PeerId)
  Opt.some(pid)

func multiaddrs*(record: TypedRecord): Opt[seq[MultiAddress]] =
  let field = record.tryGet(MultiaddrEnrField, seq[byte])
  if field.isNone():
    return Opt.none(seq[MultiAddress])

  let decodeRes = decodeMultiaddrs(field.get(), record.recordPeerId()).valueOr:
    return Opt.none(seq[MultiAddress])

  Opt.some(decodeRes)
