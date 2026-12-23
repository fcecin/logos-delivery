## Domain configuration value parsers; errors never echo raw secret inputs.

{.push raises: [].}

import std/[net, strutils, uri], libp2p/crypto/[crypto, secp], results, secp256k1
import
  logos_delivery/conf/conf_schema,
  logos_delivery/waku/factory/validator_signed,
  logos_delivery/waku/net/nat_strategy,
  logos_delivery/waku/waku_core/topics/pubsub_topic,
  logos_delivery/waku/waku_mix/protocol

export
  Port, IpAddress, PrivateKey, ProtectedShard, MixNodePubInfo, NatStrategy, Result,
  parseBoolValue, parseUint16Value

func parsePortValue*(s: string): Result[Port, string] =
  ## Parses a TCP/UDP port in 0..65535 using strict ASCII decimal digits.
  let v = parseUint16Value(s).valueOr:
    return err("port must be an integer in 0..65535")
  return ok(Port(v))

func parseIpAddressValue*(s: string): Result[IpAddress, string] =
  try:
    return ok(parseIpAddress(s.strip()))
  except ValueError:
    return err("invalid IP address")

func parsePrivateKey*(hexStr: string): Result[crypto.PrivateKey, string] =
  ## Parses a 64-char hex Secp256k1 private key without echoing input on error.
  var rawHex = hexStr.strip()
  if rawHex.startsWith("0x") or rawHex.startsWith("0X"):
    rawHex = rawHex[2 .. ^1]
  if rawHex.len != 64 or not rawHex.allCharsInSet(HexDigits):
    return err("invalid private key")
  let sk = SkPrivateKey.init(rawHex).valueOr:
    return err("invalid private key")
  return ok(crypto.PrivateKey(scheme: Secp256k1, skkey: sk))

func isValidDnsOrIpv4Host(host: string): bool =
  if host.len == 0:
    return false
  var allNumericOrDot = true
  for ch in host:
    if ch notin {'0' .. '9', '.'}:
      allNumericOrDot = false
      break
  if allNumericOrDot:
    try:
      return parseIpAddress(host).family == IpAddressFamily.IPv4
    except ValueError:
      return false
  for label in host.split('.'):
    if label.len == 0 or label.len > 63:
      return false
    if label[0] == '-' or label[^1] == '-':
      return false
    for ch in label:
      if ch notin {'a' .. 'z', 'A' .. 'Z', '0' .. '9', '-'}:
        return false
  return true

func parseEthRpcUrl*(s: string): Result[string, string] =
  ## Validates an HTTP/HTTPS Ethereum RPC URL via `std/uri` and rejects WebSocket URLs.
  if s.len == 0:
    return err("Invalid HTTP RPC URL")
  for ch in s:
    if ch <= ' ' or ch == '\x7f':
      return err("Invalid HTTP RPC URL")

  let sepIdx = s.find("://")
  if sepIdx <= 0:
    return err("Invalid HTTP RPC URL")
  let scheme = s[0 ..< sepIdx].toLowerAscii()
  if scheme in ["ws", "wss"]:
    return err("Websocket RPC URL is not supported, Please use an HTTP URL")
  if scheme notin ["http", "https"]:
    return err("Invalid HTTP RPC URL")

  let afterScheme = s[sepIdx + 3 .. ^1]
  var authEnd = afterScheme.len
  for i, ch in afterScheme:
    if ch in {'/', '?', '#'}:
      authEnd = i
      break
  let authority = afterScheme[0 ..< authEnd]
  if authority.len == 0 or authority.count('@') > 1:
    return err("Invalid HTTP RPC URL")

  let atIdx = authority.find('@')
  let hostPort =
    if atIdx >= 0:
      let userInfo = authority[0 ..< atIdx]
      if userInfo.count(':') > 1 or '[' in userInfo or ']' in userInfo:
        return err("Invalid HTTP RPC URL")
      authority[atIdx + 1 .. ^1]
    else:
      authority
  if hostPort.len == 0 or hostPort.endsWith(":"):
    return err("Invalid HTTP RPC URL")

  if hostPort[0] == '[':
    let closeIdx = hostPort.find(']')
    if closeIdx <= 1 or '[' in hostPort[1 .. ^1] or ']' in hostPort[closeIdx + 1 .. ^1]:
      return err("Invalid HTTP RPC URL")
    let suffix = hostPort[closeIdx + 1 .. ^1]
    if suffix.len > 0 and (
      suffix[0] != ':' or suffix.len == 1 or ':' in suffix[1 .. ^1]
    ):
      return err("Invalid HTTP RPC URL")
  elif '[' in hostPort or ']' in hostPort or hostPort.count(':') > 1:
    return err("Invalid HTTP RPC URL")

  let u =
    try:
      parseUri(s)
    except ValueError:
      return err("Invalid HTTP RPC URL")

  if u.hostname.len == 0:
    return err("Invalid HTTP RPC URL")
  if u.isIpv6:
    try:
      if parseIpAddress(u.hostname).family != IpAddressFamily.IPv6:
        return err("Invalid HTTP RPC URL")
    except ValueError:
      return err("Invalid HTTP RPC URL")
  elif not isValidDnsOrIpv4Host(u.hostname):
    return err("Invalid HTTP RPC URL")

  if u.port.len > 0:
    let portNum = parseUint16Value(u.port).valueOr:
      return err("Invalid HTTP RPC URL")
    if portNum == 0'u16:
      return err("Invalid HTTP RPC URL")

  return ok(s)

func assignEthRpcUrlsField*(
    dst: var seq[string], key: string, val: ConfigVal, errPrefix = "Invalid value for"
): Result[void, string] =
  if not val.isSeq:
    return err(errPrefix & " '" & key & "': expected array")
  var urls = newSeqOfCap[string](val.items.len)
  for item in val.items:
    let raw = expectStringScalar(item).valueOr:
      return err(errPrefix & " '" & key & "': " & error)
    let valid = parseEthRpcUrl(raw).valueOr:
      return err(errPrefix & " '" & key & "': " & error)
    urls.add(valid)
  dst = urls
  return ok()

func parseProtectedShard*(s: string): Result[ProtectedShard, string] =
  ## Parses `<shard>:<hex-pubkey>` or `<pubsub-topic>:<hex-pubkey>`.
  let elements = s.split(":")
  if elements.len != 2:
    return err("Invalid format for protected shard expected shard:publickey")
  let publicKey = secp256k1.SkPublicKey.fromHex(elements[1]).valueOr:
    return err("Invalid public key")

  let shardPart = elements[0].strip()
  if shardPart.len > 0 and shardPart[0] in {'0' .. '9', '-', '+'}:
    let shardId = parseUint16Value(shardPart).valueOr:
      return err("Invalid shard id: " & error)
    return ok(ProtectedShard(shard: shardId, key: publicKey))

  let shard = RelayShard.parse(elements[0]).valueOr:
    return err(
      "Invalid pubsub topic. Pubsub topics must be in the format /waku/2/rs/<cluster-id>/<shard-id>"
    )
  return ok(ProtectedShard(shard: shard.shardId, key: publicKey))

func parseConfigScalar*(T: type Port, s: ConfigScalar): Result[Port, string] =
  if s.kind notin {ConfigScalarKind.csRaw, ConfigScalarKind.csInt}:
    return err("expected integer port in 0..65535")
  return parsePortValue(s.raw)

func parseConfigScalar*(T: type IpAddress, s: ConfigScalar): Result[IpAddress, string] =
  let raw = ?expectStringScalar(s)
  return parseIpAddressValue(raw)

func parseConfigScalar*(
    T: type crypto.PrivateKey, s: ConfigScalar
): Result[crypto.PrivateKey, string] =
  let raw = ?expectStringScalar(s)
  return parsePrivateKey(raw)

func parseConfigScalar*(
    T: type ProtectedShard, s: ConfigScalar
): Result[ProtectedShard, string] =
  let raw = ?expectStringScalar(s)
  return parseProtectedShard(raw)

proc parseConfigScalar*(
    T: type MixNodePubInfo, s: ConfigScalar
): Result[MixNodePubInfo, string] =
  let raw = ?expectStringScalar(s)
  return parseMixNode(raw)

func parseConfigScalar*(
    T: type NatStrategy, s: ConfigScalar
): Result[NatStrategy, string] =
  let raw = ?expectStringScalar(s)
  if raw.strip().len == 0:
    return ok(NatStrategy(kind: NatNone))
  return parseNatStrategy(raw)

{.pop.}
