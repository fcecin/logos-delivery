## Domain configuration value parsers; errors never echo raw secret inputs.

{.push raises: [].}

import
  std/[net, strutils, tables, unicode, uri],
  knobs/scalars,
  knobs/net as knobs_net,
  libp2p/crypto/[crypto, secp],
  results,
  secp256k1,
  stew/byteutils
import
  logos_delivery/api/conf/modes,
  logos_delivery/waku/factory/validator_signed,
  logos_delivery/waku/net/nat_strategy,
  logos_delivery/waku/waku_core/topics/pubsub_topic,
  logos_delivery/waku/waku_mix/protocol

export
  knobs_net, PrivateKey, ProtectedShard, MixNodePubInfo, NatStrategy, Result,
  parseBoolValue

type
  ConfigurationError* = object of CatchableError
  EthRpcUrl* = distinct string
  MaxMsgSize* = distinct string
  RateLimitSetting* = distinct string
  RelayServiceRatio* = distinct string

func `==`*(a, b: EthRpcUrl): bool {.borrow.}
func `$`*(u: EthRpcUrl): string {.borrow.}
func `==`*(a, b: MaxMsgSize): bool {.borrow.}
func `$`*(v: MaxMsgSize): string {.borrow.}
func `==`*(a, b: RateLimitSetting): bool {.borrow.}
func `$`*(v: RateLimitSetting): string {.borrow.}
func `==`*(a, b: RelayServiceRatio): bool {.borrow.}
func `$`*(v: RelayServiceRatio): string {.borrow.}

func toKnobScalar*(u: EthRpcUrl): KnobScalar =
  knobStr(string(u))

func toKnobScalar*(v: MaxMsgSize): KnobScalar =
  knobStr(string(v))

func toKnobScalar*(v: RateLimitSetting): KnobScalar =
  knobStr(string(v))

func toKnobScalar*(v: RelayServiceRatio): KnobScalar =
  knobStr(string(v))

func toKnobScalar*(v: NatStrategy): KnobScalar =
  knobStr($v)

func toKnobScalar*(v: ProtectedShard): KnobScalar =
  knobStr($v.shard & ":" & byteutils.toHex(v.key.toRawCompressed()))

func toKnobScalar*(v: MixNodePubInfo): KnobScalar =
  knobStr(v.multiAddr & ":" & byteutils.toHex(v.pubKey))

func toKnobScalar*(v: crypto.PrivateKey): KnobScalar =
  if v.scheme == Secp256k1:
    knobStr(byteutils.toHex(SkSecretKey(v.skkey).toRaw()))
  else:
    knobStr("")

func isStrictUtf8(s: string): bool =
  if validateUtf8(s) != -1:
    return false
  for r in s.runes:
    let cp = int32(r)
    if (cp >= 0xD800 and cp <= 0xDFFF) or cp > 0x10FFFF:
      return false
  return true

func isValidDnsOrIpv4Host(host: string): bool =
  if host.len == 0:
    return false
  if host.allCharsInSet({'0' .. '9', '.'}):
    try:
      return parseIpAddress(host).family == IpAddressFamily.IPv4
    except ValueError:
      return false
  let trimmed =
    if host.len > 1 and host[^1] == '.':
      host[0 .. ^2]
    else:
      host
  if trimmed.len == 0:
    return false
  for label in trimmed.split('.'):
    if label.len == 0 or label.len > 63 or label[0] == '-' or label[^1] == '-' or
        not label.allCharsInSet({'a' .. 'z', 'A' .. 'Z', '0' .. '9', '-', '_'}):
      return false
  return true

func validateHostPort(hostPort: string): Result[void, string] =
  var portStr = ""
  if hostPort[0] == '[':
    let closeIdx = hostPort.find(']')
    if closeIdx <= 1:
      return err("malformed IPv6 host in URL")
    let ipv6 = hostPort[1 ..< closeIdx]
    try:
      if parseIpAddress(ipv6).family != IpAddressFamily.IPv6:
        return err("invalid IPv6 host in URL")
    except ValueError:
      return err("invalid IPv6 host in URL")
    let tail = hostPort[closeIdx + 1 .. ^1]
    if tail.len > 0:
      if tail[0] != ':':
        return err("invalid characters after IPv6 host in URL")
      portStr = tail[1 .. ^1]
      if portStr.len == 0:
        return err("empty port in URL")
  else:
    if '[' in hostPort or ']' in hostPort:
      return err("unexpected bracket in URL host")
    let colonIdx = hostPort.find(':')
    var hostOnly = hostPort
    if colonIdx >= 0:
      if hostPort.find(':', colonIdx + 1) >= 0:
        return err("multiple colons in URL host:port")
      if colonIdx == 0:
        return err("URL host must not be empty")
      hostOnly = hostPort[0 ..< colonIdx]
      portStr = hostPort[colonIdx + 1 .. ^1]
      if portStr.len == 0:
        return err("empty port in URL")
    if not isValidDnsOrIpv4Host(hostOnly):
      return err("invalid host in URL")

  if portStr.len > 0:
    if not portStr.allCharsInSet({'0' .. '9'}):
      return err("invalid port in URL")
    let portNum = parseUnsignedValue[uint16](portStr).valueOr:
      return err("invalid port in URL")
    if portNum == 0'u16:
      return err("URL port must be between 1 and 65535")
  return ok()

func validateHttpUrl*(rawUrl: string): Result[Uri, string] =
  ## Validates an http/https URL, guarding `std/uri.parseAuthority` bracket/colon traps.
  for ch in rawUrl:
    if ord(ch) < 0x20 or ord(ch) == 0x7F:
      return err("URL must not contain control characters")
  let raw = rawUrl.strip()
  if raw.len == 0:
    return err("URL must not be empty")
  if not isStrictUtf8(raw):
    return err("URL must be valid UTF-8")
  for ch in raw:
    if ord(ch) <= 0x20 or ord(ch) == 0x7F:
      return err("URL must not contain whitespace or control characters")
  let schemeIdx = raw.find("://")
  if schemeIdx <= 0:
    return err("URL must include scheme (http:// or https://)")
  let scheme = raw[0 ..< schemeIdx].toLowerAscii()
  if scheme notin ["http", "https"]:
    return err("unsupported URL scheme (expected http or https)")

  let afterScheme = raw[schemeIdx + 3 .. ^1]
  var authEnd = afterScheme.len
  for i, ch in afterScheme:
    if ch in {'/', '?', '#'}:
      authEnd = i
      break
  let authority = afterScheme[0 ..< authEnd]
  if authority.len == 0:
    return err("URL host must not be empty")
  if '\\' in authority:
    return err("URL authority must not contain backslash")

  let firstAt = authority.find('@')
  let atIdx = authority.rfind('@')
  if firstAt >= 0 and firstAt != atIdx:
    return err("URL authority must not contain multiple '@' characters")
  let hostPort =
    if atIdx >= 0:
      let userInfo = authority[0 ..< atIdx]
      if '[' in userInfo or ']' in userInfo:
        return err("invalid bracket in URL userinfo")
      authority[atIdx + 1 .. ^1]
    else:
      authority
  if hostPort.len == 0:
    return err("URL host must not be empty")
  ?validateHostPort(hostPort)

  var parsed = parseUri(raw)
  if parsed.hostname.len == 0:
    return err("URL host must not be empty")
  parsed.scheme = scheme
  if atIdx >= 0:
    let userInfo = authority[0 ..< atIdx]
    let uColon = userInfo.find(':')
    if uColon >= 0:
      parsed.username = userInfo[0 ..< uColon]
      parsed.password = userInfo[uColon + 1 .. ^1]
    else:
      parsed.username = userInfo
      parsed.password = ""
  return ok(parsed)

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

func parseEthRpcUrl*(s: string): Result[string, string] =
  ## Validates an HTTP/HTTPS Ethereum RPC URL, rejecting WebSocket URLs.
  let low = s.strip().toLowerAscii()
  if low.startsWith("ws://") or low.startsWith("wss://"):
    return err("Websocket RPC URL is not supported, Please use an HTTP URL")
  for ch in s:
    if ord(ch) <= 0x20 or ord(ch) == 0x7F:
      return err("Invalid HTTP RPC URL")
  let parsed = validateHttpUrl(s).valueOr:
    return err("Invalid HTTP RPC URL")
  if ':' in parsed.password:
    return err("Invalid HTTP RPC URL")
  return ok(s)

func parseProtectedShard*(s: string): Result[ProtectedShard, string] =
  let elements = s.split(":")
  if elements.len != 2:
    return err("Invalid format for protected shard expected shard:publickey")
  let publicKey = secp256k1.SkPublicKey.fromHex(elements[1]).valueOr:
    return err("Invalid public key")
  let shardPart = elements[0].strip()
  if shardPart.len > 0 and shardPart[0] in {'0' .. '9', '-', '+'}:
    if not shardPart.allCharsInSet({'0' .. '9'}):
      return err("Invalid shard id: expected a non-negative integer")
    let shardId = parseUnsignedValue[uint16](shardPart).valueOr:
      return err("Invalid shard id: " & error)
    return ok(ProtectedShard(shard: shardId, key: publicKey))
  let shard = RelayShard.parse(elements[0]).valueOr:
    return err(
      "Invalid pubsub topic. Pubsub topics must be in the format /waku/2/rs/<cluster-id>/<shard-id>"
    )
  return ok(ProtectedShard(shard: shard.shardId, key: publicKey))

func parseKnobScalar*(T: type EthRpcUrl, s: KnobScalar): Result[EthRpcUrl, string] =
  ok(EthRpcUrl(?parseEthRpcUrl(?expectStringScalar(s))))

func parseKnobScalar*(
    T: type LogosDeliveryMode, s: KnobScalar
): Result[LogosDeliveryMode, string] =
  if s.kind notin {KnobScalarKind.ksRaw, KnobScalarKind.ksString}:
    return err("mode must be a string")
  case s.raw.strip().toLowerAscii()
  of "core":
    return ok(LogosDeliveryMode.Core)
  of "edge":
    return ok(LogosDeliveryMode.Edge)
  else:
    let shown =
      if s.raw.len > 64:
        s.raw[0 ..< 64] & "..."
      else:
        s.raw
    return err(
      "could not read the mode: invalid mode: '" & shown &
        "' (expected 'Core' or 'Edge')"
    )

func parseKnobScalar*(
    T: type crypto.PrivateKey, s: KnobScalar
): Result[crypto.PrivateKey, string] =
  parsePrivateKey(?expectStringScalar(s))

proc parseUniqueObjectFields(
    raw: string, label: string
): Result[Table[string, KnobScalar], string] =
  ## Parses a flat JSON object into lower-cased unique scalar fields.
  let entries = parseJsonFlatObject(raw).valueOr:
    return err("invalid " & label & " object: " & error)
  var fields = initTable[string, KnobScalar](max(4, entries.len * 2))
  for entry in entries:
    let k = entry.key.toLowerAscii()
    if fields.hasKey(k):
      return err("duplicate field '" & entry.key & "' in " & label & " object")
    if entry.kind != FlatJsonKind.fjkValue or entry.val.isSeq or entry.val.items.len != 1:
      return
        err("expected scalar value for '" & entry.key & "' in " & label & " object")
    fields[k] = entry.val.items[0]
  return ok(fields)

proc parseKnobScalar*(
    T: type ProtectedShard, s: KnobScalar
): Result[ProtectedShard, string] =
  if s.kind == KnobScalarKind.ksJsonObject:
    let fields = ?parseUniqueObjectFields(s.raw, "protected-shard")
    var hasShard, hasKey = false
    var shardId = 0'u16
    var keyHex = ""
    for k, v in fields:
      case k
      of "shard":
        shardId = ?parseKnobScalar(uint16, v)
        hasShard = true
      of "key", "pubkey", "publickey":
        if hasKey:
          return err("duplicate key field in protected-shard object")
        keyHex = ?expectStringScalar(v)
        hasKey = true
      else:
        return err("unknown field '" & k & "' in protected-shard object")
    if not hasShard or not hasKey:
      return err("protected-shard object requires 'shard' and 'key'")
    let publicKey = secp256k1.SkPublicKey.fromHex(keyHex).valueOr:
      return err("Invalid public key")
    return ok(ProtectedShard(shard: shardId, key: publicKey))
  parseProtectedShard(?expectStringScalar(s))

proc parseKnobScalar*(
    T: type MixNodePubInfo, s: KnobScalar
): Result[MixNodePubInfo, string] =
  if s.kind == KnobScalarKind.ksJsonObject:
    let fields = ?parseUniqueObjectFields(s.raw, "mixnode")
    var hasAddr, hasKey = false
    var ma, keyHex = ""
    for k, v in fields:
      case k
      of "multiaddr":
        ma = ?expectStringScalar(v)
        hasAddr = true
      of "pubkey", "key":
        if hasKey:
          return err("duplicate pubkey field in mixnode object")
        keyHex = ?expectStringScalar(v)
        hasKey = true
      else:
        return err("unknown field '" & k & "' in mixnode object")
    if not hasAddr or not hasKey:
      return err("mixnode object requires 'multiaddr' and 'pubkey'")
    return parseMixNode(ma & ":" & keyHex)
  parseMixNode(?expectStringScalar(s))

proc parseKnobScalar*(T: type NatStrategy, s: KnobScalar): Result[NatStrategy, string] =
  if s.kind == KnobScalarKind.ksJsonObject:
    let fields = ?parseUniqueObjectFields(s.raw, "nat")
    var kindStr = ""
    var ipStr = ""
    var hasKind, hasIp = false
    for k, v in fields:
      case k
      of "kind":
        kindStr = (?expectStringScalar(v)).strip().toLowerAscii()
        hasKind = true
      of "ip", "extip":
        if hasIp:
          return err("duplicate ip field in nat object")
        ipStr = (?expectStringScalar(v)).strip()
        hasIp = true
      else:
        return err("unknown field '" & k & "' in nat object")
    if not hasKind:
      return err("nat object requires 'kind'")
    case kindStr
    of "any", "none", "upnp", "pmp":
      if hasIp:
        return err("nat 'ip' is only valid when kind is 'extip'")
      return parseNatStrategy(kindStr)
    of "extip":
      if not hasIp or ipStr.len == 0:
        return err("nat kind 'extip' requires 'ip'")
      return parseNatStrategy("extip:" & ipStr)
    else:
      return err("invalid nat kind (expected any, none, upnp, pmp, or extip)")
  let raw = ?expectStringScalar(s)
  if raw.strip().len == 0:
    return ok(NatStrategy(kind: NatNone))
  return parseNatStrategy(raw)

func parseKnobScalar*(T: type MaxMsgSize, s: KnobScalar): Result[MaxMsgSize, string] =
  if s.kind == KnobScalarKind.ksInt:
    let bytes = ?parseUnsignedValue[uint64](s.raw)
    return ok(MaxMsgSize($bytes & "B"))
  return ok(MaxMsgSize(?expectStringScalar(s)))

proc parseKnobScalar*(
    T: type RateLimitSetting, s: KnobScalar
): Result[RateLimitSetting, string] =
  if s.kind == KnobScalarKind.ksJsonObject:
    let fields = ?parseUniqueObjectFields(s.raw, "rate-limit")
    var service = ""
    var volume = 0'u64
    var period = ""
    var hasVolume, hasPeriod = false
    for k, v in fields:
      case k
      of "service":
        service = (?expectStringScalar(v)).strip()
      of "volume", "limit":
        if hasVolume:
          return err("duplicate volume field in rate-limit object")
        volume = ?parseKnobScalar(uint64, v)
        hasVolume = true
      of "period":
        if hasPeriod:
          return err("duplicate period field in rate-limit object")
        if v.kind == KnobScalarKind.ksInt:
          period = $(?parseUnsignedValue[uint64](v.raw)) & "s"
        else:
          period = (?expectStringScalar(v)).strip()
        hasPeriod = true
      of "periodsec", "period-sec":
        if hasPeriod:
          return err("duplicate period field in rate-limit object")
        period = $(?parseKnobScalar(uint64, v)) & "s"
        hasPeriod = true
      else:
        return err("unknown field '" & k & "' in rate-limit object")
    if not hasVolume or not hasPeriod or period.len == 0:
      return err("rate-limit object requires 'volume' and 'period'")
    if service.len > 0:
      return ok(RateLimitSetting(service & ":" & $volume & "/" & period))
    return ok(RateLimitSetting($volume & "/" & period))
  return ok(RateLimitSetting(?expectStringScalar(s)))

proc parseKnobScalar*(
    T: type RelayServiceRatio, s: KnobScalar
): Result[RelayServiceRatio, string] =
  if s.kind == KnobScalarKind.ksJsonObject:
    let fields = ?parseUniqueObjectFields(s.raw, "relay-service-ratio")
    var relayPart, servicePart = 0'u64
    var hasRelay, hasService = false
    for k, v in fields:
      case k
      of "relay":
        relayPart = ?parseKnobScalar(uint64, v)
        hasRelay = true
      of "service":
        servicePart = ?parseKnobScalar(uint64, v)
        hasService = true
      else:
        return err("unknown field '" & k & "' in relay-service-ratio object")
    if not hasRelay or not hasService:
      return err("relay-service-ratio object requires 'relay' and 'service'")
    return ok(RelayServiceRatio($relayPart & ":" & $servicePart))
  return ok(RelayServiceRatio(?expectStringScalar(s)))

{.pop.}
