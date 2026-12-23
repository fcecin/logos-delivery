## Shared CLI, OS env, and strict flat TOML readers for Logos Delivery binaries.

{.push raises: [].}

import
  std/[algorithm, json, net, os, sets, strutils, tables],
  results,
  toml_serialization,
  toml_serialization/lexer
import logos_delivery/conf/conf_schema

export conf_schema

type
  CliRawParseKind* {.pure.} = enum
    Parsed
    ShowHelp
    ShowVersion

  SourcedVal* = object
    source*: string
    val*: ConfigVal

  CliRawParse* = object
    kind*: CliRawParseKind
    values*: Table[string, SourcedVal]

  EnvReadResult* = object
    values*: Table[string, SourcedVal]
    unknownEnv*: seq[string]

  FlagSets* = object
    knownFlags*: HashSet[string]
    boolFlags*: HashSet[string]
    repeatableFlags*: HashSet[string]
    aliasToFlag*: Table[string, string]

  FlatTomlValue = object
    isArray: bool
    items: seq[ConfigScalar]

  FlatTomlDoc = object
    entries: seq[(string, FlatTomlValue)]

func safeOptionPrefix(arg: string): string =
  ## Strips any inline `=value` or `:value` so malformed flags never echo secrets.
  for idx, ch in arg:
    if ch == '=' or ch == ':':
      return arg[0 ..< idx]
  return arg

func looksLikeFlagToken(tok: string): bool =
  if tok.startsWith("--"):
    return true
  if tok.len >= 2 and tok[0] == '-' and tok[1] notin {'0' .. '9'}:
    return true
  return false

func unknownFlagError(key: string, boolFlags: HashSet[string]): string =
  if key.startsWith("no-") and key[3 .. ^1] in boolFlags:
    let base = key[3 .. ^1]
    return "Unknown option: --" & key & " (use --" & base & "=false)"
  return "Unknown option: --" & key

func recordRawCliValue(
    values: var Table[string, SourcedVal],
    key, val: string,
    repeatableFlags: HashSet[string],
) =
  let src = "--" & key
  if key in repeatableFlags:
    if values.hasKey(key):
      values
        .mgetOrPut(key, SourcedVal(source: src, val: ConfigVal(isSeq: true))).val.items
        .add(rawScalar(val))
    else:
      values[key] = SourcedVal(source: src, val: seqVal(@[rawScalar(val)]))
  else:
    values[key] = SourcedVal(source: src, val: scalarVal(rawScalar(val)))

func parseCliArgs*(
    args: openArray[string],
    knownFlags: HashSet[string],
    boolFlags: HashSet[string],
    repeatableFlags: HashSet[string],
): Result[CliRawParse, string] =
  ## Parses `--flag`, `--flag=val`, `--flag:val`, `--flag val`, `-h`, and `-v`.
  var values: Table[string, SourcedVal]
  var i = 0
  while i < args.len:
    let arg = args[i]
    if arg == "-h" or arg == "--help":
      return ok(CliRawParse(kind: CliRawParseKind.ShowHelp))
    if arg == "-v" or arg == "--version":
      return ok(CliRawParse(kind: CliRawParseKind.ShowVersion))
    if not arg.startsWith("--") or arg.len == 2:
      if arg.startsWith("-"):
        return err("Unknown or unexpected option: " & safeOptionPrefix(arg))
      return err("Unexpected positional argument")

    let body = arg[2 .. ^1]
    var sepIdx = -1
    for idx, ch in body:
      if ch == '=' or ch == ':':
        sepIdx = idx
        break

    if sepIdx >= 0:
      let key = body[0 ..< sepIdx].toLowerAscii()
      let val = body[sepIdx + 1 .. ^1]
      if key notin knownFlags:
        return err(unknownFlagError(key, boolFlags))
      values.recordRawCliValue(key, val, repeatableFlags)
      i.inc()
    else:
      let key = body.toLowerAscii()
      if key notin knownFlags:
        return err(unknownFlagError(key, boolFlags))
      if key in boolFlags:
        # Bare `--flag` means true; a following non-flag token must be a bool literal.
        if i + 1 < args.len and not args[i + 1].startsWith("-"):
          let boolRes = parseBoolValue(args[i + 1])
          if boolRes.isErr():
            return err("Invalid boolean value for --" & key & ": " & boolRes.error())
          values.recordRawCliValue(key, args[i + 1], repeatableFlags)
          i.inc(2)
        else:
          values.recordRawCliValue(key, "true", repeatableFlags)
          i.inc()
      else:
        if i + 1 >= args.len or looksLikeFlagToken(args[i + 1]):
          return err("Option requires a value: --" & key)
        values.recordRawCliValue(key, args[i + 1], repeatableFlags)
        i.inc(2)

  return ok(CliRawParse(kind: CliRawParseKind.Parsed, values: values))

func normalizeEnvPrefix(prefix: string): string =
  return prefix.strip().toUpperAscii().multiReplace(("-", "_"), (" ", "_")) & "_"

func flagToEnvSuffix(flagName: string): string =
  return flagName.toUpperAscii().replace("-", "_")

func isBracketedIpv6(s: string): bool =
  if s.len < 4 or s[0] != '[' or s[^1] != ']':
    return false
  try:
    return parseIpAddress(s[1 .. ^2]).family == IpAddressFamily.IPv6
  except ValueError:
    return false

func isBracketedIpv6Token(tok: string): bool =
  if isBracketedIpv6(tok):
    return true
  if tok.len >= 6 and tok[0] == '[':
    let closeIdx = tok.find(']')
    if closeIdx > 1 and closeIdx + 1 < tok.len and tok[closeIdx + 1] == ':':
      return isBracketedIpv6(tok[0 .. closeIdx])
  return false

func isBracketedIpv6List(trimmed: string): bool =
  let parts = trimmed.splitWhitespace()
  if parts.len == 0:
    return false
  for tok in parts:
    if not isBracketedIpv6Token(tok):
      return false
  return true

proc parseEnvSeq(raw: string): Result[ConfigVal, string] =
  ## Supports JSON arrays (`["a","b"]`), whitespace-separated lists, or a single entry.
  let trimmed = raw.strip()
  if trimmed.len == 0:
    return ok(seqVal(@[]))
  if trimmed.len >= 2 and trimmed[0] == '[' and trimmed[^1] == ']' and
      not isBracketedIpv6List(trimmed):
    try:
      let parsed = parseJson(trimmed)
      if parsed.kind != JArray:
        return err("expected a JSON array")
      var res = newSeqOfCap[ConfigScalar](parsed.len)
      for item in parsed:
        case item.kind
        of JString:
          res.add(rawScalar(item.getStr()))
        of JInt:
          res.add(rawScalar($item.getBiggestInt()))
        of JFloat:
          res.add(rawScalar($item.getFloat()))
        of JBool:
          res.add(rawScalar($item.getBool()))
        else:
          return err("expected scalar array element")
      return ok(seqVal(res))
    except CatchableError:
      return err("invalid JSON array in environment variable")
  return ok(rawSeqVal(trimmed.splitWhitespace()))

func isK8sServiceEnvVar(envKey, envPrefix: string): bool =
  ## Skips Kubernetes service discovery env vars (`*_SERVICE_HOST`, `*_PORT*`).
  envKey.endsWith("_SERVICE_HOST") or envKey.endsWith("_SERVICE_PORT") or
    "_SERVICE_PORT_" in envKey or envKey == envPrefix & "PORT" or
    envKey.startsWith(envPrefix & "PORT_")

proc readEnvVars*(
    prefix: string, knownFlags: HashSet[string], repeatableFlags: HashSet[string]
): Result[EnvReadResult, string] =
  ## Reads `<PREFIX>_<FLAG_UPPER_SNAKE>` vars via `existsEnv`/`getEnv`.
  ## Also reports unknown `<PREFIX>_*` variables except Kubernetes service vars.
  let envPrefix = normalizeEnvPrefix(prefix)
  var values: Table[string, SourcedVal]
  var knownEnvKeys = initHashSet[string]()
  for flag in knownFlags:
    let envKey = envPrefix & flagToEnvSuffix(flag)
    knownEnvKeys.incl(envKey)
    if not existsEnv(envKey):
      continue
    let envVal = getEnv(envKey)
    if flag in repeatableFlags:
      let parsed = parseEnvSeq(envVal).valueOr:
        return err("invalid environment variable " & envKey & ": " & error)
      values[flag] = SourcedVal(source: envKey, val: parsed)
    else:
      values[flag] = SourcedVal(source: envKey, val: scalarVal(rawScalar(envVal)))

  var unknownEnv: seq[string]
  try:
    for rawKey, _ in envPairs():
      let normKey =
        when defined(windows):
          rawKey.toUpperAscii()
        else:
          rawKey
      if not normKey.startsWith(envPrefix):
        continue
      if normKey in knownEnvKeys or isK8sServiceEnvVar(normKey, envPrefix):
        continue
      unknownEnv.add(rawKey)
  except CatchableError:
    discard
  unknownEnv.sort()
  return ok(EnvReadResult(values: values, unknownEnv: unknownEnv))

func parseBaseUInt64(digits: string, radix: uint64): Result[uint64, string] =
  if digits.len == 0:
    return err("empty integer literal")
  var acc = 0'u64
  for ch in digits:
    let d =
      case ch
      of '0' .. '9':
        uint64(ord(ch) - ord('0'))
      of 'a' .. 'f':
        uint64(ord(ch) - ord('a') + 10)
      of 'A' .. 'F':
        uint64(ord(ch) - ord('A') + 10)
      else:
        return err("invalid digit in integer literal")
    if d >= radix or acc > (high(uint64) - d) div radix:
      return err("integer literal out of range")
    acc = acc * radix + d
  return ok(acc)

proc readTomlScalar(
    r: var TomlReader
): ConfigScalar {.raises: [IOError, SerializationError].} =
  case r.tokKind()
  of TomlTokKind.String:
    var s: string
    discard r.parseString(s)
    return strScalar(s)
  of TomlTokKind.Bool:
    return boolScalar(r.parseBool())
  of TomlTokKind.NumberOrDate:
    # Read integers as raw decimal digits to preserve `uint64 >= 2^63` and kind.
    if r.lex.nonws(skipNoLf) in {'i', 'I', 'n', 'N'}:
      r.raiseUnexpectedValue(
        "expected integer (TOML floats and dates are not supported)"
      )
    var rawDigits: string
    let (sign, base) =
      try:
        r.parseNumber(rawDigits)
      except TomlError as e:
        if r.lex.nonws(skipNoLf) in {'i', 'I', 'n', 'N'}:
          r.raiseUnexpectedValue(
            "expected integer (TOML floats and dates are not supported)"
          )
        raise e
    if base == NumberBase.base10 and
        r.lex.nonws(skipNoLf) in {'.', 'e', 'E', '-', ':', 'T', 't'}:
      r.raiseUnexpectedValue(
        "expected integer (TOML floats and dates are not supported)"
      )
    case base
    of NumberBase.base10:
      return intScalar((if sign == Sign.Neg: "-" & rawDigits
        else: rawDigits))
    of NumberBase.base16:
      if sign == Sign.Neg:
        r.raiseUnexpectedValue("negative hexadecimal integer is not valid TOML")
      let v = parseBaseUInt64(rawDigits, 16'u64).valueOr:
        r.raiseUnexpectedValue(error)
      return intScalar($v)
    of NumberBase.base8:
      if sign == Sign.Neg:
        r.raiseUnexpectedValue("negative octal integer is not valid TOML")
      let v = parseBaseUInt64(rawDigits, 8'u64).valueOr:
        r.raiseUnexpectedValue(error)
      return intScalar($v)
    of NumberBase.base2:
      if sign == Sign.Neg:
        r.raiseUnexpectedValue("negative binary integer is not valid TOML")
      let v = parseBaseUInt64(rawDigits, 2'u64).valueOr:
        r.raiseUnexpectedValue(error)
      return intScalar($v)
  of TomlTokKind.Array:
    r.raiseUnexpectedValue("expected scalar TOML value, got Array")
  of TomlTokKind.Table:
    r.raiseUnexpectedValue("nested TOML tables are not supported")

proc readTomlArray(
    r: var TomlReader, items: var seq[ConfigScalar]
) {.raises: [IOError, SerializationError].} =
  # `parseList` executes a bare `return` on `]`, so keep it in its own proc.
  r.parseList:
    items.add(r.readTomlScalar())

proc readValue(
    r: var TomlReader, doc: var FlatTomlDoc
) {.raises: [IOError, SerializationError].} =
  r.parseTable(key):
    case r.tokKind()
    of TomlTokKind.Array:
      var items: seq[ConfigScalar]
      r.readTomlArray(items)
      doc.entries.add((key, FlatTomlValue(isArray: true, items: items)))
    else:
      doc.entries.add(
        (key, FlatTomlValue(isArray: false, items: @[r.readTomlScalar()]))
      )
    if r.lex.nonws(skipNoLf) notin {LF, EOF}:
      r.raiseUnexpectedValue("expected newline after TOML value")
  if r.lex.nonws(skipLf) != EOF:
    r.raiseUnexpectedValue("nested TOML tables are not supported")

proc buildFlagSets*(metas: openArray[OptionMeta]): FlagSets =
  var sets = FlagSets(
    knownFlags: initHashSet[string](),
    boolFlags: initHashSet[string](),
    repeatableFlags: initHashSet[string](),
    aliasToFlag: initTable[string, string](),
  )
  for m in metas:
    sets.knownFlags.incl(m.name)
    if m.isBool:
      sets.boolFlags.incl(m.name)
    if m.isRepeatable:
      sets.repeatableFlags.incl(m.name)
    let mechLower = defaultAlias(m.name).toLowerAscii()
    if mechLower != m.name:
      sets.aliasToFlag[mechLower] = m.name
    if m.alias.len > 0:
      let customLower = m.alias.toLowerAscii()
      if customLower != m.name:
        sets.aliasToFlag[customLower] = m.name
  return sets

proc readTomlFile*(
    path: string,
    knownFlags: HashSet[string],
    aliasToFlag: Table[string, string],
    repeatableFlags: HashSet[string],
    ignoreUnknown = false,
): Result[Table[string, SourcedVal], string] =
  ## Reads a flat TOML config file via `TomlReader`, preserving scalar kinds.
  let content =
    try:
      readFile(path)
    except IOError as e:
      return err("could not read config file '" & path & "': " & e.msg)

  let doc =
    try:
      Toml.decode(content, FlatTomlDoc)
    except CatchableError as e:
      return err("invalid TOML in '" & path & "': " & e.msg)

  var values: Table[string, SourcedVal]
  for (rawKey, val) in doc.entries:
    let lowerKey = rawKey.toLowerAscii()
    let canonical =
      if lowerKey in knownFlags:
        lowerKey
      elif aliasToFlag.hasKey(lowerKey):
        aliasToFlag.getOrDefault(lowerKey)
      elif ignoreUnknown:
        continue
      else:
        return err("Unknown option in TOML config file: '" & rawKey & "'")

    if canonical == "config-file":
      return err("config-file cannot be set inside a TOML config file")
    if values.hasKey(canonical):
      return err("Duplicate option in TOML config file: '" & rawKey & "'")

    if val.isArray and canonical notin repeatableFlags:
      return err("invalid TOML value for '" & rawKey & "': expected scalar TOML value")
    if not val.isArray and canonical in repeatableFlags:
      return err("invalid TOML value for '" & rawKey & "': expected TOML array")
    values[canonical] = SourcedVal(
      source: path & " (" & rawKey & ")",
      val: ConfigVal(isSeq: val.isArray, items: val.items),
    )

  return ok(values)

proc mergeCliEnvAndToml*(
    cliValues: Table[string, SourcedVal],
    envLayers: openArray[Table[string, SourcedVal]],
    sets: FlagSets,
    ignoreUnknownToml = false,
): Result[Table[string, SourcedVal], string] =
  ## Resolves `--config-file`, loads its TOML, and merges TOML < envLayers < CLI.
  var hasConfigFile = false
  var configFilePath = ""
  if cliValues.hasKey("config-file"):
    hasConfigFile = true
    let v = cliValues.getOrDefault("config-file").val
    if v.items.len > 0:
      configFilePath = v.items[^1].raw
  else:
    for layer in envLayers:
      if layer.hasKey("config-file"):
        let v = layer.getOrDefault("config-file").val
        if v.items.len > 0 and v.items[^1].raw.strip().len > 0:
          hasConfigFile = true
          configFilePath = v.items[^1].raw

  let tomlVals =
    if hasConfigFile:
      if configFilePath.strip().len == 0:
        return err("config-file path must not be empty")
      ?readTomlFile(
        configFilePath,
        sets.knownFlags,
        sets.aliasToFlag,
        sets.repeatableFlags,
        ignoreUnknown = ignoreUnknownToml,
      )
    else:
      initTable[string, SourcedVal]()

  var merged = tomlVals
  for layer in envLayers:
    for k, sv in layer.pairs():
      if k == "config-file" and sv.val.items.len == 1 and
          sv.val.items[0].raw.strip().len == 0:
        continue
      merged[k] = sv
  for k, sv in cliValues.pairs():
    merged[k] = sv
  return ok(merged)

{.pop.}
