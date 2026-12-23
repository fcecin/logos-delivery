## Domain-free, single-source-of-truth configuration schema engine.
##
## A config object declares its options once in a `forEachOption` template.
## Field types, defaults, aliases, strict parsing, and `--help` derive from it.

{.push raises: [].}

import std/[algorithm, parsejson, parseutils, sets, streams, strutils, tables], results

export Result, Opt, ok, err, some, none

type
  ConfigScalarKind* {.pure.} = enum
    csRaw ## Untyped string from CLI or environment variable.
    csString ## Typed string literal from JSON or TOML.
    csBool ## Typed boolean literal from JSON or TOML.
    csInt ## Typed integer literal as raw decimal digits (supports uint64 >= 2^63).
    csFloat ## Typed floating-point literal from JSON or TOML.

  ConfigScalar* = object
    kind*: ConfigScalarKind
    raw*: string

  ConfigVal* = object
    isSeq*: bool
    items*: seq[ConfigScalar]

  OptionMeta* = object
    name*: string
    alias*: string
    parent*: string
    typeName*: string
    defaultValue*: string
    desc*: string
    isBool*: bool
    isRepeatable*: bool
    hidden*: bool

  FlatJsonKind* {.pure.} = enum
    fjkValue
    fjkNull
    fjkObject

  FlatJsonEntry* = object
    key*: string
    kind*: FlatJsonKind
    val*: ConfigVal

func rawScalar*(s: string): ConfigScalar =
  ConfigScalar(kind: ConfigScalarKind.csRaw, raw: s)

func strScalar*(s: string): ConfigScalar =
  ConfigScalar(kind: ConfigScalarKind.csString, raw: s)

func boolScalar*(b: bool): ConfigScalar =
  ConfigScalar(kind: ConfigScalarKind.csBool, raw: (if b: "true" else: "false"))

func intScalar*(rawDigits: string): ConfigScalar =
  ConfigScalar(kind: ConfigScalarKind.csInt, raw: rawDigits)

func floatScalar(rawFloat: string): ConfigScalar =
  ConfigScalar(kind: ConfigScalarKind.csFloat, raw: rawFloat)

func scalarVal*(s: ConfigScalar): ConfigVal =
  ConfigVal(isSeq: false, items: @[s])

func seqVal*(items: seq[ConfigScalar]): ConfigVal =
  ConfigVal(isSeq: true, items: items)

func rawSeqVal*(items: openArray[string]): ConfigVal =
  var res = newSeqOfCap[ConfigScalar](items.len)
  for s in items:
    res.add(rawScalar(s))
  return seqVal(res)

func isAsciiDigits(s: string): bool =
  if s.len == 0:
    return false
  for ch in s:
    if ch notin {'0' .. '9'}:
      return false
  return true

func parseBoolValue*(s: string): Result[bool, string] =
  ## Parses true/false, yes/no, y/n, on/off, 1/0 (case-insensitive).
  case s.strip().toLowerAscii()
  of "true", "yes", "y", "on", "1":
    return ok(true)
  of "false", "no", "n", "off", "0":
    return ok(false)
  else:
    return
      err("invalid boolean value (expected true/false, yes/no, y/n, on/off, or 1/0)")

func parseIntValue*(s: string): Result[int, string] =
  let trimmed = s.strip()
  let digits =
    if trimmed.len > 0 and trimmed[0] == '-':
      trimmed[1 .. ^1]
    else:
      trimmed
  if not isAsciiDigits(digits):
    return err("invalid integer value")
  var v: int
  let parsed =
    try:
      parseInt(trimmed, v)
    except ValueError:
      return err("invalid integer value")
  if parsed != trimmed.len:
    return err("invalid integer value")
  return ok(v)

func parseInt64Value*(s: string): Result[int64, string] =
  let trimmed = s.strip()
  let digits =
    if trimmed.len > 0 and trimmed[0] == '-':
      trimmed[1 .. ^1]
    else:
      trimmed
  if not isAsciiDigits(digits):
    return err("invalid 64-bit integer value")
  var v: BiggestInt
  let parsed =
    try:
      parseBiggestInt(trimmed, v)
    except ValueError:
      return err("invalid 64-bit integer value")
  if parsed != trimmed.len:
    return err("invalid 64-bit integer value")
  return ok(int64(v))

func parseUnsignedValue[T: SomeUnsignedInt](s: string): Result[T, string] =
  let trimmed = s.strip()
  if trimmed.len > 0 and trimmed[0] == '-':
    return err("expected a non-negative integer")
  if not isAsciiDigits(trimmed):
    return err("invalid unsigned integer value")
  var v: BiggestUInt
  let parsed =
    try:
      parseBiggestUInt(trimmed, v)
    except ValueError:
      return err("invalid unsigned integer value")
  if parsed != trimmed.len:
    return err("invalid unsigned integer value")
  if v > BiggestUInt(high(T)):
    return err("integer exceeds max value of " & $high(T))
  return ok(T(v))

func parseUintValue*(s: string): Result[uint, string] =
  parseUnsignedValue[uint](s)

func parseUint16Value*(s: string): Result[uint16, string] =
  parseUnsignedValue[uint16](s)

func parseUint32Value*(s: string): Result[uint32, string] =
  parseUnsignedValue[uint32](s)

func parseUint64Value*(s: string): Result[uint64, string] =
  parseUnsignedValue[uint64](s)

func parseEnumIgnoreCase*[E: enum](s: string): Result[E, string] =
  ## Exact case-insensitive enum match (rejects Nim underscore-normalized typos).
  let trimmed = s.strip()
  for value in E:
    if cmpIgnoreCase($value, trimmed) == 0:
      return ok(value)
  var allowed: seq[string]
  for value in E:
    allowed.add($value)
  return err("invalid value (expected " & allowed.join(", ") & ")")

func expectStringScalar*(s: ConfigScalar): Result[string, string] =
  if s.kind notin {ConfigScalarKind.csRaw, ConfigScalarKind.csString}:
    return err("expected string")
  return ok(s.raw)

func parseConfigScalar*(T: type string, s: ConfigScalar): Result[string, string] =
  expectStringScalar(s)

func parseConfigScalar*(T: type bool, s: ConfigScalar): Result[bool, string] =
  case s.kind
  of ConfigScalarKind.csBool:
    return ok(s.raw == "true")
  of ConfigScalarKind.csRaw:
    return parseBoolValue(s.raw)
  else:
    return err("expected boolean")

func parseConfigScalar*(T: type int, s: ConfigScalar): Result[int, string] =
  if s.kind notin {ConfigScalarKind.csRaw, ConfigScalarKind.csInt}:
    return err("expected integer")
  return parseIntValue(s.raw)

func parseConfigScalar*(T: type int64, s: ConfigScalar): Result[int64, string] =
  if s.kind notin {ConfigScalarKind.csRaw, ConfigScalarKind.csInt}:
    return err("expected integer")
  return parseInt64Value(s.raw)

func parseConfigScalar*(T: type uint, s: ConfigScalar): Result[uint, string] =
  if s.kind notin {ConfigScalarKind.csRaw, ConfigScalarKind.csInt}:
    return err("expected non-negative integer")
  return parseUintValue(s.raw)

func parseConfigScalar*(T: type uint16, s: ConfigScalar): Result[uint16, string] =
  if s.kind notin {ConfigScalarKind.csRaw, ConfigScalarKind.csInt}:
    return err("expected non-negative integer")
  return parseUint16Value(s.raw)

func parseConfigScalar*(T: type uint32, s: ConfigScalar): Result[uint32, string] =
  if s.kind notin {ConfigScalarKind.csRaw, ConfigScalarKind.csInt}:
    return err("expected non-negative integer")
  return parseUint32Value(s.raw)

func parseConfigScalar*(T: type uint64, s: ConfigScalar): Result[uint64, string] =
  if s.kind notin {ConfigScalarKind.csRaw, ConfigScalarKind.csInt}:
    return err("expected non-negative integer")
  return parseUint64Value(s.raw)

func parseConfigScalar*[E: enum](T: type E, s: ConfigScalar): Result[E, string] =
  let raw = ?expectStringScalar(s)
  return parseEnumIgnoreCase[E](raw)

proc assignField*[T](
    dst: var T, key: string, val: ConfigVal, errPrefix = "Invalid value for"
): Result[void, string] =
  ## Strictly parses and assigns a scalar, `Opt[U]`, or `seq[U]` field.
  mixin parseConfigScalar
  when T is seq:
    type Elem = typeof(dst[0])
    if not val.isSeq:
      return err(errPrefix & " '" & key & "': expected array")
    var parsed = newSeqOfCap[Elem](val.items.len)
    for item in val.items:
      let elem = parseConfigScalar(Elem, item).valueOr:
        return err(errPrefix & " '" & key & "': " & error)
      parsed.add(elem)
    dst = parsed
    return ok()
  else:
    if val.isSeq or val.items.len != 1:
      return err(errPrefix & " '" & key & "': expected scalar value")
    when T is Opt:
      type Inner = typeof(dst.get())
      let parsed = parseConfigScalar(Inner, val.items[0]).valueOr:
        return err(errPrefix & " '" & key & "': " & error)
      dst = Opt.some(parsed)
    else:
      let parsed = parseConfigScalar(T, val.items[0]).valueOr:
        return err(errPrefix & " '" & key & "': " & error)
      dst = parsed
    return ok()

func optionIsBool*[T](x: T): bool =
  when T is bool or T is Opt[bool]: true else: false

func optionIsRepeatable*[T](x: T): bool =
  when T is seq: true else: false

func optionTypeName*[T](_: typedesc[T]): string =
  when T is Opt:
    "Opt[" & optionTypeName(typeof(default(T).get())) & "]"
  elif T is seq:
    "seq[" & optionTypeName(typeof(default(T)[0])) & "]"
  else:
    $T

func optionTypeName*[T](x: T): string =
  optionTypeName(T)

func optionDefaultStr*[T](x: T): string =
  ## Renders a human-readable default directly from an initialized field value.
  when T is Opt:
    if x.isSome():
      optionDefaultStr(x.get())
    else:
      ""
  elif T is seq:
    if x.len == 0:
      "[]"
    else:
      var parts = newSeqOfCap[string](x.len)
      for item in x:
        when item is string:
          parts.add("\"" & item & "\"")
        else:
          parts.add($item)
      "[" & parts.join(", ") & "]"
  else:
    $x

func fieldFingerprint*[T](x: T): string =
  ## Canonical injective string tag for comparing an option field against its default.
  when T is Opt:
    if x.isSome():
      "S:" & fieldFingerprint(x.get())
    else:
      "N"
  elif T is seq:
    var parts = newSeqOfCap[string](x.len)
    for item in x:
      let fp = fieldFingerprint(item)
      parts.add($fp.len & ":" & fp)
    "[" & parts.join(",") & "]"
  else:
    $x

func initOptionMeta*[T](
    name: string, field: T, desc: string, alias = "", parent = "", hidden = false
): OptionMeta =
  OptionMeta(
    name: name,
    alias: alias,
    parent: parent,
    typeName: optionTypeName(field),
    defaultValue: optionDefaultStr(field),
    desc: desc,
    isBool: optionIsBool(field),
    isRepeatable: optionIsRepeatable(field),
    hidden: hidden,
  )

func defaultAlias*(kebabName: string): string =
  ## Mechanical camelCase alias for a kebab-case name (`tcp-port` -> `tcpPort`).
  var res = newStringOfCap(kebabName.len)
  var upperNext = false
  for ch in kebabName:
    if ch == '-':
      upperNext = true
    elif upperNext:
      res.add(ch.toUpperAscii())
      upperNext = false
    else:
      res.add(ch)
  return res

func effectiveAlias*(m: OptionMeta): string =
  if m.alias.len > 0:
    m.alias
  else:
    defaultAlias(m.name)

func matchesOptionKey*(m: OptionMeta, rawKey: string, allowAlias = true): bool =
  ## Matches canonical kebab-case, mechanical camelCase, or legacy bespoke alias.
  let lowered = rawKey.toLowerAscii()
  if lowered == m.name:
    return true
  if not allowAlias:
    return false
  if lowered == defaultAlias(m.name).toLowerAscii():
    return true
  if m.alias.len > 0 and lowered == m.alias.toLowerAscii():
    return true
  return false

func resolveOptionKey*(
    metas: openArray[OptionMeta], rawKey: string, allowAlias = true
): Opt[string] =
  for m in metas:
    if m.matchesOptionKey(rawKey, allowAlias = allowAlias):
      return Opt.some(m.name)
  return Opt.none(string)

func registerLookupKey(
    seenLookup: var Table[string, string], lookupKey, owner, errMsg: string
) =
  if seenLookup.hasKey(lookupKey) and seenLookup.getOrDefault(lookupKey) != owner:
    doAssert false, errMsg & seenLookup.getOrDefault(lookupKey) & "'"
  seenLookup[lookupKey] = owner

func assertSchemaUnique*(metas: openArray[OptionMeta]) =
  ## Compile-time schema check run inside `static:`.
  ## Forbids duplicate names, bad kebab-case, alias collisions, and bad parents.
  var seenNames = initHashSet[string]()
  var seenLookup = initTable[string, string]()
  for m in metas:
    doAssert m.name.len > 0, "config option name must not be empty"
    doAssert m.desc.len > 0, "config option description must not be empty: " & m.name
    for ch in m.name:
      doAssert ch in {'a' .. 'z', '0' .. '9', '-'},
        "config option name must be lowercase kebab-case: " & m.name
    doAssert m.name notin seenNames, "duplicate config option name: " & m.name
    seenNames.incl(m.name)

    registerLookupKey(
      seenLookup,
      m.name,
      m.name,
      "config option name '" & m.name & "' collides with alias of '",
    )
    registerLookupKey(
      seenLookup,
      defaultAlias(m.name).toLowerAscii(),
      m.name,
      "config option mechanical alias '" & defaultAlias(m.name) & "' for '" & m.name &
        "' collides with '",
    )
    if m.alias.len > 0:
      registerLookupKey(
        seenLookup,
        m.alias.toLowerAscii(),
        m.name,
        "config option alias '" & m.alias & "' for '" & m.name & "' collides with '",
      )

  for m in metas:
    if m.parent.len > 0:
      doAssert m.parent != m.name, "config option cannot be its own parent: " & m.name
      doAssert m.parent in seenNames,
        "config option '" & m.name & "' references unknown parent '" & m.parent & "'"

func formatSchemaHelp*(header, footer: string, metas: openArray[OptionMeta]): string =
  ## Renders aligned CLI `--help` text directly from derived `OptionMeta` rows.
  var lines = @[
    header, "", "Boolean flags take true when bare; pass --<flag>=false to disable.",
    "", "Options:",
  ]
  for m in metas:
    if m.hidden:
      continue
    var line = "  --" & m.name
    if line.len < 36:
      line.add(repeat(' ', 36 - line.len))
    else:
      line.add("  ")
    line.add(m.desc)
    var tags: seq[string]
    if m.parent.len > 0 and "requires --" notin m.desc and "implies --" notin m.desc:
      tags.add("requires --" & m.parent)
    if m.isRepeatable:
      tags.add("repeatable")
    if tags.len > 0:
      line.add(" (" & tags.join(", ") & ")")
    if m.defaultValue.len > 0 and m.defaultValue != "[]":
      line.add(" [default: " & m.defaultValue & "]")
    lines.add(line)
  if footer.len > 0:
    lines.add("")
    lines.add(footer)
  return lines.join("\n")

proc skipJsonValue(
    p: var JsonParser, depth = 0
) {.raises: [IOError, OSError, JsonParsingError, ValueError].} =
  if depth > 32:
    raiseParseErr(p, "JSON nesting too deep")
  case p.tok
  of tkCurlyLe:
    discard getTok(p)
    if p.tok != tkCurlyRi:
      while true:
        if p.tok != tkString:
          raiseParseErr(p, "string literal as key")
        discard getTok(p)
        eat(p, tkColon)
        skipJsonValue(p, depth + 1)
        if p.tok != tkComma:
          break
        discard getTok(p)
    eat(p, tkCurlyRi)
  of tkBracketLe:
    discard getTok(p)
    if p.tok != tkBracketRi:
      while true:
        skipJsonValue(p, depth + 1)
        if p.tok != tkComma:
          break
        discard getTok(p)
    eat(p, tkBracketRi)
  of tkString, tkInt, tkFloat, tkTrue, tkFalse, tkNull:
    discard getTok(p)
  else:
    raiseParseErr(p, "JSON value")

func copyStr(s: string): string =
  ## Allocates a non-shallow copy for `--mm:refc`, where `parsejson` shares `p.a`.
  var res = newStringOfCap(s.len)
  res.add(s)
  return res

proc readJsonScalarTok(
    p: var JsonParser
): ConfigScalar {.raises: [IOError, OSError, JsonParsingError, ValueError].} =
  var sc: ConfigScalar
  case p.tok
  of tkString:
    sc = strScalar(copyStr(p.a))
  of tkTrue:
    sc = boolScalar(true)
  of tkFalse:
    sc = boolScalar(false)
  of tkInt:
    sc = intScalar(copyStr(p.a))
  of tkFloat:
    sc = floatScalar(copyStr(p.a))
  else:
    raiseParseErr(p, "scalar JSON value")
  discard getTok(p)
  return sc

proc readJsonArrayVal(
    p: var JsonParser, key: string
): Result[ConfigVal, string] {.
    raises: [IOError, OSError, JsonParsingError, ValueError]
.} =
  discard getTok(p)
  var items: seq[ConfigScalar]
  if p.tok != tkBracketRi:
    while true:
      if p.tok notin {tkString, tkTrue, tkFalse, tkInt, tkFloat}:
        return err(
          "Failed to parse config field '" & key & "': expected scalar array element"
        )
      items.add(readJsonScalarTok(p))
      if p.tok != tkComma:
        break
      discard getTok(p)
  eat(p, tkBracketRi)
  return ok(seqVal(items))

proc readJsonEntry(
    p: var JsonParser, seenLower: var Table[string, string]
): Result[FlatJsonEntry, string] {.
    raises: [IOError, OSError, JsonParsingError, ValueError]
.} =
  if p.tok != tkString:
    return err("Invalid JSON config: expected string key")
  let key = copyStr(p.a)
  let lowerKey = key.toLowerAscii()
  if seenLower.hasKey(lowerKey):
    let firstKey = seenLower.getOrDefault(lowerKey)
    if firstKey == key:
      return err("Duplicate configuration option: '" & key & "'")
    return err(
      "Duplicate configuration option (case-insensitive): '" & firstKey & "' and '" & key &
        "'"
    )
  seenLower[lowerKey] = key

  discard getTok(p)
  eat(p, tkColon)

  case p.tok
  of tkNull:
    discard getTok(p)
    return ok(FlatJsonEntry(key: key, kind: FlatJsonKind.fjkNull))
  of tkCurlyLe:
    skipJsonValue(p)
    return ok(FlatJsonEntry(key: key, kind: FlatJsonKind.fjkObject))
  of tkBracketLe:
    let arrVal = ?readJsonArrayVal(p, key)
    return ok(FlatJsonEntry(key: key, kind: FlatJsonKind.fjkValue, val: arrVal))
  of tkString, tkTrue, tkFalse, tkInt, tkFloat:
    let sc = readJsonScalarTok(p)
    return ok(FlatJsonEntry(key: key, kind: FlatJsonKind.fjkValue, val: scalarVal(sc)))
  else:
    return err("Invalid JSON config: unexpected token for '" & key & "'")

proc parseJsonFlatObject*(jsonStr: string): Result[seq[FlatJsonEntry], string] =
  ## Streams a top-level JSON object while preserving scalar kinds and raw digits.
  ## Rejects exact or case-insensitive duplicate keys and trailing tokens.
  var p: JsonParser
  try:
    p.open(newStringStream(jsonStr), "")
    defer:
      try:
        p.close()
      except CatchableError:
        discard

    discard getTok(p)
    if p.tok != tkCurlyLe:
      return err("config must be a JSON object")
    discard getTok(p)

    var entries: seq[FlatJsonEntry]
    var seenLower = initTable[string, string]()
    if p.tok != tkCurlyRi:
      while true:
        entries.add(?readJsonEntry(p, seenLower))
        if p.tok != tkComma:
          break
        discard getTok(p)

    eat(p, tkCurlyRi)
    if p.tok != tkEof:
      return err("Invalid JSON config: unexpected trailing data")
    return ok(entries)
  except CatchableError as e:
    return err("Invalid JSON config: " & e.msg)

func sortedUnknownKeysError*(keys: openArray[string], prefix: string): string =
  var sortedKeys = @keys
  sortedKeys.sort()
  return prefix & ": " & sortedKeys.join(", ")

{.pop.}
