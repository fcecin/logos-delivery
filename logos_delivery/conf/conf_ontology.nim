## Standalone, single-file configuration ontology and executable constitution.
##
## Declare structs once with `configType` / `{.opt(...).}` / `{.optGroup.}`.
## Declare precedence, rules (`secret`, `prepend`, `hidden`, `==>`, `-->`, `?>`),
## and surface membranes in a `configConstitution` block checked at compile time.

{.push raises: [].}

import
  std/
    [algorithm, macros, net, os, parsejson, parseutils, sets, streams, strutils, tables],
  results,
  toml_serialization,
  toml_serialization/lexer

export Result, Opt, ok, err, some, none

template opt*(
  desc: string, name = "", alias = "", abbr = "", tag = "", required = false
) {.pragma.}

template optGroup*(prefix = "") {.pragma.}

macro configType*(typeName, body: untyped): untyped =
  ## Concise object builder emitting standard `{.opt.}` and `{.optGroup.}` fields.
  var recList = newNimNode(nnkRecList)
  for stmt in body:
    if stmt.kind == nnkCommentStmt:
      continue
    if stmt.kind notin {nnkCommand, nnkCall} or stmt.len < 3:
      error("expected `opt`, `grp`, `pub`, or `priv` in configType", stmt)
    let kind = stmt[0].strVal
    var fDef = newEmptyNode()
    var optArgs: seq[NimNode]
    for i in 3 ..< stmt.len:
      if stmt[i].kind == nnkExprEqExpr and stmt[i][0].eqIdent("default"):
        fDef = stmt[i][1]
      else:
        optArgs.add(stmt[i])
    var nameNode =
      if kind == "priv":
        stmt[1]
      else:
        postfix(stmt[1], "*")
    case kind
    of "grp":
      if optArgs.len > 1:
        error("`grp` accepts at most one prefix string", stmt)
      let p =
        if optArgs.len == 1:
          newCall(ident("optGroup"), optArgs[0])
        else:
          ident("optGroup")
      nameNode = nnkPragmaExpr.newTree(nameNode, nnkPragma.newTree(p))
    of "opt":
      if optArgs.len == 0:
        error("`opt` requires a description string", stmt)
      var p = newCall(ident("opt"))
      for a in optArgs:
        p.add(a)
      nameNode = nnkPragmaExpr.newTree(nameNode, nnkPragma.newTree(p))
    of "priv", "pub":
      if optArgs.len > 0:
        error("`" & kind & "` does not accept option attributes", stmt)
    else:
      error("unknown configType directive: " & kind, stmt)
    recList.add(nnkIdentDefs.newTree(nameNode, stmt[2], fDef))
  return nnkTypeSection.newTree(
    nnkTypeDef.newTree(
      postfix(typeName, "*"),
      newEmptyNode(),
      nnkObjectTy.newTree(newEmptyNode(), newEmptyNode(), recList),
    )
  )

type
  ConfigurationError* = object of ValueError

  ConfigRung* {.pure.} = enum
    crDefault = "default"
    crMode = "mode"
    crPreset = "preset"
    crJson = "json"
    crToml = "toml"
    crEnv = "env"
    crCli = "cli"

  WireCodec* {.pure.} = enum
    wcCli = "cli"
    wcEnv = "env"
    wcToml = "toml"
    wcJson = "json"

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

  SourcedVal* = object
    source*: string
    rung*: ConfigRung
    val*: ConfigVal

  OptionMeta* = object
    name*, alias*, abbr*, parent*, typeName*, defaultValue*, desc*: string
    implies*, requires*: seq[string]
    isBool*, isRepeatable*, secret*, hidden*, required*: bool

  ConstitutionEdge = tuple[fromKey, toKey: string]

  SurfaceSpec* = object
    name*: string
    speaks*, admits*, requires*, forbids*: seq[string]
    defaults*: seq[(string, string)]

  ConstitutionSpec* = object
    precedence*, secrets*, prepends*, hiddens*: seq[string]
    implies*, requires*, gates*: seq[(string, string)]
    surfaces*: seq[SurfaceSpec]

  CompiledSurface* = object
    name*: string
    speaks*: set[WireCodec]
    metas*: seq[OptionMeta]
    requiredKeys*, forbiddenKeys*: seq[string]

  CompiledConstitution* = object
    precedence*: seq[ConfigRung]
    secretKeys*, prependKeys*, hiddenKeys*, gateParents*: seq[string]
    implies*, requires*: seq[ConstitutionEdge]
    surfaces*: seq[CompiledSurface]

  CliLoadKind* {.pure.} = enum
    Loaded
    ShowHelp
    ShowVersion

  CliValuesOutput* = object
    kind*: CliLoadKind
    text*: string
    values*: Table[string, SourcedVal]
    unknownEnv*: seq[string]

  CliLoadOutput*[T] = object
    kind*: CliLoadKind
    conf*: T
    text*: string
    unknownEnv*: seq[string]
    provenance*: Table[string, ConfigRung]

  FlagSets* = object
    knownFlags*, boolFlags*, repeatableFlags*, secretFlags*: HashSet[string]
    aliasToFlag*, abbrToFlag*: Table[string, string]

  FlatJsonKind* {.pure.} = enum
    fjkValue
    fjkNull
    fjkObject

  FlatJsonEntry* = tuple[key: string, kind: FlatJsonKind, val: ConfigVal]

  FlatTomlDoc = object
    entries: seq[tuple[key: string, isArray: bool, items: seq[ConfigScalar]]]

const MaxDurationSeconds = high(int64) div 1_000_000_000'i64

# --- Scalar & field parsing ---------------------------------------------------

func rawScalar(s: string): ConfigScalar =
  ConfigScalar(kind: ConfigScalarKind.csRaw, raw: s)

func strScalar(s: string): ConfigScalar =
  ConfigScalar(kind: ConfigScalarKind.csString, raw: s)

func boolScalar(b: bool): ConfigScalar =
  ConfigScalar(kind: ConfigScalarKind.csBool, raw: (if b: "true" else: "false"))

func intScalar(rawDigits: string): ConfigScalar =
  ConfigScalar(kind: ConfigScalarKind.csInt, raw: rawDigits)

func scalarVal(s: ConfigScalar): ConfigVal =
  ConfigVal(isSeq: false, items: @[s])

func seqVal(items: openArray[ConfigScalar]): ConfigVal =
  ConfigVal(isSeq: true, items: @items)

func parseBoolValue*(s: string): Result[bool, string] =
  ## Parses true/false, yes/no, y/n, on/off, 1/0 (case-insensitive).
  case s.strip().toLowerAscii()
  of "true", "yes", "y", "on", "1":
    ok(true)
  of "false", "no", "n", "off", "0":
    ok(false)
  else:
    err("invalid boolean value (expected true/false, yes/no, y/n, on/off, or 1/0)")

func parseSignedValue[T: SomeSignedInt](s: string): Result[T, string] =
  let t = s.strip()
  let digits =
    if t.len > 0 and t[0] == '-':
      t[1 .. ^1]
    else:
      t
  if digits.len == 0 or not digits.allCharsInSet({'0' .. '9'}):
    return err("invalid integer value")
  var v: BiggestInt
  try:
    if parseBiggestInt(t, v) != t.len or v < BiggestInt(low(T)) or
        v > BiggestInt(high(T)):
      return err("invalid integer value")
    return ok(T(v))
  except ValueError:
    return err("invalid integer value")

func parseUnsignedValue[T: SomeUnsignedInt](s: string): Result[T, string] =
  let t = s.strip()
  if t.len > 0 and t[0] == '-':
    return err("expected a non-negative integer")
  if t.len == 0 or not t.allCharsInSet({'0' .. '9'}):
    return err("invalid unsigned integer value")
  var v: BiggestUInt
  try:
    if parseBiggestUInt(t, v) != t.len:
      return err("invalid unsigned integer value")
  except ValueError:
    return err("invalid unsigned integer value")
  if v > BiggestUInt(high(T)):
    return err("integer exceeds max value of " & $high(T))
  return ok(T(v))

func parseUint16Value*(s: string): Result[uint16, string] =
  parseUnsignedValue[uint16](s)

func parseDurationSeconds*(s: ConfigScalar): Result[int64, string] =
  ## Parses a non-negative seconds value (`10` or `10s`) bounded against ns overflow.
  if s.kind notin
      {ConfigScalarKind.csRaw, ConfigScalarKind.csInt, ConfigScalarKind.csString}:
    return err("expected non-negative duration in seconds")
  var raw = s.raw.strip()
  if raw.len > 1 and raw[^1] in {'s', 'S'}:
    raw = raw[0 .. ^2]
  let secs = parseUnsignedValue[uint64](raw).valueOr:
    return err("invalid duration value: " & error)
  if secs > uint64(MaxDurationSeconds):
    return err("duration exceeds maximum supported seconds")
  return ok(int64(secs))

func parseEnumIgnoreCase[E: enum](s: string): Result[E, string] =
  let t = s.strip()
  var allowed: seq[string]
  for v in E:
    if cmpIgnoreCase($v, t) == 0:
      return ok(v)
    allowed.add($v)
  return err("invalid value (expected " & allowed.join(", ") & ")")

func expectStringScalar*(s: ConfigScalar): Result[string, string] =
  if s.kind in {ConfigScalarKind.csRaw, ConfigScalarKind.csString}:
    ok(s.raw)
  else:
    err("expected string")

func parseConfigScalar*(T: type string, s: ConfigScalar): Result[string, string] =
  expectStringScalar(s)

func parseConfigScalar*(T: type bool, s: ConfigScalar): Result[bool, string] =
  case s.kind
  of ConfigScalarKind.csBool:
    ok(s.raw == "true")
  of ConfigScalarKind.csRaw:
    parseBoolValue(s.raw)
  else:
    err("expected boolean")

func parseConfigScalar*[T: SomeSignedInt](
    _: typedesc[T], s: ConfigScalar
): Result[T, string] =
  if s.kind notin {ConfigScalarKind.csRaw, ConfigScalarKind.csInt}:
    err("expected integer")
  else:
    parseSignedValue[T](s.raw)

func parseConfigScalar*[T: SomeUnsignedInt](
    _: typedesc[T], s: ConfigScalar
): Result[T, string] =
  if s.kind notin {ConfigScalarKind.csRaw, ConfigScalarKind.csInt}:
    err("expected non-negative integer")
  else:
    parseUnsignedValue[T](s.raw)

func parseConfigScalar*[E: enum](_: typedesc[E], s: ConfigScalar): Result[E, string] =
  parseEnumIgnoreCase[E](?expectStringScalar(s))

func scrubSecretReason*(reason: string, val: ConfigVal, isSecret: bool): string =
  ## Strips raw secret inputs from a parser reason without touching the option key.
  if not isSecret:
    return reason
  var cleaned = reason
  for item in val.items:
    let trimmed = item.raw.strip()
    let noHexPrefix =
      if trimmed.len > 2 and trimmed[0] == '0' and trimmed[1] in {'x', 'X'}:
        trimmed[2 .. ^1]
      else:
        ""
    for cand in [item.raw, trimmed, noHexPrefix]:
      if cand.len == 0 or cand notin cleaned:
        continue
      if cand.len < 4:
        return "invalid value (<redacted>)"
      cleaned = cleaned.replace(cand, "<redacted>")
  return cleaned

proc parseOneScalar[U](tag: static string, s: ConfigScalar): Result[U, string] =
  mixin parseConfigScalar
  when tag.len > 0:
    mixin parseTaggedScalar
    return parseTaggedScalar(tag, U, s)
  else:
    return parseConfigScalar(U, s)

proc assignField*[T](
    dst: var T,
    key: string,
    val: ConfigVal,
    errPrefix = "Invalid value for",
    tag: static string = "",
    isSecret = false,
): Result[void, string] =
  ## Strictly parses and assigns a scalar, `Opt[U]`, or `seq[U]` field.
  template fail(reason: string): Result[void, string] =
    err(errPrefix & " '" & key & "': " & scrubSecretReason(reason, val, isSecret))

  when T is seq:
    type Elem = typeof(dst[0])
    if not val.isSeq:
      return fail("expected array")
    var parsed = newSeqOfCap[Elem](val.items.len)
    for item in val.items:
      let elem = parseOneScalar[Elem](tag, item).valueOr:
        return fail(error)
      parsed.add(elem)
    dst = parsed
  else:
    if val.isSeq or val.items.len != 1:
      return fail("expected scalar value")
    when T is Opt:
      type Inner = typeof(dst.get())
      let parsed = parseOneScalar[Inner](tag, val.items[0]).valueOr:
        return fail(error)
      dst = Opt.some(parsed)
    else:
      let parsed = parseOneScalar[T](tag, val.items[0]).valueOr:
        return fail(error)
      dst = parsed
  return ok()

# --- Pragma-driven schema reflection ------------------------------------------

func camelToKebab*(s: string): string =
  var res = newStringOfCap(s.len + 4)
  for i, ch in s:
    if ch in {'A' .. 'Z'}:
      if i > 0:
        res.add('-')
      res.add(ch.toLowerAscii())
    else:
      res.add(ch)
  return res

func defaultAlias(kebabName: string): string =
  var res = newStringOfCap(kebabName.len)
  var up = false
  for ch in kebabName:
    if ch == '-':
      up = true
    else:
      res.add(
        if up:
          ch.toUpperAscii()
        else:
          ch
      )
      up = false
  return res

func effectiveAlias*(m: OptionMeta): string =
  if m.alias.len > 0:
    m.alias
  else:
    defaultAlias(m.name)

func resolveOptionKey*(
    metas: openArray[OptionMeta], rawKey: string, allowAlias = true
): Opt[string] =
  let l = rawKey.toLowerAscii()
  for m in metas:
    if l == m.name or (
      allowAlias and (
        l == defaultAlias(m.name).toLowerAscii() or
        (m.alias.len > 0 and l == m.alias.toLowerAscii())
      )
    ):
      return Opt.some(m.name)
  return Opt.none(string)

func optionTypeName*[T](_: typedesc[T]): string =
  when T is Opt:
    "Opt[" & optionTypeName(typeof(default(T).get())) & "]"
  elif T is seq:
    "seq[" & optionTypeName(typeof(default(T)[0])) & "]"
  elif T is uint:
    "uint"
  elif T is int:
    "int"
  elif T is string:
    "string"
  elif T is bool:
    "bool"
  else:
    $T

func optionDefaultStr*[T](x: T): string =
  when T is Opt:
    if x.isSome():
      optionDefaultStr(x.get())
    else:
      ""
  elif T is seq:
    if x.len == 0:
      return "[]"
    var parts = newSeqOfCap[string](x.len)
    for item in x:
      when item is string:
        parts.add("\"" & item & "\"")
      else:
        parts.add($item)
    "[" & parts.join(", ") & "]"
  else:
    $x

template nextGroupPrefix(fval: untyped, outer: static string): string =
  const grp =
    when compiles(fval.getCustomPragmaVal(optGroup)):
      fval.getCustomPragmaVal(optGroup)
    else:
      ""
  if outer.len > 0 and grp.len > 0:
    outer & "-" & grp
  elif grp.len > 0:
    grp
  else:
    outer

func optNameFor(prefix, fieldName, explicitName: string): string =
  let base =
    if explicitName.len > 0:
      explicitName
    else:
      camelToKebab(fieldName)
  if prefix.len > 0:
    prefix & "-" & base
  else:
    base

func schemaMetas*[T](obj: T, prefix: static string = ""): seq[OptionMeta] =
  ## Derives `OptionMeta` rows directly from `{.opt.}` and `{.optGroup.}` pragmas.
  var metas: seq[OptionMeta]
  for fname, fval in fieldPairs(obj):
    when fval.hasCustomPragma(optGroup):
      const nextPfx = nextGroupPrefix(fval, prefix)
      metas.add(schemaMetas(fval, nextPfx))
    elif fval.hasCustomPragma(opt):
      const info = fval.getCustomPragmaVal(opt)
      metas.add(
        OptionMeta(
          name: optNameFor(prefix, fname, info.name),
          alias: info.alias,
          abbr: info.abbr,
          typeName: optionTypeName(typeof(fval)),
          defaultValue: optionDefaultStr(fval),
          desc: info.desc,
          isBool:
            (when typeof(fval) is bool or typeof(fval) is Opt[bool]: true else: false),
          isRepeatable: (when typeof(fval) is seq: true else: false),
          required: info.required,
        )
      )
  return metas

proc applySchemaOption*[T](
    obj: var T,
    canonicalKey: string,
    val: ConfigVal,
    displayKey = "",
    errPrefix = "Invalid value for",
    isSecret = false,
    prefix: static string = "",
): Result[bool, string] =
  let shown = if displayKey.len > 0: displayKey else: canonicalKey
  for fname, fval in fieldPairs(obj):
    when fval.hasCustomPragma(optGroup):
      const nextPfx = nextGroupPrefix(fval, prefix)
      if ?applySchemaOption(
        fval, canonicalKey, val, shown, errPrefix, isSecret, nextPfx
      ):
        return ok(true)
    elif fval.hasCustomPragma(opt):
      const info = fval.getCustomPragmaVal(opt)
      if canonicalKey == optNameFor(prefix, fname, info.name):
        ?assignField(fval, shown, val, errPrefix, tag = info.tag, isSecret = isSecret)
        return ok(true)
  return ok(false)

func diffOptionNames*[T](cur, def: T, prefix: static string = ""): HashSet[string] =
  var changed = initHashSet[string]()
  for fname, a, b in fieldPairs(cur, def):
    when a.hasCustomPragma(optGroup):
      const nextPfx = nextGroupPrefix(a, prefix)
      changed.incl(diffOptionNames(a, b, nextPfx))
    elif a.hasCustomPragma(opt):
      const info = a.getCustomPragmaVal(opt)
      if (when compiles(a != b): a != b else: $a != $b):
        changed.incl(optNameFor(prefix, fname, info.name))
  return changed

func formatRedacted*[T](
    obj: T, secretKeys: openArray[string], prefix: static string = ""
): string =
  ## Formats a config struct with non-empty secret fields masked as `<redacted>`.
  var parts: seq[string]
  for fname, fval in fieldPairs(obj):
    when fval.hasCustomPragma(optGroup):
      const nextPfx = nextGroupPrefix(fval, prefix)
      let inner = formatRedacted(fval, secretKeys, nextPfx)
      if inner.len > 0:
        parts.add(inner)
    elif fval.hasCustomPragma(opt):
      const info = fval.getCustomPragmaVal(opt)
      let optName = optNameFor(prefix, fname, info.name)
      let rendered = optionDefaultStr(fval)
      if optName in secretKeys and rendered.len > 0 and rendered != "[]":
        parts.add(optName & "=<redacted>")
      else:
        parts.add(optName & "=" & rendered)
  return parts.join(", ")

func readBoolOption*[T](
    obj: T, canonicalKey: string, prefix: static string = ""
): Opt[bool] =
  for fname, fval in fieldPairs(obj):
    when fval.hasCustomPragma(optGroup):
      const nextPfx = nextGroupPrefix(fval, prefix)
      let inner = readBoolOption(fval, canonicalKey, nextPfx)
      if inner.isSome():
        return inner
    elif fval.hasCustomPragma(opt):
      const info = fval.getCustomPragmaVal(opt)
      if canonicalKey == optNameFor(prefix, fname, info.name):
        when typeof(fval) is bool:
          return Opt.some(fval)
        elif typeof(fval) is Opt[bool]:
          return Opt.some(fval.get(false))
  return Opt.none(bool)

func setBoolOption*[T](
    obj: var T, canonicalKey: string, value: bool, prefix: static string = ""
): bool =
  for fname, fval in fieldPairs(obj):
    when fval.hasCustomPragma(optGroup):
      const nextPfx = nextGroupPrefix(fval, prefix)
      if setBoolOption(fval, canonicalKey, value, nextPfx):
        return true
    elif fval.hasCustomPragma(opt):
      const info = fval.getCustomPragmaVal(opt)
      if canonicalKey == optNameFor(prefix, fname, info.name):
        when typeof(fval) is bool:
          fval = value
          return true
        elif typeof(fval) is Opt[bool]:
          fval = Opt.some(value)
          return true
  return false

func assertSchemaUnique*(metas: openArray[OptionMeta]) =
  ## Compile-time check forbidding duplicate names, bad kebab-case, and alias collisions.
  var seenNames, seenAbbrs = initHashSet[string]()
  var seenLookup = initTable[string, string]()
  for m in metas:
    doAssert m.name.len > 0 and m.desc.len > 0,
      "option requires name and desc: " & m.name
    doAssert m.name.allCharsInSet({'a' .. 'z', '0' .. '9', '-'}),
      "must be kebab-case: " & m.name
    doAssert m.name notin ["help", "version"], "reserved option name: " & m.name
    doAssert m.name notin seenNames, "duplicate config option name: " & m.name
    seenNames.incl(m.name)
    for k in [m.name, defaultAlias(m.name).toLowerAscii(), m.alias.toLowerAscii()]:
      if k.len > 0:
        doAssert not seenLookup.hasKey(k) or seenLookup.getOrDefault(k) == m.name,
          "option key/alias '" & k & "' for '" & m.name & "' collides with '" &
            seenLookup.getOrDefault(k) & "'"
        seenLookup[k] = m.name
    if m.abbr.len > 0:
      doAssert m.abbr notin ["h", "v"] and m.abbr notin seenAbbrs and '=' notin m.abbr and
        ':' notin m.abbr and '-' notin m.abbr,
        "invalid or duplicate short option '-" & m.abbr & "' on '" & m.name & "'"
      seenAbbrs.incl(m.abbr)
  for m in metas:
    if m.parent.len > 0:
      doAssert m.parent != m.name and m.parent in seenNames,
        "invalid parent '" & m.parent & "' for '" & m.name & "'"

# --- Executable Config Constitution compiler & macro --------------------------

func matchesGlob(pattern, text: string): bool =
  if '*' notin pattern:
    return pattern == text
  let parts = pattern.split('*')
  var pos = 0
  if parts[0].len > 0:
    if not text.startsWith(parts[0]):
      return false
    pos = parts[0].len
  for i in 1 ..< parts.len - 1:
    if parts[i].len > 0:
      let idx = text.find(parts[i], pos)
      if idx < 0:
        return false
      pos = idx + parts[i].len
  let tail = parts[^1]
  return tail.len == 0 or (text.len - pos >= tail.len and text.endsWith(tail))

func expandTarget(
    raw: string,
    groupNames: Table[string, seq[string]],
    allNames: openArray[string],
    skipSelf = "",
): seq[string] =
  if groupNames.hasKey(raw):
    return groupNames.getOrDefault(raw)
  let pat =
    if '*' in raw:
      raw
    else:
      camelToKebab(raw)
  if '*' notin pat:
    doAssert pat in allNames, "constitution references unknown option: '" & pat & "'"
    return @[pat]
  var matched: seq[string]
  for name in allNames:
    if name != skipSelf and matchesGlob(pat, name):
      matched.add(name)
  doAssert matched.len > 0, "constitution glob matches zero options: '" & pat & "'"
  return matched

func assertAcyclic(edges: openArray[ConstitutionEdge], label: string) =
  var adj: Table[string, seq[string]]
  var state: Table[string, int] # 0 = unvisited, 1 = visiting, 2 = done
  for (u, v) in edges:
    adj.mgetOrPut(u, @[]).add(v)
  proc dfs(u: string) =
    state[u] = 1
    for v in adj.getOrDefault(u):
      doAssert state.getOrDefault(v) != 1,
        "constitution " & label & " cycle at '" & v & "'"
      if state.getOrDefault(v) == 0:
        dfs(v)
    state[u] = 2

  for u in adj.keys():
    if state.getOrDefault(u) == 0:
      dfs(u)

func parseEnumLit[E: enum](s, kindLabel: string): E =
  for v in E:
    if $v == s:
      return v
  raiseAssert("unknown " & kindLabel & ": '" & s & "'")

func collectGroups(
    groups: openArray[(string, seq[OptionMeta])]
): tuple[
  allMetas: seq[OptionMeta],
  allNames: seq[string],
  byName: Table[string, OptionMeta],
  groupNames: Table[string, seq[string]],
] =
  var
    allMetas: seq[OptionMeta]
    allNames: seq[string]
    byName: Table[string, OptionMeta]
    groupNames: Table[string, seq[string]]
  for (gName, metas) in groups:
    var names: seq[string]
    for m in metas:
      doAssert not byName.hasKey(m.name),
        "duplicate option across constitution groups: '" & m.name & "'"
      byName[m.name] = m
      allMetas.add(m)
      allNames.add(m.name)
      names.add(m.name)
    groupNames[gName] = names
  assertSchemaUnique(allMetas)
  return (allMetas, allNames, byName, groupNames)

func compileSurface(
    sSpec: SurfaceSpec,
    enriched: Table[string, OptionMeta],
    groupNames: Table[string, seq[string]],
    allNames: openArray[string],
): CompiledSurface =
  var codecs: set[WireCodec]
  for cName in sSpec.speaks:
    codecs.incl(parseEnumLit[WireCodec](cName, "wire codec"))
  var admittedOrder, forbiddenKeys, requiredKeys: seq[string]
  var admittedSet, forbiddenSet = initHashSet[string]()
  for target in sSpec.admits:
    for k in expandTarget(target, groupNames, allNames):
      if k notin admittedSet:
        admittedSet.incl(k)
        admittedOrder.add(k)
  for target in sSpec.forbids:
    for k in expandTarget(target, groupNames, allNames):
      doAssert k notin admittedSet,
        "surface '" & sSpec.name & "' admits and forbids '" & k & "'"
      if k notin forbiddenSet:
        forbiddenSet.incl(k)
        forbiddenKeys.add(k)
  for target in sSpec.requires:
    for k in expandTarget(target, groupNames, allNames):
      doAssert k in admittedSet and k notin forbiddenSet,
        "surface '" & sSpec.name & "' requires non-admitted/forbidden '" & k & "'"
      if k notin requiredKeys:
        requiredKeys.add(k)
  var defaultsMap: Table[string, string]
  for (k, v) in sSpec.defaults:
    doAssert k in admittedSet,
      "surface '" & sSpec.name & "' sets default on non-admitted '" & k & "'"
    defaultsMap[k] = v

  var sMetas = newSeqOfCap[OptionMeta](admittedOrder.len)
  for k in admittedOrder:
    var em = enriched.getOrDefault(k)
    if defaultsMap.hasKey(k):
      em.defaultValue = defaultsMap.getOrDefault(k)
    if em.parent.len > 0:
      doAssert em.parent in admittedSet,
        "surface '" & sSpec.name & "' admits '" & em.name & "' without gate parent '" &
          em.parent & "'"
    for target in em.implies:
      doAssert target in admittedSet,
        "surface '" & sSpec.name & "' admits '" & em.name & "' without implied target '" &
          target & "'"
    for target in em.requires:
      doAssert target in admittedSet,
        "surface '" & sSpec.name & "' admits '" & em.name & "' without required target '" &
          target & "'"
    sMetas.add(em)
  assertSchemaUnique(sMetas)
  return CompiledSurface(
    name: sSpec.name,
    speaks: codecs,
    metas: sMetas,
    requiredKeys: requiredKeys,
    forbiddenKeys: forbiddenKeys,
  )

func compileConstitution*(
    spec: ConstitutionSpec, groups: openArray[(string, seq[OptionMeta])]
): CompiledConstitution =
  ## Compiles and checks a `ConstitutionSpec` against real domain schemas at CTFE.
  let (allMetas, allNames, byName, groupNames) = collectGroups(groups)
  doAssert spec.precedence.len > 0, "constitution must declare precedence"
  var precedence: seq[ConfigRung]
  var seenRungs: set[ConfigRung]
  for rStr in spec.precedence:
    let rung = parseEnumLit[ConfigRung](rStr, "precedence rung")
    doAssert rung notin seenRungs, "duplicate precedence rung: '" & rStr & "'"
    seenRungs.incl(rung)
    precedence.add(rung)

  template expandSet(pats: seq[string], requireSeq = false): seq[string] =
    var dst: seq[string]
    for p in pats:
      for k in expandTarget(p, groupNames, allNames):
        if requireSeq:
          doAssert byName.getOrDefault(k).isRepeatable,
            "prepend requires seq: '" & k & "'"
        if k notin dst:
          dst.add(k)
    dst

  let
    secretKeys = expandSet(spec.secrets)
    prependKeys = expandSet(spec.prepends, requireSeq = true)
    hiddenKeys = expandSet(spec.hiddens)

  var impliesEdges, requiresEdges, gateEdges: seq[ConstitutionEdge]
  var impliesMap, requiresMap: Table[string, seq[string]]
  var gateParentMap: Table[string, string]
  var gateParents: seq[string]
  for (l, r) in spec.implies:
    for f in expandTarget(l, groupNames, allNames):
      doAssert byName.getOrDefault(f).isBool, "implies source must be bool: '" & f & "'"
      for t in expandTarget(r, groupNames, allNames):
        doAssert byName.getOrDefault(t).isBool,
          "implies target must be bool: '" & t & "'"
        doAssert f != t, "implies cannot self-target: '" & f & "'"
        impliesEdges.add((f, t))
        if t notin impliesMap.getOrDefault(f):
          impliesMap.mgetOrPut(f, @[]).add(t)
  for (l, r) in spec.requires:
    for f in expandTarget(l, groupNames, allNames):
      for t in expandTarget(r, groupNames, allNames):
        doAssert byName.getOrDefault(t).isBool,
          "requires target must be bool: '" & t & "'"
        doAssert f != t, "requires cannot self-target: '" & f & "'"
        requiresEdges.add((f, t))
        if t notin requiresMap.getOrDefault(f):
          requiresMap.mgetOrPut(f, @[]).add(t)
  for (pPat, cPat) in spec.gates:
    for parent in expandTarget(pPat, groupNames, allNames):
      doAssert byName.getOrDefault(parent).isBool,
        "gate parent must be bool: '" & parent & "'"
      if parent notin gateParents:
        gateParents.add(parent)
      for child in expandTarget(cPat, groupNames, allNames, skipSelf = parent):
        doAssert child != parent and not requiresMap.hasKey(child) and
          not gateParentMap.hasKey(child),
          "invalid/conflicting gate rule for '" & child & "'"
        gateParentMap[child] = parent
        gateEdges.add((child, parent))

  assertAcyclic(impliesEdges, "implies (==>)")
  assertAcyclic(requiresEdges, "requires (-->)")
  assertAcyclic(gateEdges, "gates (?>)")
  assertAcyclic(impliesEdges & requiresEdges & gateEdges, "combined rules")

  var enriched: Table[string, OptionMeta]
  for m in allMetas:
    var em = m
    em.secret = m.name in secretKeys
    em.hidden = m.name in hiddenKeys
    em.parent = gateParentMap.getOrDefault(m.name)
    em.implies = impliesMap.getOrDefault(m.name)
    em.requires = requiresMap.getOrDefault(m.name)
    enriched[em.name] = em

  var compiledSurfaces: seq[CompiledSurface]
  var seenSurfaces = initHashSet[string]()
  for sSpec in spec.surfaces:
    doAssert sSpec.name notin seenSurfaces, "duplicate surface: " & sSpec.name
    seenSurfaces.incl(sSpec.name)
    compiledSurfaces.add(compileSurface(sSpec, enriched, groupNames, allNames))

  return CompiledConstitution(
    precedence: precedence,
    secretKeys: secretKeys,
    prependKeys: prependKeys,
    hiddenKeys: hiddenKeys,
    gateParents: gateParents,
    implies: impliesEdges,
    requires: requiresEdges,
    surfaces: compiledSurfaces,
  )

func surface*(c: CompiledConstitution, name: string): CompiledSurface =
  for s in c.surfaces:
    if s.name == name:
      return s
  raiseAssert("unknown constitution surface: " & name)

func prependWith*[T](
    c: static CompiledConstitution,
    key: static string,
    userItems, presetItems: openArray[T],
): seq[T] =
  ## Prepends user list items before preset items as declared by `prepend { ... }`.
  static:
    doAssert key in c.prependKeys, "option not declared in constitution prepend: " & key
  var res = newSeqOfCap[T](userItems.len + presetItems.len)
  res.add(userItems)
  res.add(presetItems)
  return res

func applyImplies*[T](c: static CompiledConstitution, obj: var T) =
  ## Executes declared `src ==> dst` implications to fixpoint across bool switches.
  for _ in 0 ..< c.implies.len:
    var changed = false
    for (srcKey, dstKey) in c.implies:
      if readBoolOption(obj, srcKey).get(false) and
          not readBoolOption(obj, dstKey).get(false):
        if setBoolOption(obj, dstKey, true):
          changed = true
    if not changed:
      break

func normalizeEnvPrefix(prefix: string): string =
  prefix.strip().toUpperAscii().multiReplace(("-", "_"), (" ", "_")) & "_"

func formatPrecedence*(
    c: CompiledConstitution,
    codecs: set[WireCodec],
    envPrefixes: openArray[string],
    includePreset = false,
    includeMode = false,
): string =
  ## Renders a human-readable precedence banner directly from `c.precedence`.
  var parts: seq[string]
  for rung in c.precedence:
    case rung
    of ConfigRung.crCli:
      if WireCodec.wcCli in codecs:
        parts.add("CLI flags")
    of ConfigRung.crEnv:
      if WireCodec.wcEnv in codecs:
        for i in countdown(envPrefixes.len - 1, 0):
          parts.add(normalizeEnvPrefix(envPrefixes[i]) & "* env vars")
    of ConfigRung.crToml:
      if WireCodec.wcToml in codecs:
        parts.add("--config-file TOML")
    of ConfigRung.crJson:
      if WireCodec.wcJson in codecs:
        parts.add("JSON")
    of ConfigRung.crPreset:
      if includePreset:
        parts.add("preset")
    of ConfigRung.crMode:
      if includeMode:
        parts.add("mode")
    of ConfigRung.crDefault:
      parts.add("defaults")
  return parts.join(" > ")

proc extractItems(n: NimNode): seq[string] {.compileTime.} =
  case n.kind
  of nnkIdent:
    @[n.strVal]
  of nnkStrLit, nnkRStrLit:
    @[n.strVal]
  of nnkCurly:
    var res: seq[string]
    for ch in n:
      res.add(extractItems(ch))
    res
  else:
    error("expected identifier, glob string, or `{...}` set", n)

proc extractPrecedence(n: NimNode): seq[string] {.compileTime.} =
  if n.kind == nnkInfix and n[0].eqIdent(">"):
    return extractPrecedence(n[1]) & extractPrecedence(n[2])
  if n.kind == nnkIdent:
    return @[n.strVal]
  error("expected `rung1 > rung2 > ...` precedence chain", n)

proc extractDefaultLit(n: NimNode): string {.compileTime.} =
  case n.kind
  of nnkIntLit .. nnkInt64Lit:
    $n.intVal
  of nnkUIntLit .. nnkUInt64Lit:
    $cast[uint64](n.intVal)
  of nnkPrefix:
    if n.len == 2 and n[0].eqIdent("-") and n[1].kind in {nnkIntLit .. nnkInt64Lit}:
      "-" & $n[1].intVal
    else:
      error("expected scalar literal in `defaults`", n)
  of nnkStrLit, nnkRStrLit:
    n.strVal
  of nnkIdent:
    if n.strVal in ["true", "false"]:
      n.strVal
    else:
      error("expected scalar or bool literal in `defaults`", n)
  else:
    error("expected scalar literal in `defaults`", n)

macro configConstitution*(header, body: untyped): untyped =
  ## Declares and compile-time checks a `CompiledConstitution` constant.
  header.expectKind(nnkCall)
  var spec: ConstitutionSpec
  var hasPrecedence = false
  for stmt in body:
    if stmt.kind == nnkCommentStmt:
      continue
    if stmt.kind in {nnkCommand, nnkCall} and stmt[0].eqIdent("precedence"):
      if hasPrecedence or stmt.len != 2:
        error("expected single `precedence r1 > r2 > ...` clause", stmt)
      hasPrecedence = true
      spec.precedence = extractPrecedence(stmt[1])
    elif stmt.kind == nnkCall and stmt[0].eqIdent("rules"):
      if stmt.len != 2 or stmt[1].kind != nnkStmtList:
        error("expected `rules:` block", stmt)
      for rule in stmt[1]:
        if rule.kind == nnkCommentStmt:
          continue
        if rule.kind in {nnkCommand, nnkCall} and rule.len >= 2:
          var items: seq[string]
          for i in 1 ..< rule.len:
            items.add(extractItems(rule[i]))
          case rule[0].strVal
          of "secret":
            spec.secrets.add(items)
          of "prepend":
            spec.prepends.add(items)
          of "hidden":
            spec.hiddens.add(items)
          else:
            error("unknown rule in `rules:`", rule)
        elif rule.kind == nnkInfix and rule[0].strVal in ["==>", "-->", "?>"]:
          for l in extractItems(rule[1]):
            for r in extractItems(rule[2]):
              case rule[0].strVal
              of "==>":
                spec.implies.add((l, r))
              of "-->":
                spec.requires.add((l, r))
              else:
                spec.gates.add((l, r))
        else:
          error("unknown rule in `rules:`", rule)
    elif stmt.kind == nnkCall and stmt[0].eqIdent("surfaces"):
      if stmt.len != 2 or stmt[1].kind != nnkStmtList:
        error("expected `surfaces:` block", stmt)
      for sNode in stmt[1]:
        if sNode.kind == nnkCommentStmt:
          continue
        if sNode.kind != nnkCall or sNode.len != 2 or sNode[0].kind != nnkIdent or
            sNode[1].kind != nnkStmtList:
          error("expected `SurfaceName:` block inside `surfaces:`", sNode)
        var sSpec = SurfaceSpec(name: sNode[0].strVal)
        for dir in sNode[1]:
          if dir.kind == nnkCommentStmt:
            continue
          if dir.kind notin {nnkCommand, nnkCall} or dir.len < 2:
            error("malformed directive in surface '" & sSpec.name & "'", dir)
          let dName = dir[0].strVal
          if dName == "defaults":
            for i in 1 ..< dir.len:
              let pair = dir[i]
              if pair.kind notin {nnkExprEqExpr, nnkAsgn} or pair[0].kind != nnkIdent:
                error("expected `option = literal` in `defaults`", pair)
              sSpec.defaults.add(
                (camelToKebab(pair[0].strVal), extractDefaultLit(pair[1]))
              )
          else:
            var items: seq[string]
            for i in 1 ..< dir.len:
              items.add(extractItems(dir[i]))
            case dName
            of "speaks":
              sSpec.speaks.add(items)
            of "admits":
              sSpec.admits.add(items)
            of "requires":
              sSpec.requires.add(items)
            of "forbids":
              sSpec.forbids.add(items)
            else:
              error("unknown surface directive: " & dName, dir)
        spec.surfaces.add(sSpec)
    else:
      error("unknown section in configConstitution", stmt)

  let groupsBracket = newNimNode(nnkBracket)
  for i in 1 ..< header.len:
    groupsBracket.add(
      nnkTupleConstr.newTree(
        newStrLitNode(header[i].strVal),
        newCall(ident("schemaMetas"), newCall(header[i])),
      )
    )
  return nnkConstSection.newTree(
    nnkConstDef.newTree(
      nnkPostfix.newTree(ident("*"), header[0]),
      newEmptyNode(),
      newCall(ident("compileConstitution"), newLit(spec), groupsBracket),
    )
  )

# --- Strict flat JSON streaming parser (also powers JSON-array env vars) ------

func copyStr(s: string): string =
  ## Allocates a non-shallow copy for `--mm:refc`, where `parsejson` shares `p.a`.
  var res = newStringOfCap(s.len)
  res.add(s)
  return res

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

proc readJsonScalarTok(
    p: var JsonParser
): ConfigScalar {.raises: [IOError, OSError, JsonParsingError, ValueError].} =
  let sc =
    case p.tok
    of tkString:
      strScalar(copyStr(p.a))
    of tkTrue:
      boolScalar(true)
    of tkFalse:
      boolScalar(false)
    of tkInt:
      intScalar(copyStr(p.a))
    of tkFloat:
      ConfigScalar(kind: ConfigScalarKind.csFloat, raw: copyStr(p.a))
    else:
      raiseParseErr(p, "scalar JSON value")
  discard getTok(p)
  return sc

proc readJsonScalarArray(
    p: var JsonParser, errLabel: string
): Result[ConfigVal, string] {.
    raises: [IOError, OSError, JsonParsingError, ValueError]
.} =
  discard getTok(p)
  var items: seq[ConfigScalar]
  if p.tok != tkBracketRi:
    while true:
      if p.tok notin {tkString, tkTrue, tkFalse, tkInt, tkFloat}:
        return err(errLabel & ": expected scalar array element")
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
  let lk = key.toLowerAscii()
  if seenLower.hasKey(lk):
    let firstKey = seenLower.getOrDefault(lk)
    if firstKey == key:
      return err("Duplicate configuration option: '" & key & "'")
    return err(
      "Duplicate configuration option (case-insensitive): '" & firstKey & "' and '" & key &
        "'"
    )
  seenLower[lk] = key
  discard getTok(p)
  eat(p, tkColon)
  case p.tok
  of tkNull:
    discard getTok(p)
    return ok((key, FlatJsonKind.fjkNull, ConfigVal()))
  of tkCurlyLe:
    skipJsonValue(p)
    return ok((key, FlatJsonKind.fjkObject, ConfigVal()))
  of tkBracketLe:
    let arr = ?readJsonScalarArray(p, "Failed to parse config field '" & key & "'")
    return ok((key, FlatJsonKind.fjkValue, arr))
  of tkString, tkTrue, tkFalse, tkInt, tkFloat:
    return ok((key, FlatJsonKind.fjkValue, scalarVal(readJsonScalarTok(p))))
  else:
    return err("Invalid JSON config: unexpected token for '" & key & "'")

proc parseJsonFlatObject*(jsonStr: string): Result[seq[FlatJsonEntry], string] =
  ## Streams a top-level JSON object while preserving scalar kinds and raw digits.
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

# --- Help formatting & shared wire codecs (CLI / Env / TOML) ------------------

func formatSchemaHelp(header, footer: string, metas: openArray[OptionMeta]): string =
  var lines = @[
    header, "", "Boolean flags take true when bare; pass --<flag>=false to disable.",
    "", "Options:",
  ]
  for m in metas:
    if m.hidden:
      continue
    var line =
      if m.abbr.len > 0:
        "  -" & m.abbr & ", --" & m.name
      else:
        "  --" & m.name
    line.add(
      if line.len < 36:
        repeat(' ', 36 - line.len)
      else:
        "  "
    )
    line.add(m.desc)
    var tags: seq[string]
    if m.required:
      tags.add("required")
    for imp in m.implies:
      tags.add("implies --" & imp)
    if m.requires.len > 0:
      for req in m.requires:
        tags.add("requires --" & req)
    elif m.parent.len > 0 and m.implies.len == 0:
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

func sortedUnknownKeysError*(keys: openArray[string], prefix: string): string =
  var sortedKeys = @keys
  sortedKeys.sort()
  return prefix & ": " & sortedKeys.join(", ")

func buildFlagSets*(metas: openArray[OptionMeta]): FlagSets =
  var sets = FlagSets(
    knownFlags: initHashSet[string](),
    boolFlags: initHashSet[string](),
    repeatableFlags: initHashSet[string](),
    secretFlags: initHashSet[string](),
    aliasToFlag: initTable[string, string](),
    abbrToFlag: initTable[string, string](),
  )
  for m in metas:
    sets.knownFlags.incl(m.name)
    if m.isBool:
      sets.boolFlags.incl(m.name)
    if m.isRepeatable:
      sets.repeatableFlags.incl(m.name)
    if m.secret:
      sets.secretFlags.incl(m.name)
    if m.abbr.len > 0:
      sets.abbrToFlag[m.abbr] = m.name
    for a in [defaultAlias(m.name).toLowerAscii(), m.alias.toLowerAscii()]:
      if a.len > 0 and a != m.name:
        sets.aliasToFlag[a] = m.name
  return sets

func safeOptionPrefix(arg: string): string =
  for idx, ch in arg:
    if ch in {'=', ':'}:
      return arg[0 ..< idx]
  return arg

func redactUnknownOption(prefix, rawKey: string, sets: FlagSets): string =
  let norm =
    rawKey.strip(leading = true, trailing = false, chars = {'-'}).toLowerAscii()
  for sFlag in sets.secretFlags:
    if norm.startsWith(sFlag) and norm.len > sFlag.len:
      return prefix & sFlag & "<redacted>"
  return prefix & safeOptionPrefix(rawKey)

func recordCliVal(
    values: var Table[string, SourcedVal], key, val: string, sets: FlagSets
) =
  let src = "--" & key
  if key in sets.repeatableFlags and values.hasKey(key):
    values.mgetOrPut(key, SourcedVal()).val.items.add(rawScalar(val))
  else:
    let cv =
      if key in sets.repeatableFlags:
        seqVal(@[rawScalar(val)])
      else:
        scalarVal(rawScalar(val))
    values[key] = SourcedVal(source: src, rung: ConfigRung.crCli, val: cv)

func parseCliArgs(
    args: openArray[string], sets: FlagSets, allowVersion: bool
): Result[tuple[kind: CliLoadKind, values: Table[string, SourcedVal]], string] =
  var values: Table[string, SourcedVal]
  var i = 0
  while i < args.len:
    let arg = args[i]
    if arg in ["-h", "--help"]:
      return ok((CliLoadKind.ShowHelp, values))
    if allowVersion and arg in ["-v", "--version"]:
      return ok((CliLoadKind.ShowVersion, values))
    if not arg.startsWith("-") or arg in ["-", "--"]:
      return err(
        if arg.startsWith("-"):
          "Unknown or unexpected option: " & safeOptionPrefix(arg)
        else:
          "Unexpected positional argument"
      )
    let isLong = arg.startsWith("--")
    let body =
      if isLong:
        arg[2 .. ^1]
      else:
        arg[1 .. ^1]
    var sepIdx = -1
    for idx, ch in body:
      if ch in {'=', ':'}:
        sepIdx = idx
        break
    let rawKey =
      if sepIdx >= 0:
        body[0 ..< sepIdx]
      else:
        body
    let key =
      if isLong:
        let lk = rawKey.toLowerAscii()
        if lk in sets.knownFlags:
          lk
        elif sets.abbrToFlag.hasKey(rawKey):
          sets.abbrToFlag.getOrDefault(rawKey)
        elif sets.abbrToFlag.hasKey(lk):
          sets.abbrToFlag.getOrDefault(lk)
        else:
          if lk.startsWith("no-") and lk[3 .. ^1] in sets.boolFlags:
            return err("Unknown option: --" & lk & " (use --" & lk[3 .. ^1] & "=false)")
          return err("Unknown option: " & redactUnknownOption("--", lk, sets))
      else:
        if not sets.abbrToFlag.hasKey(rawKey):
          return err(
            "Unknown or unexpected option: " & redactUnknownOption("-", rawKey, sets)
          )
        sets.abbrToFlag.getOrDefault(rawKey)
    if sepIdx >= 0:
      values.recordCliVal(key, body[sepIdx + 1 .. ^1], sets)
      i.inc()
    elif key in sets.boolFlags:
      if i + 1 < args.len and not args[i + 1].startsWith("-"):
        let boolRes = parseBoolValue(args[i + 1])
        if boolRes.isErr():
          return err("Invalid boolean value for --" & key & ": " & boolRes.error())
        values.recordCliVal(key, args[i + 1], sets)
        i.inc(2)
      else:
        values.recordCliVal(key, "true", sets)
        i.inc()
    else:
      let nextIsFlag =
        i + 1 < args.len and (
          args[i + 1].startsWith("--") or (
            args[i + 1].len >= 2 and args[i + 1][0] == '-' and
            args[i + 1][1] notin {'0' .. '9'}
          )
        )
      if i + 1 >= args.len or nextIsFlag:
        return err("Option requires a value: --" & key)
      values.recordCliVal(key, args[i + 1], sets)
      i.inc(2)
  return ok((CliLoadKind.Loaded, values))

func isBracketedIpv6(s: string): bool =
  if s.len < 4 or s[0] != '[' or s[^1] != ']':
    return false
  try:
    return parseIpAddress(s[1 .. ^2]).family == IpAddressFamily.IPv6
  except ValueError:
    return false

func startsWithBracketedIpv6Token(trimmed: string): bool =
  let parts = trimmed.splitWhitespace()
  if parts.len == 0:
    return false
  let tok = parts[0]
  let closeIdx = tok.find(']')
  return
    isBracketedIpv6(tok) or (
      tok.len >= 6 and tok[0] == '[' and closeIdx > 1 and closeIdx + 1 < tok.len and
      tok[closeIdx + 1] == ':' and isBracketedIpv6(tok[0 .. closeIdx])
    )

proc parseEnvSeq(raw: string): Result[ConfigVal, string] =
  ## Parses JSON arrays (keeping scalar kinds and large uint64) or whitespace lists.
  let trimmed = raw.strip()
  if trimmed.len == 0:
    return ok(seqVal(@[]))
  if trimmed.len >= 2 and trimmed[0] == '[' and trimmed[^1] == ']' and
      not startsWithBracketedIpv6Token(trimmed):
    var p: JsonParser
    try:
      p.open(newStringStream(trimmed), "")
      defer:
        try:
          p.close()
        except CatchableError:
          discard
      discard getTok(p)
      if p.tok != tkBracketLe:
        return err("expected a JSON array")
      let arr = ?readJsonScalarArray(p, "invalid JSON array in environment variable")
      if p.tok != tkEof:
        return err("invalid JSON array in environment variable")
      return ok(arr)
    except CatchableError:
      return err("invalid JSON array in environment variable")
  var res: seq[ConfigScalar]
  for tok in trimmed.splitWhitespace():
    res.add(rawScalar(tok))
  return ok(seqVal(res))

proc readEnvVars(
    prefix: string, sets: FlagSets
): Result[tuple[values: Table[string, SourcedVal], unknownEnv: seq[string]], string] =
  let envPrefix = normalizeEnvPrefix(prefix)
  var values: Table[string, SourcedVal]
  var knownEnvKeys = initHashSet[string]()
  for flag in sets.knownFlags:
    let envKey = envPrefix & flag.toUpperAscii().replace("-", "_")
    knownEnvKeys.incl(envKey)
    if not existsEnv(envKey):
      continue
    let envVal = getEnv(envKey)
    let val =
      if flag in sets.repeatableFlags:
        parseEnvSeq(envVal).valueOr:
          return err("invalid environment variable " & envKey & ": " & error)
      else:
        scalarVal(rawScalar(envVal))
    values[flag] = SourcedVal(source: envKey, rung: ConfigRung.crEnv, val: val)

  var unknownEnv: seq[string]
  try:
    for rawKey, _ in envPairs():
      let nk =
        when defined(windows):
          rawKey.toUpperAscii()
        else:
          rawKey
      if not nk.startsWith(envPrefix) or nk in knownEnvKeys:
        continue
      # Skip Kubernetes service discovery env vars (`*_SERVICE_HOST`, `*_PORT*`).
      if nk.endsWith("_SERVICE_HOST") or nk.endsWith("_SERVICE_PORT") or
          "_SERVICE_PORT_" in nk or nk == envPrefix & "PORT" or
          nk.startsWith(envPrefix & "PORT_"):
        continue
      unknownEnv.add(rawKey)
  except CatchableError:
    discard
  unknownEnv.sort()
  return ok((values, unknownEnv))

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
    const NoFloatMsg = "expected integer (TOML floats and dates are not supported)"
    if r.lex.nonws(skipNoLf) in {'i', 'I', 'n', 'N'}:
      r.raiseUnexpectedValue(NoFloatMsg)
    var rawDigits: string
    let (sign, base) =
      try:
        r.parseNumber(rawDigits)
      except TomlError as e:
        if r.lex.nonws(skipNoLf) in {'i', 'I', 'n', 'N'}:
          r.raiseUnexpectedValue(NoFloatMsg)
        raise e
    if base == NumberBase.base10 and
        r.lex.nonws(skipNoLf) in {'.', 'e', 'E', '-', ':', 'T', 't'}:
      r.raiseUnexpectedValue(NoFloatMsg)
    if base == NumberBase.base10:
      return intScalar(
        if sign == Sign.Neg:
          "-" & rawDigits
        else:
          rawDigits
      )
    let (radix, label) =
      case base
      of NumberBase.base16:
        (16'u64, "hexadecimal")
      of NumberBase.base8:
        (8'u64, "octal")
      else:
        (2'u64, "binary")
    if sign == Sign.Neg:
      r.raiseUnexpectedValue("negative " & label & " integer is not valid TOML")
    let v = parseBaseUInt64(rawDigits, radix).valueOr:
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
    if r.tokKind() == TomlTokKind.Array:
      var items: seq[ConfigScalar]
      r.readTomlArray(items)
      doc.entries.add((key, true, items))
    else:
      doc.entries.add((key, false, @[r.readTomlScalar()]))
    if r.lex.nonws(skipNoLf) notin {LF, EOF}:
      r.raiseUnexpectedValue("expected newline after TOML value")
  if r.lex.nonws(skipLf) != EOF:
    r.raiseUnexpectedValue("nested TOML tables are not supported")

proc readTomlFile*(
    path: string, sets: FlagSets, ignoreUnknown = false
): Result[Table[string, SourcedVal], string] =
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
  for (rawKey, isArr, items) in doc.entries:
    let lk = rawKey.toLowerAscii()
    let canonical =
      if lk in sets.knownFlags:
        lk
      elif sets.aliasToFlag.hasKey(lk):
        sets.aliasToFlag.getOrDefault(lk)
      elif ignoreUnknown:
        continue
      else:
        return err("Unknown option in TOML config file: '" & rawKey & "'")
    if canonical == "config-file":
      return err("config-file cannot be set inside a TOML config file")
    if values.hasKey(canonical):
      return err("Duplicate option in TOML config file: '" & rawKey & "'")
    if isArr != (canonical in sets.repeatableFlags):
      return err(
        "invalid TOML value for '" & rawKey & "': expected " &
          (if isArr: "scalar TOML value" else: "TOML array")
      )
    values[canonical] = SourcedVal(
      source: path & " (" & rawKey & ")",
      rung: ConfigRung.crToml,
      val: ConfigVal(isSeq: isArr, items: items),
    )
  return ok(values)

proc loadCliValues*(
    metas: openArray[OptionMeta],
    progName, version: string,
    envPrefixes: openArray[string],
    args: openArray[string] = commandLineParams(),
    readEnv = true,
    supportToml = false,
    ignoreUnknownToml = false,
    precedenceText = "",
    precedence: openArray[ConfigRung] = @[],
): Result[CliValuesOutput, string] =
  ## Shared CLI, OS env, and optional TOML loader for config frontends.
  let sets = buildFlagSets(metas)
  let rawCli = ?parseCliArgs(args, sets, allowVersion = version.len > 0)
  case rawCli.kind
  of CliLoadKind.ShowHelp:
    let precLine =
      if precedenceText.len > 0:
        precedenceText
      else:
        var chain = @["CLI flags"]
        for i in countdown(envPrefixes.len - 1, 0):
          chain.add(normalizeEnvPrefix(envPrefixes[i]) & "* env vars")
        if supportToml:
          chain.add("--config-file TOML")
        chain.add("defaults")
        chain.join(" > ")
    var header =
      "Usage: " & progName & " [OPTIONS]\n\nPrecedence: " & precLine & ".\nFlags:\n" &
      "  -h, --help                        Show this help message and exit."
    if version.len > 0:
      header.add(
        "\n  -v, --version                     Show version information and exit."
      )
    let footer =
      if envPrefixes.len > 0:
        "Environment variables use " & normalizeEnvPrefix(envPrefixes[^1]) &
          "<OPTION_UPPER_SNAKE> (repeatable options accept JSON arrays or whitespace-separated values)."
      else:
        ""
    return ok(
      CliValuesOutput(
        kind: CliLoadKind.ShowHelp, text: formatSchemaHelp(header, footer, metas)
      )
    )
  of CliLoadKind.ShowVersion:
    return ok(CliValuesOutput(kind: CliLoadKind.ShowVersion, text: version))
  of CliLoadKind.Loaded:
    discard

  var envLayers = newSeqOfCap[Table[string, SourcedVal]](envPrefixes.len)
  var unknownEnv: seq[string]
  if readEnv:
    for i, prefix in envPrefixes:
      let envRes = ?readEnvVars(prefix, sets)
      envLayers.add(envRes.values)
      if i == envPrefixes.len - 1:
        unknownEnv = envRes.unknownEnv

  let order =
    if precedence.len > 0:
      @precedence
    else:
      @[ConfigRung.crCli, ConfigRung.crEnv, ConfigRung.crToml, ConfigRung.crDefault]

  var tomlVals: Table[string, SourcedVal]
  if supportToml and ConfigRung.crToml in order:
    var hasFile = false
    var filePath = ""
    for rung in order:
      case rung
      of ConfigRung.crCli:
        if rawCli.values.hasKey("config-file"):
          hasFile = true
          let v = rawCli.values.getOrDefault("config-file").val
          if v.items.len > 0:
            filePath = v.items[^1].raw
          break
      of ConfigRung.crEnv:
        for i in countdown(envLayers.len - 1, 0):
          if envLayers[i].hasKey("config-file"):
            let v = envLayers[i].getOrDefault("config-file").val
            if v.items.len > 0 and v.items[^1].raw.strip().len > 0:
              hasFile = true
              filePath = v.items[^1].raw
              break
        if hasFile:
          break
      else:
        discard
    if hasFile:
      if filePath.strip().len == 0:
        return err("config-file path must not be empty")
      tomlVals = ?readTomlFile(filePath, sets, ignoreUnknown = ignoreUnknownToml)

  var merged: Table[string, SourcedVal]
  for i in countdown(order.len - 1, 0):
    case order[i]
    of ConfigRung.crToml:
      for k, sv in tomlVals.pairs():
        merged[k] = sv
    of ConfigRung.crEnv:
      for layer in envLayers:
        for k, sv in layer.pairs():
          if k == "config-file" and sv.val.items.len == 1 and
              sv.val.items[0].raw.strip().len == 0:
            continue
          merged[k] = sv
    of ConfigRung.crCli:
      for k, sv in rawCli.values.pairs():
        merged[k] = sv
    else:
      discard
  return ok(
    CliValuesOutput(kind: CliLoadKind.Loaded, values: merged, unknownEnv: unknownEnv)
  )

proc loadCliSchema*[T](
    initVal: T,
    progName, version: string,
    envPrefixes: openArray[string],
    args: openArray[string] = commandLineParams(),
    readEnv = true,
    supportToml = false,
    ignoreUnknownToml = false,
    metas: openArray[OptionMeta] = @[],
): Result[CliLoadOutput[T], string] =
  let optMetas =
    if metas.len > 0:
      @metas
    else:
      schemaMetas(initVal)
  let raw = ?loadCliValues(
    optMetas, progName, version, envPrefixes, args, readEnv, supportToml,
    ignoreUnknownToml,
  )
  if raw.kind != CliLoadKind.Loaded:
    return ok(CliLoadOutput[T](kind: raw.kind, conf: initVal, text: raw.text))
  var conf = initVal
  var provenance: Table[string, ConfigRung]
  for m in optMetas:
    if not raw.values.hasKey(m.name):
      if m.required:
        return err("Missing required option: --" & m.name)
      continue
    let sv = raw.values.getOrDefault(m.name)
    if not ?conf.applySchemaOption(
      m.name, sv.val, displayKey = sv.source, isSecret = m.secret
    ):
      return err("Unknown option: '" & m.name & "'")
    provenance[m.name] = sv.rung
  return ok(
    CliLoadOutput[T](
      kind: CliLoadKind.Loaded,
      conf: conf,
      unknownEnv: raw.unknownEnv,
      provenance: provenance,
    )
  )

proc loadCliOrQuit*[T](
    initVal: T,
    progName: string,
    version = "",
    envPrefixes: openArray[string] = @[],
    args: openArray[string] = commandLineParams(),
    readEnv = true,
): T =
  ## Loads a CLI config struct (defaulting env prefix to `progName`), quitting on exit.
  let prefixes =
    if envPrefixes.len > 0:
      @envPrefixes
    else:
      @[progName]
  let loaded = loadCliSchema(
    initVal, progName, version, prefixes, args, readEnv = readEnv
  ).valueOr:
    try:
      stderr.writeLine("Error: " & error)
    except IOError:
      discard
    quit(QuitFailure)
  case loaded.kind
  of CliLoadKind.ShowHelp, CliLoadKind.ShowVersion:
    echo loaded.text
    quit(QuitSuccess)
  of CliLoadKind.Loaded:
    return loaded.conf

{.pop.}
