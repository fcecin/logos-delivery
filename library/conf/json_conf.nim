## Flat JSON configuration frontend projected from `LogosDeliveryConstitution`.

{.push raises: [].}

import std/[sets, strutils, tables], results
import
  logos_delivery/api/conf/[logos_delivery_conf, modes],
  logos_delivery/conf/kernel_conf_resolve

export
  logos_delivery_conf, modes, OptionMeta, ConfLogEntry, ConfLogLevel, logConfEntries

func metaNames(metas: openArray[OptionMeta]): HashSet[string] =
  var s = initHashSet[string]()
  for m in metas:
    s.incl(m.name)
  return s

const
  FfiMessagingSurface = LogosDeliveryConstitution.surface("FfiMessaging")
  FfiKernelSurface = LogosDeliveryConstitution.surface("FfiKernel")
  AllConstitutionMetas =
    schemaMetas(LogosDeliveryControls()) & schemaMetas(MessagingConf()) &
    schemaMetas(KernelConfDraft())
  ControlNames = metaNames(schemaMetas(LogosDeliveryControls()))
  MessagingNames = metaNames(schemaMetas(MessagingConf()))
  RemovedSections = [
    ("messagingoverrides", ""),
    ("kernelconf", ", and set 'messaging-api' to false for a kernel-only node"),
  ]
  ParseErrPrefix = "Failed to parse config field"

static:
  doAssert WireCodec.wcJson in FfiMessagingSurface.speaks
  doAssert WireCodec.wcJson in FfiKernelSurface.speaks

func availableConfigOptions*(): seq[OptionMeta] =
  ## Lists every accepted key of `parseLogosDeliveryConf` in constitution order.
  FfiMessagingSurface.metas

type JsonOptionOp = tuple[canonicalKey, jsonKey: string, val: ConfigVal]

func recordOptionEntry(
    canonicalKey: string,
    entry: FlatJsonEntry,
    seen: var Table[string, string],
    ops: var seq[JsonOptionOp],
): Result[void, string] =
  if seen.hasKey(canonicalKey):
    return err(
      "config option '" & canonicalKey & "' was set twice, via '" &
        seen.getOrDefault(canonicalKey) & "' and '" & entry.key & "'"
    )
  seen[canonicalKey] = entry.key
  if entry.kind == FlatJsonKind.fjkNull:
    return ok()
  if entry.kind != FlatJsonKind.fjkValue:
    return err(ParseErrPrefix & " '" & entry.key & "': expected scalar or array")
  ops.add((canonicalKey, entry.key, entry.val))
  return ok()

func parseModeControl(entry: FlatJsonEntry): Result[LogosDeliveryMode, string] =
  if entry.kind != FlatJsonKind.fjkValue or entry.val.isSeq or entry.val.items.len != 1 or
      entry.val.items[0].kind != ConfigScalarKind.csString:
    return err("mode must be a string")
  let raw = entry.val.items[0].raw
  case raw.strip().toLowerAscii()
  of "core":
    return ok(LogosDeliveryMode.Core)
  of "edge":
    return ok(LogosDeliveryMode.Edge)
  else:
    let shown =
      if raw.len > 64:
        raw[0 ..< 64] & "..."
      else:
        raw
    return err(
      "could not read the mode: invalid mode: '" & shown &
        "' (expected 'Core' or 'Edge')"
    )

proc parseLogosDeliveryConfWithWarnings*(
    jsonStr: string, logWarnings = true
): Result[
    tuple[conf: LogosDeliveryConf, warnings: seq[string], logs: seq[ConfLogEntry]],
    string,
] =
  ## Parses flat JSON against `FfiMessaging` or `FfiKernel` constitution surfaces.
  let entries = ?parseJsonFlatObject(jsonStr)
  for entry in entries:
    let lower = entry.key.toLowerAscii()
    for (removedKey, extra) in RemovedSections:
      if lower == removedKey:
        return err(
          "the config is flat; '" & entry.key &
            "' is gone -- put its fields at the top level" & extra
        )

  # First extract `messaging-api` so the active constitution surface drives lookup.
  var controls = LogosDeliveryControls()
  var seenMessagingApi = false
  for entry in entries:
    let canon = resolveOptionKey(AllConstitutionMetas, entry.key, allowAlias = true)
    if canon == Opt.some("messaging-api"):
      if seenMessagingApi:
        return err("messaging-api was set twice, by its field name and its switch name")
      seenMessagingApi = true
      if entry.kind == FlatJsonKind.fjkNull:
        continue
      if entry.kind != FlatJsonKind.fjkValue or entry.val.isSeq or
          entry.val.items.len != 1 or entry.val.items[0].kind != ConfigScalarKind.csBool:
        return err("messaging-api must be a bool")
      controls.messagingApi = entry.val.items[0].raw == "true"

  let activeSurface =
    if controls.messagingApi: FfiMessagingSurface else: FfiKernelSurface
  var
    seen = initTable[string, string]()
    present = initHashSet[string]()
    msgOps, kernOps: seq[JsonOptionOp]
    forbiddenMsg, forbiddenOther, unknownKeys: seq[string]

  for entry in entries:
    let surfCanon = resolveOptionKey(activeSurface.metas, entry.key, allowAlias = true)
    if surfCanon.isSome():
      let cKey = surfCanon.get()
      if cKey == "messaging-api":
        if entry.kind != FlatJsonKind.fjkNull:
          present.incl(cKey)
        continue
      if cKey in ControlNames:
        if seen.hasKey(cKey):
          return err(
            "config option '" & cKey & "' was set twice, via '" & seen.getOrDefault(
              cKey
            ) & "' and '" & entry.key & "'"
          )
        seen[cKey] = entry.key
        if entry.kind == FlatJsonKind.fjkNull:
          continue
        present.incl(cKey)
        if cKey == "mode":
          controls.mode = Opt.some(?parseModeControl(entry))
      elif cKey in MessagingNames:
        ?recordOptionEntry(cKey, entry, seen, msgOps)
        if entry.kind != FlatJsonKind.fjkNull:
          present.incl(cKey)
      else:
        ?recordOptionEntry(cKey, entry, seen, kernOps)
        if entry.kind != FlatJsonKind.fjkNull:
          present.incl(cKey)
      continue

    let anyCanon = resolveOptionKey(AllConstitutionMetas, entry.key, allowAlias = true)
    if anyCanon.isSome() and anyCanon.get() in activeSurface.forbiddenKeys:
      let fKey = anyCanon.get()
      if seen.hasKey(fKey):
        return err(
          "config option '" & fKey & "' was set twice, via '" & seen.getOrDefault(fKey) &
            "' and '" & entry.key & "'"
        )
      seen[fKey] = entry.key
      if entry.kind == FlatJsonKind.fjkNull:
        continue
      if fKey in FfiMessagingSurface.forbiddenKeys and
          fKey in FfiKernelSurface.forbiddenKeys:
        return err(fKey & " is only for the command line: put its keys in this JSON")
      if fKey == "mode":
        return err("a kernel-only config (messaging-api: false) takes no mode")
      if fKey in MessagingNames:
        forbiddenMsg.add(entry.key)
      else:
        forbiddenOther.add(entry.key)
      continue
    unknownKeys.add(entry.key)

  if forbiddenMsg.len > 0:
    return err(sortedUnknownKeysError(forbiddenMsg, "these options need messaging-api"))
  if forbiddenOther.len > 0:
    return err(
      sortedUnknownKeysError(
        forbiddenOther, "forbidden config fields on " & activeSurface.name
      )
    )
  for reqKey in activeSurface.requiredKeys:
    if reqKey notin present:
      if reqKey == "mode":
        return err(
          "mode is required (expected 'Core' or 'Edge'; set 'messaging-api' to false for a kernel-only node)"
        )
      return err("required config field missing: '" & reqKey & "'")
  if unknownKeys.len > 0:
    let prefix =
      if controls.messagingApi:
        "Unknown config fields"
      else:
        "Unknown kernel config fields"
    return err(sortedUnknownKeysError(unknownKeys, prefix))

  var draft = KernelConfDraft.init(ephemeralPorts = controls.messagingApi)
  for (cKey, jKey, val) in kernOps:
    ?draft.applyKernelOption(cKey, val, displayKey = jKey, errPrefix = ParseErrPrefix)
  let resolved = ?draft.resolve(mode = controls.mode, logWarnings = logWarnings)

  var msgOpt = Opt.none(MessagingConf)
  if controls.messagingApi:
    var messaging = MessagingConf()
    for (cKey, jKey, val) in msgOps:
      let isSecret = cKey in LogosDeliveryConstitution.secretKeys
      if not ?messaging.applySchemaOption(
        cKey, val, displayKey = jKey, errPrefix = ParseErrPrefix, isSecret = isSecret
      ):
        return err("Unknown messaging option: '" & jKey & "'")
    msgOpt = Opt.some(messaging)

  return ok(
    (
      conf: LogosDeliveryConf(kernelConf: resolved.conf, messagingConf: msgOpt),
      warnings: resolved.warnings,
      logs: resolved.logs,
    )
  )

proc parseLogosDeliveryConf*(
    jsonStr: string, logWarnings = true
): Result[LogosDeliveryConf, string] =
  ok((?parseLogosDeliveryConfWithWarnings(jsonStr, logWarnings = logWarnings)).conf)

{.pop.}
