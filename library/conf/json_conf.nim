## Flat JSON configuration schema and parser for the C-FFI library.

{.push raises: [].}

import std/[strutils, tables], results
import
  logos_delivery/api/conf/[logos_delivery_conf, modes],
  logos_delivery/conf/[conf_schema, kernel_conf_resolve, kernel_options]

export
  logos_delivery_conf, modes, OptionMeta, ConfLogEntry, ConfLogLevel, logConfEntries

const
  KeyMode = "mode"
  KeyMessagingApi = "messagingapi"
  KeyMessagingApiSwitch = "messaging-api"
  RemovedSections = [
    ("messagingoverrides", ""),
    ("kernelconf", ", and set 'messaging-api' to false for a kernel-only node"),
  ]
  ParseErrPrefix = "Failed to parse config field"

template forEachMessagingOption(m: var MessagingConf, op: untyped) =
  op(
    "reliability", m.reliability, "Confirm each send against a Store node: true|false.",
    "reliabilityEnabled",
  )
  op(
    "anonymity-level", m.anonymityLevel,
    "Sender anonymity level: None, Preferred or Required.", "",
  )
  op(
    "rate-limit-enabled", m.rateLimit.enabled,
    "Enable Messaging API client-side send rate limiting.", "",
  )
  op(
    "rate-limit-epoch-sec", m.rateLimit.epochPeriodSec,
    "Messaging API rate-limit epoch period in seconds.", "rateLimitEpochPeriodSec",
  )
  op(
    "rate-limit-messages-per-epoch", m.rateLimit.messagesPerEpoch,
    "Maximum messages allowed per rate-limit epoch.", "",
  )
  op(
    "rate-limit-approached-threshold-percent", m.rateLimit.approachedThresholdPercent,
    "Percentage of rate limit at which approached events emit.", "",
  )
  op(
    "backfill-enabled", m.backfill,
    "Enable store catch-up of missed messages after start.", "",
  )
  op(
    "backfill-request-timeout-seconds", m.backfillRequestTimeoutSec,
    "Timeout in seconds for each backfill store request.", "",
  )

func buildMessagingOptionMetas(): seq[OptionMeta] =
  var def = MessagingConf()
  var metas = newSeqOfCap[OptionMeta](8)
  template collect(optName: string, field: untyped, optDesc, optAlias: string) =
    metas.add(initOptionMeta(optName, field, optDesc, alias = optAlias))

  forEachMessagingOption(def, collect)
  return metas

func buildAvailableConfigOptions(): seq[OptionMeta] =
  var res = newSeqOfCap[OptionMeta](104)
  res.add(
    OptionMeta(
      name: "mode",
      typeName: "LogosDeliveryMode",
      defaultValue: "",
      desc: "Protocol preset for Messaging API nodes: Core or Edge.",
    )
  )
  res.add(
    OptionMeta(
      name: "messaging-api",
      typeName: "bool",
      defaultValue: "true",
      desc: "Mount the Messaging API above the kernel (false runs kernel only).",
      isBool: true,
    )
  )
  res.add(buildMessagingOptionMetas())
  res.add(kernelOptionMetas(ephemeralPorts = true))
  return res

const
  MessagingMetas = buildMessagingOptionMetas()
  AvailableConfigMetas = buildAvailableConfigOptions()

static:
  assertSchemaUnique(AvailableConfigMetas)

func availableConfigOptions*(): seq[OptionMeta] =
  ## Lists every accepted key of `parseLogosDeliveryConf` in schema order.
  AvailableConfigMetas

func resolveMessagingKey(rawKey: string): Opt[string] =
  resolveOptionKey(MessagingMetas, rawKey, allowAlias = true)

proc applyMessagingOption(
    m: var MessagingConf, canonicalKey, jsonKey: string, val: ConfigVal
): Result[void, string] =
  template assignOpt(optName: string, field: untyped, optDesc, optAlias: string) =
    discard (optDesc, optAlias)
    if canonicalKey == optName:
      return assignField(field, jsonKey, val, ParseErrPrefix)

  forEachMessagingOption(m, assignOpt)
  return err("Unknown messaging option: '" & jsonKey & "'")

func parseModeStr(s: string): Result[LogosDeliveryMode, string] =
  case s.strip().toLowerAscii()
  of "core":
    return ok(LogosDeliveryMode.Core)
  of "edge":
    return ok(LogosDeliveryMode.Edge)
  else:
    return err("invalid mode: '" & s & "' (expected 'Core' or 'Edge')")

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
  ops.add((canonicalKey: canonicalKey, jsonKey: entry.key, val: entry.val))
  return ok()

proc applyAndResolveKernel(
    kernOps: openArray[JsonOptionOp],
    ephemeralPorts: bool,
    mode: Opt[LogosDeliveryMode],
    logWarnings: bool,
): Result[
    tuple[conf: KernelConf, warnings: seq[string], logs: seq[ConfLogEntry]], string
] =
  var draft = KernelConfDraft.init(ephemeralPorts = ephemeralPorts)
  for (canonicalKey, jsonKey, val) in kernOps:
    ?draft.applyKernelOption(
      canonicalKey, val, displayKey = jsonKey, errPrefix = ParseErrPrefix
    )
  return draft.resolve(mode = mode, logWarnings = logWarnings)

proc parseLogosDeliveryConfWithWarnings*(
    jsonStr: string, logWarnings = true
): Result[
    tuple[conf: LogosDeliveryConf, warnings: seq[string], logs: seq[ConfLogEntry]],
    string,
] =
  ## Parses flat JSON into `LogosDeliveryConf`, warnings, and log entries.
  let entries = ?parseJsonFlatObject(jsonStr)

  # Check removed nested sections first for a direct migration message.
  for entry in entries:
    let lower = entry.key.toLowerAscii()
    for (removedKey, extra) in RemovedSections:
      if lower == removedKey:
        return err(
          "the config is flat; '" & entry.key &
            "' is gone -- put its fields at the top level" & extra
        )

  var
    mode = Opt.none(LogosDeliveryMode)
    hasMessagingApi = false
    messagingApi = true
    msgKeysSeen = initTable[string, string]()
    kernKeysSeen = initTable[string, string]()
    msgOps: seq[JsonOptionOp]
    kernOps: seq[JsonOptionOp]
    unknownKeys: seq[string]

  for entry in entries:
    let lower = entry.key.toLowerAscii()
    if lower == KeyMode:
      if entry.kind == FlatJsonKind.fjkNull:
        continue
      if entry.kind != FlatJsonKind.fjkValue or entry.val.isSeq or
          entry.val.items.len != 1 or
          entry.val.items[0].kind != ConfigScalarKind.csString:
        return err("mode must be a string")
      let parsedMode = parseModeStr(entry.val.items[0].raw).valueOr:
        return err("could not read the mode: " & error)
      mode = Opt.some(parsedMode)
      continue

    if lower == KeyMessagingApi or lower == KeyMessagingApiSwitch:
      if hasMessagingApi:
        return err("messaging-api was set twice, by its field name and its switch name")
      hasMessagingApi = true
      if entry.kind == FlatJsonKind.fjkNull:
        continue
      if entry.kind != FlatJsonKind.fjkValue or entry.val.isSeq or
          entry.val.items.len != 1 or entry.val.items[0].kind != ConfigScalarKind.csBool:
        return err("messaging-api must be a bool")
      messagingApi = entry.val.items[0].raw == "true"
      continue

    if lower == "config-file" or lower == "configfile":
      if entry.kind == FlatJsonKind.fjkNull:
        continue
      return err("config-file is only for the command line: put its keys in this JSON")

    let msgCanon = resolveMessagingKey(entry.key)
    if msgCanon.isSome():
      ?recordOptionEntry(msgCanon.get(), entry, msgKeysSeen, msgOps)
      continue

    let kernCanon = resolveKernelKey(entry.key, allowAlias = true)
    if kernCanon.isSome():
      ?recordOptionEntry(kernCanon.get(), entry, kernKeysSeen, kernOps)
      continue

    unknownKeys.add(entry.key)

  if not messagingApi:
    if mode.isSome():
      return err("a kernel-only config (messaging-api: false) takes no mode")
    if msgOps.len > 0:
      var msgNames = newSeqOfCap[string](msgOps.len)
      for op in msgOps:
        msgNames.add(op.jsonKey)
      return err(sortedUnknownKeysError(msgNames, "these options need messaging-api"))
    if unknownKeys.len > 0:
      return err(sortedUnknownKeysError(unknownKeys, "Unknown kernel config fields"))
    let resolved = ?applyAndResolveKernel(
      kernOps, ephemeralPorts = false, mode = Opt.none(LogosDeliveryMode), logWarnings
    )
    return ok(
      (
        conf: LogosDeliveryConf(
          kernelConf: resolved.conf, messagingConf: Opt.none(MessagingConf)
        ),
        warnings: resolved.warnings,
        logs: resolved.logs,
      )
    )

  if mode.isNone():
    return err(
      "mode is required (expected 'Core' or 'Edge'; set 'messaging-api' to false for a kernel-only node)"
    )
  if unknownKeys.len > 0:
    return err(sortedUnknownKeysError(unknownKeys, "Unknown config fields"))

  var messaging = MessagingConf()
  for (canonicalKey, jsonKey, val) in msgOps:
    ?messaging.applyMessagingOption(canonicalKey, jsonKey, val)

  let resolved =
    ?applyAndResolveKernel(kernOps, ephemeralPorts = true, mode = mode, logWarnings)
  return ok(
    (
      conf:
        LogosDeliveryConf(kernelConf: resolved.conf, messagingConf: Opt.some(messaging)),
      warnings: resolved.warnings,
      logs: resolved.logs,
    )
  )

proc parseLogosDeliveryConf*(
    jsonStr: string, logWarnings = true
): Result[LogosDeliveryConf, string] =
  ## Parses a flat JSON object into `LogosDeliveryConf`.
  let parsed = ?parseLogosDeliveryConfWithWarnings(jsonStr, logWarnings = logWarnings)
  return ok(parsed.conf)

{.pop.}
