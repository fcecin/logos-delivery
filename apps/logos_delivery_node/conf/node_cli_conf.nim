## Direct CLI, environment, and TOML config frontend for `logosdeliverynode`.

{.push raises: [].}

import std/[os, tables], results
import
  apps/common/cli_sources,
  logos_delivery/api/conf/[logos_delivery_conf, modes],
  logos_delivery/conf/[conf_schema, kernel_conf_resolve, kernel_options]

export logos_delivery_conf, modes, ConfLogEntry, ConfLogLevel, logConfEntries

const NodeEnvvarPrefix* = "logos_delivery_node"

type
  CliLoadKind* {.pure.} = enum
    Loaded
    ShowHelp
    ShowVersion

  CliLoadResult* = object
    kind*: CliLoadKind
    text*: string
    conf*: LogosDeliveryConf
    warnings*: seq[string]
    logs*: seq[ConfLogEntry]

  CliAppConf = object
    configFile: string
    messagingApi: bool
    reliability: bool = MessagingConf().reliability
    anonymityLevel: AnonymityLevel = MessagingConf().anonymityLevel

template forEachAppOption(app: var CliAppConf, op: untyped) =
  op(
    "config-file", app.configFile,
    "Load configuration from a TOML file (precedence: CLI > env > TOML > preset > defaults).",
    "", "",
  )
  op(
    "messaging-api", app.messagingApi,
    "Run the Messaging API above the kernel (off runs transport kernel only).", "", "",
  )
  op(
    "reliability", app.reliability, "Confirm each send against a Store node.",
    "reliabilityEnabled", "messaging-api",
  )
  op(
    "anonymity-level", app.anonymityLevel,
    "Sender anonymity level: None, Preferred or Required.", "", "messaging-api",
  )

func buildAppOptionMetas(): seq[OptionMeta] =
  var def = CliAppConf()
  var metas = newSeqOfCap[OptionMeta](4)
  template collect(
      optName: string, field: untyped, optDesc, optAlias, optParent: string
  ) =
    metas.add(
      initOptionMeta(optName, field, optDesc, alias = optAlias, parent = optParent)
    )

  forEachAppOption(def, collect)
  return metas

const
  AppMetas = buildAppOptionMetas()
  AllNodeMetas = AppMetas & kernelOptionMetas(ephemeralPorts = false)

static:
  assertSchemaUnique(AllNodeMetas)

func formatNodeHelp(): string =
  let header =
    "Usage: logosdeliverynode [OPTIONS]\n\n" &
    "Precedence: CLI flags > LOGOS_DELIVERY_NODE_* env vars > --config-file TOML > preset > defaults.\n" &
    "Flags:\n" & "  -h, --help                        Show this help message and exit.\n" &
    "  -v, --version                     Show version information and exit."
  let footer =
    "Environment variables use LOGOS_DELIVERY_NODE_<OPTION_UPPER_SNAKE> " &
    "(repeatable options accept JSON arrays or whitespace-separated values)."
  return formatSchemaHelp(header, footer, AllNodeMetas)

proc applyAppOption(
    app: var CliAppConf, canonicalKey, source: string, val: ConfigVal
): Result[void, string] =
  template assignOpt(
      optName: string, field: untyped, optDesc, optAlias, optParent: string
  ) =
    discard (optDesc, optAlias, optParent)
    if canonicalKey == optName:
      return assignField(field, source, val)

  forEachAppOption(app, assignOpt)
  return err("Unknown option: --" & canonicalKey)

proc loadNodeConf*(
    args: openArray[string] = commandLineParams(),
    readEnv = true,
    version = "",
    logWarnings = true,
): Result[CliLoadResult, string] =
  ## Loads `logosdeliverynode` config (CLI > Env > TOML > preset > defaults).
  let kernMetas = kernelOptionMetas(ephemeralPorts = false)
  let sets = buildFlagSets(AllNodeMetas)
  let rawCli =
    ?parseCliArgs(args, sets.knownFlags, sets.boolFlags, sets.repeatableFlags)

  case rawCli.kind
  of CliRawParseKind.ShowHelp:
    return ok(CliLoadResult(kind: CliLoadKind.ShowHelp, text: formatNodeHelp()))
  of CliRawParseKind.ShowVersion:
    return ok(CliLoadResult(kind: CliLoadKind.ShowVersion, text: version))
  of CliRawParseKind.Parsed:
    discard

  let envRes =
    if readEnv:
      ?readEnvVars(NodeEnvvarPrefix, sets.knownFlags, sets.repeatableFlags)
    else:
      EnvReadResult()

  let merged = ?mergeCliEnvAndToml(rawCli.values, [envRes.values], sets)

  var app = CliAppConf()
  let hasMessagingFlags =
    merged.hasKey("reliability") or merged.hasKey("anonymity-level")
  for m in AppMetas:
    if merged.hasKey(m.name):
      let sv = merged.getOrDefault(m.name)
      ?app.applyAppOption(m.name, sv.source, sv.val)

  if not app.messagingApi and hasMessagingFlags:
    return err("the Messaging API flags require --messaging-api")

  var draft = KernelConfDraft.init(ephemeralPorts = false)
  for m in kernMetas:
    if merged.hasKey(m.name):
      let sv = merged.getOrDefault(m.name)
      ?draft.applyKernelOption(m.name, sv.val, displayKey = sv.source)

  let resolved = draft.resolve(logWarnings = false).valueOr:
    return err("invalid kernel config: " & error)
  var logs: seq[ConfLogEntry]
  for envKey in envRes.unknownEnv:
    logs.add(
      ConfLogEntry(
        level: ConfLogLevel.Warn,
        msg: "Unknown environment variable ignored",
        detail: envKey,
      )
    )
  logs.add(resolved.logs)
  if logWarnings:
    logConfEntries(logs)

  let conf =
    if app.messagingApi:
      LogosDeliveryConf(
        kernelConf: resolved.conf,
        messagingConf: Opt.some(
          MessagingConf(
            reliability: app.reliability, anonymityLevel: app.anonymityLevel
          )
        ),
      )
    else:
      LogosDeliveryConf(kernelConf: resolved.conf)

  return ok(
    CliLoadResult(
      kind: CliLoadKind.Loaded, conf: conf, warnings: resolved.warnings, logs: logs
    )
  )

{.pop.}
