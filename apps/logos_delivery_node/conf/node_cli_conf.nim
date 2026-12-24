## Direct CLI, environment, and TOML config frontend for `logosdeliverynode`.

{.push raises: [].}

import std/[os, tables], results
import
  logos_delivery/api/conf/[logos_delivery_conf, modes],
  logos_delivery/conf/kernel_conf_resolve

export
  logos_delivery_conf, modes, CliLoadKind, ConfLogEntry, ConfLogLevel, logConfEntries,
  NodeEnvvarPrefix

const
  NodeCliSurface = LogosDeliveryConstitution.surface("NodeCli")
  NodePrecedenceText = LogosDeliveryConstitution.formatPrecedence(
    NodeCliSurface.speaks, NodeCliEnvPrefixes, includePreset = true
  )

type CliLoadResult* = object
  kind*: CliLoadKind
  text*: string
  conf*: LogosDeliveryConf
  warnings*: seq[string]
  logs*: seq[ConfLogEntry]

proc loadNodeConf*(
    args: openArray[string] = commandLineParams(),
    readEnv = true,
    version = "",
    logWarnings = true,
): Result[CliLoadResult, string] =
  ## Loads `logosdeliverynode` config via the `NodeCli` constitution surface.
  let raw = ?loadCliValues(
    NodeCliSurface.metas,
    "logosdeliverynode",
    (if version.len > 0: version else: "n/a"),
    NodeCliEnvPrefixes,
    args,
    readEnv = readEnv and (WireCodec.wcEnv in NodeCliSurface.speaks),
    supportToml = WireCodec.wcToml in NodeCliSurface.speaks,
    precedenceText = NodePrecedenceText,
    precedence = LogosDeliveryConstitution.precedence,
  )
  if raw.kind != CliLoadKind.Loaded:
    return ok(CliLoadResult(kind: raw.kind, text: raw.text))

  var controls = DefaultNodeCliControls
  var messaging = MessagingConf()
  var draft = KernelConfDraft.init(ephemeralPorts = false)
  for m in NodeCliSurface.metas:
    if not raw.values.hasKey(m.name):
      continue
    let sv = raw.values.getOrDefault(m.name)
    if ?controls.applySchemaOption(
      m.name, sv.val, displayKey = sv.source, isSecret = m.secret
    ):
      continue
    if ?messaging.applySchemaOption(
      m.name, sv.val, displayKey = sv.source, isSecret = m.secret
    ):
      continue
    ?draft.applyKernelOption(m.name, sv.val, displayKey = sv.source)
  for (src, dst) in LogosDeliveryConstitution.requires:
    if raw.values.hasKey(src) and controls.readBoolOption(dst) == Opt.some(false):
      if dst == "messaging-api":
        return err("the Messaging API flags require --messaging-api")
      return err("--" & src & " requires --" & dst)

  let resolved = draft.resolve(logWarnings = false).valueOr:
    return err("invalid kernel config: " & error)
  var logs: seq[ConfLogEntry]
  for envKey in raw.unknownEnv:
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
  let conf = LogosDeliveryConf(
    kernelConf: resolved.conf,
    messagingConf:
      if controls.messagingApi:
        Opt.some(messaging)
      else:
        Opt.none(MessagingConf),
  )
  return ok(
    CliLoadResult(
      kind: CliLoadKind.Loaded, conf: conf, warnings: resolved.warnings, logs: logs
    )
  )

{.pop.}
