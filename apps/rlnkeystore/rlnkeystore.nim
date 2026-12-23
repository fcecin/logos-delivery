{.push raises: [].}

import std/[os, tables], results
import
  apps/common/cli_sources,
  logos_delivery/conf/
    [conf_schema, network/rln_network_conf, node/rln_conf, value_parsers],
  logos_delivery/waku/common/logging,
  logos_delivery/waku/waku_core/message/default_values

const
  RlnKeystoreEnvvarPrefix = "rlnkeystore"
  NodeEnvvarPrefix = "logos_delivery_node"
  git_version* {.strdefine.} = "n/a"

type
  RlnKeystoreLoadKind* {.pure.} = enum
    Loaded
    ShowHelp
    ShowVersion

  RlnKeystoreConf* = object
    configFile*: string
    logLevel*: logging.LogLevel = logging.LogLevel.INFO
    logFormat*: logging.LogFormat = logging.LogFormat.TEXT
    rlnRelayCredPath*: string
    ethClientUrls*: seq[string] = @[DefaultEthClientUrl]
    rlnRelayEthContractAddress*: string
    rlnRelayChainId*: uint
    rlnRelayCredPassword*: string
    rlnRelayEthPrivateKey*: string
    rlnRelayUserMessageLimit*: Opt[uint64]
    # Accepted for compatibility with the former `generateRlnKeystore` subcommand.
    rlnEpochSizeSec*: Opt[uint64]
    maxMessageSize*: string = DefaultMaxWakuMessageSizeStr
    execute*: bool

template forEachRlnKeystoreOption(c: var RlnKeystoreConf, op: untyped) =
  op(
    "config-file", c.configFile,
    "Loads configuration from a TOML file (CLI > RLNKEYSTORE_* > LOGOS_DELIVERY_NODE_* > TOML).",
    "", false,
  )
  op(
    "log-level", c.logLevel,
    "Sets the log level: TRACE, DEBUG, INFO, NOTICE, WARN, ERROR or FATAL.", "", false,
  )
  op("log-format", c.logFormat, "Specifies log format: TEXT or JSON.", "", false)
  op(
    "rln-relay-cred-path", c.rlnRelayCredPath,
    "The path for persisting rln-relay credential.", "", false,
  )
  op(
    "rln-relay-eth-client-address", c.ethClientUrls,
    "HTTP address of an Ethereum testnet client.", "ethClientUrls", true,
  )
  op(
    "rln-relay-eth-contract-address", c.rlnRelayEthContractAddress,
    "Address of membership contract on an Ethereum testnet.", "", false,
  )
  op(
    "rln-relay-chain-id", c.rlnRelayChainId,
    "Chain ID of the provided contract (0 fetches from RPC provider).", "", false,
  )
  op(
    "rln-relay-cred-password", c.rlnRelayCredPassword,
    "Password for encrypting RLN credentials.", "", false,
  )
  op(
    "rln-relay-eth-private-key", c.rlnRelayEthPrivateKey,
    "Private key for broadcasting transactions.", "", false,
  )
  op(
    "rln-relay-user-message-limit",
    c.rlnRelayUserMessageLimit,
    "User message limit for RLN membership registration (default " &
      $DefaultRlnRelayUserMessageLimit & ").",
    "",
    false,
  )
  op(
    "rln-relay-epoch-sec", c.rlnEpochSizeSec,
    "Not used by keystore generation; accepted for compatibility with the node.",
    "rlnEpochSizeSec", false,
  )
  op(
    "max-msg-size", c.maxMessageSize,
    "Not used by keystore generation; accepted for compatibility with the node.",
    "maxMessageSize", false,
  )
  op(
    "execute", c.execute,
    "Runs the registration function on-chain (dry-run by default).", "", false,
  )

func buildRlnKeystoreOptionMetas(): seq[OptionMeta] =
  var def = RlnKeystoreConf()
  var metas = newSeqOfCap[OptionMeta](13)
  template collect(
      optName: string, field: untyped, optDesc, optAlias: string, isRpc: bool
  ) =
    discard isRpc
    metas.add(initOptionMeta(optName, field, optDesc, alias = optAlias))

  forEachRlnKeystoreOption(def, collect)
  return metas

const RlnKeystoreMetas = buildRlnKeystoreOptionMetas()

static:
  assertSchemaUnique(RlnKeystoreMetas)

func formatRlnKeystoreHelp(): string =
  let header =
    "Usage: rlnkeystore [OPTIONS]\n\n" &
    "Precedence: CLI flags > RLNKEYSTORE_* env > LOGOS_DELIVERY_NODE_* env > --config-file TOML > defaults.\n" &
    "Flags:\n" & "  -h, --help                        Show this help message and exit.\n" &
    "  -v, --version                     Show version information and exit."
  return formatSchemaHelp(header, "", RlnKeystoreMetas)

proc applyRlnKeystoreOption(
    c: var RlnKeystoreConf, canonicalKey, source: string, val: ConfigVal
): Result[void, string] =
  template assignOpt(
      optName: string, field: untyped, optDesc, optAlias: string, isRpc: bool
  ) =
    discard (optDesc, optAlias)
    if canonicalKey == optName:
      when isRpc:
        return assignEthRpcUrlsField(field, source, val)
      else:
        return assignField(field, source, val)

  forEachRlnKeystoreOption(c, assignOpt)
  return err("Unknown option: --" & canonicalKey)

proc loadRlnKeystore*(
    cmdLine = commandLineParams(), readEnv = true
): Result[
    tuple[
      kind: RlnKeystoreLoadKind,
      conf: RlnKeystoreConf,
      helpText: string,
      unknownEnv: seq[string],
    ],
    string,
] =
  let sets = buildFlagSets(RlnKeystoreMetas)
  let rawCli =
    ?parseCliArgs(cmdLine, sets.knownFlags, sets.boolFlags, sets.repeatableFlags)
  case rawCli.kind
  of CliRawParseKind.ShowHelp:
    return ok(
      (
        RlnKeystoreLoadKind.ShowHelp,
        RlnKeystoreConf(),
        formatRlnKeystoreHelp(),
        newSeq[string](),
      )
    )
  of CliRawParseKind.ShowVersion:
    return
      ok((RlnKeystoreLoadKind.ShowVersion, RlnKeystoreConf(), "", newSeq[string]()))
  of CliRawParseKind.Parsed:
    discard

  let nodeEnv =
    if readEnv:
      ?readEnvVars(NodeEnvvarPrefix, sets.knownFlags, sets.repeatableFlags)
    else:
      EnvReadResult()
  let toolEnv =
    if readEnv:
      ?readEnvVars(RlnKeystoreEnvvarPrefix, sets.knownFlags, sets.repeatableFlags)
    else:
      EnvReadResult()

  let merged = ?mergeCliEnvAndToml(
    rawCli.values, [nodeEnv.values, toolEnv.values], sets, ignoreUnknownToml = true
  )

  var conf = RlnKeystoreConf()
  for m in RlnKeystoreMetas:
    if merged.hasKey(m.name):
      let sv = merged.getOrDefault(m.name)
      ?conf.applyRlnKeystoreOption(m.name, sv.source, sv.val)
  return ok((RlnKeystoreLoadKind.Loaded, conf, "", toolEnv.unknownEnv))

proc load*(
    T: type RlnKeystoreConf, version = "", cmdLine = commandLineParams()
): Result[T, string] =
  discard version
  let loaded = ?loadRlnKeystore(cmdLine = cmdLine)
  case loaded.kind
  of RlnKeystoreLoadKind.Loaded:
    return ok(loaded.conf)
  of RlnKeystoreLoadKind.ShowHelp:
    return err("help requested")
  of RlnKeystoreLoadKind.ShowVersion:
    return err("version requested")

{.pop.}

when isMainModule:
  import chronicles, stew/endians2, stint
  import ../../tools/rln_keystore_generator/rln_keystore_generator

  logScope:
    topics = "rlnkeystore main"

  func toGeneratorConf(conf: RlnKeystoreConf): RlnKeystoreGeneratorConf =
    RlnKeystoreGeneratorConf(
      execute: conf.execute,
      chainId: UInt256.fromBytesBE(conf.rlnRelayChainId.toBytesBE()),
      ethClientUrls: conf.ethClientUrls,
      ethContractAddress: conf.rlnRelayEthContractAddress,
      userMessageLimit:
        conf.rlnRelayUserMessageLimit.get(DefaultRlnRelayUserMessageLimit),
      ethPrivateKey: conf.rlnRelayEthPrivateKey,
      credPath: conf.rlnRelayCredPath,
      credPassword: conf.rlnRelayCredPassword,
    )

  let loaded = loadRlnKeystore().valueOr:
    error "failure while loading the configuration", error = error
    quit(QuitFailure)
  case loaded.kind
  of RlnKeystoreLoadKind.ShowHelp:
    echo loaded.helpText
    quit(QuitSuccess)
  of RlnKeystoreLoadKind.ShowVersion:
    echo "version / git commit hash: ", git_version
    quit(QuitSuccess)
  of RlnKeystoreLoadKind.Loaded:
    logging.setupLog(loaded.conf.logLevel, loaded.conf.logFormat)
    for envKey in loaded.unknownEnv:
      warn "Unknown environment variable ignored", envVar = envKey
    doRlnKeystoreGenerator(loaded.conf.toGeneratorConf())
