{.push raises: [].}

import std/os, results
import
  logos_delivery/conf/
    [conf_ontology, network/rln_network_conf, node/rln_conf, value_parsers],
  logos_delivery/waku/common/logging,
  logos_delivery/waku/waku_core/message/default_values

const
  RlnKeystoreEnvvarPrefix = "rlnkeystore"
  NodeEnvvarPrefix = "logos_delivery_node"
  git_version* {.strdefine.} = "n/a"

type RlnKeystoreLoadKind* = CliLoadKind

configType RlnKeystoreConf:
  opt configFile,
    string,
    "Load config from TOML (CLI > RLNKEYSTORE_* > LOGOS_DELIVERY_NODE_* > TOML)."
  opt logLevel,
    logging.LogLevel,
    "Log level: TRACE, DEBUG, INFO, NOTICE, WARN, ERROR or FATAL.",
    default = logging.LogLevel.INFO
  opt logFormat,
    logging.LogFormat, "Log format: TEXT or JSON.", default = logging.LogFormat.TEXT
  opt rlnRelayCredPath, string, "Path for persisting RLN relay credentials."
  opt ethClientUrls,
    seq[string],
    "HTTP Ethereum testnet RPC URL.",
    name = "rln-relay-eth-client-address",
    alias = "ethClientUrls",
    tag = "eth-rpc-url",
    default = @[DefaultEthClientUrl]
  opt rlnRelayEthContractAddress, string, "RLN membership contract address."
  opt rlnRelayChainId, uint, "Chain ID of contract (0 fetches from RPC provider)."
  opt rlnRelayCredPassword, string, "Password for encrypting RLN credentials."
  opt rlnRelayEthPrivateKey, string, "Private key for broadcasting transactions."
  opt rlnRelayUserMessageLimit,
    Opt[uint64],
    "User message limit for RLN registration (default " &
      $DefaultRlnRelayUserMessageLimit & ")."
  # Accepted for compatibility with the former `generateRlnKeystore` subcommand.
  opt rlnEpochSizeSec,
    Opt[uint64],
    "Accepted for node compatibility (unused).",
    name = "rln-relay-epoch-sec",
    alias = "rlnEpochSizeSec"
  opt maxMessageSize,
    string,
    "Accepted for node compatibility (unused).",
    name = "max-msg-size",
    alias = "maxMessageSize",
    default = DefaultMaxWakuMessageSizeStr
  opt execute, bool, "Run on-chain registration (dry-run by default)."

const RlnKeystoreMetas = schemaMetas(RlnKeystoreConf())

static:
  assertSchemaUnique(RlnKeystoreMetas)

proc loadRlnKeystore*(
    cmdLine: openArray[string] = commandLineParams(),
    readEnv = true,
    version = git_version,
): Result[
    tuple[
      kind: RlnKeystoreLoadKind,
      conf: RlnKeystoreConf,
      helpText: string,
      unknownEnv: seq[string],
    ],
    string,
] =
  let res = ?loadCliSchema(
    RlnKeystoreConf(),
    "rlnkeystore",
    version,
    [NodeEnvvarPrefix, RlnKeystoreEnvvarPrefix],
    cmdLine,
    readEnv = readEnv,
    supportToml = true,
    ignoreUnknownToml = true,
    metas = RlnKeystoreMetas,
  )
  return ok((res.kind, res.conf, res.text, res.unknownEnv))

proc load*(
    T: type RlnKeystoreConf,
    version = git_version,
    cmdLine: openArray[string] = commandLineParams(),
): Result[T, string] =
  let loaded = ?loadRlnKeystore(cmdLine = cmdLine, version = version)
  case loaded.kind
  of CliLoadKind.Loaded:
    ok(loaded.conf)
  of CliLoadKind.ShowHelp:
    err("help requested")
  of CliLoadKind.ShowVersion:
    err("version requested")

{.pop.}

when isMainModule:
  import chronicles, stew/endians2, stint
  import ../../tools/rln_keystore_generator/rln_keystore_generator

  logScope:
    topics = "rlnkeystore main"

  let loaded = loadRlnKeystore().valueOr:
    error "failure while loading the configuration", error = error
    quit(QuitFailure)
  case loaded.kind
  of CliLoadKind.ShowHelp:
    echo loaded.helpText
    quit(QuitSuccess)
  of CliLoadKind.ShowVersion:
    echo "version / git commit hash: ", git_version
    quit(QuitSuccess)
  of CliLoadKind.Loaded:
    logging.setupLog(loaded.conf.logLevel, loaded.conf.logFormat)
    for envKey in loaded.unknownEnv:
      warn "Unknown environment variable ignored", envVar = envKey
    let c = loaded.conf
    doRlnKeystoreGenerator(
      RlnKeystoreGeneratorConf(
        execute: c.execute,
        chainId: UInt256.fromBytesBE(c.rlnRelayChainId.toBytesBE()),
        ethClientUrls: c.ethClientUrls,
        ethContractAddress: c.rlnRelayEthContractAddress,
        userMessageLimit:
          c.rlnRelayUserMessageLimit.get(DefaultRlnRelayUserMessageLimit),
        ethPrivateKey: c.rlnRelayEthPrivateKey,
        credPath: c.rlnRelayCredPath,
        credPassword: c.rlnRelayCredPassword,
      )
    )
