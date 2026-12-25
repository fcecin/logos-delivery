{.push raises: [].}

import std/[os, strutils], knobs, results
import
  logos_delivery/conf/[network/rln_network_conf, node/rln_conf, value_parsers],
  logos_delivery/waku/common/logging,
  logos_delivery/waku/waku_core/message/default_values

export secret, reveal, EthRpcUrl

const git_version* {.strdefine.} = "n/a"

type RlnKeystoreLoadKind* = KnobLoadKind

knobs RlnKeystoreConf:
  prog "rlnkeystore"
  version git_version
  env "rlnkeystore", "logos_delivery_node"
  toml via = configFile, ignoreUnknown
  configFile string,
    "Load config from TOML (CLI > RLNKEYSTORE_* > LOGOS_DELIVERY_NODE_* > TOML)."
  logLevel logging.LogLevel,
    "Log level: TRACE, DEBUG, INFO, NOTICE, WARN, ERROR or FATAL.",
    default = logging.LogLevel.INFO
  logFormat logging.LogFormat,
    "Log format: TEXT or JSON.", default = logging.LogFormat.TEXT
  rlnRelayCredPath string, "Path for persisting RLN relay credentials."
  ethClientUrls seq[Secret[EthRpcUrl]],
    "HTTP Ethereum testnet RPC URL (default " & DefaultEthClientUrl & ").",
    name = "rln-relay-eth-client-address",
    alias = "ethClientUrls",
    default = @[secret(EthRpcUrl(DefaultEthClientUrl))]
  rlnRelayEthContractAddress string, "RLN membership contract address."
  rlnRelayChainId uint, "Chain ID of contract (0 fetches from RPC provider)."
  rlnRelayCredPassword Secret[string], "Password for encrypting RLN credentials."
  rlnRelayEthPrivateKey Secret[string], "Private key for broadcasting transactions."
  rlnRelayUserMessageLimit Opt[uint64],
    "User message limit for RLN registration (default " &
      $DefaultRlnRelayUserMessageLimit & ")."
  rlnEpochSizeSec Opt[uint64],
    "Accepted for node compatibility (unused).",
    name = "rln-relay-epoch-sec",
    alias = "rlnEpochSizeSec"
  maxMessageSize string,
    "Accepted for node compatibility (unused).",
    name = "max-msg-size",
    alias = "maxMessageSize",
    default = DefaultMaxWakuMessageSizeStr
  execute bool, "Run on-chain registration (dry-run by default)."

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
  let res = ?RlnKeystoreConf.parse(args = cmdLine, readEnv = readEnv, version = version)
  case res.kind
  of KnobLoadKind.klLoaded:
    var unknownEnv: seq[string]
    for notice in res.session.notices:
      if notice.kind == KnobNoticeKind.nkUnknownEnv and
          notice.key.toUpperAscii().startsWith("RLNKEYSTORE_"):
        unknownEnv.add(notice.key)
    return ok((res.kind, res.session.state, "", unknownEnv))
  of KnobLoadKind.klHelp, KnobLoadKind.klVersion:
    return ok((res.kind, RlnKeystoreConf(), res.text, newSeq[string]()))

proc loadConf*(
    T: type RlnKeystoreConf,
    version = git_version,
    cmdLine: openArray[string] = commandLineParams(),
): Result[T, string] =
  let loaded = ?loadRlnKeystore(cmdLine = cmdLine, version = version)
  case loaded.kind
  of KnobLoadKind.klLoaded:
    ok(loaded.conf)
  of KnobLoadKind.klHelp:
    err("help requested")
  of KnobLoadKind.klVersion:
    err("version requested")

{.pop.}

when isMainModule:
  import std/sequtils, chronicles, stew/endians2, stint
  import ../../tools/rln_keystore_generator/rln_keystore_generator

  logScope:
    topics = "rlnkeystore main"

  let loaded = loadRlnKeystore().valueOr:
    error "failure while loading the configuration", error = error
    quit(QuitFailure)
  case loaded.kind
  of KnobLoadKind.klHelp:
    echo loaded.helpText
    quit(QuitSuccess)
  of KnobLoadKind.klVersion:
    echo "version / git commit hash: ", git_version
    quit(QuitSuccess)
  of KnobLoadKind.klLoaded:
    logging.setupLog(loaded.conf.logLevel, loaded.conf.logFormat)
    for envKey in loaded.unknownEnv:
      warn "Unknown environment variable ignored", envVar = envKey
    let c = loaded.conf
    doRlnKeystoreGenerator(
      RlnKeystoreGeneratorConf(
        execute: c.execute,
        chainId: UInt256.fromBytesBE(c.rlnRelayChainId.toBytesBE()),
        ethClientUrls: c.ethClientUrls.mapIt(string(it.reveal())),
        ethContractAddress: c.rlnRelayEthContractAddress,
        userMessageLimit:
          c.rlnRelayUserMessageLimit.get(DefaultRlnRelayUserMessageLimit),
        ethPrivateKey: c.rlnRelayEthPrivateKey.reveal(),
        credPath: c.rlnRelayCredPath,
        credPassword: c.rlnRelayCredPassword.reveal(),
      )
    )
