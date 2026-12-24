{.push raises: [].}

import
  apps/logos_delivery_node/conf/node_cli_conf,
  logos_delivery/waku/[common/logging, waku, factory/networks_config]
import
  results,
  std/[strutils, os, sequtils],
  chronicles,
  chronos,
  metrics,
  libp2p/crypto/crypto

export
  networks_config, waku, logging, strutils, os, sequtils, chronicles, chronos, metrics,
  crypto

proc setup*(): Waku {.raises: [CatchableError].} =
  const versionString = "version / git commit hash: " & waku.git_version

  let rawArgs = commandLineParams()
  var loaded = loadNodeConf(
    args = rawArgs, version = versionString, logWarnings = false
  ).valueOr:
    error "failure while loading the configuration", error = error
    quit(QuitFailure)
  case loaded.kind
  of CliLoadKind.ShowHelp, CliLoadKind.ShowVersion:
    echo loaded.text
    quit(QuitSuccess)
  of CliLoadKind.Loaded:
    discard

  if loaded.conf.kernelConf.networkConf.clusterId == 0'u16:
    loaded = loadNodeConf(args = @["--preset=twn"] & rawArgs, version = versionString).valueOr:
      error "failure initializing network config", error = error
      quit(QuitFailure)
  else:
    logConfEntries(loaded.logs)
  let conf = loaded.conf.kernelConf

  info "Starting node"
  var waku = (waitFor Waku.new(conf)).valueOr:
    error "Waku initialization failed", error = error
    quit(QuitFailure)

  (waitFor waku.start()).isOkOr:
    error "Starting waku failed", error = error
    quit(QuitFailure)

  info "Node setup complete"
  return waku
