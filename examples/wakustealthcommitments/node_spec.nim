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

  let loaded = loadNodeConf(
    args = commandLineParams(),
    version = versionString,
    defaultPreset = "twn",
    logWarnings = false,
  ).valueOr:
    error "failure while loading the configuration", error = error
    quit(QuitFailure)
  case loaded.kind
  of KnobLoadKind.klHelp, KnobLoadKind.klVersion:
    echo loaded.text
    quit(QuitSuccess)
  of KnobLoadKind.klLoaded:
    discard

  let conf = loaded.conf.kernelConf
  let logConf = conf.nodeConf.log
  logging.setupLog(logConf.level, logConf.format, logConf.output).isOkOr:
    error "failure while setting up logging", error = error
    quit(QuitFailure)
  logConfEntries(loaded.logs)

  info "Starting node"
  var waku = (waitFor Waku.new(conf)).valueOr:
    error "Waku initialization failed", error = error
    quit(QuitFailure)

  (waitFor waku.start()).isOkOr:
    error "Starting waku failed", error = error
    quit(QuitFailure)

  info "Node setup complete"
  return waku
