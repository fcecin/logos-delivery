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

proc setup*(): Waku =
  const versionString = "version / git commit hash: " & waku.git_version

  let loaded = loadNodeConf(version = versionString).valueOr:
    error "failure while loading the configuration", error = error
    quit(QuitFailure)
  case loaded.kind
  of CliLoadKind.ShowHelp, CliLoadKind.ShowVersion:
    echo loaded.text
    quit(QuitSuccess)
  of CliLoadKind.Loaded:
    discard

  var conf = loaded.conf.kernelConf
  if conf.networkConf.clusterId == 0'u16:
    let preset = NetworkPresetConf.TheWakuNetworkConf()
    conf.networkConf = NetworkConf.init(preset).valueOr:
      error "failure initializing network config", error = error
      quit(QuitFailure)

  info "Starting node"
  var waku = (waitFor Waku.new(conf)).valueOr:
    error "Waku initialization failed", error = error
    quit(QuitFailure)

  (waitFor waku.start()).isOkOr:
    error "Starting waku failed", error = error
    quit(QuitFailure)

  info "Node setup complete"
  return waku
