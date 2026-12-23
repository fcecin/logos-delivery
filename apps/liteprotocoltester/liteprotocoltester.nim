{.push raises: [].}

import
  results,
  std/[strutils, os, sequtils, net, tables],
  chronicles,
  chronos,
  metrics,
  system/ansi_c,
  libp2p/crypto/crypto

import
  apps/common/cli_sources,
  logos_delivery/conf/[kernel_conf_resolve, kernel_options],
  logos_delivery/waku/[
    common/enr,
    common/logging,
    waku as waku_factory,
    waku_node,
    node/waku_metrics,
    node/peer_manager,
    waku_lightpush/common,
    waku_filter_v2,
    waku_peer_exchange/protocol,
    waku_core/peers,
    waku_core/multiaddrstr,
  ],
  ./tester_config,
  ./publisher,
  ./receiver,
  ./diagnose_connections,
  ./service_peer_management

logScope:
  topics = "liteprotocoltester main"

proc logConfig(conf: LiteProtocolTesterConf) =
  info "Configuration: Lite protocol tester", conf = $conf

proc loadKernelDraftFromToml(
    path: string, ephemeralPorts = false
): Result[KernelConfDraft, string] =
  let metas = kernelOptionMetas(ephemeralPorts = ephemeralPorts)
  let sets = buildFlagSets(metas)
  let tomlVals =
    ?readTomlFile(path, sets.knownFlags, sets.aliasToFlag, sets.repeatableFlags)
  var draft = KernelConfDraft.init(ephemeralPorts = ephemeralPorts)
  for m in metas:
    if tomlVals.hasKey(m.name):
      let sv = tomlVals.getOrDefault(m.name)
      ?draft.applyKernelOption(m.name, sv.val, displayKey = sv.source)
  return ok(draft)

{.pop.}
when isMainModule:
  ## Node setup happens in 6 phases:
  ## 1. Set up storage
  ## 2. Initialize node
  ## 3. Mount and initialize configured protocols
  ## 4. Start node and mounted protocols
  ## 5. Start monitoring tools and external interfaces
  ## 6. Setup graceful shutdown hooks

  const versionString = "version / git commit hash: " & waku_factory.git_version

  let loaded = loadTesterConf(version = versionString).valueOr:
    error "failure while loading the configuration", error = error
    quit(QuitFailure)
  case loaded.kind
  of TesterLoadKind.ShowHelp, TesterLoadKind.ShowVersion:
    echo loaded.text
    quit(QuitSuccess)
  of TesterLoadKind.Loaded:
    discard
  let conf = loaded.conf

  ## Logging setup
  logging.setupLog(conf.logLevel, conf.logFormat)
  for envKey in loaded.unknownEnv:
    warn "Unknown environment variable ignored", envVar = envKey

  info "Running Lite Protocol Tester node", version = waku_factory.git_version
  logConfig(conf)

  ##Prepare Waku configuration
  ## - load from config file
  ## - override according to tester functionality
  ##

  var draft =
    if conf.configFile.isSome():
      loadKernelDraftFromToml(conf.configFile.get()).valueOr:
        error "Loading Waku configuration failed", error = error
        quit(QuitFailure)
    else:
      var d = KernelConfDraft.init(ephemeralPorts = true)
      d.quic = false
      d.peerManager.colocationLimit = 0
      d

  draft.log.level = conf.logLevel
  draft.log.format = conf.logFormat
  if conf.nat.strip() != "":
    draft.nat = parseNatStrategy(conf.nat).valueOr:
      error "Invalid NAT strategy", error = error
      quit(QuitFailure)
  else:
    draft.nat = NatStrategy(kind: NatNone)
  draft.peerManager.maxConnections = 500
  draft.peerManager.relayServiceRatio = "40:60"
  draft.subscriptions.shards = @[conf.shard]
  draft.subscriptions.contentTopics = conf.contentTopics
  draft.clusterId = Opt.some(conf.clusterId)
  draft.restEnabled = false
  draft.metricsEnabled = true
  draft.metricsConf.httpAddress = parseIpAddress("0.0.0.0")
  draft.metricsConf.httpPort = Port(conf.metricsPort)
  draft.peerExchange = Opt.some(false)
  draft.relay = Opt.some(false)
  draft.filter = Opt.some(false)
  draft.lightpush = Opt.some(false)
  draft.store = Opt.some(false)
  if draft.discv5Discovery.isNone() and draft.preset.strip().len == 0 and
      conf.clusterId != 1'u16:
    draft.discv5Discovery = Opt.some(false)

  let resolved = draft.resolve().valueOr:
    error "Issue converting the configuration", error = error
    quit(QuitFailure)

  var waku = (waitFor Waku.new(resolved.conf)).valueOr:
    error "Waku initialization failed", error = error
    quit(QuitFailure)

  (waitFor waku.start()).isOkOr:
    error "Starting waku failed", error = error
    quit(QuitFailure)

  info "Setting up shutdown hooks"

  proc asyncStopper(waku: Waku) {.async: (raises: []).} =
    (await waku.stop()).isOkOr:
      error "Waku shutdown failed", error = error
    quit(QuitSuccess)

  # Handle Ctrl-C SIGINT
  proc handleCtrlC() {.noconv.} =
    when defined(windows):
      # workaround for https://github.com/nim-lang/Nim/issues/4057
      setupForeignThreadGc()
    notice "Shutting down after receiving SIGINT"
    asyncSpawn asyncStopper(waku)

  setControlCHook(handleCtrlC)

  # Handle SIGTERM
  when defined(posix):
    proc handleSigterm(signal: cint) {.noconv.} =
      notice "Shutting down after receiving SIGTERM"
      asyncSpawn asyncStopper(waku)

    c_signal(ansi_c.SIGTERM, handleSigterm)

  # Handle SIGSEGV
  when defined(posix):
    proc handleSigsegv(signal: cint) {.noconv.} =
      # Require --debugger:native
      fatal "Shutting down after receiving SIGSEGV"

      # Not available in -d:release mode
      writeStackTrace()

      (waitFor waku.stop()).isOkOr:
        error "Waku shutdown failed", error = error
      quit(QuitFailure)

    c_signal(ansi_c.SIGSEGV, handleSigsegv)

  info "Node setup complete"

  var codec = WakuLightPushCodec
  # mounting relevant client, for PX filter client must be mounted ahead
  if conf.testFunc == TesterFunctionality.SENDER:
    codec = WakuLightPushCodec
  else:
    codec = WakuFilterSubscribeCodec

  var lookForServiceNode = false
  var serviceNodePeerInfo: RemotePeerInfo
  if conf.serviceNode.len == 0:
    if conf.bootstrapNode.len > 0:
      info "Bootstrapping with PeerExchange to gather random service node"
      let futForServiceNode = pxLookupServiceNode(waku.node, conf)
      if not (waitFor futForServiceNode.withTimeout(20.minutes)):
        error "Service node not found in time via PX"
        quit(QuitFailure)

      futForServiceNode.read().isOkOr:
        error "Service node for test not found via PX"
        quit(QuitFailure)

      serviceNodePeerInfo = selectRandomServicePeer(
        waku.node.peerManager, Opt.none(RemotePeerInfo), codec
      ).valueOr:
        error "Service node selection failed"
        quit(QuitFailure)
    else:
      error "No service or bootstrap node provided"
      quit(QuitFailure)
  else:
    # support for both ENR and URI formatted service node addresses
    serviceNodePeerInfo = translateToRemotePeerInfo(conf.serviceNode).valueOr:
      error "failed to parse service-node", node = conf.serviceNode
      quit(QuitFailure)

  info "Service node to be used", serviceNode = $serviceNodePeerInfo

  logSelfPeers(waku.node.peerManager)

  if conf.testFunc == TesterFunctionality.SENDER:
    setupAndPublish(waku.node, conf, serviceNodePeerInfo)
  else:
    setupAndListen(waku.node, conf, serviceNodePeerInfo)

  runForever()
