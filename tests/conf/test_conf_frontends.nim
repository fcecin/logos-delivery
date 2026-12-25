{.used.}

import
  std/[os, sequtils, sets, strutils, tables],
  chronos,
  knobs,
  knobs/facade,
  knobs/scalars,
  results,
  stint,
  testutils/unittests
import
  apps/chat2/config_chat2,
  apps/chat2bridge/config_chat2bridge,
  apps/chat2mix/config_chat2mix as chat2mix_conf,
  apps/liteprotocoltester/tester_config,
  apps/logos_delivery_node/conf/node_cli_conf,
  apps/networkmonitor/networkmonitor_config,
  apps/rlnkeystore/rlnkeystore,
  apps/wakucanary/wakucanary_config,
  examples/lightpush_mix/lightpush_publisher_mix_config,
  library/conf/json_conf,
  logos_delivery/waku/factory/preset_registry

const
  SampleKeyHex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
  SamplePubKeyHex = "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798"
  SampleMultiAddr =
    "/ip4/127.0.0.1/tcp/60000/p2p/16Uiu2HAmTUbnxLGT9JvV6mu9oPyDjqHK4Phs1VDJNUgESgNSkuby"
  SampleMixPubKey = repeat("aa", 32)
  IsolatedEnvPrefixes = [
    "LOGOS_DELIVERY_NODE_", "LOGOSDELIVERYNODE_", "RLNKEYSTORE_", "LITEPROTOCOLTESTER_",
    "CHAT2_", "NETWORKMONITOR_", "WAKUCANARY_",
  ]
  NodeOnlyKeys = [
    "config-file", "rest", "rest-address", "rest-port", "rest-relay-cache-capacity",
    "rest-messaging-cache-capacity", "rest-admin", "rest-allow-origin",
    "metrics-server", "metrics-server-address", "metrics-server-port",
  ]
  LibraryOnlyKeys = [
    "mode", "plugin-kad-discovery", "mix-rln-registry-id", "mix-rln-identifier-hex",
    "mix-rln-metadata-topic", "extra-listen-shard", "rate-limit-enabled",
    "rate-limit-epoch-sec", "rate-limit-messages-per-epoch",
    "rate-limit-approached-threshold-percent", "backfill-enabled",
    "backfill-request-timeout-seconds",
  ]

type SavedEnvVar = object
  envName, envVal: string
  envHad: bool

template withTempEnv(pairs: openArray[(string, string)], body: untyped) =
  block:
    var saved: seq[SavedEnvVar]
    var savedKeys = initHashSet[string]()
    var ambientKeys: seq[string]
    for k, _ in envPairs():
      let upper = k.toUpperAscii()
      for pfx in IsolatedEnvPrefixes:
        if upper.startsWith(pfx):
          ambientKeys.add(k)
          break
    for k in ambientKeys:
      saved.add(SavedEnvVar(envName: k, envVal: getEnv(k), envHad: true))
      savedKeys.incl(k)
      delEnv(k)
    for (k, v) in pairs:
      if k notin savedKeys:
        saved.add(SavedEnvVar(envName: k, envVal: getEnv(k), envHad: existsEnv(k)))
        savedKeys.incl(k)
      putEnv(k, v)
    defer:
      for item in saved:
        if item.envHad:
          putEnv(item.envName, item.envVal)
        else:
          delEnv(item.envName)
    body

type OptionSample = object
  jsonLiteral, cliVal, extraJson: string
  extraCli: seq[string]
  extraTomlLines: seq[string]

func sampleForOption(m: KnobMeta): OptionSample =
  ## Schema-directed sample generator for NodeCli and Library options.
  var s =
    case m.name
    of "log-level":
      OptionSample(jsonLiteral: "\"DEBUG\"", cliVal: "DEBUG")
    of "log-format":
      OptionSample(jsonLiteral: "\"JSON\"", cliVal: "JSON")
    of "rln-relay-eth-client-address":
      OptionSample(
        jsonLiteral: "[\"http://127.0.0.1:8545/\"]", cliVal: "http://127.0.0.1:8545/"
      )
    of "rln-relay-eth-contract-address":
      OptionSample(
        jsonLiteral: "\"0x1234567890abcdef1234567890abcdef12345678\"",
        cliVal: "0x1234567890abcdef1234567890abcdef12345678",
      )
    of "max-msg-size":
      OptionSample(jsonLiteral: "\"200KiB\"", cliVal: "200KiB")
    of "protected-shard":
      OptionSample(
        jsonLiteral: "[\"0:" & SamplePubKeyHex & "\"]", cliVal: "0:" & SamplePubKeyHex
      )
    of "preset":
      OptionSample(jsonLiteral: "\"logos.dev\"", cliVal: "logos.dev")
    of "nodekey", "mixkey", "mix-rln-identifier-hex":
      OptionSample(jsonLiteral: "\"" & SampleKeyHex & "\"", cliVal: SampleKeyHex)
    of "nat":
      OptionSample(jsonLiteral: "\"none\"", cliVal: "none")
    of "relay-service-ratio":
      OptionSample(jsonLiteral: "\"60:40\"", cliVal: "60:40")
    of "store-message-retention-policy":
      OptionSample(jsonLiteral: "\"time:3600\"", cliVal: "time:3600")
    of "store-message-db-url":
      OptionSample(
        jsonLiteral: "\"sqlite:///tmp/test.sqlite3\"",
        cliVal: "sqlite:///tmp/test.sqlite3",
      )
    of "mixnode":
      OptionSample(
        jsonLiteral: "[\"" & SampleMultiAddr & ":" & SampleMixPubKey & "\"]",
        cliVal: SampleMultiAddr & ":" & SampleMixPubKey,
      )
    of "rate-limit":
      OptionSample(jsonLiteral: "[\"lightpush:50/1s\"]", cliVal: "lightpush:50/1s")
    of "entry-node", "kad-bootstrap-node":
      OptionSample(
        jsonLiteral: "[\"" & SampleMultiAddr & "\"]", cliVal: SampleMultiAddr
      )
    of "storenode", "filternode", "lightpushnode", "peer-exchange-node":
      OptionSample(jsonLiteral: "\"" & SampleMultiAddr & "\"", cliVal: SampleMultiAddr)
    of "ext-multiaddr":
      OptionSample(
        jsonLiteral: "[\"/ip4/1.2.3.4/tcp/60000\"]", cliVal: "/ip4/1.2.3.4/tcp/60000"
      )
    of "relay", "filter", "lightpush", "discv5-discovery", "peer-exchange",
        "quic-support":
      OptionSample(jsonLiteral: "false", cliVal: "false")
    of "mode":
      OptionSample(jsonLiteral: "\"Edge\"", cliVal: "Edge")
    of "anonymity-level":
      OptionSample(
        jsonLiteral: "\"Required\"",
        cliVal: "Required",
        extraJson: "",
        extraCli: @["--messaging-api=true"],
        extraTomlLines: @["messaging-api = true"],
      )
    of "reliability":
      OptionSample(
        jsonLiteral: "true",
        cliVal: "true",
        extraJson: "",
        extraCli: @["--messaging-api=true"],
        extraTomlLines: @["messaging-api = true"],
      )
    of "backfill-enabled":
      OptionSample(jsonLiteral: "false", cliVal: "false")
    of "websocket-secure-support":
      OptionSample(
        jsonLiteral: "true",
        cliVal: "true",
        extraJson:
          ", \"websocket-secure-key-path\": \"/k\", \"websocket-secure-cert-path\": \"/c\"",
        extraCli: @["--websocket-secure-key-path=/k", "--websocket-secure-cert-path=/c"],
        extraTomlLines:
          @["websocket-secure-key-path = \"/k\"", "websocket-secure-cert-path = \"/c\""],
      )
    of "websocket-secure-key-path":
      OptionSample(
        jsonLiteral: "\"/tmp/ws.key\"",
        cliVal: "/tmp/ws.key",
        extraJson:
          ", \"websocket-secure-support\": true, \"websocket-secure-cert-path\": \"/c\"",
        extraCli:
          @["--websocket-secure-support=true", "--websocket-secure-cert-path=/c"],
        extraTomlLines:
          @["websocket-secure-support = true", "websocket-secure-cert-path = \"/c\""],
      )
    of "websocket-secure-cert-path":
      OptionSample(
        jsonLiteral: "\"/tmp/ws.crt\"",
        cliVal: "/tmp/ws.crt",
        extraJson:
          ", \"websocket-secure-support\": true, \"websocket-secure-key-path\": \"/k\"",
        extraCli: @["--websocket-secure-support=true", "--websocket-secure-key-path=/k"],
        extraTomlLines:
          @["websocket-secure-support = true", "websocket-secure-key-path = \"/k\""],
      )
    else:
      case m.typeName
      of "bool", "Opt[bool]":
        OptionSample(jsonLiteral: "true", cliVal: "true")
      of "Port", "Opt[Port]":
        OptionSample(jsonLiteral: "60123", cliVal: "60123")
      of "IpAddress":
        OptionSample(jsonLiteral: "\"127.0.0.2\"", cliVal: "127.0.0.2")
      of "seq[IpAddress]":
        OptionSample(jsonLiteral: "[\"1.1.1.1\"]", cliVal: "1.1.1.1")
      of "seq[uint16]":
        OptionSample(jsonLiteral: "[3]", cliVal: "3")
      of "seq[string]":
        OptionSample(
          jsonLiteral: "[\"/app/1/chat/proto\"]", cliVal: "/app/1/chat/proto"
        )
      of "int", "int8", "int16", "int32", "int64", "uint", "uint8", "uint16", "uint32",
          "uint64", "Opt[uint]", "Opt[uint16]", "Opt[uint64]":
        OptionSample(jsonLiteral: "42", cliVal: "42")
      else:
        OptionSample(jsonLiteral: "\"sample-val\"", cliVal: "sample-val")

  if s.extraJson.len == 0 and s.extraCli.len == 0:
    if m.name == "store-sync":
      s.extraJson = ", \"store\": true"
      s.extraCli = @["--store=true"]
      s.extraTomlLines = @["store = true"]
    elif m.parent == "store-sync":
      s.extraJson = ", \"store\": true, \"store-sync\": true"
      s.extraCli = @["--store=true", "--store-sync=true"]
      s.extraTomlLines = @["store = true", "store-sync = true"]
    elif m.parent.len > 0:
      s.extraJson = ", \"" & m.parent & "\": true"
      s.extraCli = @["--" & m.parent & "=true"]
      s.extraTomlLines = @[m.parent & " = true"]
  return s

func probeEntryForOption(m: KnobMeta, s: OptionSample): OverlayEntry =
  if m.isRepeatable:
    let clean =
      if s.cliVal.len > 0:
        @[knobRaw(s.cliVal)]
      else:
        @[]
    return OverlayEntry(key: m.name, val: KnobVal(isSeq: true, items: clean))
  return
    OverlayEntry(key: m.name, val: KnobVal(isSeq: false, items: @[knobRaw(s.cliVal)]))

func buildFacadeProbe(rank: KnobRank, m: KnobMeta): FacadeProbe =
  let s = sampleForOption(m)
  var setupEntries: seq[OverlayEntry]
  for extra in s.extraCli:
    let body = extra[2 .. ^1]
    let eq = body.find('=')
    let k = body[0 ..< eq]
    let v = body[eq + 1 .. ^1]
    setupEntries.add(
      OverlayEntry(key: k, val: KnobVal(isSeq: false, items: @[knobRaw(v)]))
    )
  if m.name == "websocket-secure-key-path":
    setupEntries.add(knobEntry("websocket-secure-key-path", "/base.key"))
  elif m.name == "websocket-secure-cert-path":
    setupEntries.add(knobEntry("websocket-secure-cert-path", "/base.crt"))
  let setupOvs =
    if setupEntries.len > 0:
      @[KnobOverlay(rank: rank, name: "setup-" & m.name, entries: setupEntries)]
    else:
      @[]
  let ov = KnobOverlay(
    rank: rank, name: "probe-" & m.name, entries: @[probeEntryForOption(m, s)]
  )
  return facadeProbe(m.name, ov, setup = setupOvs)

func kebabToCamel(s: string): string =
  var res = newStringOfCap(s.len)
  var upperNext = false
  for ch in s:
    if ch == '-':
      upperNext = true
    elif upperNext:
      res.add(toUpperAscii(ch))
      upperNext = false
    else:
      res.add(ch)
  return res

suite "independent frontend separation effect coverage and parity":
  test "NodeCli and Library frontends separate one-sided options strictly":
    let nodeMetas = NodeCliSurface.metas
    let msgMetas = availableConfigOptions(messagingApi = true)
    let kernMetas = availableConfigOptions(messagingApi = false)

    var nodeByName, msgByName, kernByName: Table[string, KnobMeta]
    for m in nodeMetas:
      nodeByName[m.name] = m
    for m in msgMetas:
      msgByName[m.name] = m
    for m in kernMetas:
      kernByName[m.name] = m

    for k in NodeOnlyKeys:
      check:
        nodeByName.hasKey(k)
        not msgByName.hasKey(k)
        not kernByName.hasKey(k)

    for k in LibraryOnlyKeys:
      check:
        not nodeByName.hasKey(k)
        msgByName.hasKey(k)

    check:
      not kernByName.hasKey("mode")
      not kernByName.hasKey("reliability")
      nodeByName["messaging-api"].defaultValue == "false"
      msgByName["messaging-api"].defaultValue == "true"
      kernByName["messaging-api"].defaultValue == "false"
      msgByName["store-sync-relay-jitter"].hidden
      "Secret[" in msgByName["rln-relay-cred-password"].typeName
      "Secret[" in nodeByName["rln-relay-cred-password"].typeName
      msgByName["tcp-port"].defaultValue == "0"
      msgByName["discv5-udp-port"].defaultValue == "0"
      msgByName["websocket-port"].defaultValue == "0"
      kernByName["tcp-port"].defaultValue == "60000"
      kernByName["discv5-udp-port"].defaultValue == "9000"
      kernByName["websocket-port"].defaultValue == "8000"
      nodeByName["tcp-port"].defaultValue == "60000"
      nodeByName["rest-port"].defaultValue == "8645"
      nodeByName["metrics-server-port"].defaultValue == "8008"
      nodeByName["relay"].defaultValue == "true"
      nodeByName["rln-relay"].defaultValue == "false"
      nodeByName["discv5-discovery"].defaultValue == "true"
      msgByName["relay"].defaultValue == "true"
      msgByName["rln-relay"].defaultValue == "false"

    # Library metadata carries zero CLI-specific wording.
    for m in msgMetas:
      check:
        "CLI" notin m.desc
        "FFI" notin m.desc
        m.typeName != "Opt[bool]"
    for m in nodeMetas:
      check:
        "FFI" notin m.desc
        m.typeName != "Opt[bool]"

    # Library rejects node-only options; CLI rejects library-only options.
    for badJson in [
      """{"mode": "Core", "rest": true}""", """{"mode": "Core", "rest-port": 8645}""",
      """{"mode": "Core", "metrics-server": true}""",
      """{"mode": "Core", "config-file": "/tmp/a.toml"}""",
    ]:
      check parseLogosDeliveryConf(badJson, logWarnings = false).isErr()

    for badCli in [
      @["--mode=Core"],
      @["--plugin-kad-discovery=true"],
      @["--mix-rln-registry-id=reg-1"],
      @["--extra-listen-shard=2"],
      @["--backfill-enabled=false"],
    ]:
      check loadNodeConf(badCli, readEnv = false, logWarnings = false).isErr()

  test "every NodeCli and Library option has an observable effect via verifyFacadeEffects":
    var nodeProbes: seq[FacadeProbe]
    for m in canonicalSurfaceMetas(NodeCliSurface):
      if m.name == "config-file":
        continue
      nodeProbes.add(buildFacadeProbe(krCli, m))

    proc lowerNode(
        s: KnobSession[NodeCliPanelState]
    ): Result[LogosDeliveryConf, string] {.gcsafe, raises: [].} =
      return ok((?lowerNodeCliSession(s)).conf)

    let nodeEffRes = verifyFacadeEffects(
      NodeCliPanel,
      NodeCliPanelState(),
      lowerNode,
      nodeProbes,
      ignoreKeys = @["config-file"],
      probeMetas = canonicalSurfaceMetas(NodeCliSurface),
    )
    check nodeEffRes.errorOr("") == ""

    var libProbes: seq[FacadeProbe]
    for m in canonicalSurfaceMetas(FfiMessagingSurface):
      if m.name == "messaging-api":
        libProbes.add(
          facadeProbe(
            m.name,
            KnobOverlay(
              rank: krJson,
              name: "probe-messaging-api",
              entries: @[knobEntry("messaging-api", false)],
            ),
          )
        )
      else:
        libProbes.add(buildFacadeProbe(krJson, m))

    proc lowerLib(
        s: KnobSession[LibraryPanelState]
    ): Result[LogosDeliveryConf, string] {.gcsafe, raises: [].} =
      return ok((?lowerLibrarySession(s)).conf)

    var baseLibState = LibraryPanelState(
      controls:
        LibraryControls(mode: Opt.some(LogosDeliveryMode.Core), messagingApi: true)
    )
    baseLibState.lib.tcpPort = Port(0)
    baseLibState.lib.discv5UdpPort = Port(0)
    baseLibState.lib.wsPort = Port(0)

    let libEffRes = verifyFacadeEffects(
      LibraryPanel,
      baseLibState,
      lowerLib,
      libProbes,
      probeMetas = canonicalSurfaceMetas(FfiMessagingSurface),
    )
    check libEffRes.errorOr("") == ""

  test "every individual option mutates lowered conf beyond its gate parent and matches across CLI JSON aliases and TOML":
    let tmpDir = getTempDir() / "test_conf_frontends_all_" & $getCurrentProcessId()
    createDir(tmpDir)
    defer:
      removeDir(tmpDir)

    var libNames = initHashSet[string]()
    for m in FfiKernelSurface.metas:
      libNames.incl(m.name)

    # Every NodeCli option mutates LogosDeliveryConf and matches TOML and shared JSON.
    for m in NodeCliSurface.metas:
      if m.name == "config-file":
        continue
      let s = sampleForOption(m)
      let baseExtraCli =
        if m.name == "websocket-secure-key-path":
          s.extraCli & @["--websocket-secure-key-path=/base.key"]
        elif m.name == "websocket-secure-cert-path":
          s.extraCli & @["--websocket-secure-cert-path=/base.crt"]
        else:
          s.extraCli

      let baseCli = loadNodeConf(baseExtraCli, readEnv = false, logWarnings = false)
        .expect("base cli for " & m.name)
      let withCli = loadNodeConf(
          s.extraCli & @["--" & m.name & "=" & s.cliVal],
          readEnv = false,
          logWarnings = false,
        )
        .expect("cli option " & m.name)
      check $withCli.conf != $baseCli.conf

      # TOML parity across both ungated and gated NodeCli options.
      let p = tmpDir / (m.name & ".toml")
      var lines = s.extraTomlLines
      lines.add(m.name & " = " & s.jsonLiteral)
      writeFile(p, lines.join("\n") & "\n")
      let fromToml = loadNodeConf(
          @["--config-file=" & p], readEnv = false, logWarnings = false
        )
        .expect("toml for " & m.name)
      check $fromToml.conf == $withCli.conf

      # Shared kernel options match FfiKernel JSON (both canonical and camelCase alias).
      if m.name in libNames and m.name != "messaging-api":
        let baseExtraJson =
          if m.name == "websocket-secure-key-path":
            s.extraJson & ", \"websocket-secure-key-path\": \"/base.key\""
          elif m.name == "websocket-secure-cert-path":
            s.extraJson & ", \"websocket-secure-cert-path\": \"/base.crt\""
          else:
            s.extraJson
        let baseJ = parseLogosDeliveryConf(
            "{\"messaging-api\": false" & baseExtraJson & "}", logWarnings = false
          )
          .expect("base json for " & m.name)
        let withJ = parseLogosDeliveryConf(
            "{\"messaging-api\": false" & s.extraJson & ", \"" & m.name & "\": " &
              s.jsonLiteral & "}",
            logWarnings = false,
          )
          .expect("json option " & m.name)
        let alias =
          if m.alias.len > 0:
            m.alias
          else:
            kebabToCamel(m.name)
        let fromAlias = parseLogosDeliveryConf(
            "{\"messaging-api\": false" & s.extraJson & ", \"" & alias & "\": " &
              s.jsonLiteral & "}",
            logWarnings = false,
          )
          .expect("alias json for " & m.name)
        check:
          $baseJ.kernelConf == $baseCli.conf.kernelConf
          $withJ.kernelConf == $withCli.conf.kernelConf
          $fromAlias.kernelConf == $withCli.conf.kernelConf

    # Every Library-only option also mutates LogosDeliveryConf beyond its gate parent.
    for m in FfiMessagingSurface.metas:
      if m.name notin LibraryOnlyKeys:
        continue
      let s = sampleForOption(m)
      let baseJson =
        if m.name == "mode":
          "{\"mode\": \"Core\"}"
        else:
          "{\"mode\": \"Core\"" & s.extraJson & "}"
      let withJson =
        if m.name == "mode":
          "{\"mode\": \"Edge\"}"
        else:
          "{\"mode\": \"Core\"" & s.extraJson & ", \"" & m.name & "\": " & s.jsonLiteral &
            "}"
      let baseJ = parseLogosDeliveryConf(baseJson, logWarnings = false).expect(
          "base lib for " & m.name
        )
      let withJ = parseLogosDeliveryConf(withJson, logWarnings = false).expect(
          "lib option " & m.name
        )
      check $withJ != $baseJ

  test "JSON enforces strict scalar types large uint64 duplicates sorted errors and Edge TWN rln-relay false":
    for bad in [
      """{"mode": "Core", "log-output": false}""",
      """{"mode": "Core", "log-output": 1e309}""",
      """{"mode": "Core", "rln-relay-cred-password": 12345}""",
      """{"mode": "Core", "relay": 1}""", """{"mode": "Core", "relay": "yes"}""",
      """{"mode": "Core", "tcp-port": "60000"}""",
      """{"mode": "Core", "backfill-enabled": 0}""",
    ]:
      check parseLogosDeliveryConf(bad, logWarnings = false).isErr()

    check parseLogosDeliveryConf(
      """{"mode": "Core", "tcp-port": 60000, "tcp-port": 60001}""", logWarnings = false
    )
      .isErr()
    check parseLogosDeliveryConf("""{"mode": "Core"} trailing""", logWarnings = false)
      .isErr()

    let big = parseLogosDeliveryConf(
        """{"mode": "Core", "rln-relay": true, "rln-relay-user-message-limit": 10000000000000000000, "rate-limit-epoch-sec": 10000000000000000001}""",
        logWarnings = false,
      )
      .expect("uint64 >= 2^63 in JSON")
    check:
      big.kernelConf.nodeConf.rln.userMessageLimit == Opt.some(10000000000000000000'u64)
      big.messagingConf.get().rateLimit.epochPeriodSec == 10000000000000000001'u64

    let errMsg = parseLogosDeliveryConf(
        """{"mode": "Core", "z-unknown": 1, "a-unknown": 2}""", logWarnings = false
      )
      .errorOr("accepted")
    check errMsg == "unknown config fields: a-unknown, z-unknown"

    # Edge mode turns relay off, so twn with rln-relay=false must converge.
    let edgeTwn = parseLogosDeliveryConf(
        """{"mode": "Edge", "preset": "twn", "rln-relay": false}""", logWarnings = false
      )
      .expect("edge twn rln-relay=false")
    check:
      not edgeTwn.kernelConf.protocolsConf.relay
      edgeTwn.kernelConf.networkConf.rln.enabled == Opt.some(false)

    # Custom preset with clusterId=1 must not hijack into twn on fixpoint pass 1.
    const CustomC1Preset = "test.custom-cluster1"
    registerPreset(
      CustomC1Preset,
      """{"clusterId":1,"maxMessageSize":"150KiB","shardingConf":[0],"rlnRelay":false,"mix":true,"discv5Discovery":false}""",
    ).isOkOr:
      raiseAssert error
    let customC1Json = parseLogosDeliveryConf(
        """{"mode": "Core", "preset": """" & CustomC1Preset & """"}""",
        logWarnings = false,
      )
      .expect("custom clusterId 1 json")
    let customC1Cli = loadNodeConf(
        @["--preset=" & CustomC1Preset], readEnv = false, logWarnings = false
      )
      .expect("custom clusterId 1 cli")
    check:
      customC1Json.kernelConf.networkConf.clusterId == 1'u16
      customC1Json.kernelConf.protocolsConf.mix.enabled
      not customC1Json.kernelConf.networkConf.discovery.discv5
      customC1Json.kernelConf.networkConf.rln.enabled.isNone()
      customC1Cli.conf.kernelConf.networkConf.clusterId == 1'u16
      customC1Cli.conf.kernelConf.protocolsConf.mix.enabled
      not customC1Cli.conf.kernelConf.networkConf.discovery.discv5
      customC1Cli.conf.kernelConf.networkConf.rln.enabled.isNone()

    # Deferred mix-key-rotation when mix=false must not overwrite preset keyRotation.
    let deferredMixRot = loadNodeConf(
        @["--preset=logos.dev", "--mix=false", "--mix-key-rotation=true"],
        readEnv = false,
        logWarnings = false,
      )
      .expect("deferred mix-key-rotation")
    check:
      not deferredMixRot.conf.kernelConf.protocolsConf.mix.enabled
      deferredMixRot.conf.kernelConf.networkConf.mix.keyRotation

  test "CLI rejects missing values bad bools underscores and redacts secrets":
    check:
      loadNodeConf(@["--log-output", "--rest=true"], readEnv = false).isErr()
      loadNodeConf(@["--tcp-port", "--help"], readEnv = false).isErr()
      "invalid boolean value for --relay" in
        loadNodeConf(@["--relay", "flase"], readEnv = false).errorOr("ok")
      loadNodeConf(@["--tcp-port=-1"], readEnv = false).isErr()
      loadNodeConf(@["--rest-port=99999"], readEnv = false).isErr()
      loadNodeConf(@["--tcp-port=60000___"], readEnv = false).isErr()

    let yRes = loadNodeConf(
        @["--relay=n", "--store=y"], readEnv = false, logWarnings = false
      )
      .expect("y/n")
    check:
      not yRes.conf.kernelConf.protocolsConf.relay
      yRes.conf.kernelConf.protocolsConf.store.enabled

    let badKeyErr =
      loadNodeConf(@["--nodekey=supersecretkey123"], readEnv = false).errorOr("ok")
    let badFlagErr =
      loadNodeConf(@["-nodekey=supersecretkey123"], readEnv = false).errorOr("ok")
    let badPosErr =
      loadNodeConf(@["supersecretpositional"], readEnv = false).errorOr("ok")
    let badRpcErr = loadNodeConf(
        @["--rln-relay-eth-client-address=http://user:pw@bad host"], readEnv = false
      )
      .errorOr("ok")
    var nodeSample = NodeCliOptions()
    nodeSample.rln.credPassword = secret("supersecretpass")
    var libSample = LibraryOptions()
    libSample.rln.credPassword = secret("supersecretpass")
    check:
      "supersecretkey123" notin badKeyErr
      "supersecretkey123" notin badFlagErr
      "supersecretpositional" notin badPosErr
      "user:pw" notin badRpcErr
      "supersecretpass" notin $nodeSample
      "<redacted>" in $nodeSample
      "supersecretpass" notin $libSample
      "<redacted>" in $libSample

    let helpRes = loadNodeConf(@["--help"], readEnv = false).expect("help")
    check:
      helpRes.kind == KnobLoadKind.klHelp
      "LOGOS_DELIVERY_NODE_" in helpRes.text
      "CLI flags > LOGOS_DELIVERY_NODE_* env vars" in helpRes.text
      "pass --<flag>=false to disable" in helpRes.text
      "implies --websocket-support" in helpRes.text
      "(requires --rest)" in helpRes.text
      "(requires --rest, repeatable)" in helpRes.text
      "store-sync-relay-jitter" notin helpRes.text
      "--plugin-kad-discovery" notin helpRes.text
      "--mix-rln-registry-id" notin helpRes.text

    check:
      "(use --relay=false)" in
        loadNodeConf(@["--no-relay"], readEnv = false).errorOr("ok")
      "expected true/false" in
        loadNodeConf(@["--relay", "flase"], readEnv = false).errorOr("ok")
      loadNodeConf(@["--log-output", "-x"], readEnv = false).isErr()

  test "environment parser handles IPv6 origins unknown warnings and provenance":
    withTempEnv(
      [
        ("LOGOS_DELIVERY_NODE_REST_ALLOW_ORIGIN", "[::1]:8080"),
        ("LOGOS_DELIVERY_NODE_CONFIG_FILE", ""),
        ("LOGOS_DELIVERY_NODE_TCP_PROT", "60001"),
        ("LOGOS_DELIVERY_NODE_SERVICE_HOST", "10.0.0.1"),
        ("LOGOS_DELIVERY_NODE_PORT_60000_TCP", "tcp://10.0.0.1:60000"),
        ("LOGOS_DELIVERY_NODE_REST_SERVICE_HOST", "10.0.0.2"),
        ("LOGOS_DELIVERY_NODE_REST_PORT_8645_TCP", "tcp://10.0.0.2:8645"),
      ]
    ):
      let loaded = loadNodeConf(@["--rest=true"], readEnv = true, logWarnings = false)
        .expect("env ipv6 and unknown warning")
      check loaded.conf.kernelConf.nodeConf.rest.get().allowOrigin == @["[::1]:8080"]
      var unknownDetails: seq[string]
      for entry in loaded.logs:
        if entry.kind == KnobNoticeKind.nkUnknownEnv:
          unknownDetails.add(entry.key)
      check unknownDetails == @["LOGOS_DELIVERY_NODE_TCP_PROT"]

      for (envVal, expected) in [
        ("""["[::1]"]""", @["[::1]"]),
        ("""["[2001:db8::1]"]""", @["[2001:db8::1]"]),
        ("""["[::1]", "[2001:db8::1]"]""", @["[::1]", "[2001:db8::1]"]),
        ("[::1]:8080 [2001:db8::1]:9000", @["[::1]:8080", "[2001:db8::1]:9000"]),
        ("[::1]:8080 http://localhost:3000", @["[::1]:8080", "http://localhost:3000"]),
      ]:
        putEnv("LOGOS_DELIVERY_NODE_REST_ALLOW_ORIGIN", envVal)
        let res = loadNodeConf(@["--rest=true"], readEnv = true, logWarnings = false)
          .expect("bare ipv6 " & envVal)
        check res.conf.kernelConf.nodeConf.rest.get().allowOrigin == expected

      putEnv("LOGOS_DELIVERY_NODE_REST_ALLOW_ORIGIN", "[123, true]")
      check loadNodeConf(@["--rest=true"], readEnv = true, logWarnings = false).isErr()
      putEnv("LOGOS_DELIVERY_NODE_REST_ALLOW_ORIGIN", "[\"http://localhost:3000\"]")
      let jsonEnv = loadNodeConf(@["--rest=true"], readEnv = true, logWarnings = false)
        .expect("json array env")
      check jsonEnv.conf.kernelConf.nodeConf.rest.get().allowOrigin ==
        @["http://localhost:3000"]

      withTempEnv([("LOGOS_DELIVERY_NODE_TCP_PORT", "notaport")]):
        let envErr =
          loadNodeConf(@[], readEnv = true, logWarnings = false).errorOr("ok")
        check:
          "LOGOS_DELIVERY_NODE_TCP_PORT" in envErr
          "--tcp-port" notin envErr

    check:
      isKubernetesServiceEnv(
        "LOGOS_DELIVERY_NODE_FOO_PORT_PORT_60000_TCP", NodeEnvvarPrefix
      )
      isKubernetesServiceEnv(
        "LOGOS_DELIVERY_NODE_PORT_60000_SCTP_ADDR", NodeEnvvarPrefix
      )
      not isKubernetesServiceEnv("LOGOS_DELIVERY_NODE_PORT_0_TCP", NodeEnvvarPrefix)
      not isKubernetesServiceEnv("LOGOS_DELIVERY_NODE_PORT_99999_TCP", NodeEnvvarPrefix)
      not isKubernetesServiceEnv(
        "LOGOS_DELIVERY_NODE_PORT_60000_TCP_TYPO", NodeEnvvarPrefix
      )

  test "TOML enforces strict scalars CRLF multiline strings large uint64 and shadowed RPC validation":
    let tmpDir = getTempDir() / "test_conf_frontends_toml_" & $getCurrentProcessId()
    createDir(tmpDir)
    defer:
      removeDir(tmpDir)

    let validPath = tmpDir / "valid.toml"
    writeFile(
      validPath,
      "tcp-port = 61234 # inline comment\r\n" & "rln-relay = true\r\n" &
        "rln-relay-user-message-limit = 10000000000000000000\r\n" &
        "rln-relay-epoch-sec = 0x8000000000000001\r\n" &
        "local-storage-path = \"\"\"/tmp/multi\"\"\"\r\n" & "shard = []\r\n",
    )
    let loaded = loadNodeConf(
        @["--config-file=" & validPath], readEnv = false, logWarnings = false
      )
      .expect("valid toml")
    check:
      loaded.conf.kernelConf.nodeConf.transport.tcpPort == Port(61234)
      loaded.conf.kernelConf.nodeConf.rln.userMessageLimit ==
        Opt.some(10000000000000000000'u64)
      loaded.conf.kernelConf.networkConf.rln.epochSizeSec == 0x8000000000000001'u64
      loaded.conf.kernelConf.nodeConf.storagePath == "/tmp/multi"

    # Shadowed malformed ETH RPC URL in TOML fails even if CLI overrides it.
    let badRpcPath = tmpDir / "shadowed_bad_rpc.toml"
    writeFile(
      badRpcPath, "rln-relay-eth-client-address = [\"ws://bad-rpc.invalid:8546\"]\n"
    )
    check loadNodeConf(
      @[
        "--config-file=" & badRpcPath,
        "--rln-relay-eth-client-address=http://127.0.0.1:8545/",
      ],
      readEnv = false,
      logWarnings = false,
    )
      .isErr()

    for idx, content in [
      "log-output = false\n", "rln-relay-cred-password = 12345\n",
      "tcp-port = \"60000\"\n", "relay = 1\n", "rln-relay-epoch-sec = -0x10\n",
      "tcp-port = 60001\ntcp-port = 60002\n", "tcp-port = 60001\ntcpPort = 60002\n",
      "config-file = \"other.toml\"\n", "[section]\ntcp-port = 60001\n",
      "tcp-port = 60001 max-connections = 10\n", "shard = 1\n", "tcp-port = [60001]\n",
      "rln-relay-epoch-sec = 0x10000000000000000\n",
    ]:
      let badPath = tmpDir / ("bad_" & $idx & ".toml")
      writeFile(badPath, content)
      check loadNodeConf(
        @["--config-file=" & badPath], readEnv = false, logWarnings = false
      )
        .isErr()

    for (fname, content, wantSubstr) in [
      ("float.toml", "tcp-port = 1.5\n", "expected port number"),
      ("date.toml", "tcp-port = 2026-01-01\n", "TOML dates are not supported"),
      ("bad_port.toml", "tcp-port = 99999\n", "bad_port.toml (tcp-port)"),
    ]:
      let p = tmpDir / fname
      writeFile(p, content)
      let errMsg = loadNodeConf(
          @["--config-file=" & p], readEnv = false, logWarnings = false
        )
        .errorOr("ok")
      check wantSubstr in errMsg

    let appOnlyPath = tmpDir / "app_only.toml"
    writeFile(appOnlyPath, "mode = \"Core\"\n")
    check loadNodeCliToml(appOnlyPath).isErr()

  test "opt-in boundaries and explicit zero port ignored option warnings":
    let noStore = loadNodeConf(
        @["--store-sync=true"], readEnv = false, logWarnings = false
      )
      .expect("no store")
    check:
      not noStore.conf.kernelConf.protocolsConf.store.enabled
      noStore.conf.kernelConf.protocolsConf.store.sync.isNone()
      "--store-sync is ignored: --store is not enabled" in noStore.warnings

    let noKad = parseLogosDeliveryConfWithWarnings(
        """{"mode": "Core", "preset": "twn", "plugin-kad-discovery": true}""",
        logWarnings = false,
      )
      .expect("twn plugin off")
    check:
      not noKad.conf.kernelConf.networkConf.discovery.kademlia
      noKad.conf.kernelConf.networkConf.discovery.kadBootstrapNodes.len == 0
      "--plugin-kad-discovery is ignored: --enable-kad-discovery is not enabled" in
        noKad.warnings

    let port0 = loadNodeConf(
        @["--discv5-discovery=false", "--discv5-udp-port=0", "--websocket-port=0"],
        readEnv = false,
        logWarnings = false,
      )
      .expect("port 0 warnings")
    check:
      "--discv5-udp-port is ignored: --discv5-discovery is not enabled" in port0.warnings
      "--websocket-port is ignored: --websocket-support is not enabled" in port0.warnings

    let mixRlnOff = parseLogosDeliveryConfWithWarnings(
        """{"mode": "Core", "mix-rln-registry-id": "reg-1", "mix-rln-metadata-topic": "/app/1/meta/proto"}""",
        logWarnings = false,
      )
      .expect("mix-rln-registry-id")
    check:
      "--mix-rln-registry-id is ignored: --mix is not enabled" notin mixRlnOff.warnings
      "--mix-rln-metadata-topic is ignored: --mix is not enabled" notin
        mixRlnOff.warnings
      "Mix-RLN requires Mix to be enabled" in
        mixRlnOff.conf.kernelConf.mixRlnConf().errorOr("")

  test "parseEthRpcUrl and parseProtectedShard reject plus ports control chars and invalid hosts":
    check:
      "Websocket RPC URL is not supported" in
        parseEthRpcUrl("ws://localhost:8546").errorOr("ok")
      parseEthRpcUrl("https://user:pass@[2001:db8::1]:8545/path").isOk()
      parseProtectedShard("+1:" & SamplePubKeyHex).isErr()
      parseProtectedShard("1:" & SamplePubKeyHex).isOk()
      validateHttpUrl("\r\nhttp://localhost:8545\r\n").isErr()
      validateHttpUrl("http://localhost:+8545").isErr()
    for bad in [
      "http://localhost:99999", "http://localhost:0", "http://localhost:/",
      "http://localhost:+8545", "http://999.999.999.999:8545", "http://localhost::8545",
      "http://localhost:85:45", "http://[::1", "http://[[::1]]", "http://[::1]1",
      "http://[::1]a:8545", "http://[::1]::8545", "http://[::1]:[8545]",
      "http://2001[::1]", "http://[a@::1", "http://localhost:8545/\xED\xA0\x80",
    ]:
      check parseEthRpcUrl(bad).isErr()

  test "mechanical camelCase and bespoke legacy aliases both work across JSON":
    let mechJson = parseLogosDeliveryConf(
        """{"mode": "Core", "maxMsgSize": "200KiB", "ipColocationLimit": 9, "rateLimitEpochSec": 120}""",
        logWarnings = false,
      )
      .expect("mechanical camelCase")
    let legacyJson = parseLogosDeliveryConf(
        """{"mode": "Core", "maxMessageSize": "200KiB", "colocationLimit": 9, "rateLimitEpochPeriodSec": 120}""",
        logWarnings = false,
      )
      .expect("legacy camelCase")
    check:
      $mechJson.kernelConf == $legacyJson.kernelConf
      mechJson.messagingConf.get() == legacyJson.messagingConf.get()
      parseLogosDeliveryConf(
        """{"mode": "Core", "maxMsgSize": "200KiB", "maxMessageSize": "200KiB"}""",
        logWarnings = false,
      )
        .isErr()

  test "rlnkeystore shares decimal LOGOS_DELIVERY_NODE_* parsing and reports unknown tool env":
    withTempEnv(
      [
        ("LOGOS_DELIVERY_NODE_RLN_RELAY_CHAIN_ID", "11155111"),
        ("LOGOS_DELIVERY_NODE_RLN_RELAY_USER_MESSAGE_LIMIT", "10000000000000000000"),
        ("LOGOS_DELIVERY_NODE_TCP_PORT", "60001"),
        ("RLNKEYSTORE_TYPO_OPT", "1"),
      ]
    ):
      let loaded = loadRlnKeystore(cmdLine = @[]).expect("rlnkeystore load")
      check:
        loaded.kind == KnobLoadKind.klLoaded
        loaded.conf.rlnRelayChainId == 11155111'u
        loaded.conf.rlnRelayUserMessageLimit == Opt.some(10000000000000000000'u64)
        loaded.unknownEnv == @["RLNKEYSTORE_TYPO_OPT"]
        compiles(RlnKeystoreConf.load())
        RlnKeystoreConf.loadConf(cmdLine = @["--config-file="]).isErr()
        RlnKeystoreConf.loadConf(cmdLine = @["--help"]).isErr()

  test "liteprotocoltester config loads CLI env and help without quitting":
    withTempEnv([("LITEPROTOCOLTESTER_NUM_MESSAGES", "77")]):
      let tc = LiteProtocolTesterConf
        .loadConf(cmdLine = @["--test-func=sender", "--metrics-port=8123", "--shard=2"])
        .expect("tester conf")
      let helpRes =
        loadTesterConf(cmdLine = @["--help"], readEnv = false).expect("help")
      check:
        tc.testFunc == TesterFunctionality.SENDER
        tc.numMessages == 77'u32
        tc.metricsPort == 8123'u16
        tc.shard == 2'u16
        helpRes.kind == KnobLoadKind.klHelp
        "LITEPROTOCOLTESTER_" in helpRes.text
        "-h, --help" in helpRes.text
        compiles(LiteProtocolTesterConf.load())
        LiteProtocolTesterConf.loadConf(cmdLine = @["--help"], readEnv = false).isErr()

  test "secret error redaction env prefix precedence and direct NodeCliOptions resolution":
    let shortKeyErr = loadNodeConf(@["--nodekey=e"], readEnv = false).errorOr("ok")
    let wordKeyErr = loadNodeConf(@["--nodekey=key"], readEnv = false).errorOr("ok")
    let singleDashTypoErr =
      loadNodeConf(@["-nodekeysupersecret999"], readEnv = false).errorOr("ok")
    let jsonSecretArrErr = parseLogosDeliveryConf(
        """{"mode": "Core", "rln-relay-cred-password": ["a"]}""", logWarnings = false
      )
      .errorOr("ok")
    check:
      "--nodekey" in shortKeyErr
      "invalid secret value" in shortKeyErr
      "--nodekey" in wordKeyErr
      "invalid secret value" in wordKeyErr
      "supersecret999" notin singleDashTypoErr
      "-n..." in singleDashTypoErr
      "rln-relay-cred-password" in jsonSecretArrErr
      parseDurationSeconds(knobRaw("10")).expect("10") == 10'i64
      parseDurationSeconds(knobRaw("10s")).expect("10s") == 10'i64
      parseDurationSeconds(knobRaw("-5")).isErr()
      parseDurationSeconds(knobRaw("99999999999")).isErr()
      parseLogosDeliveryConf(
        """{"mode": "Core", "config-file": null, "configFile": null}""",
        logWarnings = false,
      )
        .isErr()
      loadNodeConf(@["--tcp-port:60111"], readEnv = false, logWarnings = false)
        .expect("colon cli").conf.kernelConf.nodeConf.transport.tcpPort == Port(60111)

    withTempEnv([("LOGOSDELIVERYNODE_CLUSTER_ID", "41")]):
      let fallbackEnv =
        loadNodeConf(@[], readEnv = true, logWarnings = false).expect("fallback env")
      withTempEnv(
        [
          ("LOGOSDELIVERYNODE_CLUSTER_ID", "41"),
          ("LOGOS_DELIVERY_NODE_CLUSTER_ID", "42"),
        ]
      ):
        let primaryEnv =
          loadNodeConf(@[], readEnv = true, logWarnings = false).expect("primary env")
        check:
          fallbackEnv.conf.kernelConf.networkConf.clusterId == 41'u16
          primaryEnv.conf.kernelConf.networkConf.clusterId == 42'u16

    let defTwn = loadNodeConf(@[], readEnv = false, defaultPreset = "twn").expect("def")
    let explicitCluster0 = loadNodeConf(
        @["--cluster-id=0"], readEnv = false, defaultPreset = "twn"
      )
      .expect("explicit cluster 0")
    check:
      defTwn.conf.kernelConf.networkConf.clusterId == 1'u16
      explicitCluster0.conf.kernelConf.networkConf.clusterId == 0'u16

    var opts = NodeCliOptions()
    opts.restConf.port = Port(9123)
    opts.archive.messageDbMigration = false
    let resOpts = opts.resolveNodeCliOptions().expect("options resolve")
    check:
      "--rest-port is ignored: --rest is not enabled" in resOpts.warnings
      not resOpts.conf.nodeConf.archive.messageDbMigration

  test "migrated auxiliary app configs load CLI env short flags and required options":
    withTempEnv([("CHAT2_CLUSTER_ID", "9"), ("NETWORKMONITOR_TIMEOUT", "15s")]):
      let c2 = config_chat2
        .parse(
          config_chat2.Chat2Conf, @["--tcp-port=60500", "--nodekey=" & SampleKeyHex]
        )
        .expect("chat2")
      let c2b = Chat2MatterbridgeConf
        .parse(@["--mb-host-port=4343"], readEnv = false)
        .expect("bridge")
      let c2m = chat2mix_conf
        .parse(
          chat2mix_conf.Chat2Conf,
          @["--mixnode=" & SampleMultiAddr & ":" & SampleMixPubKey],
          readEnv = false,
        )
        .expect("chat2mix")
      let nm =
        NetworkMonitorConf.parse(@["-b", "enr:-test", "-r", "12"]).expect("netmon")
      let nmBad = NetworkMonitorConf.parse(@["-t", "99999999999"], readEnv = false)
      let wc = WakuCanaryConf
        .parse(@["-np", "60123", "-t", "15s", "-p", "relay"], readEnv = false)
        .expect("wakucanary")
      let lpMissing = LightPushMixConf.parse(@[], readEnv = false)
      let lpOk = LightPushMixConf
        .parse(
          @["--dp-addr=" & SampleMultiAddr, "--px-addr=" & SampleMultiAddr],
          readEnv = false,
        )
        .expect("lightpush mix")
      let nmSample = NetworkMonitorConf(
        ethClientUrls: @[secret(EthRpcUrl("https://user:secret@rpc.example"))]
      )
      check:
        c2.session.state.clusterId == 9'u16
        c2.session.state.tcpPort == Port(60500)
        c2.session.state.nodekey.isSome()
        c2b.session.state.mbHostPort == 4343'u16
        c2m.session.state.mixnodes.len == 1
        nm.session.state.timeout == 15.seconds
        nm.session.state.bootstrapNodes == @["enr:-test"]
        nm.session.state.refreshInterval == 12
        nmBad.isErr()
        wc.session.state.nodePort == 60123'u16
        wc.session.state.timeout == 15.seconds
        wc.session.state.protocols == @["relay"]
        "missing required knob: 'dp-addr'" in lpMissing.errorOr("ok")
        lpOk.session.state.destPeerAddr == SampleMultiAddr
        "<redacted>" in $nmSample
        "user:secret" notin $nmSample

  test "empty kad array eth RPC control chars and plugin-RLN preset behavior":
    let emptyKad = parseLogosDeliveryConf(
        """{"mode": "Core", "kad-bootstrap-node": []}""", logWarnings = false
      )
      .expect("empty kad array")
    check not emptyKad.kernelConf.networkConf.discovery.kademlia

    check:
      parseEthRpcUrl(" http://localhost:8545\r\n").isErr()
      parseEthRpcUrl("http://localhost:8545\n").isErr()
      parseEthRpcUrl("http://localhost:8545").isOk()

    const PluginPreset = "test.plugin-rln-check"
    registerPreset(
      PluginPreset,
      """{"clusterId":17,"maxMessageSize":"150KiB","shardingConf":[0],"rlnRelay":true,"rlnRelayDynamic":true,"rlnEpochSizeSec":600,"rlnRelayUserMessageLimit":100,"rlnRelayEthContractAddress":""}""",
    ).isOkOr:
      raiseAssert error
    let pluginDefault = parseLogosDeliveryConfWithWarnings(
        """{"mode": "Core", "preset": """" & PluginPreset & """"}""",
        logWarnings = false,
      )
      .expect("plugin rln default")
    check:
      pluginDefault.conf.kernelConf.networkConf.rln.enabled == Opt.some(true)
      pluginDefault.conf.kernelConf.networkConf.rln.epochSizeSec == 600'u64
      pluginDefault.conf.kernelConf.nodeConf.rln.userMessageLimit.isNone()
      pluginDefault.warnings.len == 0

    let pluginWithUserContract = parseLogosDeliveryConf(
        """{"mode": "Core", "preset": """" & PluginPreset &
          """", "rln-relay-eth-contract-address": "0x1234567890abcdef1234567890abcdef12345678", "rln-relay-chain-id": 11155111}""",
        logWarnings = false,
      )
      .expect("plugin rln user contract")
    check:
      pluginWithUserContract.kernelConf.networkConf.rln.ethContractAddress ==
        "0x1234567890abcdef1234567890abcdef12345678"
      pluginWithUserContract.kernelConf.networkConf.rln.chainId == 11155111.u256

    let pluginBadEpoch = parseLogosDeliveryConf(
      """{"mode": "Core", "preset": """" & PluginPreset &
        """", "rln-relay-epoch-sec": 999}""",
      logWarnings = false,
    )
    check pluginBadEpoch.isErr()

    let pluginOptOut = parseLogosDeliveryConfWithWarnings(
        """{"mode": "Core", "preset": """" & PluginPreset & """", "rln-relay": false}""",
        logWarnings = false,
      )
      .expect("plugin rln opt-out")
    check:
      pluginOptOut.conf.kernelConf.networkConf.rln.enabled == Opt.some(false)
      pluginOptOut.logs.anyIt("host's RLN plugin" in it.reason)

  test "CLI list override unset RLN preset values no-ops and removed nulls":
    let tmpDir = getTempDir() / "test_conf_list_override_" & $getCurrentProcessId()
    createDir(tmpDir)
    defer:
      removeDir(tmpDir)
    let tomlPath = tmpDir / "nodes.toml"
    let nodeA = SampleMultiAddr
    let nodeB =
      "/ip4/127.0.0.2/tcp/60000/p2p/16Uiu2HAmTUbnxLGT9JvV6mu9oPyDjqHK4Phs1VDJNUgESgNSkuby"
    let nodeC =
      "/ip4/127.0.0.3/tcp/60000/p2p/16Uiu2HAmTUbnxLGT9JvV6mu9oPyDjqHK4Phs1VDJNUgESgNSkuby"
    writeFile(
      tomlPath,
      "entry-node = [\"" & nodeB & "\"]\n" & "kad-bootstrap-node = [\"" & nodeB & "\"]\n" &
        "mixnode = [\"" & nodeB & ":" & SampleMixPubKey & "\"]\n",
    )
    withTempEnv(
      [
        ("LOGOS_DELIVERY_NODE_ENTRY_NODE", nodeC),
        ("LOGOS_DELIVERY_NODE_KAD_BOOTSTRAP_NODE", nodeC),
        ("LOGOS_DELIVERY_NODE_MIXNODE", nodeC & ":" & SampleMixPubKey),
      ]
    ):
      let cliWins = loadNodeConf(
          @[
            "--config-file=" & tomlPath,
            "--preset=logos.dev",
            "--mix=true",
            "--entry-node=" & nodeA,
            "--kad-bootstrap-node=" & nodeA,
            "--mixnode=" & nodeA & ":" & SampleMixPubKey,
          ],
          readEnv = true,
          logWarnings = false,
        )
        .expect("cli list overrides toml and env")
      let mixAddrs = cliWins.conf.kernelConf.networkConf.mix.nodes.mapIt($it.multiAddr)
      require:
        cliWins.conf.kernelConf.networkConf.entryNodes.len > 1
        cliWins.conf.kernelConf.networkConf.discovery.kadBootstrapNodes.len > 0
        mixAddrs.len > 1
      check:
        cliWins.conf.kernelConf.networkConf.entryNodes[0] == nodeA
        nodeB notin cliWins.conf.kernelConf.networkConf.entryNodes
        nodeC notin cliWins.conf.kernelConf.networkConf.entryNodes
        cliWins.conf.kernelConf.networkConf.discovery.kadBootstrapNodes[0] == nodeA
        nodeB notin cliWins.conf.kernelConf.networkConf.discovery.kadBootstrapNodes
        nodeC notin cliWins.conf.kernelConf.networkConf.discovery.kadBootstrapNodes
        mixAddrs[0] == nodeA
        nodeB notin mixAddrs
        nodeC notin mixAddrs

    let unsetCli = loadNodeConf(
        @["--preset=twn", "--rln-relay-eth-contract-address=", "--rln-relay-chain-id=0"],
        readEnv = false,
        logWarnings = false,
      )
      .expect("unset rln cli")
    let unsetJson = parseLogosDeliveryConf(
        """{"mode": "Core", "preset": "twn", "rln-relay-eth-contract-address": "", "rln-relay-chain-id": 0}""",
        logWarnings = false,
      )
      .expect("unset rln json")
    withTempEnv(
      [
        ("LOGOS_DELIVERY_NODE_RLN_RELAY_ETH_CONTRACT_ADDRESS", ""),
        ("LOGOS_DELIVERY_NODE_RLN_RELAY_CHAIN_ID", "0"),
      ]
    ):
      let unsetEnv = loadNodeConf(
          @["--preset=twn"], readEnv = true, logWarnings = false
        )
        .expect("unset rln env")
      check:
        unsetCli.conf.kernelConf.networkConf.rln.ethContractAddress.len > 0
        unsetCli.conf.kernelConf.networkConf.rln.chainId != 0.u256
        unsetCli.conf.kernelConf.nodeConf.rln.userMessageLimit.isNone()
        unsetJson.kernelConf.networkConf.rln.ethContractAddress ==
          unsetCli.conf.kernelConf.networkConf.rln.ethContractAddress
        unsetEnv.conf.kernelConf.networkConf.rln.chainId ==
          unsetCli.conf.kernelConf.networkConf.rln.chainId
        loadNodeConf(
          @["--preset=twn", "--rln-relay-eth-contract-address=0xdead"], readEnv = false
        )
          .isErr()
        loadNodeConf(@["--preset=twn", "--rln-relay-chain-id=999"], readEnv = false)
          .isErr()

    let customLimit = loadNodeConf(
        @["--preset=twn", "--rln-relay-user-message-limit=50"],
        readEnv = false,
        logWarnings = false,
      )
      .expect("custom user message limit")
    check:
      customLimit.conf.kernelConf.nodeConf.rln.userMessageLimit == Opt.some(50'u64)
      customLimit.logs.anyIt("RLN Relay User Message Limit" in it.reason)

    let noopRes = loadNodeConf(
        @[
          "--rest-admin=false", "--store-sync=false", "--mix-key-rotation=false",
          "--mix-allow-all-addresses=false",
        ],
        readEnv = false,
        logWarnings = false,
      )
      .expect("noop flags")
    let noopJson = parseLogosDeliveryConfWithWarnings(
        """{"mode": "Core", "mixnode": [], "kad-bootstrap-node": []}""",
        logWarnings = false,
      )
      .expect("noop json arrays")
    check:
      noopRes.warnings.len == 0
      noopJson.warnings.len == 0

    check:
      "is gone" in
        parseLogosDeliveryConf(
          """{"mode": "Core", "kernelConf": null}""", logWarnings = false
        )
        .errorOr("ok")
      "is gone" in
        parseLogosDeliveryConf(
          """{"mode": "Core", "messagingOverrides": null}""", logWarnings = false
        )
        .errorOr("ok")

    withTempEnv(
      [("LOGOS_DELIVERY_NODE_RLN_RELAY_ETH_CLIENT_ADDRESS", "http://user:pw@bad host")]
    ):
      let envRpcErr =
        loadNodeConf(@[], readEnv = true, logWarnings = false).errorOr("ok")
      check:
        "LOGOS_DELIVERY_NODE_RLN_RELAY_ETH_CLIENT_ADDRESS" in envRpcErr
        "user:pw" notin envRpcErr

  test "LibraryPanel accepts structured JSON values and exports evaluated defaults":
    let msgOpts = availableConfigOptions(messagingApi = true)
    let kernOpts = availableConfigOptions(messagingApi = false)
    var msgDefaults = initTable[string, string]()
    for m in msgOpts:
      check "(" notin m.defaultValue and "static " notin m.defaultValue
      msgDefaults[m.name] = m.defaultValue
    var kernDefaults = initTable[string, string]()
    for m in kernOpts:
      check "(" notin m.defaultValue and "static " notin m.defaultValue
      kernDefaults[m.name] = m.defaultValue
    check:
      msgDefaults["listen-address"] == "0.0.0.0"
      msgDefaults["tcp-port"] == "0"
      kernDefaults["tcp-port"] == "60000"
      msgDefaults["nat"] == "any"
      msgDefaults["log-level"] == "INFO"
      msgDefaults["relay-service-ratio"] == "50:50"

    let structured = parseLogosDeliveryConf(
        """{
          "mode": "Core",
          "max-msg-size": 153600,
          "nat": {"kind": "extip", "ip": "1.2.3.4"},
          "protected-shard": [{"shard": 2, "key": "$1"}],
          "mix": true,
          "mixnode": [{"multiaddr": "$2", "pubkey": "$3"}],
          "rate-limit": [
            {"service": "lightpush", "volume": 100, "period": "1s"},
            {"volume": 50, "periodSec": 2}
          ],
          "relay-service-ratio": {"relay": 40, "service": 60}
        }""" %
          [SamplePubKeyHex, SampleMultiAddr, SampleMixPubKey],
        logWarnings = false,
      )
      .expect("structured library json")
    let legacy = parseLogosDeliveryConf(
        """{
          "mode": "Core",
          "max-msg-size": "150KiB",
          "nat": "extip:1.2.3.4",
          "protected-shard": ["2:$1"],
          "mix": true,
          "mixnode": ["$2:$3"],
          "rate-limit": ["lightpush:100/1s", "50/2s"],
          "relay-service-ratio": "40:60"
        }""" %
          [SamplePubKeyHex, SampleMultiAddr, SampleMixPubKey],
        logWarnings = false,
      )
      .expect("legacy string library json")
    check:
      structured.kernelConf.networkConf.maxMessageSizeBytes ==
        legacy.kernelConf.networkConf.maxMessageSizeBytes
      structured.kernelConf.networkConf.maxMessageSizeBytes == 153600'u64
      $structured.kernelConf.nodeConf.transport.nat ==
        $legacy.kernelConf.nodeConf.transport.nat
      structured.kernelConf.networkConf.protectedShards.len == 1
      structured.kernelConf.networkConf.protectedShards[0].shard == 2'u16
      structured.kernelConf.networkConf.mix.nodes ==
        legacy.kernelConf.networkConf.mix.nodes
      structured.kernelConf.nodeConf.rateLimits == @["lightpush:100/1s", "50/2s"]
      structured.kernelConf.nodeConf.peerManager.relayServiceRatio == "40:60"

    let natNone = parseLogosDeliveryConf(
        """{"mode": "Core", "nat": {"kind": "none"}}""", logWarnings = false
      )
      .expect("structured nat none")
    check $natNone.kernelConf.nodeConf.transport.nat == "none"

    check:
      parseLogosDeliveryConf(
        """{"mode": "Core", "nat": {"kind": "none", "ip": "1.2.3.4"}}""",
        logWarnings = false,
      )
        .isErr()
      parseLogosDeliveryConf(
        """{"mode": "Core", "nat": {"kind": "none", "KIND": "any"}}""",
        logWarnings = false,
      )
        .isErr()
      parseLogosDeliveryConf(
        """{"mode": "Core", "nat": {"kind": "extip", "bogus": 1}}""",
        logWarnings = false,
      )
        .isErr()
      parseLogosDeliveryConf(
        """{"mode": "Core", "max-msg-size": -1}""", logWarnings = false
      )
        .isErr()
      parseLogosDeliveryConf(
        """{"mode": "Core", "relay-service-ratio": {"relay": 40}}""",
        logWarnings = false,
      )
        .isErr()
      parseLogosDeliveryConf(
        """{"mode": "Core", "preset": {"nested": true}}""", logWarnings = false
      )
        .isErr()
      parseLogosDeliveryConf(
        """{"mode": "Core", "tcp-port": {"port": 60000}}""", logWarnings = false
      )
        .isErr()
