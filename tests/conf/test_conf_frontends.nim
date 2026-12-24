{.used.}

import std/[os, strutils, tables], chronos, testutils/unittests, results
import
  apps/chat2/config_chat2,
  apps/chat2bridge/config_chat2bridge,
  apps/chat2mix/config_chat2mix as chat2mix_conf,
  apps/liteprotocoltester/tester_config,
  apps/logos_delivery_node/conf/node_cli_conf,
  apps/networkmonitor/networkmonitor_config,
  apps/rlnkeystore/rlnkeystore,
  examples/lightpush_mix/lightpush_publisher_mix_config,
  library/conf/json_conf,
  logos_delivery/conf/[conf_ontology, kernel_conf_resolve, value_parsers]

const
  SampleKeyHex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
  SamplePubKeyHex = "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798"
  SampleMultiAddr =
    "/ip4/127.0.0.1/tcp/60000/p2p/16Uiu2HAmTUbnxLGT9JvV6mu9oPyDjqHK4Phs1VDJNUgESgNSkuby"
  SampleMixPubKey = repeat("aa", 32)

configType MiniConf:
  opt alpha, bool, "Alpha switch.", abbr = "a"
  opt beta, bool, "Beta switch.", abbr = "b"
  opt gamma, bool, "Gamma switch."
  opt items, seq[string], "Repeatable items.", abbr = "i"
  opt port, uint16, "Port number.", abbr = "np", default = 8000'u16

type OptionSample = object
  jsonLiteral, cliVal, extraJson: string
  extraCli: seq[string]

func sampleForKernelOption(m: OptionMeta): OptionSample =
  ## Constitution- and type-directed sample generator for all 91 kernel options.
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
    of "websocket-secure-support":
      OptionSample(
        jsonLiteral: "true",
        cliVal: "true",
        extraJson:
          ", \"websocket-secure-key-path\": \"/k\", \"websocket-secure-cert-path\": \"/c\"",
        extraCli: @["--websocket-secure-key-path=/k", "--websocket-secure-cert-path=/c"],
      )
    of "websocket-secure-key-path":
      OptionSample(
        jsonLiteral: "\"/tmp/ws.key\"",
        cliVal: "/tmp/ws.key",
        extraJson:
          ", \"websocket-secure-support\": true, \"websocket-secure-cert-path\": \"/c\"",
        extraCli:
          @["--websocket-secure-support=true", "--websocket-secure-cert-path=/c"],
      )
    of "websocket-secure-cert-path":
      OptionSample(
        jsonLiteral: "\"/tmp/ws.crt\"",
        cliVal: "/tmp/ws.crt",
        extraJson:
          ", \"websocket-secure-support\": true, \"websocket-secure-key-path\": \"/k\"",
        extraCli: @["--websocket-secure-support=true", "--websocket-secure-key-path=/k"],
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
      of "int", "uint", "uint16", "uint32", "uint64", "Opt[uint]", "Opt[uint16]",
          "Opt[uint64]":
        OptionSample(jsonLiteral: "42", cliVal: "42")
      else:
        OptionSample(jsonLiteral: "\"sample-val\"", cliVal: "sample-val")

  # Constitution-driven parent enablement for materialized sub-configs.
  if s.extraJson.len == 0:
    if m.name == "store-sync":
      s.extraJson = ", \"store\": true"
      s.extraCli = @["--store=true"]
    elif m.parent == "store-sync":
      s.extraJson = ", \"store\": true, \"store-sync\": true"
      s.extraCli = @["--store=true", "--store-sync=true"]
    elif m.parent in ["rest", "metrics-server", "websocket-support"]:
      s.extraJson = ", \"" & m.parent & "\": true"
      s.extraCli = @["--" & m.parent & "=true"]
  return s

suite "config ontology autotests and frontend parity":
  test "availableConfigOptions lists accurate derived schema metadata":
    let opts = availableConfigOptions()
    let kern = kernelOptionMetas(ephemeralPorts = true)
    check opts.len == 2 + 8 + kern.len

    var byName: Table[string, OptionMeta]
    for o in opts:
      byName[o.name] = o

    check:
      byName.hasKey("mode")
      byName.hasKey("messaging-api")
      byName.hasKey("reliability")
      byName.hasKey("tcp-port")
      not byName.hasKey("config-file")
      byName["store-sync-relay-jitter"].hidden
      byName["tcp-port"].defaultValue == "0"
      byName["discv5-udp-port"].defaultValue == "0"
      byName["websocket-port"].defaultValue == "0"
      byName["rest-port"].defaultValue == "8645"
      byName["metrics-server-port"].defaultValue == "8008"
      byName["store-sync-interval"].defaultValue == "300"

    var cliByName: Table[string, OptionMeta]
    for m in kernelOptionMetas(ephemeralPorts = false):
      cliByName[m.name] = m
    check:
      cliByName["tcp-port"].defaultValue == "60000"
      cliByName["discv5-udp-port"].defaultValue == "9000"
      cliByName["websocket-port"].defaultValue == "8000"
      cliByName["rln-relay"].defaultValue == ""
      cliByName["discv5-discovery"].defaultValue == ""

  test "every kernel option mutates KernelConf identically via JSON and CLI":
    let metas = kernelOptionMetas(ephemeralPorts = false)
    check metas.len == 91

    for m in metas:
      let s = sampleForKernelOption(m)
      let baseExtraJson =
        if m.name == "websocket-secure-key-path":
          s.extraJson & ", \"websocket-secure-key-path\": \"/base.key\""
        elif m.name == "websocket-secure-cert-path":
          s.extraJson & ", \"websocket-secure-cert-path\": \"/base.crt\""
        else:
          s.extraJson
      let baseExtraCli =
        if m.name == "websocket-secure-key-path":
          s.extraCli & @["--websocket-secure-key-path=/base.key"]
        elif m.name == "websocket-secure-cert-path":
          s.extraCli & @["--websocket-secure-cert-path=/base.crt"]
        else:
          s.extraCli
      let baseJson = "{\"messaging-api\": false" & baseExtraJson & "}"
      let withJson =
        "{\"messaging-api\": false" & s.extraJson & ", \"" & m.name & "\": " &
        s.jsonLiteral & "}"
      let baseCli = loadNodeConf(baseExtraCli, readEnv = false, logWarnings = false)
        .expect("base cli for " & m.name)
      let withCli = loadNodeConf(
          s.extraCli & @["--" & m.name & "=" & s.cliVal],
          readEnv = false,
          logWarnings = false,
        )
        .expect("cli option " & m.name)
      let baseJ = parseLogosDeliveryConf(baseJson, logWarnings = false).expect(
          "base json for " & m.name
        )
      let withJ = parseLogosDeliveryConf(withJson, logWarnings = false).expect(
          "json option " & m.name
        )

      check:
        $baseJ.kernelConf == $baseCli.conf.kernelConf
        $withJ.kernelConf == $withCli.conf.kernelConf
        $withJ.kernelConf != $baseJ.kernelConf

  test "every messaging option changes MessagingConf":
    let base = parseLogosDeliveryConf("""{"mode": "Core"}""", logWarnings = false)
      .expect("base messaging")
    let samples = [
      ("reliability", "true"),
      ("anonymity-level", "\"Required\""),
      ("rate-limit-enabled", "true"),
      ("rate-limit-epoch-sec", "120"),
      ("rate-limit-messages-per-epoch", "77"),
      ("rate-limit-approached-threshold-percent", "55"),
      ("backfill-enabled", "false"),
      ("backfill-request-timeout-seconds", "99"),
    ]
    for (k, v) in samples:
      let parsed = parseLogosDeliveryConf(
          "{\"mode\": \"Core\", \"" & k & "\": " & v & "}", logWarnings = false
        )
        .expect("messaging option " & k)
      check parsed.messagingConf.get() != base.messagingConf.get()

  test "JSON enforces strict scalar types large uint64 duplicates and sorted errors":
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
        """{"mode": "Core", "rln-relay-user-message-limit": 10000000000000000000, "rate-limit-epoch-sec": 10000000000000000001}""",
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
    check errMsg == "Unknown config fields: a-unknown, z-unknown"

  test "CLI rejects missing values bad bools underscores and plus ports":
    check:
      loadNodeConf(@["--log-output", "--rest=true"], readEnv = false).isErr()
      loadNodeConf(@["--tcp-port", "--help"], readEnv = false).isErr()
      "Invalid boolean value for --relay" in
        loadNodeConf(@["--relay", "flase"], readEnv = false).errorOr("ok")
      loadNodeConf(@["--tcp-port=+8000"], readEnv = false).isErr()
      loadNodeConf(@["--rest-port=+8000"], readEnv = false).isErr()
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
    check:
      "supersecretkey123" notin badKeyErr
      "supersecretkey123" notin badFlagErr
      "supersecretpositional" notin badPosErr
      "user:pw" notin badRpcErr

    let helpRes = loadNodeConf(@["--help"], readEnv = false).expect("help")
    check:
      helpRes.kind == CliLoadKind.ShowHelp
      "LOGOS_DELIVERY_NODE_" in helpRes.text
      "CLI flags > LOGOS_DELIVERY_NODE_* env vars" in helpRes.text
      "pass --<flag>=false to disable" in helpRes.text
      "implies --websocket-support" in helpRes.text
      "(requires --rest)" in helpRes.text
      "(requires --rest, repeatable)" in helpRes.text
      "store-sync-relay-jitter" notin helpRes.text

    check:
      "(use --relay=false)" in
        loadNodeConf(@["--no-relay"], readEnv = false).errorOr("ok")
      "expected true/false" in
        loadNodeConf(@["--relay", "flase"], readEnv = false).errorOr("ok")
      loadNodeConf(@["--log-output", "-x"], readEnv = false).isErr()

  test "environment parser handles IPv6 origins unknown warnings and provenance":
    putEnv("LOGOS_DELIVERY_NODE_REST_ALLOW_ORIGIN", "[::1]:8080")
    putEnv("LOGOS_DELIVERY_NODE_CONFIG_FILE", "")
    putEnv("LOGOS_DELIVERY_NODE_TCP_PROT", "60001")
    putEnv("LOGOS_DELIVERY_NODE_SERVICE_HOST", "10.0.0.1")
    putEnv("LOGOS_DELIVERY_NODE_PORT_60000_TCP", "tcp://10.0.0.1:60000")
    defer:
      delEnv("LOGOS_DELIVERY_NODE_REST_ALLOW_ORIGIN")
      delEnv("LOGOS_DELIVERY_NODE_CONFIG_FILE")
      delEnv("LOGOS_DELIVERY_NODE_TCP_PROT")
      delEnv("LOGOS_DELIVERY_NODE_SERVICE_HOST")
      delEnv("LOGOS_DELIVERY_NODE_PORT_60000_TCP")

    let loaded = loadNodeConf(@["--rest=true"], readEnv = true, logWarnings = false)
      .expect("env ipv6 and unknown warning")
    check loaded.conf.kernelConf.nodeConf.rest.get().allowOrigin == @["[::1]:8080"]
    var unknownDetails: seq[string]
    for entry in loaded.logs:
      if entry.msg == "Unknown environment variable ignored":
        unknownDetails.add(entry.detail)
    check unknownDetails == @["LOGOS_DELIVERY_NODE_TCP_PROT"]

    for (envVal, expected) in [
      ("[::1]", @["[::1]"]),
      ("[2001:db8::1]", @["[2001:db8::1]"]),
      ("[::1] [2001:db8::1]", @["[::1]", "[2001:db8::1]"]),
      ("[::1]:8080 [2001:db8::1]", @["[::1]:8080", "[2001:db8::1]"]),
      (
        "[::1]:8080 http://localhost:3000 [2001:db8::1]",
        @["[::1]:8080", "http://localhost:3000", "[2001:db8::1]"],
      ),
    ]:
      putEnv("LOGOS_DELIVERY_NODE_REST_ALLOW_ORIGIN", envVal)
      let res = loadNodeConf(@["--rest=true"], readEnv = true, logWarnings = false)
        .expect("bare ipv6 " & envVal)
      check res.conf.kernelConf.nodeConf.rest.get().allowOrigin == expected

    # Env JSON arrays enforce strict scalar typing.
    putEnv("LOGOS_DELIVERY_NODE_REST_ALLOW_ORIGIN", "[123, true]")
    check loadNodeConf(@["--rest=true"], readEnv = true, logWarnings = false).isErr()
    putEnv("LOGOS_DELIVERY_NODE_REST_ALLOW_ORIGIN", "[\"http://localhost:3000\"]")
    let jsonEnv = loadNodeConf(@["--rest=true"], readEnv = true, logWarnings = false)
      .expect("json array env")
    check jsonEnv.conf.kernelConf.nodeConf.rest.get().allowOrigin ==
      @["http://localhost:3000"]

    putEnv("LOGOS_DELIVERY_NODE_TCP_PORT", "notaport")
    defer:
      delEnv("LOGOS_DELIVERY_NODE_TCP_PORT")
    let envErr = loadNodeConf(@[], readEnv = true, logWarnings = false).errorOr("ok")
    check:
      "LOGOS_DELIVERY_NODE_TCP_PORT" in envErr
      "--tcp-port" notin envErr

  test "TOML enforces strict scalars CRLF multiline strings large uint64 and kernel mode":
    let tmpDir = getTempDir() / "test_conf_frontends_toml_" & $getCurrentProcessId()
    createDir(tmpDir)
    defer:
      removeDir(tmpDir)

    let validPath = tmpDir / "valid.toml"
    writeFile(
      validPath,
      "tcp-port = 61234 # inline comment\r\n" &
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
      ("float.toml", "tcp-port = 1.5\n", "TOML floats and dates are not supported"),
      (
        "date.toml", "tcp-port = 2026-01-01\n",
        "TOML floats and dates are not supported",
      ),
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
    check readTomlFile(appOnlyPath, buildFlagSets(kernelOptionMetas())).isErr()

  test "opt-in boundaries and explicit zero port ignored option warnings":
    let noStore = loadNodeConf(
        @["--store-sync=true"], readEnv = false, logWarnings = false
      )
      .expect("no store")
    check:
      not noStore.conf.kernelConf.protocolsConf.store.enabled
      noStore.conf.kernelConf.protocolsConf.store.sync.isNone()
      "--store-sync is ignored: --store is not enabled" in noStore.warnings

    let noKad = loadNodeConf(
        @["--preset=twn", "--plugin-kad-discovery=true"],
        readEnv = false,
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

    let mixRlnOff = loadNodeConf(
        @["--mix-rln-registry-id=reg-1"], readEnv = false, logWarnings = false
      )
      .expect("mix-rln-registry-id draft")
    check:
      "--mix-rln-registry-id is ignored: --mix is not enabled" notin mixRlnOff.warnings
      mixRlnOff.conf.kernelConf.mixRlnConf().isErr()

  test "parseEthRpcUrl std/uri validation classifies ws localhost and rejects invalid ports":
    check:
      "Websocket RPC URL is not supported" in
        parseEthRpcUrl("ws://localhost:8546").errorOr("ok")
      parseEthRpcUrl("https://user:pass@[2001:db8::1]:8545/path").isOk()
    for bad in [
      "http://localhost:99999", "http://localhost:0", "http://localhost:/",
      "http://999.999.999.999:8545", "http://localhost::8545", "http://localhost:85:45",
      "http://[::1", "http://[[::1]]", "http://[::1]1", "http://[::1]a:8545",
      "http://[::1]::8545", "http://[::1]:[8545]", "http://2001[::1]", "http://[a@::1",
    ]:
      check parseEthRpcUrl(bad).isErr()

  test "mechanical camelCase and bespoke legacy aliases both work across JSON and TOML":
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
    putEnv("LOGOS_DELIVERY_NODE_RLN_RELAY_CHAIN_ID", "11155111")
    putEnv("LOGOS_DELIVERY_NODE_RLN_RELAY_USER_MESSAGE_LIMIT", "10000000000000000000")
    putEnv("LOGOS_DELIVERY_NODE_TCP_PORT", "60001")
    putEnv("RLNKEYSTORE_TYPO_OPT", "1")
    defer:
      delEnv("LOGOS_DELIVERY_NODE_RLN_RELAY_CHAIN_ID")
      delEnv("LOGOS_DELIVERY_NODE_RLN_RELAY_USER_MESSAGE_LIMIT")
      delEnv("LOGOS_DELIVERY_NODE_TCP_PORT")
      delEnv("RLNKEYSTORE_TYPO_OPT")

    let loaded = loadRlnKeystore(cmdLine = @[]).expect("rlnkeystore load")
    check:
      loaded.kind == RlnKeystoreLoadKind.Loaded
      loaded.conf.rlnRelayChainId == 11155111'u
      loaded.conf.rlnRelayUserMessageLimit == Opt.some(10000000000000000000'u64)
      loaded.unknownEnv == @["RLNKEYSTORE_TYPO_OPT"]
      RlnKeystoreConf.load(cmdLine = @["--config-file="]).isErr()
      RlnKeystoreConf.load(cmdLine = @["--help"]).isErr()

  test "camelCase JSON aliases and TOML keys match CLI across all 91 kernel options":
    let tmpDir = getTempDir() / "test_conf_frontends_all91_" & $getCurrentProcessId()
    createDir(tmpDir)
    defer:
      removeDir(tmpDir)

    let metas = kernelOptionMetas(ephemeralPorts = false)
    for m in metas:
      let s = sampleForKernelOption(m)
      let alias = effectiveAlias(m)
      let aliasJson =
        "{\"messaging-api\": false" & s.extraJson & ", \"" & alias & "\": " &
        s.jsonLiteral & "}"
      let fromAlias = parseLogosDeliveryConf(aliasJson, logWarnings = false).expect(
          "alias json for " & m.name
        )
      let fromCli = loadNodeConf(
          s.extraCli & @["--" & m.name & "=" & s.cliVal],
          readEnv = false,
          logWarnings = false,
        )
        .expect("cli for " & m.name)
      check $fromAlias.kernelConf == $fromCli.conf.kernelConf

      if s.extraCli.len == 0:
        let p = tmpDir / (m.name & ".toml")
        writeFile(p, m.name & " = " & s.jsonLiteral & "\n")
        let fromToml = loadNodeConf(
            @["--config-file=" & p], readEnv = false, logWarnings = false
          )
          .expect("toml for " & m.name)
        check $fromToml.conf.kernelConf == $fromCli.conf.kernelConf

  test "liteprotocoltester config loads CLI env and help without quitting":
    putEnv("LITEPROTOCOLTESTER_NUM_MESSAGES", "77")
    defer:
      delEnv("LITEPROTOCOLTESTER_NUM_MESSAGES")

    let tc = LiteProtocolTesterConf
      .load(cmdLine = @["--test-func=sender", "--metrics-port=8123", "--shard=2"])
      .expect("tester conf")
    let helpRes = loadTesterConf(cmdLine = @["--help"], readEnv = false).expect("help")
    check:
      tc.testFunc == TesterFunctionality.SENDER
      tc.numMessages == 77'u32
      tc.metricsPort == 8123'u16
      tc.shard == 2'u16
      helpRes.kind == TesterLoadKind.ShowHelp
      "LITEPROTOCOLTESTER_" in helpRes.text
      "-h, --help" in helpRes.text
      LiteProtocolTesterConf.load(cmdLine = @["--help"], readEnv = false).isErr()

  test "constitution rejects malformed rules at compile time and supports short flags":
    const miniGroups = [("MiniConf", schemaMetas(MiniConf()))]
    template failsAtCompileTime(spec: static ConstitutionSpec): bool =
      not compiles(
        (
          block:
            const c = compileConstitution(spec, miniGroups)
            c.precedence.len
        )
      )

    # Control: a valid constitution spec compiles cleanly.
    check not failsAtCompileTime(
      ConstitutionSpec(
        precedence: @["cli", "default"],
        secrets: @["port"],
        prepends: @["items"],
        implies: @[("alpha", "beta")],
        surfaces: @[SurfaceSpec(name: "S", speaks: @["cli"], admits: @["MiniConf"])],
      )
    )

    # Compile-time proofs: invalid rules fail to compile.
    check:
      failsAtCompileTime(
        ConstitutionSpec(precedence: @["cli"], secrets: @["nonexistent-knob"])
      )
      failsAtCompileTime(
        ConstitutionSpec(precedence: @["cli"], gates: @[("alpha", "no-match-*")])
      )
      failsAtCompileTime(ConstitutionSpec(precedence: @["cli"], prepends: @["port"]))
      failsAtCompileTime(
        ConstitutionSpec(
          precedence: @["cli"], implies: @[("alpha", "beta"), ("beta", "alpha")]
        )
      )
      failsAtCompileTime(
        ConstitutionSpec(
          precedence: @["cli"], requires: @[("alpha", "beta"), ("beta", "alpha")]
        )
      )
      failsAtCompileTime(
        ConstitutionSpec(
          precedence: @["cli"],
          implies: @[("alpha", "beta")],
          gates: @[("alpha", "beta")],
        )
      )
      failsAtCompileTime(
        ConstitutionSpec(
          precedence: @["cli"],
          requires: @[("beta", "alpha")],
          gates: @[("alpha", "beta")],
        )
      )
      failsAtCompileTime(
        ConstitutionSpec(
          precedence: @["cli"],
          surfaces: @[
            SurfaceSpec(
              name: "S", speaks: @["cli"], admits: @["MiniConf"], forbids: @["alpha"]
            )
          ],
        )
      )
      failsAtCompileTime(
        ConstitutionSpec(precedence: @["cli"], implies: @[("port", "alpha")])
      )
      failsAtCompileTime(
        ConstitutionSpec(precedence: @["cli"], requires: @[("alpha", "port")])
      )
      failsAtCompileTime(
        ConstitutionSpec(precedence: @["cli"], gates: @[("port", "items")])
      )
      failsAtCompileTime(
        ConstitutionSpec(
          precedence: @["cli"],
          implies: @[("alpha", "beta")],
          surfaces: @[
            SurfaceSpec(
              name: "S", speaks: @["cli"], admits: @["alpha"], forbids: @["beta"]
            )
          ],
        )
      )
      failsAtCompileTime(
        ConstitutionSpec(
          precedence: @["cli"],
          requires: @[("alpha", "beta")],
          surfaces: @[
            SurfaceSpec(
              name: "S", speaks: @["cli"], admits: @["alpha"], forbids: @["beta"]
            )
          ],
        )
      )
      not compiles(
        (
          block:
            const c = compileConstitution(
              ConstitutionSpec(precedence: @["cli"]),
              [("A", schemaMetas(MiniConf())), ("B", schemaMetas(MiniConf()))],
            )
            c.precedence.len
        )
      )

    # Transitive out-of-order `applyImplies` reaches fixpoint.
    const ChainSpec = compileConstitution(
      ConstitutionSpec(
        precedence: @["cli"], implies: @[("beta", "gamma"), ("alpha", "beta")]
      ),
      [("MiniConf", schemaMetas(MiniConf()))],
    )
    var chainObj = MiniConf(alpha: true)
    ChainSpec.applyImplies(chainObj)
    check:
      chainObj.alpha
      chainObj.beta
      chainObj.gamma

    # Secret error scrubbing (short/long/prefix) and duration bounds.
    let rawVal = ConfigVal(
      isSeq: false,
      items: @[ConfigScalar(kind: ConfigScalarKind.csRaw, raw: "topsecret123")],
    )
    let shortKeyErr = loadNodeConf(@["--nodekey=e"], readEnv = false).errorOr("ok")
    let wordKeyErr = loadNodeConf(@["--nodekey=key"], readEnv = false).errorOr("ok")
    let typoKeyErr =
      loadNodeConf(@["--nodekeysupersecret999"], readEnv = false).errorOr("ok")
    let singleDashTypoErr =
      loadNodeConf(@["-nodekeysupersecret999"], readEnv = false).errorOr("ok")
    let tripleDashTypoErr =
      loadNodeConf(@["---nodekeysupersecret999"], readEnv = false).errorOr("ok")
    let jsonSecretArrErr = parseLogosDeliveryConf(
        """{"mode": "Core", "rln-relay-cred-password": ["a"]}""", logWarnings = false
      )
      .errorOr("ok")
    check:
      "topsecret123" notin scrubSecretReason("bad token: topsecret123", rawVal, true)
      "<redacted>" in scrubSecretReason("bad token: topsecret123", rawVal, true)
      "topsecret123" in scrubSecretReason("bad token: topsecret123", rawVal, false)
      "--nodekey" in shortKeyErr
      "--nodekey" in wordKeyErr
      "supersecret999" notin typoKeyErr
      "--nodekey<redacted>" in typoKeyErr
      "supersecret999" notin singleDashTypoErr
      "-nodekey<redacted>" in singleDashTypoErr
      "supersecret999" notin tripleDashTypoErr
      "--nodekey<redacted>" in tripleDashTypoErr
      "rln-relay-cred-password" in jsonSecretArrErr
      parseDurationSeconds(ConfigScalar(kind: ConfigScalarKind.csRaw, raw: "10")).expect(
        "10"
      ) == 10'i64
      parseDurationSeconds(ConfigScalar(kind: ConfigScalarKind.csRaw, raw: "10s"))
        .expect("10s") == 10'i64
      parseDurationSeconds(ConfigScalar(kind: ConfigScalarKind.csRaw, raw: "-5")).isErr()
      parseDurationSeconds(
        ConfigScalar(kind: ConfigScalarKind.csRaw, raw: "99999999999")
      )
        .isErr()
      parseLogosDeliveryConf(
        """{"mode": "Core", "config-file": null, "configFile": null}""",
        logWarnings = false,
      )
        .isErr()
      loadNodeConf(@["--tcp-port:60111"], readEnv = false, logWarnings = false)
        .expect("colon cli").conf.kernelConf.nodeConf.transport.tcpPort == Port(60111)

    let loaded = loadCliSchema(
        MiniConf(),
        "mini",
        "1.0",
        @[],
        args = @["-a", "-i", "one", "-i=two", "--np", "9001"],
        readEnv = false,
      )
      .expect("short flags")
    check:
      loaded.kind == CliLoadKind.Loaded
      loaded.conf.alpha
      not loaded.conf.beta
      loaded.conf.items == @["one", "two"]
      loaded.conf.port == 9001'u16
      loaded.provenance["alpha"] == ConfigRung.crCli
      loaded.provenance["port"] == ConfigRung.crCli

    # Executable-name env fallback (`LOGOSDELIVERYNODE_*`) works and yields to primary.
    putEnv("LOGOSDELIVERYNODE_CLUSTER_ID", "41")
    defer:
      delEnv("LOGOSDELIVERYNODE_CLUSTER_ID")
    let fallbackEnv =
      loadNodeConf(@[], readEnv = true, logWarnings = false).expect("fallback env")
    putEnv("LOGOS_DELIVERY_NODE_CLUSTER_ID", "42")
    defer:
      delEnv("LOGOS_DELIVERY_NODE_CLUSTER_ID")
    let primaryEnv =
      loadNodeConf(@[], readEnv = true, logWarnings = false).expect("primary env")
    check:
      fallbackEnv.conf.kernelConf.networkConf.clusterId == 41'u16
      primaryEnv.conf.kernelConf.networkConf.clusterId == 42'u16

    # Custom precedence (`crEnv > crCli > crToml`) picks env `config-file` too.
    let tmpDir = getTempDir()
    let envToml = tmpDir / "conf_prec_env.toml"
    let cliToml = tmpDir / "conf_prec_cli.toml"
    writeFile(envToml, "port = 7111\n")
    writeFile(cliToml, "port = 7222\n")
    putEnv("PRECAPP_CONFIG_FILE", envToml)
    defer:
      delEnv("PRECAPP_CONFIG_FILE")
      removeFile(envToml)
      removeFile(cliToml)
    var precMetas = schemaMetas(MiniConf())
    precMetas.add(
      OptionMeta(name: "config-file", desc: "Config file.", typeName: "string")
    )
    let envFirst = loadCliValues(
        precMetas,
        "precapp",
        "",
        @["PRECAPP"],
        args = @["--config-file=" & cliToml],
        readEnv = true,
        supportToml = true,
        precedence = @[ConfigRung.crEnv, ConfigRung.crCli, ConfigRung.crToml],
      )
      .expect("env-first precedence")
    check:
      envFirst.values["config-file"].val.items[0].raw == envToml
      envFirst.values["port"].val.items[0].raw == "7111"

  test "migrated auxiliary app configs load CLI env short flags and required options":
    putEnv("CHAT2_CLUSTER_ID", "9")
    putEnv("NETWORKMONITOR_TIMEOUT", "15s")
    defer:
      delEnv("CHAT2_CLUSTER_ID")
      delEnv("NETWORKMONITOR_TIMEOUT")

    let c2 =
      loadChat2Conf(@["--tcp-port=60500", "--nodekey=" & SampleKeyHex]).expect("chat2")
    let c2b =
      loadChat2BridgeConf(@["--mb-host-port=4343"], readEnv = false).expect("bridge")
    let c2m = chat2mix_conf
      .loadChat2MixConf(
        @["--mixnode=" & SampleMultiAddr & ":" & SampleMixPubKey], readEnv = false
      )
      .expect("chat2mix")
    let nm = loadNetworkMonitorConf(@["--b", "enr:-test", "-r", "12"]).expect("netmon")
    let nmBad = loadNetworkMonitorConf(@["-t", "99999999999"], readEnv = false)
    let lpMissing = loadLightPushMixConf(@[], readEnv = false)
    let lpOk = loadLightPushMixConf(
        @["--dp-addr=" & SampleMultiAddr, "--px-addr=" & SampleMultiAddr],
        readEnv = false,
      )
      .expect("lightpush mix")
    check:
      c2.conf.clusterId == 9'u16
      c2.conf.tcpPort == Port(60500)
      c2.conf.nodekey.isSome()
      c2b.conf.mbHostPort == 4343'u16
      c2m.conf.mixnodes.len == 1
      nm.conf.timeout == 15.seconds
      nm.conf.bootstrapNodes == @["enr:-test"]
      nm.conf.refreshInterval == 12
      nmBad.isErr()
      "Missing required option: --dp-addr" in lpMissing.errorOr("ok")
      lpOk.conf.destPeerAddr == SampleMultiAddr
      "<redacted>" in
        formatRedacted(
          NetworkMonitorConf(ethClientUrls: @["https://user:secret@rpc.example"]),
          ["rln-relay-eth-client-address"],
        )
      "user:secret" notin
        formatRedacted(
          NetworkMonitorConf(ethClientUrls: @["https://user:secret@rpc.example"]),
          ["rln-relay-eth-client-address"],
        )
