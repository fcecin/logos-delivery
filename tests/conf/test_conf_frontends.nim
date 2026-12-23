{.used.}

import std/[os, strutils, tables], testutils/unittests, results
import
  apps/common/cli_sources,
  apps/liteprotocoltester/tester_config,
  apps/logos_delivery_node/conf/node_cli_conf,
  apps/rlnkeystore/rlnkeystore,
  library/conf/json_conf,
  logos_delivery/conf/[conf_schema, kernel_conf_resolve, kernel_options, value_parsers]

const
  SampleKeyHex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
  SamplePubKeyHex = "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798"
  SampleMultiAddr =
    "/ip4/127.0.0.1/tcp/60000/p2p/16Uiu2HAmTUbnxLGT9JvV6mu9oPyDjqHK4Phs1VDJNUgESgNSkuby"
  SampleMixPubKey = repeat("aa", 32)

type OptionSample = object
  jsonLiteral: string
  cliVal: string
  extraJson: string
  extraCli: seq[string]

func sampleForKernelOption(name: string): OptionSample =
  ## Unified sample table driving JSON and CLI parity tests for all 91 options.
  case name
  of "log-level":
    OptionSample(jsonLiteral: "\"DEBUG\"", cliVal: "DEBUG")
  of "log-format":
    OptionSample(jsonLiteral: "\"JSON\"", cliVal: "JSON")
  of "log-output":
    OptionSample(jsonLiteral: "\"stderr\"", cliVal: "stderr")
  of "rln-relay-cred-path":
    OptionSample(jsonLiteral: "\"/tmp/rln.json\"", cliVal: "/tmp/rln.json")
  of "rln-relay-eth-client-address":
    OptionSample(
      jsonLiteral: "[\"http://127.0.0.1:8545/\"]", cliVal: "http://127.0.0.1:8545/"
    )
  of "rln-relay-eth-contract-address":
    OptionSample(
      jsonLiteral: "\"0x1234567890abcdef1234567890abcdef12345678\"",
      cliVal: "0x1234567890abcdef1234567890abcdef12345678",
    )
  of "rln-relay-chain-id":
    OptionSample(jsonLiteral: "11155111", cliVal: "11155111")
  of "rln-relay-cred-password":
    OptionSample(jsonLiteral: "\"secret-pass\"", cliVal: "secret-pass")
  of "rln-relay-user-message-limit":
    OptionSample(jsonLiteral: "42", cliVal: "42")
  of "rln-relay-epoch-sec":
    OptionSample(jsonLiteral: "600", cliVal: "600")
  of "max-msg-size":
    OptionSample(jsonLiteral: "\"200KiB\"", cliVal: "200KiB")
  of "protected-shard":
    OptionSample(
      jsonLiteral: "[\"0:" & SamplePubKeyHex & "\"]", cliVal: "0:" & SamplePubKeyHex
    )
  of "preset":
    OptionSample(jsonLiteral: "\"logos.dev\"", cliVal: "logos.dev")
  of "cluster-id":
    OptionSample(jsonLiteral: "7", cliVal: "7")
  of "nodekey":
    OptionSample(jsonLiteral: "\"" & SampleKeyHex & "\"", cliVal: SampleKeyHex)
  of "listen-address":
    OptionSample(jsonLiteral: "\"127.0.0.1\"", cliVal: "127.0.0.1")
  of "tcp-port":
    OptionSample(jsonLiteral: "60123", cliVal: "60123")
  of "nat":
    OptionSample(jsonLiteral: "\"none\"", cliVal: "none")
  of "ext-multiaddr":
    OptionSample(
      jsonLiteral: "[\"/ip4/1.2.3.4/tcp/60000\"]", cliVal: "/ip4/1.2.3.4/tcp/60000"
    )
  of "max-connections":
    OptionSample(jsonLiteral: "222", cliVal: "222")
  of "relay-service-ratio":
    OptionSample(jsonLiteral: "\"60:40\"", cliVal: "60:40")
  of "ip-colocation-limit":
    OptionSample(jsonLiteral: "12", cliVal: "12")
  of "dns-addrs-name-server":
    OptionSample(jsonLiteral: "[\"1.1.1.1\"]", cliVal: "1.1.1.1")
  of "dns4-domain-name":
    OptionSample(jsonLiteral: "\"node.example.org\"", cliVal: "node.example.org")
  of "entry-node":
    OptionSample(jsonLiteral: "[\"" & SampleMultiAddr & "\"]", cliVal: SampleMultiAddr)
  of "num-shards-in-network":
    OptionSample(jsonLiteral: "8", cliVal: "8")
  of "shard", "autosharding-shards", "extra-listen-shard":
    OptionSample(jsonLiteral: "[3]", cliVal: "3")
  of "content-topic":
    OptionSample(jsonLiteral: "[\"/app/1/chat/proto\"]", cliVal: "/app/1/chat/proto")
  of "rln-relay-membership-index":
    OptionSample(jsonLiteral: "5", cliVal: "5")
  of "storenode", "filternode", "lightpushnode", "peer-exchange-node":
    OptionSample(jsonLiteral: "\"" & SampleMultiAddr & "\"", cliVal: SampleMultiAddr)
  of "store-message-retention-policy":
    OptionSample(jsonLiteral: "\"time:3600\"", cliVal: "time:3600")
  of "store-message-db-url":
    OptionSample(
      jsonLiteral: "\"sqlite:///tmp/test.sqlite3\"",
      cliVal: "sqlite:///tmp/test.sqlite3",
    )
  of "store-max-num-db-connections":
    OptionSample(jsonLiteral: "25", cliVal: "25")
  of "store-sync":
    OptionSample(
      jsonLiteral: "true",
      cliVal: "true",
      extraJson: ", \"store\": true",
      extraCli: @["--store=true"],
    )
  of "store-sync-interval":
    OptionSample(
      jsonLiteral: "120",
      cliVal: "120",
      extraJson: ", \"store\": true, \"store-sync\": true",
      extraCli: @["--store=true", "--store-sync=true"],
    )
  of "store-sync-range":
    OptionSample(
      jsonLiteral: "7200",
      cliVal: "7200",
      extraJson: ", \"store\": true, \"store-sync\": true",
      extraCli: @["--store=true", "--store-sync=true"],
    )
  of "store-sync-relay-jitter":
    OptionSample(
      jsonLiteral: "45",
      cliVal: "45",
      extraJson: ", \"store\": true, \"store-sync\": true",
      extraCli: @["--store=true", "--store-sync=true"],
    )
  of "rest-address":
    OptionSample(
      jsonLiteral: "\"0.0.0.0\"",
      cliVal: "0.0.0.0",
      extraJson: ", \"rest\": true",
      extraCli: @["--rest=true"],
    )
  of "rest-port":
    OptionSample(
      jsonLiteral: "8650",
      cliVal: "8650",
      extraJson: ", \"rest\": true",
      extraCli: @["--rest=true"],
    )
  of "rest-relay-cache-capacity":
    OptionSample(
      jsonLiteral: "99",
      cliVal: "99",
      extraJson: ", \"rest\": true",
      extraCli: @["--rest=true"],
    )
  of "rest-messaging-cache-capacity":
    OptionSample(
      jsonLiteral: "88",
      cliVal: "88",
      extraJson: ", \"rest\": true",
      extraCli: @["--rest=true"],
    )
  of "rest-admin":
    OptionSample(
      jsonLiteral: "true",
      cliVal: "true",
      extraJson: ", \"rest\": true",
      extraCli: @["--rest=true"],
    )
  of "rest-allow-origin":
    OptionSample(
      jsonLiteral: "[\"http://localhost:3000\"]",
      cliVal: "http://localhost:3000",
      extraJson: ", \"rest\": true",
      extraCli: @["--rest=true"],
    )
  of "metrics-server-address":
    OptionSample(
      jsonLiteral: "\"0.0.0.0\"",
      cliVal: "0.0.0.0",
      extraJson: ", \"metrics-server\": true",
      extraCli: @["--metrics-server=true"],
    )
  of "metrics-server-port":
    OptionSample(
      jsonLiteral: "8019",
      cliVal: "8019",
      extraJson: ", \"metrics-server\": true",
      extraCli: @["--metrics-server=true"],
    )
  of "dns-discovery-url":
    OptionSample(
      jsonLiteral: "\"enrtree://test@example.org\"",
      cliVal: "enrtree://test@example.org",
    )
  of "discv5-udp-port":
    OptionSample(jsonLiteral: "9123", cliVal: "9123")
  of "mixkey":
    OptionSample(jsonLiteral: "\"" & SampleKeyHex & "\"", cliVal: SampleKeyHex)
  of "mixnode":
    OptionSample(
      jsonLiteral: "[\"" & SampleMultiAddr & ":" & SampleMixPubKey & "\"]",
      cliVal: SampleMultiAddr & ":" & SampleMixPubKey,
    )
  of "mix-rln-registry-id":
    OptionSample(jsonLiteral: "\"reg-1\"", cliVal: "reg-1")
  of "mix-rln-identifier-hex":
    OptionSample(jsonLiteral: "\"" & SampleKeyHex & "\"", cliVal: SampleKeyHex)
  of "mix-rln-metadata-topic":
    OptionSample(jsonLiteral: "\"/mix/1/meta/proto\"", cliVal: "/mix/1/meta/proto")
  of "kad-bootstrap-node":
    OptionSample(jsonLiteral: "[\"" & SampleMultiAddr & "\"]", cliVal: SampleMultiAddr)
  of "kad-random-lookup-interval":
    OptionSample(jsonLiteral: "15", cliVal: "15")
  of "kad-service-lookup-interval":
    OptionSample(jsonLiteral: "45", cliVal: "45")
  of "websocket-port":
    OptionSample(
      jsonLiteral: "8123",
      cliVal: "8123",
      extraJson: ", \"websocket-support\": true",
      extraCli: @["--websocket-support=true"],
    )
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
      extraCli: @["--websocket-secure-support=true", "--websocket-secure-cert-path=/c"],
    )
  of "websocket-secure-cert-path":
    OptionSample(
      jsonLiteral: "\"/tmp/ws.crt\"",
      cliVal: "/tmp/ws.crt",
      extraJson:
        ", \"websocket-secure-support\": true, \"websocket-secure-key-path\": \"/k\"",
      extraCli: @["--websocket-secure-support=true", "--websocket-secure-key-path=/k"],
    )
  of "quic-support":
    OptionSample(jsonLiteral: "false", cliVal: "false")
  of "quic-port":
    OptionSample(jsonLiteral: "60124", cliVal: "60124")
  of "rate-limit":
    OptionSample(jsonLiteral: "[\"lightpush:50/1s\"]", cliVal: "lightpush:50/1s")
  of "local-storage-path":
    OptionSample(jsonLiteral: "\"/tmp/waku-data\"", cliVal: "/tmp/waku-data")
  of "relay", "filter", "lightpush", "discv5-discovery", "peer-exchange":
    OptionSample(jsonLiteral: "false", cliVal: "false")
  else:
    OptionSample(jsonLiteral: "true", cliVal: "true")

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

    # CLI defaults derive directly from KernelConfDraft.init(ephemeralPorts = false).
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
      let s = sampleForKernelOption(m.name)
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
    # Strict scalar typing prevents bool/int coercion into paths/passwords/bools.
    for bad in [
      """{"mode": "Core", "log-output": false}""",
      """{"mode": "Core", "log-output": 1e309}""",
      """{"mode": "Core", "rln-relay-cred-password": 12345}""",
      """{"mode": "Core", "relay": 1}""", """{"mode": "Core", "relay": "yes"}""",
      """{"mode": "Core", "tcp-port": "60000"}""",
      """{"mode": "Core", "backfill-enabled": 0}""",
    ]:
      check parseLogosDeliveryConf(bad, logWarnings = false).isErr()

    # Exact-case duplicates and trailing tokens are rejected.
    check parseLogosDeliveryConf(
      """{"mode": "Core", "tcp-port": 60000, "tcp-port": 60001}""", logWarnings = false
    )
      .isErr()
    check parseLogosDeliveryConf("""{"mode": "Core"} trailing""", logWarnings = false)
      .isErr()

    # Unsigned 64-bit values >= 2^63 parse accurately in JSON.
    let big = parseLogosDeliveryConf(
        """{"mode": "Core", "rln-relay-user-message-limit": 10000000000000000000, "rate-limit-epoch-sec": 10000000000000000001}""",
        logWarnings = false,
      )
      .expect("uint64 >= 2^63 in JSON")
    check:
      big.kernelConf.nodeConf.rln.userMessageLimit == Opt.some(10000000000000000000'u64)
      big.messagingConf.get().rateLimit.epochPeriodSec == 10000000000000000001'u64

    # Unknown keys are reported in deterministic sorted order.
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

    # Single-letter y/n booleans match legacy parity.
    let yRes = loadNodeConf(
        @["--relay=n", "--store=y"], readEnv = false, logWarnings = false
      )
      .expect("y/n")
    check:
      not yRes.conf.kernelConf.protocolsConf.relay
      yRes.conf.kernelConf.protocolsConf.store.enabled

    # Secret redaction: raw malformed keys/passwords/URLs never appear in error strings.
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

    # Help text includes env prefix, precedence, negation, tags, and WSS note.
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

    # Check --no-<bool> hint, bool error hint, and single-dash missing value.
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

    # Bare bracketed IPv6 literals and lists are not misparsed as JSON arrays.
    for (envVal, expected) in [
      ("[::1]", @["[::1]"]),
      ("[2001:db8::1]", @["[2001:db8::1]"]),
      ("[::1] [2001:db8::1]", @["[::1]", "[2001:db8::1]"]),
      ("[::1]:8080 [2001:db8::1]", @["[::1]:8080", "[2001:db8::1]"]),
    ]:
      putEnv("LOGOS_DELIVERY_NODE_REST_ALLOW_ORIGIN", envVal)
      let res = loadNodeConf(@["--rest=true"], readEnv = true, logWarnings = false)
        .expect("bare ipv6 " & envVal)
      check res.conf.kernelConf.nodeConf.rest.get().allowOrigin == expected

    # Env var parse error cites the env var name instead of falsely blaming --tcp-port.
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

    # Valid TOML with comments, CRLF, multiline string, large uint64, and [].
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

    # Reject wrong scalar types, negative hex, duplicates, tables, and same-line pairs.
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

    # Reject TOML floats and dates clearly, and cite the TOML file on bad values.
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

    # Kernel-only TOML flag sets reject app-only keys.
    let appOnlyPath = tmpDir / "app_only.toml"
    writeFile(appOnlyPath, "mode = \"Core\"\n")
    let kernSets = buildFlagSets(kernelOptionMetas())
    check readTomlFile(
      appOnlyPath, kernSets.knownFlags, kernSets.aliasToFlag, kernSets.repeatableFlags
    )
      .isErr()

  test "opt-in boundaries and explicit zero port ignored option warnings":
    # store-sync does not materialize store.sync when store is disabled.
    let noStore = loadNodeConf(
        @["--store-sync=true"], readEnv = false, logWarnings = false
      )
      .expect("no store")
    check:
      not noStore.conf.kernelConf.protocolsConf.store.enabled
      noStore.conf.kernelConf.protocolsConf.store.sync.isNone()
      "--store-sync is ignored: --store is not enabled" in noStore.warnings

    # plugin-kad-discovery does not populate kadBootstrapNodes when Kademlia is off.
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

    # Explicit --discv5-udp-port=0 / --websocket-port=0 warn when disabled in CLI mode.
    let port0 = loadNodeConf(
        @["--discv5-discovery=false", "--discv5-udp-port=0", "--websocket-port=0"],
        readEnv = false,
        logWarnings = false,
      )
      .expect("port 0 warnings")
    check:
      "--discv5-udp-port is ignored: --discv5-discovery is not enabled" in port0.warnings
      "--websocket-port is ignored: --websocket-support is not enabled" in port0.warnings

    # mix-rln-registry-id without --mix fails validation instead of warning.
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
      # Reject setting both mechanical and legacy alias for the same option.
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
      let s = sampleForKernelOption(m.name)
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
