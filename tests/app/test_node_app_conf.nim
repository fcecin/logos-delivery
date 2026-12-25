{.used.}

import
  std/[os, strutils, tempfiles],
  testutils/unittests,
  chronos,
  libp2p/crypto/[crypto, curve25519, secp],
  nimcrypto/utils,
  stint

import
  apps/logos_delivery_node/conf/node_cli_conf,
  logos_delivery/conf/value_parsers,
  logos_delivery/waku/factory/networks_config,
  logos_delivery/waku/common/utils/parse_size_units,
  ../testlib/resolved_conf

proc loadKernel(args: openArray[string] = @[]): KernelConf =
  let loaded = loadNodeConf(args, readEnv = false, logWarnings = false).valueOr:
    raiseAssert error
  require loaded.kind == KnobLoadKind.klLoaded
  return loaded.conf.kernelConf

suite "Waku external config - default values":
  test "Default sharding value":
    let defaultShardingMode = StaticSharding
    let defaultSubscribeShards: seq[uint16] = @[]

    let conf = loadKernel().resolveAll().expect("valid default config")
    check conf.networkConf.sharding.kind == defaultShardingMode
    check conf.subscribeShards().get() == defaultSubscribeShards

  test "Default shards value in static sharding":
    let defaultSubscribeShards: seq[uint16] = @[]

    let conf = loadKernel(@["--num-shards-in-network=0"]).resolveAll().expect("valid")
    check conf.subscribeShards().get() == defaultSubscribeShards

  test "Max message size follows the preset when not given":
    let statusConf = loadKernel(@["--preset=status.prod"]).resolveAll().expect("valid")
    let explicitConf = loadKernel(@["--preset=status.prod", "--max-msg-size=200KiB"])
      .resolveAll()
      .expect("valid")

    check:
      statusConf.networkConf.maxMessageSizeBytes == 1024'u64 * 1024
      explicitConf.networkConf.maxMessageSizeBytes == 200'u64 * 1024

  test "The Messaging API is off by default":
    let loaded = loadNodeConf(@[], readEnv = false).expect("defaults")
    check:
      loaded.kind == KnobLoadKind.klLoaded
      loaded.conf.messagingConf.isNone()

suite "Waku external config - apply preset":
  test "Preset is TWN":
    let expectedConf = NetworkPresetConf.TheWakuNetworkConf()

    let conf = loadKernel(
        @[
          "--preset=twn", "--relay=true",
          "--rln-relay-eth-client-address=http://someaddress",
        ]
      )
      .resolveAll()
      .expect("valid")

    check conf.networkConf.maxMessageSizeBytes ==
      uint64(parseCorrectMsgSize(expectedConf.maxMessageSize))
    check conf.networkConf.clusterId == expectedConf.clusterId
    check conf.rlnEvmConf().get().isSome() == expectedConf.rlnRelay
    if conf.rlnEvmConf().get().isSome():
      let rlnEvmConf = conf.rlnEvmConf().get().get()
      check rlnEvmConf.ethContractAddress == expectedConf.rlnRelayEthContractAddress
      check rlnEvmConf.dynamic == expectedConf.rlnRelayDynamic
      check rlnEvmConf.chainId == expectedConf.rlnRelayChainId
      check rlnEvmConf.epochSizeSec == expectedConf.rlnEpochSizeSec
      check rlnEvmConf.userMessageLimit == expectedConf.rlnRelayUserMessageLimit
      check conf.networkConf.sharding.kind == expectedConf.shardingConf.kind
      check conf.networkConf.sharding.numShards == expectedConf.shardingConf.numShards
    check conf.discv5Conf().get().isSome() == expectedConf.discv5Discovery
    if conf.discv5Conf().get().isSome():
      let discv5Conf = conf.discv5Conf().get().get()
      check discv5Conf.bootstrapNodes == expectedConf.discv5BootstrapNodes

  test "Subscribes to all valid shards in twn":
    let expectedConf = NetworkPresetConf.TheWakuNetworkConf()
    var draft = NodeCliOptions()
    draft.preset = "twn"
    draft.relay = false
    draft.subscriptions.shards = @[0'u16, 1, 2, 3, 4, 5, 6, 7]

    let conf = draft.resolveAll().expect("valid")
    check conf.subscribeShards().get().len == expectedConf.shardingConf.numShards.int

  test "Subscribes to some valid shards in twn":
    let shards: seq[uint16] = @[0, 4, 7]
    var draft = NodeCliOptions()
    draft.preset = "twn"
    draft.relay = false
    draft.subscriptions.shards = shards

    let conf = draft.resolveAll().expect("valid")
    check conf.subscribeShards().get().len == shards.len
    for shard in shards:
      check shard in conf.subscribeShards().get()

  test "Subscribes to invalid shards in twn":
    var draft = NodeCliOptions()
    draft.preset = "twn"
    draft.relay = false
    draft.subscriptions.shards = @[0'u16, 4, 7, 10]

    check draft.resolveAll().isErr()

suite "Waku external config - node key":
  test "Passed node key is used":
    let nodeKeyStr = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
    let nodekey = block:
      let key = SkPrivateKey.init(utils.fromHex(nodeKeyStr)).tryGet()
      crypto.PrivateKey(scheme: Secp256k1, skkey: key)

    let conf = loadKernel(@["--nodekey=" & nodeKeyStr]).resolveAll().expect("valid")
    let resKey = conf.nodeConf.nodeKey.get()
    assert utils.toHex(resKey.getRawBytes().get()) ==
      utils.toHex(nodekey.getRawBytes().get())

suite "Waku external config - Shards":
  test "Shards are valid":
    var draft = NodeCliOptions()
    draft.subscriptions.shards = @[0'u16, 2, 4]
    draft.numShardsInNetwork = 5'u16
    check draft.resolveAll().isOk()

  test "Shards are not in range":
    var draft = NodeCliOptions()
    draft.subscriptions.shards = @[0'u16, 2, 5]
    draft.numShardsInNetwork = 5'u16
    check draft.resolveAll().isErr()

  test "Shard is passed without num shards":
    check loadKernel(@["--shard=0"]).resolveAll().isOk()

  test "Any shard is valid without num shards in static sharding mode":
    check loadKernel(@["--shard=32"]).resolveAll().isOk()

  test "Shard is passed several times":
    let conf = loadKernel(@["--shard=0", "--shard=2", "--shard=4"])
    check conf.nodeConf.subscriptions.shards == @[0'u16, 2, 4]

suite "Waku external config - store retention policy":
  test "Default retention policy":
    let conf = loadKernel(@["--store=true", "--store-message-db-url=sqlite://test.db"])
      .resolveAll()
      .expect("valid")
    require conf.storeServiceConf().get().isSome()
    check conf.storeServiceConf().get().get().retentionPolicies ==
      @["time:" & $2.days.seconds]

  test "Single custom retention policy":
    let conf = loadKernel(
        @[
          "--store=true", "--store-message-db-url=sqlite://test.db",
          "--store-message-retention-policy=size:30GB",
        ]
      )
      .resolveAll()
      .expect("valid")
    require conf.storeServiceConf().get().isSome()
    check conf.storeServiceConf().get().get().retentionPolicies == @["size:30GB"]

  test "Retention policies with whitespace around semicolons and colons":
    let conf = loadKernel(
        @[
          "--store=true", "--store-message-db-url=sqlite://test.db",
          "--store-message-retention-policy=time:3600 ; size     : 30GB",
        ]
      )
      .resolveAll()
      .expect("valid")
    require conf.storeServiceConf().get().isSome()
    check conf.storeServiceConf().get().get().retentionPolicies ==
      @["time:3600", "size:30GB"]

  test "Invalid retention policy type returns error":
    let res = loadKernel(
        @[
          "--store=true", "--store-message-db-url=sqlite://test.db",
          "--store-message-retention-policy=foo:1234",
        ]
      )
      .resolveAll()
    check "unknown retention policy type" in res.errorOr("")

  test "Removed capacity retention policy returns error":
    let res = loadKernel(
        @[
          "--store=true", "--store-message-db-url=sqlite://test.db",
          "--store-message-retention-policy=capacity:50000",
        ]
      )
      .resolveAll()
    check "unknown retention policy type, valid types are time and size: capacity" in
      res.errorOr("")

  test "Duplicated retention policy type returns error":
    let res = loadKernel(
        @[
          "--store=true", "--store-message-db-url=sqlite://test.db",
          "--store-message-retention-policy=time:3600;time:7200;size:30GB",
        ]
      )
      .resolveAll()
    check "duplicated retention policy type" in res.errorOr("")

suite "Waku external config - store sync":
  test "Store sync without store builds no store service":
    let loaded = loadNodeConf(
        @["--store=false", "--store-sync=true"], readEnv = false, logWarnings = false
      )
      .expect("loaded")
    let wakuConf = loaded.conf.kernelConf.resolveAll().expect("valid")
    check:
      wakuConf.storeServiceConf().get().isNone()
      loaded.warnings == @["--store-sync is ignored: --store is not enabled"]

  test "Store sync without any shard fails the conf build":
    let res =
      loadKernel(@["--cluster-id=99", "--store=true", "--store-sync=true"]).resolveAll()
    check "store-sync requires at least one shard" in res.errorOr("")

  test "Store sync with a shard builds the store sync conf":
    let wakuConf = loadKernel(
        @["--cluster-id=99", "--store=true", "--store-sync=true", "--shard=0"]
      )
      .resolveAll()
      .expect("valid")
    check:
      wakuConf.subscribeShards().get() == @[0'u16]
      wakuConf.storeServiceConf().get().get().storeSyncConf.isSome()

suite "Waku external config - http url parsing":
  test "Basic HTTP URLs without authentication":
    check parseEthRpcUrl("https://example.com/path").get() == "https://example.com/path"
    check parseEthRpcUrl("https://example.com/").get() == "https://example.com/"
    check parseEthRpcUrl("http://localhost:8545").get() == "http://localhost:8545"
    check parseEthRpcUrl("https://mainnet.infura.io").get() ==
      "https://mainnet.infura.io"

  test "Basic authentication with simple credentials":
    check parseEthRpcUrl("https://user:pass@example.com/path").get() ==
      "https://user:pass@example.com/path"
    check parseEthRpcUrl("https://john.doe:secret123@example.com/api/v1").get() ==
      "https://john.doe:secret123@example.com/api/v1"
    check parseEthRpcUrl("https://user_name:pass_word@example.com/").get() ==
      "https://user_name:pass_word@example.com/"
    check parseEthRpcUrl("https://user-name:pass-word@example.com/").get() ==
      "https://user-name:pass-word@example.com/"
    check parseEthRpcUrl("https://user123:pass456@example.com/").get() ==
      "https://user123:pass456@example.com/"

  test "Special characters (percent-encoded) in credentials":
    check parseEthRpcUrl("https://user%40email:pass%21%23%24@example.com/").get() ==
      "https://user%40email:pass%21%23%24@example.com/"
    check parseEthRpcUrl("https://user%2Bplus:pass%26and@example.com/").get() ==
      "https://user%2Bplus:pass%26and@example.com/"
    check parseEthRpcUrl("https://user%3Acolon:pass%3Bsemi@example.com/").get() ==
      "https://user%3Acolon:pass%3Bsemi@example.com/"
    check parseEthRpcUrl("https://user%2Fslash:pass%3Fquest@example.com/").get() ==
      "https://user%2Fslash:pass%3Fquest@example.com/"
    check parseEthRpcUrl("https://user%5Bbracket:pass%5Dbracket@example.com/").get() ==
      "https://user%5Bbracket:pass%5Dbracket@example.com/"
    check parseEthRpcUrl("https://user%20space:pass%20space@example.com/").get() ==
      "https://user%20space:pass%20space@example.com/"
    check parseEthRpcUrl("https://user%3Cless:pass%3Egreater@example.com/").get() ==
      "https://user%3Cless:pass%3Egreater@example.com/"
    check parseEthRpcUrl("https://user%7Bbrace:pass%7Dbrace@example.com/").get() ==
      "https://user%7Bbrace:pass%7Dbrace@example.com/"
    check parseEthRpcUrl("https://user%5Cback:pass%7Cpipe@example.com/").get() ==
      "https://user%5Cback:pass%7Cpipe@example.com/"

  test "Complex passwords with special characters":
    check parseEthRpcUrl("https://admin:P%40ssw0rd%21%23%24%25%5E%26*()@example.com/")
      .get() == "https://admin:P%40ssw0rd%21%23%24%25%5E%26*()@example.com/"
    check parseEthRpcUrl("https://user:abc123%21%40%23DEF456@example.com/").get() ==
      "https://user:abc123%21%40%23DEF456@example.com/"
    check parseEthRpcUrl(
      "https://user:P%40%24%24w0rd%21%23%24%25%5E%26%2A%28%29_%2B-%3D%5B%5D%7B%7D%7C%3B%27%3A%22%2C.%2F%3C%3E%3F%60~%5C@example.com"
    )
      .get() ==
      "https://user:P%40%24%24w0rd%21%23%24%25%5E%26%2A%28%29_%2B-%3D%5B%5D%7B%7D%7C%3B%27%3A%22%2C.%2F%3C%3E%3F%60~%5C@example.com"

  test "Different hostname types":
    check parseEthRpcUrl("https://user:pass@subdomain.example.com/path").get() ==
      "https://user:pass@subdomain.example.com/path"
    check parseEthRpcUrl("https://user:pass@192.168.1.1/admin").get() ==
      "https://user:pass@192.168.1.1/admin"
    check parseEthRpcUrl("https://user:pass@[2001:db8::1]/path").get() ==
      "https://user:pass@[2001:db8::1]/path"
    check parseEthRpcUrl("https://user:pass@example.co.uk/path").get() ==
      "https://user:pass@example.co.uk/path"

  test "URLs with port numbers":
    check parseEthRpcUrl("https://user:pass@example.com:8080/path").get() ==
      "https://user:pass@example.com:8080/path"
    check parseEthRpcUrl("https://user:pass@example.com:443/").get() ==
      "https://user:pass@example.com:443/"
    check parseEthRpcUrl("http://user:pass@example.com:80/path").get() ==
      "http://user:pass@example.com:80/path"

  test "URLs with query parameters and fragments":
    check parseEthRpcUrl("https://user:pass@example.com/path?query=1#section").get() ==
      "https://user:pass@example.com/path?query=1#section"
    check parseEthRpcUrl("https://user:pass@example.com/?foo=bar&baz=qux").get() ==
      "https://user:pass@example.com/?foo=bar&baz=qux"
    check parseEthRpcUrl("https://api.example.com/rpc?key=value").get() ==
      "https://api.example.com/rpc?key=value"
    check parseEthRpcUrl("https://api.example.com/rpc#section").get() ==
      "https://api.example.com/rpc#section"

  test "Edge cases with credentials":
    check parseEthRpcUrl("https://a:b@example.com/").get() == "https://a:b@example.com/"
    check parseEthRpcUrl("https://user:@example.com/").get() ==
      "https://user:@example.com/"
    check parseEthRpcUrl("https://:pass@example.com/").get() ==
      "https://:pass@example.com/"
    check parseEthRpcUrl("http://user:pass@example.com/").get() ==
      "http://user:pass@example.com/"

  test "Websocket URLs are rejected":
    check parseEthRpcUrl("ws://localhost:8545").isErr()
    check parseEthRpcUrl("wss://mainnet.infura.io").isErr()
    check parseEthRpcUrl("ws://user:pass@localhost:8545").isErr()

  test "Invalid URLs are rejected":
    for bad in [
      "https://user@pass@example.com/", "https://user:pass:extra@example.com/",
      "ftp://user:pass@example.com/", "https://user pass@example.com/",
      "https://user:pass word@example.com/", "user:pass@example.com/",
      "https://user:pass@", "https://user:pass@@example.com/", "not-a-url", "http://",
      "https://",
    ]:
      check parseEthRpcUrl(bad).isErr()

template withCleanNodeEnv(body: untyped) =
  block:
    var saved: seq[tuple[envKey, envVal: string]]
    for k, v in envPairs():
      let uk = k.toUpperAscii()
      if uk.startsWith("LOGOS_DELIVERY_NODE_") or uk.startsWith("LOGOSDELIVERYNODE_"):
        saved.add((k, v))
    for (k, _) in saved:
      delEnv(k)
    defer:
      var toDelete: seq[string]
      for k, _ in envPairs():
        let uk = k.toUpperAscii()
        if uk.startsWith("LOGOS_DELIVERY_NODE_") or uk.startsWith("LOGOSDELIVERYNODE_"):
          toDelete.add(k)
      for k in toDelete:
        delEnv(k)
      for (k, v) in saved:
        putEnv(k, v)
    body

suite "Waku external config environment variables and TOML":
  test "options are read from the LOGOS_DELIVERY_NODE_ prefix":
    withCleanNodeEnv:
      putEnv("LOGOS_DELIVERY_NODE_TCP_PORT", "8080")
      let loaded = loadNodeConf(@[], readEnv = true).expect("env loaded")
      check loaded.conf.kernelConf.nodeConf.transport.tcpPort == Port(8080)

  test "precedence is CLI over environment over TOML":
    withCleanNodeEnv:
      let tmpDir = createTempDir("node_app_conf_", "")
      defer:
        removeDir(tmpDir)
      let path = tmpDir / "prec.toml"
      writeFile(path, "tcp-port = 61001\nmax-connections = 77\nshard = [1, 3]\n")

      putEnv("LOGOS_DELIVERY_NODE_TCP_PORT", "61002")
      putEnv("LOGOS_DELIVERY_NODE_MAX_CONNECTIONS", "88")

      let loaded = loadNodeConf(
          @["--config-file=" & path, "--tcp-port=61003"], readEnv = true
        )
        .expect("precedence loaded")
      let kc = loaded.conf.kernelConf
      check:
        kc.nodeConf.transport.tcpPort == Port(61003)
        kc.nodeConf.peerManager.maxConnections == 88
        kc.nodeConf.subscriptions.shards == @[1'u16, 3'u16]

suite "Waku external config - REST server caches":
  test "messaging cache capacity must be at least 1":
    let res = loadNodeConf(
      @["--rest=true", "--rest-messaging-cache-capacity=0"], readEnv = false
    )
    check res.isErr()

  test "messaging cache capacity flows into the REST server conf":
    let conf = loadKernel(@["--rest=true", "--rest-messaging-cache-capacity=7"])
      .resolveAll()
      .expect("valid")
    check conf.nodeConf.rest.get().messagingCacheCapacity == 7'u32

  test "relay cache capacity must be at least 1":
    let res =
      loadNodeConf(@["--rest=true", "--rest-relay-cache-capacity=0"], readEnv = false)
    check res.isErr()

suite "Node config - Messaging API flags":
  test "the messaging flags parse from the command line":
    let loaded = loadNodeConf(
        @["--messaging-api", "--reliability=false", "--anonymity-level=Required"],
        readEnv = false,
      )
      .expect("loaded")
    require loaded.conf.messagingConf.isSome()
    check:
      not loaded.conf.messagingConf.get().reliability
      loaded.conf.messagingConf.get().anonymityLevel == AnonymityLevel.Required

  test "the messaging flags fail without --messaging-api":
    let res = loadNodeConf(
      @["--reliability=false", "--anonymity-level=Required"], readEnv = false
    )
    check "require --messaging-api" in res.errorOr("")

suite "Waku external config - mix hop addresses":
  const MixKey = "c288a425a6209c74ec07e2e8b6816e9b6995d1cd59b1ab482317c3dfb3ba200f"

  proc allowsAllAddresses(cmdLine: openArray[string]): bool =
    let wakuConf = loadKernel(cmdLine).resolveAll().expect("valid")
    return wakuConf.protocolsConf.mix.allowAllAddresses

  test "the bare switch allows all addresses, and a node without it does not":
    check:
      allowsAllAddresses(@["--mix=true", "--mix-allow-all-addresses"])
      allowsAllAddresses(
        @["--mix=true", "--mixkey=" & MixKey, "--mix-allow-all-addresses"]
      )
      not allowsAllAddresses(@["--mix=true"])

suite "Waku external config - mix key rotation":
  const MixKey = "c288a425a6209c74ec07e2e8b6816e9b6995d1cd59b1ab482317c3dfb3ba200f"

  proc rotatesMixKey(cmdLine: openArray[string]): bool =
    let wakuConf = loadKernel(cmdLine).resolveAll().expect("valid")
    return wakuConf.networkConf.mix.keyRotation

  test "the switch rotates the mix key, also with a configured key, and a node without it does not":
    check:
      rotatesMixKey(@["--mix=true", "--mix-key-rotation"])
      rotatesMixKey(@["--mix=true", "--mixkey=" & MixKey, "--mix-key-rotation"])
      not rotatesMixKey(@["--mix=true"])

  test "a malformed mix key returns an error instead of crashing":
    for bad in ["abcd", MixKey & "zz"]:
      let res = loadKernel(@["--mix=true", "--mixkey=" & bad]).resolveAll()
      check "mixkey" in res.errorOr("")

    let nonHex = loadKernel(
        @[
          "--mix=true",
          "--mixkey=zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
        ]
      )
      .resolveAll()
    check "not hex" in nonHex.errorOr("")

  test "a mix key accepts a hex prefix, upper case and outer whitespace":
    proc keyOf(hex: string): Curve25519Key =
      let mix = kernel_conf.MixConf(mixKey: Opt.some(hex))
      return mix.resolveMixKey(keyRotation = false).get()

    for good in ["0x" & MixKey, "0X" & MixKey, MixKey.toUpperAscii(), MixKey & "\n"]:
      check keyOf(good) == keyOf(MixKey)

const
  ## One argument per flag removed in v0.42.0.
  RemovedFlagArgs = [
    "--dns-discovery=true", "--rln-relay-dynamic=true",
    "--rln-relay-eth-private-key=0xabc",
    "--staticnode=/ip4/127.0.0.1/tcp/60000/p2p/16Uiu2HAmPLe7Mzm8TsYUubgCAW1aJoeFScxrLj8ppHFivPo97bUZ",
    "--relay-client=true", "--metrics-logging=false", "--discv5-table-ip-limit=5",
    "--discv5-bucket-ip-limit=3", "--discv5-bits-per-hop=2",
    "--discv5-bootstrap-node=enr:-QEKuECA0zhRJej2eaOoOPddNcYr7-5NdRwuoLCe2EE4wfEYkAZhFotg6Kkr8K15pMAGyUyt0smHkZCjLeld0BUzogNtAYJpZIJ2NIJpcISnYxMvim11bHRpYWRkcnO4WgAqNiVib290LTAxLmRvLWFtczMuc2hhcmRzLnRlc3Quc3RhdHVzLmltBnZfACw2JWJvb3QtMDEuZG8tYW1zMy5zaGFyZHMudGVzdC5zdGF0dXMuaW0GAbveA4Jyc40AEAUAAQAgAEAAgAEAiXNlY3AyNTZrMaEC3rRtFQSgc24uWewzXaxTY8hDAHB8sgnxr9k8Rjb5GeSDdGNwgnZfg3VkcIIjKIV3YWt1Mg0",
    "--store-resume=true", "--relay-peer-exchange=true",
    "--nat-discovery-timeout-ms=5000", "--ports-shift=2", "--ext-multiaddr-only=true",
    "--peer-store-capacity=500", "--store-message-db-migration=false",
    "--agent-string=test-agent", "--filter-subscription-timeout=60",
    "--filter-max-peers-to-serve=10", "--filter-max-criteria=50",
    "--max-pure-libp2p-peers=0",
  ]

suite "Waku external config - flags removed in v0.42.0":
  test "removed flags are rejected":
    for arg in RemovedFlagArgs:
      checkpoint arg
      check loadNodeConf(@[arg], readEnv = false).isErr()

  test "--circuit-relay-client replaces --relay-client":
    let wakuConf =
      loadKernel(@["--circuit-relay-client=true"]).resolveAll().expect("valid")
    check wakuConf.nodeConf.transport.circuitRelayClient

  test "on-chain RLN no longer needs --rln-relay-dynamic":
    let wakuConf = loadKernel(
        @[
          "--rln-relay=true", "--rln-relay-chain-id=1",
          "--rln-relay-eth-contract-address=0x0000000000000000000000000000000000000001",
        ]
      )
      .resolveAll()
      .expect("valid")
    require wakuConf.rlnEvmConf().get().isSome()
    check wakuConf.rlnEvmConf().get().get().dynamic

suite "Waku external config - ignored dependent flags":
  proc warningsOf(args: openArray[string]): seq[string] =
    let loaded =
      loadNodeConf(args, readEnv = false, logWarnings = false).expect("loaded")
    return loaded.warnings

  test "default config reports nothing":
    check warningsOf(@[]).len == 0

  test "flags set while their feature is disabled are reported":
    check warningsOf(
      @[
        "--store-message-db-vacuum=true", "--rest-port=9000",
        "--metrics-server-port=9001", "--quic-support=false", "--quic-port=9002",
        "--websocket-secure-key-path=/key.pem", "--rln-relay-membership-index=1",
        "--mix-allow-all-addresses=true", "--mix-key-rotation=true",
      ]
    ) ==
      @[
        "--store-message-db-vacuum is ignored: --store is not enabled",
        "--rest-port is ignored: --rest is not enabled",
        "--metrics-server-port is ignored: --metrics-server is not enabled",
        "--websocket-secure-key-path is ignored: --websocket-secure-support is not enabled",
        "--quic-port is ignored: --quic-support is not enabled",
        "--mix-allow-all-addresses is ignored: --mix is not enabled",
        "--mix-key-rotation is ignored: --mix is not enabled",
        "--rln-relay-membership-index is ignored: --rln-relay is not enabled",
      ]

  test "flags of an enabled feature are not reported":
    check warningsOf(
      @[
        "--store=true", "--store-message-db-vacuum=true", "--rest=true",
        "--rest-port=9000", "--discv5-udp-port=9003",
      ]
    ).len == 0

  test "a mix node is reported as ignored when mix key rotation is enabled":
    check "--mixnode is ignored: with mix key rotation, mix keys come from discovery only" in
      warningsOf(
        @[
          "--preset=logos.dev", "--mix=true",
          "--mixnode=/ip4/203.0.113.9/tcp/30303/p2p/16Uiu2HAmTUbnxLGT9JvV6mu9oPyDjqHK4Phs1VDJNUgESgNSkuby:c288a425a6209c74ec07e2e8b6816e9b6995d1cd59b1ab482317c3dfb3ba200f",
        ]
      )

  test "a mix node is not reported as ignored without mix key rotation":
    check warningsOf(
      @[
        "--preset=logos.dev", "--mix=true", "--mix-key-rotation=false",
        "--mixnode=/ip4/203.0.113.9/tcp/30303/p2p/16Uiu2HAmTUbnxLGT9JvV6mu9oPyDjqHK4Phs1VDJNUgESgNSkuby:c288a425a6209c74ec07e2e8b6816e9b6995d1cd59b1ab482317c3dfb3ba200f",
      ]
    ).len == 0

  test "a feature enabled by the preset does not report its flags":
    check warningsOf(@["--preset=twn", "--rln-relay-membership-index=1"]).len == 0
