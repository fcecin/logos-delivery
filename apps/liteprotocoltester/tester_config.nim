{.push raises: [].}

import std/[net, os], results
import
  logos_delivery/conf/[conf_ontology, value_parsers],
  logos_delivery/waku/[common/logging, waku_core, waku_core/topics/pubsub_topic]

export IpAddress, CliLoadKind

const
  LitePubsubTopic* = PubsubTopic("/waku/2/rs/66/0")
  LiteContentTopic* = ContentTopic("/tester/1/light-pubsub-example/proto")
  DefaultMinTestMessageSizeStr* = "1KiB"
  DefaultMaxTestMessageSizeStr* = "150KiB"
  TesterEnvvarPrefix = "liteprotocoltester"

type
  TesterLoadKind* = CliLoadKind

  TesterFunctionality* = enum
    SENDER # pumps messages to the network
    RECEIVER # gather and analyze messages from the network

  LightpushVersion* = enum
    LEGACY # legacy lightpush protocol
    V3 # lightpush v3 protocol

configType LiteProtocolTesterConf:
  opt configFile, Opt[string], "Load TOML config for the light waku node."
  opt logLevel,
    logging.LogLevel,
    "Log level: TRACE, DEBUG, INFO, NOTICE, WARN, ERROR or FATAL.",
    default = logging.LogLevel.DEBUG
  opt logFormat,
    logging.LogFormat, "Log format: TEXT or JSON.", default = logging.LogFormat.TEXT
  opt serviceNode, string, "Peer multiaddr of the service node."
  opt bootstrapNode, string, "Peer multiaddr of the bootstrap node."
  opt nat, string, "NAT method: any, none, upnp, pmp or extip:<IP>.", default = "any"
  opt testFunc,
    TesterFunctionality,
    "Tester side: sender or receiver.",
    default = TesterFunctionality.RECEIVER
  opt lightpushVersion,
    LightpushVersion,
    "Lightpush sender version: legacy or v3.",
    default = LightpushVersion.LEGACY
  opt numMessages, uint32, "Number of messages to send.", default = 120'u32
  opt startPublishingAfter,
    uint32, "Seconds to wait before publishing.", default = 5'u32
  opt messageInterval,
    uint32, "Delay between messages in milliseconds.", default = 1000'u32
  opt shard, uint16, "Shard index to subscribe to.", default = 0'u16
  opt contentTopics,
    seq[ContentTopic],
    "Content topics to subscribe to.",
    name = "content-topic",
    alias = "contentTopics",
    default = @[LiteContentTopic]
  opt clusterId, uint16, "Cluster id that the node is running in.", default = 0'u16
  opt minTestMessageSize,
    string,
    "Minimum message size (e.g. 1KiB).",
    name = "min-test-msg-size",
    alias = "minTestMessageSize",
    default = DefaultMinTestMessageSizeStr
  opt maxTestMessageSize,
    string,
    "Maximum message size (e.g. 150KiB).",
    name = "max-test-msg-size",
    alias = "maxTestMessageSize",
    default = DefaultMaxTestMessageSizeStr
  opt restAddress,
    IpAddress,
    "REST HTTP server listening address.",
    default = static parseIpAddress("127.0.0.1")
  opt testPeers, bool, "Run dial test on gathered PeerExchange peers."
  opt reqPxPeers,
    uint16, "Number of peers to request on PeerExchange.", default = 100'u16
  opt restPort, uint16, "REST HTTP server listening port.", default = 8654'u16
  opt fixedServicePeer, bool, "Stick to the first service peer in use."
  opt restAllowOrigin, seq[string], "Allowed CORS origins for REST.", default = @["*"]
  opt metricsPort, uint16, "Metrics HTTP server listening port.", default = 8003'u16

const TesterMetas = schemaMetas(LiteProtocolTesterConf())

static:
  assertSchemaUnique(TesterMetas)

proc loadTesterConf*(
    cmdLine: openArray[string] = commandLineParams(), readEnv = true, version = "n/a"
): Result[CliLoadOutput[LiteProtocolTesterConf], string] =
  loadCliSchema(
    LiteProtocolTesterConf(),
    "liteprotocoltester",
    version,
    [TesterEnvvarPrefix],
    cmdLine,
    readEnv = readEnv,
    supportToml = false,
    metas = TesterMetas,
  )

proc load*(
    T: type LiteProtocolTesterConf,
    version = "n/a",
    cmdLine: openArray[string] = commandLineParams(),
    readEnv = true,
): Result[T, string] =
  let loaded = ?loadTesterConf(cmdLine = cmdLine, readEnv = readEnv, version = version)
  case loaded.kind
  of CliLoadKind.Loaded:
    ok(loaded.conf)
  of CliLoadKind.ShowHelp:
    err("help requested")
  of CliLoadKind.ShowVersion:
    err("version requested")

func getPubsubTopic*(conf: LiteProtocolTesterConf): PubsubTopic =
  $RelayShard(clusterId: conf.clusterId, shardId: conf.shard)

func getCodec*(conf: LiteProtocolTesterConf): string =
  if conf.testFunc == TesterFunctionality.RECEIVER:
    WakuFilterSubscribeCodec
  elif conf.lightpushVersion == LightpushVersion.LEGACY:
    WakuLegacyLightPushCodec
  else:
    WakuLightPushCodec

{.pop.}
