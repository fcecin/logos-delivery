{.push raises: [].}

import std/os, knobs, results
import
  logos_delivery/conf/value_parsers,
  logos_delivery/waku/[common/logging, waku_core, waku_core/topics/pubsub_topic]

export IpAddress, KnobLoadKind

const
  LitePubsubTopic* = PubsubTopic("/waku/2/rs/66/0")
  LiteContentTopic* = ContentTopic("/tester/1/light-pubsub-example/proto")
  DefaultMinTestMessageSizeStr* = "1KiB"
  DefaultMaxTestMessageSizeStr* = "150KiB"

type
  TesterLoadKind* = KnobLoadKind

  TesterFunctionality* = enum
    SENDER # pumps messages to the network
    RECEIVER # gather and analyze messages from the network

  LightpushVersion* = enum
    LEGACY # legacy lightpush protocol
    V3 # lightpush v3 protocol

knobs LiteProtocolTesterConf:
  prog "liteprotocoltester"
  version "n/a"
  env "liteprotocoltester"
  configFile Opt[string], "Load TOML config for the light waku node."
  logLevel logging.LogLevel,
    "Log level: TRACE, DEBUG, INFO, NOTICE, WARN, ERROR or FATAL.",
    default = logging.LogLevel.DEBUG
  logFormat logging.LogFormat,
    "Log format: TEXT or JSON.", default = logging.LogFormat.TEXT
  serviceNode string, "Peer multiaddr of the service node."
  bootstrapNode string, "Peer multiaddr of the bootstrap node."
  nat string, "NAT method: any, none, upnp, pmp or extip:<IP>.", default = "any"
  testFunc TesterFunctionality,
    "Tester side: sender or receiver.", default = TesterFunctionality.RECEIVER
  lightpushVersion LightpushVersion,
    "Lightpush sender version: legacy or v3.", default = LightpushVersion.LEGACY
  numMessages uint32, "Number of messages to send.", default = 120'u32
  startPublishingAfter uint32, "Seconds to wait before publishing.", default = 5'u32
  messageInterval uint32, "Delay between messages in milliseconds.", default = 1000'u32
  shard uint16, "Shard index to subscribe to.", default = 0'u16
  contentTopics seq[ContentTopic],
    "Content topics to subscribe to.",
    name = "content-topic",
    alias = "contentTopics",
    default = @[LiteContentTopic]
  clusterId uint16, "Cluster id that the node is running in.", default = 0'u16
  minTestMessageSize string,
    "Minimum message size (e.g. 1KiB).",
    name = "min-test-msg-size",
    alias = "minTestMessageSize",
    default = DefaultMinTestMessageSizeStr
  maxTestMessageSize string,
    "Maximum message size (e.g. 150KiB).",
    name = "max-test-msg-size",
    alias = "maxTestMessageSize",
    default = DefaultMaxTestMessageSizeStr
  restAddress IpAddress,
    "REST HTTP server listening address.", default = static parseIpAddress("127.0.0.1")
  testPeers bool, "Run dial test on gathered PeerExchange peers."
  reqPxPeers uint16, "Number of peers to request on PeerExchange.", default = 100'u16
  restPort uint16, "REST HTTP server listening port.", default = 8654'u16
  fixedServicePeer bool, "Stick to the first service peer in use."
  restAllowOrigin seq[string], "Allowed CORS origins for REST.", default = @["*"]
  metricsPort uint16, "Metrics HTTP server listening port.", default = 8003'u16

proc loadTesterConf*(
    cmdLine: openArray[string] = commandLineParams(), readEnv = true, version = "n/a"
): Result[KnobLoad[LiteProtocolTesterConf], string] =
  LiteProtocolTesterConf.parse(args = cmdLine, readEnv = readEnv, version = version)

proc loadConf*(
    T: type LiteProtocolTesterConf,
    version = "n/a",
    cmdLine: openArray[string] = commandLineParams(),
    readEnv = true,
): Result[T, string] =
  let loaded = ?loadTesterConf(cmdLine = cmdLine, readEnv = readEnv, version = version)
  case loaded.kind
  of KnobLoadKind.klLoaded:
    ok(loaded.session.state)
  of KnobLoadKind.klHelp:
    err("help requested")
  of KnobLoadKind.klVersion:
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
