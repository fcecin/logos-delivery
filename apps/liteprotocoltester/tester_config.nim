{.push raises: [].}

import std/[net, os, tables], results
import
  apps/common/cli_sources,
  logos_delivery/conf/[conf_schema, value_parsers],
  logos_delivery/waku/[common/logging, waku_core, waku_core/topics/pubsub_topic]

export IpAddress

const
  LitePubsubTopic* = PubsubTopic("/waku/2/rs/66/0")
  LiteContentTopic* = ContentTopic("/tester/1/light-pubsub-example/proto")
  DefaultMinTestMessageSizeStr* = "1KiB"
  DefaultMaxTestMessageSizeStr* = "150KiB"
  TesterEnvvarPrefix = "liteprotocoltester"

type
  TesterLoadKind* {.pure.} = enum
    Loaded
    ShowHelp
    ShowVersion

  TesterFunctionality* = enum
    SENDER # pumps messages to the network
    RECEIVER # gather and analyze messages from the network

  LightpushVersion* = enum
    LEGACY # legacy lightpush protocol
    V3 # lightpush v3 protocol

  LiteProtocolTesterConf* = object
    configFile*: Opt[string]
    logLevel*: logging.LogLevel = logging.LogLevel.DEBUG
    logFormat*: logging.LogFormat = logging.LogFormat.TEXT
    serviceNode*: string
    bootstrapNode*: string
    nat*: string = "any"
    testFunc*: TesterFunctionality = TesterFunctionality.RECEIVER
    lightpushVersion*: LightpushVersion = LightpushVersion.LEGACY
    numMessages*: uint32 = 120
    startPublishingAfter*: uint32 = 5
    messageInterval*: uint32 = 1000
    shard*: uint16 = 0
    contentTopics*: seq[ContentTopic] = @[LiteContentTopic]
    clusterId*: uint16 = 0
    minTestMessageSize*: string = DefaultMinTestMessageSizeStr
    maxTestMessageSize*: string = DefaultMaxTestMessageSizeStr
    restAddress*: IpAddress = static parseIpAddress("127.0.0.1")
    testPeers*: bool = false
    reqPxPeers*: uint16 = 100
    restPort*: uint16 = 8654
    fixedServicePeer*: bool = false
    restAllowOrigin*: seq[string] = @["*"]
    metricsPort*: uint16 = 8003

template forEachTesterOption(c: var LiteProtocolTesterConf, op: untyped) =
  op(
    "config-file", c.configFile,
    "Loads configuration from a TOML file for the light waku node.", "",
  )
  op(
    "log-level", c.logLevel,
    "Sets the log level: TRACE, DEBUG, INFO, NOTICE, WARN, ERROR or FATAL.", "",
  )
  op("log-format", c.logFormat, "Specifies log format: TEXT or JSON.", "")
  op("service-node", c.serviceNode, "Peer multiaddr of the service node.", "")
  op("bootstrap-node", c.bootstrapNode, "Peer multiaddr of the bootstrap node.", "")
  op("nat", c.nat, "NAT method: any, none, upnp, pmp or extip:<IP>.", "")
  op("test-func", c.testFunc, "Lite protocol tester side: sender or receiver.", "")
  op(
    "lightpush-version", c.lightpushVersion, "Lightpush sender version: legacy or v3.",
    "",
  )
  op("num-messages", c.numMessages, "Number of messages to send.", "")
  op(
    "start-publishing-after", c.startPublishingAfter,
    "Wait seconds before starting to publish messages.", "",
  )
  op(
    "message-interval", c.messageInterval, "Delay between messages in milliseconds.", ""
  )
  op("shard", c.shard, "Shard index to subscribe to.", "")
  op(
    "content-topic", c.contentTopics, "Default content topic to subscribe to.",
    "contentTopics",
  )
  op("cluster-id", c.clusterId, "Cluster id that the node is running in.", "")
  op(
    "min-test-msg-size", c.minTestMessageSize, "Minimum message size (e.g. 1KiB).",
    "minTestMessageSize",
  )
  op(
    "max-test-msg-size", c.maxTestMessageSize, "Maximum message size (e.g. 150KiB).",
    "maxTestMessageSize",
  )
  op("rest-address", c.restAddress, "Listening address of the REST HTTP server.", "")
  op("test-peers", c.testPeers, "Run dial test on gathered PeerExchange peers.", "")
  op("req-px-peers", c.reqPxPeers, "Number of peers to request on PeerExchange.", "")
  op("rest-port", c.restPort, "Listening port of the REST HTTP server.", "")
  op(
    "fixed-service-peer", c.fixedServicePeer, "Stick to the first service peer in use.",
    "",
  )
  op(
    "rest-allow-origin", c.restAllowOrigin,
    "Allowed CORS origins for the REST HTTP server.", "",
  )
  op("metrics-port", c.metricsPort, "Listening port of the Metrics HTTP server.", "")

func buildTesterOptionMetas(): seq[OptionMeta] =
  var def = LiteProtocolTesterConf()
  var metas = newSeqOfCap[OptionMeta](24)
  template collect(optName: string, field: untyped, optDesc, optAlias: string) =
    metas.add(initOptionMeta(optName, field, optDesc, alias = optAlias))

  forEachTesterOption(def, collect)
  return metas

const TesterMetas = buildTesterOptionMetas()

static:
  assertSchemaUnique(TesterMetas)

func formatTesterHelp(): string =
  let header =
    "Usage: liteprotocoltester [OPTIONS]\n\n" &
    "Precedence: CLI flags > LITEPROTOCOLTESTER_* env vars > defaults.\n" & "Flags:\n" &
    "  -h, --help                        Show this help message and exit.\n" &
    "  -v, --version                     Show version information and exit."
  let footer =
    "Environment variables use LITEPROTOCOLTESTER_<OPTION_UPPER_SNAKE> " &
    "(repeatable options accept JSON arrays or whitespace-separated values)."
  return formatSchemaHelp(header, footer, TesterMetas)

proc applyTesterOption(
    c: var LiteProtocolTesterConf, canonicalKey, source: string, val: ConfigVal
): Result[void, string] =
  template assignOpt(optName: string, field: untyped, optDesc, optAlias: string) =
    discard (optDesc, optAlias)
    if canonicalKey == optName:
      return assignField(field, source, val)

  forEachTesterOption(c, assignOpt)
  return err("Unknown option: --" & canonicalKey)

proc loadTesterConf*(
    cmdLine: openArray[string] = commandLineParams(), readEnv = true, version = ""
): Result[
    tuple[
      kind: TesterLoadKind,
      conf: LiteProtocolTesterConf,
      text: string,
      unknownEnv: seq[string],
    ],
    string,
] =
  let sets = buildFlagSets(TesterMetas)
  let rawCli =
    ?parseCliArgs(cmdLine, sets.knownFlags, sets.boolFlags, sets.repeatableFlags)
  case rawCli.kind
  of CliRawParseKind.ShowHelp:
    return ok(
      (
        TesterLoadKind.ShowHelp,
        LiteProtocolTesterConf(),
        formatTesterHelp(),
        newSeq[string](),
      )
    )
  of CliRawParseKind.ShowVersion:
    return ok(
      (TesterLoadKind.ShowVersion, LiteProtocolTesterConf(), version, newSeq[string]())
    )
  of CliRawParseKind.Parsed:
    discard

  let envRes =
    if readEnv:
      ?readEnvVars(TesterEnvvarPrefix, sets.knownFlags, sets.repeatableFlags)
    else:
      EnvReadResult()

  var merged = envRes.values
  for k, sv in rawCli.values.pairs():
    merged[k] = sv

  var conf = LiteProtocolTesterConf()
  for m in TesterMetas:
    if merged.hasKey(m.name):
      let sv = merged.getOrDefault(m.name)
      ?conf.applyTesterOption(m.name, sv.source, sv.val)
  return ok((TesterLoadKind.Loaded, conf, "", envRes.unknownEnv))

proc load*(
    T: type LiteProtocolTesterConf,
    version = "",
    cmdLine = commandLineParams(),
    readEnv = true,
): Result[T, string] =
  let loaded = ?loadTesterConf(cmdLine = cmdLine, readEnv = readEnv, version = version)
  case loaded.kind
  of TesterLoadKind.Loaded:
    return ok(loaded.conf)
  of TesterLoadKind.ShowHelp:
    return err("help requested")
  of TesterLoadKind.ShowVersion:
    return err("version requested")

proc getPubsubTopic*(conf: LiteProtocolTesterConf): PubsubTopic =
  return $RelayShard(clusterId: conf.clusterId, shardId: conf.shard)

proc getCodec*(conf: LiteProtocolTesterConf): string =
  return
    if conf.testFunc == TesterFunctionality.RECEIVER:
      WakuFilterSubscribeCodec
    else:
      if conf.lightpushVersion == LightpushVersion.LEGACY:
        WakuLegacyLightPushCodec
      else:
        WakuLightPushCodec

{.pop.}
