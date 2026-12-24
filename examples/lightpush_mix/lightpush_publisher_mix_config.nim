{.push raises: [].}

import logos_delivery/conf/[conf_ontology, value_parsers], logos_delivery/waku/waku_mix

configType LightPushMixConf:
  opt destPeerAddr,
    string, "Destination peer address with peerId.", name = "dp-addr", required = true
  opt pxAddr,
    string, "Peer exchange address with peerId.", name = "px-addr", required = true
  opt port, int, "Port to listen on.", default = 50000
  opt numMsgs, int, "Number of messages to send.", default = 1
  opt msgIntervalMilliseconds,
    int, "Interval between messages in ms.", name = "msg-interval", default = 1000
  opt minMixPoolSize, int, "Mix nodes required before publishing.", default = 3
  opt mixDisabled, bool, "Do not use mix for publishing.", name = "without-mix"
  opt mixnodes,
    seq[MixNodePubInfo],
    "Mix node to seed pool (multiaddr:mixPubKey).",
    name = "mixnode"
  opt mixAllowAllAddresses,
    bool, "Allow mix hops at private, loopback, or circuit addresses."

static:
  assertSchemaUnique(schemaMetas(LightPushMixConf()))

proc loadLightPushMixConf*(
    args: openArray[string], readEnv = true
): Result[CliLoadOutput[LightPushMixConf], string] =
  loadCliSchema(
    LightPushMixConf(),
    "lightpush_publisher_mix",
    "",
    ["lightpush_publisher_mix"],
    args,
    readEnv = readEnv,
  )

proc loadLightPushMixOrQuit(): LightPushMixConf =
  loadCliOrQuit(LightPushMixConf(), "lightpush_publisher_mix")

proc load*(T: type LightPushMixConf): T =
  loadLightPushMixOrQuit()

{.pop.}
