## Maps values to the fixed set of Prometheus label values they may take, so
## that no metric grows one time series per value a peer or a caller picks.

{.push raises: [].}

import std/[sets, strutils], results
import ./codecs, ./topics/pubsub_topic, ./topics/shard_ids

const OtherLabel* = "other" ## Label value of anything outside the known set.

const KnownAgents = [
  "nwaku", "logos-delivery", "go-waku", "js-waku", "nim-libp2p", "go-libp2p",
  "rust-libp2p", "js-libp2p",
]

func agentLabel*(agent: string): string =
  ## Remote peers choose their agent string freely.
  let lowered = agent.toLowerAscii()
  for known in KnownAgents:
    if known in lowered:
      return known
  return OtherLabel

func codecLabel*(codec: string): string =
  if codec in WakuCodecs:
    return codec
  return OtherLabel

func enumLabel*[E: enum](value: E): string =
  ## A decoded enum can hold a value outside its declared ones.
  for known in E:
    if value == known:
      return $known
  return OtherLabel

const KnownDialSources = ["api", "static", "store", "dynamic bootstrap"]

func dialSourceLabel*(source: string): string =
  if source in KnownDialSources:
    return source
  return OtherLabel

func clusterLabel*(ours, cluster: uint16): string =
  ## Peers pick their cluster id: only ours gets its own label.
  if cluster == ours:
    return $cluster
  return OtherLabel

type TopicLabels* = object
  ## The pubsub topics of the shards a node is configured with, fixed at
  ## startup. Empty until set, which maps every topic to `OtherLabel`.
  clusterId: uint16
  topicPrefix: string ## The text `/waku/2/rs/<clusterId>/`.
  rangeShards: ShardIds ## The auto-sharding shards, when they are `[0..n-1]`.
  shards: HashSet[uint16] ## The other configured shards.

func init*(
    T: type TopicLabels,
    clusterId: uint16,
    shards: openArray[uint16],
    autoShards = ShardIds(),
): T =
  var labels = TopicLabels(
    clusterId: clusterId,
    topicPrefix: "/waku/2/rs/" & $clusterId & "/",
    shards: shards.toHashSet(),
  )
  if autoShards.isRange():
    labels.rangeShards = autoShards
  else:
    for shard in autoShards:
      labels.shards.incl(shard)
  return labels

func hasShard(labels: TopicLabels, shard: uint16): bool =
  return shard in labels.rangeShards or shard in labels.shards

func knownShard(labels: TopicLabels, topic: PubsubTopic): Opt[uint16] =
  ## The shard id of a configured topic. Only the text that `$RelayShard` gives
  ## counts, so a peer cannot add a label value with a text like `/waku/2/rs/1/05`.
  if labels.topicPrefix.len == 0 or not topic.startsWith(labels.topicPrefix):
    return Opt.none(uint16)
  let start = labels.topicPrefix.len
  let digits = topic.len - start
  if digits < 1 or digits > 5 or (digits > 1 and topic[start] == '0'):
    return Opt.none(uint16)
  var shard = 0
  for c in topic.toOpenArray(start, topic.high):
    if c notin {'0' .. '9'}:
      return Opt.none(uint16)
    shard = shard * 10 + (ord(c) - ord('0'))
  if shard > int(uint16.high) or not labels.hasShard(uint16(shard)):
    return Opt.none(uint16)
  return Opt.some(uint16(shard))

func topicLabel*(labels: TopicLabels, topic: PubsubTopic): string =
  if labels.knownShard(topic).isSome():
    return topic
  return OtherLabel

func shardLabel*(labels: TopicLabels, topic: PubsubTopic): string =
  ## The shard id of a configured topic.
  let shard = labels.knownShard(topic).valueOr:
    return OtherLabel
  return $shard

func shardIdLabel*(labels: TopicLabels, shard: uint16): string =
  if labels.hasShard(shard):
    return $shard
  return OtherLabel

{.pop.}
