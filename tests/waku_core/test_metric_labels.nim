{.used.}

import std/sequtils, testutils/unittests
import logos_delivery/waku/waku_core/[codecs, metric_labels, topics/shard_ids]

suite "Waku Core - Metric labels":
  test "topics outside the configured shards are labelled other":
    let labels = TopicLabels.init(1, [0'u16, 5])

    check:
      labels.topicLabel("/waku/2/rs/1/5") == "/waku/2/rs/1/5"
      labels.topicLabel("/waku/2/rs/1/6") == OtherLabel
      labels.topicLabel("/waku/2/rs/2/5") == OtherLabel
      labels.topicLabel("any text a peer sends") == OtherLabel
      labels.shardLabel("/waku/2/rs/1/5") == "5"
      labels.shardLabel("/waku/2/rs/9/5") == OtherLabel
      TopicLabels().topicLabel("/waku/2/rs/1/5") == OtherLabel
      labels.shardIdLabel(5) == "5"
      labels.shardIdLabel(6) == OtherLabel

  test "all the auto-sharding shard ids get labels":
    let labels = TopicLabels.init(1, [], ShardIds.init(MaxShardIdCount))

    check:
      labels.topicLabel("/waku/2/rs/1/0") == "/waku/2/rs/1/0"
      labels.topicLabel("/waku/2/rs/1/65535") == "/waku/2/rs/1/65535"
      labels.topicLabel("/waku/2/rs/1/65536") == OtherLabel
      labels.topicLabel("/waku/2/rs/1/123456") == OtherLabel
      labels.topicLabel("/waku/2/rs/2/0") == OtherLabel
      labels.shardLabel("/waku/2/rs/1/12345") == "12345"
      labels.shardIdLabel(65535) == "65535"

  test "a range of auto-sharding shards and other shards get labels":
    let labels = TopicLabels.init(1, [70'u16], ShardIds.init(8'u32))

    check:
      labels.topicLabel("/waku/2/rs/1/7") == "/waku/2/rs/1/7"
      labels.topicLabel("/waku/2/rs/1/70") == "/waku/2/rs/1/70"
      labels.topicLabel("/waku/2/rs/1/8") == OtherLabel
      labels.shardIdLabel(7) == "7"
      labels.shardIdLabel(70) == "70"
      labels.shardIdLabel(8) == OtherLabel

  test "a list of auto-sharding shards gets labels":
    let labels = TopicLabels.init(16, [], ShardIds.init(@[32'u16, 64]))

    check:
      labels.topicLabel("/waku/2/rs/16/32") == "/waku/2/rs/16/32"
      labels.topicLabel("/waku/2/rs/16/64") == "/waku/2/rs/16/64"
      labels.topicLabel("/waku/2/rs/16/0") == OtherLabel
      labels.shardIdLabel(64) == "64"
      labels.shardIdLabel(1) == OtherLabel

  test "a shard topic with leading zeros gets no label":
    let labels = TopicLabels.init(1, [5'u16], ShardIds.init(8'u32))

    check:
      labels.topicLabel("/waku/2/rs/1/05") == OtherLabel
      labels.topicLabel("/waku/2/rs/01/5") == OtherLabel
      labels.shardLabel("/waku/2/rs/1/03") == OtherLabel
      labels.topicLabel("/waku/2/rs/1/0") == "/waku/2/rs/1/0"
      labels.topicLabel("/waku/2/rs/1/7") == "/waku/2/rs/1/7"

  test "a truncated shard topic gets no label":
    let
      labels = TopicLabels.init(1, [42'u16])
      topic = "/waku/2/rs/1/42"

    check:
      toSeq(0 ..< topic.len).allIt(labels.topicLabel(topic[0 ..< it]) == OtherLabel)
      toSeq(0 ..< topic.len).allIt(labels.shardLabel(topic[0 ..< it]) == OtherLabel)
      labels.topicLabel("/waku/2/rs/1/4x") == OtherLabel
      labels.topicLabel("/waku/2/rs/1/42/") == OtherLabel
      labels.topicLabel(topic) == topic

  test "agents and codecs map to a known set":
    check:
      agentLabel("nwaku/v0.36.0-abc") == "nwaku"
      agentLabel("my-own-client/1.0") == OtherLabel
      codecLabel(WakuStoreCodec) == WakuStoreCodec
      codecLabel("/vac/waku/made-up/1.0.0") == OtherLabel

  test "enums, dial sources and clusters map to a known set":
    type Color = enum
      Red
      Green

    check:
      enumLabel(Green) == "Green"
      enumLabel(cast[Color](7)) == OtherLabel
      dialSourceLabel("static") == "static"
      dialSourceLabel("anything else") == OtherLabel
      clusterLabel(1, 1) == "1"
      clusterLabel(1, 42) == OtherLabel
