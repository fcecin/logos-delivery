## The shards and content topics this node subscribes to.

{.push raises: [].}

from logos_delivery/conf/conf_ontology import opt

type SubscriptionsConf* = object
  shards* {.opt("Shard indices to subscribe to.", name = "shard", alias = "shards").}:
    seq[uint16] ## Empty: every shard with auto-sharding, no shard with static sharding.
  contentTopics* {.
    opt(
      "Default content topics to subscribe to.",
      name = "content-topic",
      alias = "contentTopics",
    )
  .}: seq[string]

{.pop.}
