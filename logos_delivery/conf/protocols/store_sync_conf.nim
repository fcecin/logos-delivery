## Store sync: how often this node reconciles its store with its peers.

{.push raises: [].}

from logos_delivery/conf/conf_ontology import opt

type StoreSyncConf* = object
  rangeSec* {.opt("Time range in seconds covered by each store sync.", name = "range").}:
    uint32 = 3600
  intervalSec* {.
    opt("Interval in seconds between store sync rounds.", name = "interval")
  .}: uint32 = 300
  relayJitterSec* {.
    opt(
      "Max message propagation jitter in seconds for store sync.", name = "relay-jitter"
    )
  .}: uint32 = 20

{.pop.}
