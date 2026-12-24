{.push raises: [].}

import std/net
from logos_delivery/conf/conf_ontology import opt

type RestServerConf* = object
  allowOrigin* {.opt("Allowed CORS origins for the REST HTTP server.").}: seq[string]
  listenAddress* {.opt("Listening address of the REST HTTP server.", name = "address").}:
    IpAddress
  port* {.opt("Listening port of the REST HTTP server.").}: Port
  admin* {.opt("Enable REST HTTP Admin API.").}: bool
  relayCacheCapacity* {.opt("Capacity of the Relay REST API message cache.").}: uint32
  messagingCacheCapacity* {.
    opt("Capacity of the Messaging REST API received-messages cache.")
  .}: uint32 ## Received messages the messaging REST API keeps between polls.
