import brokers/event_broker

export event_broker

type NodeErrorKind* {.pure.} = enum
  ## More peers share one IP than the IP colocation limit allows.
  ## IPv4 peers are grouped by address, and IPv6 peers by `/56` network.
  ## The oldest of them are disconnected, except the peers busy with a Store request.
  ## The relays that hold a reservation of this node are closed last.
  IpColocationLimitExceeded

# Errors the node reports to the application. A new error is a new
# `NodeErrorKind`, so apps listen to one event for all of them.
EventBroker:
  type EventNodeError* = object
    kind*: NodeErrorKind
    message*: string
    details*: seq[(string, string)]
