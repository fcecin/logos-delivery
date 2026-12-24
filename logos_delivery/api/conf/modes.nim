## Leaf module for the mode enum, default protocol flags, and anonymity level.
## Imports nothing from the upper config/api layers to avoid cycles.

{.push raises: [].}

import results

type LogosDeliveryMode* {.pure.} = enum
  ## Drives the kernel-internal protocol mountings. Only the library takes a
  ## mode; the node CLI sets each protocol flag instead.
  Edge # client-only node
  Core # full service node

type ModeProtocolFlags* = object
  ## The protocol flags a mode implies. An unset field means the mode has no
  ## value for that protocol.
  relay*: Opt[bool]
  filter*: Opt[bool]
  lightpush*: Opt[bool]
  store*: Opt[bool]
  discv5Discovery*: Opt[bool]
  peerExchange*: Opt[bool]

const DefaultKernelModeFlags* = ModeProtocolFlags(
  ## Fallback protocol flags applied after any explicit override and mode.
  relay: Opt.some(true),
  filter: Opt.some(true),
  lightpush: Opt.some(true),
  store: Opt.some(false),
  discv5Discovery: Opt.some(true),
  peerExchange: Opt.some(true),
)

func protocolFlags*(mode: LogosDeliveryMode): ModeProtocolFlags =
  ## The single source of what each mode means.
  case mode
  of LogosDeliveryMode.Core:
    return ModeProtocolFlags(
      relay: Opt.some(true),
      filter: Opt.some(true),
      lightpush: Opt.some(true),
      discv5Discovery: Opt.some(true),
      peerExchange: Opt.some(true),
    )
  of LogosDeliveryMode.Edge:
    return ModeProtocolFlags(
      peerExchange: Opt.some(true),
      relay: Opt.some(false),
      filter: Opt.some(false),
      lightpush: Opt.some(false),
      store: Opt.some(false),
    )

type AnonymityLevel* {.pure.} = enum
  None ## Never use Mix. Send over the plain path, relay then lightpush.
  Preferred
    ## Try Mix first. Take the plain path at once when Mix cannot attempt the
    ## send, or when the message does not fit in one Mix message. Take it after
    ## the Mix window when Mix gets no answer.
    ## After a plain path attempt that may have sent the message, never use Mix again.
  Required
    ## Use Mix only. Never use the plain path. When Mix cannot attempt the send,
    ## keep trying for a short grace (`MixUnusableGrace`), then fail.
    ## A message that does not fit in one Mix message fails at once.

const DefaultReliability* = false
  ## Whether a node with the Messaging API that sets no `reliability` confirms
  ## each send against a Store node.

const DefaultAnonymityLevel* = AnonymityLevel.None
  ## The level of a node with the Messaging API that sets none, on any preset
  ## and in both modes. A level above `None` needs a node that mounts Mix.

{.pop.}
