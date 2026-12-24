## The Messaging API's own options. What the kernel can serve is read from the
## kernel, not configured here.

{.push raises: [].}

import
  logos_delivery/api/conf/modes,
  logos_delivery/messaging/rate_limit_manager/rate_limit_config
from logos_delivery/conf/conf_ontology import opt, optGroup

export modes, rate_limit_config

type MessagingConf* = object
  reliability* {.
    opt(
      "Confirm each send against a Store node: true|false.",
      alias = "reliabilityEnabled",
    )
  .}: bool = DefaultReliability ## Store-based send reliability.
  anonymityLevel* {.opt("Sender anonymity level: None, Preferred or Required.").}:
    AnonymityLevel = DefaultAnonymityLevel
  rateLimit* {.optGroup("rate-limit").}: RateLimitConfig = DefaultRateLimitConfig
  backfill* {.
    opt(
      "Enable store catch-up of missed messages after start.", name = "backfill-enabled"
    )
  .}: bool = true ## Store catch-up of missed messages after a start.
  backfillRequestTimeoutSec* {.
    opt(
      "Timeout in seconds for each backfill store request.",
      name = "backfill-request-timeout-seconds",
    )
  .}: int64 = 10

{.pop.}
