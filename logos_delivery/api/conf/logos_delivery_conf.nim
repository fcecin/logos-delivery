## Top-level configuration for `LogosDelivery` (kernel plus optional Messaging API).

{.push raises: [].}

import results
import logos_delivery/conf/[kernel_conf, messaging_conf], logos_delivery/api/conf/modes

export kernel_conf, messaging_conf, modes

type LogosDeliveryConf* = object
  kernelConf*: KernelConf
  messagingConf*: Opt[MessagingConf] ## Unset: run the kernel alone.

{.pop.}
