## Counts log lines in a test.

import std/strutils
import chronicles

type LogCounter* = ref object
  count*: int
  restore: proc() {.gcsafe, raises: [].}

func atInfo*(count: int): int =
  ## The `INFO` or `NOTICE` lines that a test expects.
  ## A build with a higher `chronicles_log_level` has none of these lines.
  return if enabledLogLevel <= LogLevel.INFO: count else: 0

proc countLogs*(text: string): LogCounter =
  ## Counts the lines that contain `text`, until `stop`.
  ## `Waku.new` sets a new log writer, so make the nodes first.
  let counter = LogCounter()
  let writer = defaultChroniclesStream.outputs[0].writer
  defaultChroniclesStream.outputs[0].writer = proc(
      level: LogLevel, message: LogOutputStr
  ) {.gcsafe, raises: [].} =
    if text in message:
      counter.count.inc()
    writer(level, message)
  counter.restore = proc() {.gcsafe, raises: [].} =
    defaultChroniclesStream.outputs[0].writer = writer
  return counter

proc stop*(counter: LogCounter) =
  counter.restore()
