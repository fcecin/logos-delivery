## This node's log level, format and destination.

{.push raises: [].}

import logos_delivery/waku/common/logging
from logos_delivery/conf/conf_ontology import opt

export logging

type LogConf* = object
  level* {.
    opt("Sets the log level: TRACE, DEBUG, INFO, NOTICE, WARN, ERROR or FATAL.")
  .}: LogLevel = LogLevel.INFO
  format* {.opt("Specifies log format: TEXT or JSON.").}: LogFormat = LogFormat.TEXT
  output* {.
    opt("Where logs are written: stdout, stderr or a file path (empty keeps current).")
  .}: string ## Empty: the process-wide destination.

{.pop.}
