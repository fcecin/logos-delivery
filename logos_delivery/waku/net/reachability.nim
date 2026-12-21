{.push raises: [].}

## ForceReachability holds the testing override for AutoNAT reachability.

import std/strutils
import results

type ForceReachability* {.pure.} = enum
  Public = "public"
  Private = "private"

func parseForceReachability*(value: string): Result[ForceReachability, string] =
  ## Parses a case-insensitive reachability override (`public` or `private`).
  let normalized = value.strip()
  for candidate in ForceReachability:
    if cmpIgnoreCase($candidate, normalized) == 0:
      return ok(candidate)
  err(
    "invalid force-reachability value: '" & value & "' (expected 'public' or 'private')"
  )

proc parseCmdArg*(T: type ForceReachability, s: string): T {.raises: [ValueError].} =
  parseForceReachability(s).valueOr:
    raise newException(ValueError, error)

proc completeCmdArg*(T: type ForceReachability, val: string): seq[string] =
  var matches: seq[string]
  for candidate in ForceReachability:
    let text = $candidate
    if val.len == 0 or text.startsWith(val.toLowerAscii()):
      matches.add(text)
  matches
