import std/[json, strutils]
import results

func isStrictDecimalInt(s: string): bool =
  if s.len == 0:
    return false
  let start = if s[0] == '-': 1 else: 0
  if start == s.len:
    return false
  for i in start ..< s.len:
    if s[i] notin {'0' .. '9'}:
      return false
  return true

func getProtoInt64*(node: JsonNode, key: string): Result[Opt[int64], string] =
  try:
    if not node.hasKey(key) or node[key].kind == JNull:
      return ok(Opt.none(int64))

    case node[key].kind
    of JString:
      let raw = node[key].getStr()
      if not isStrictDecimalInt(raw):
        return err("Invalid int64 value in `" & key & "`")
      return ok(Opt.some(parseBiggestInt(raw)))
    of JInt:
      return ok(Opt.some(node[key].getBiggestInt()))
    else:
      return err("Invalid int64 value in `" & key & "`")
  except CatchableError:
    return err("Invalid int64 value in `" & key & "`")
