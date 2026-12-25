import std/[json, strutils]
import logos_delivery/waku/factory/waku_state_info, library/conf/json_conf

proc logosdelivery_get_available_node_info_ids(
    self: LogosDelivery
): Future[Result[string, string]] {.ffi.} =
  ## Returns, as a JSON array of strings, all available node info item ids that
  ## can be queried with `get_node_info`.
  var ids = newJArray()
  for id in self.waku.stateInfo.getAllPossibleInfoItemIds():
    ids.add(%($id))

  return ok($ids)

proc logosdelivery_get_node_info(
    self: LogosDelivery, nodeInfoId: string
): Future[Result[string, string]] {.ffi.} =
  ## Returns the content of the node info item with the given id if it exists.
  ## The content is a plain string, not JSON: a peer id, an ENR URI, a
  ## comma-separated multiaddress list or the Prometheus metrics text.
  let infoItemIdEnum =
    try:
      parseEnum[NodeInfoId](nodeInfoId)
    except ValueError:
      return err("Invalid node info id: " & nodeInfoId)

  return ok(self.waku.stateInfo.getNodeInfoItem(infoItemIdEnum))

func publicTypeName(typeName: string): string =
  ## Strips internal `Secret[...]` wrapper from public config metadata.
  var cur = typeName
  while true:
    var idx = cur.find("Secret[")
    while idx > 0 and cur[idx - 1] in IdentChars:
      idx = cur.find("Secret[", idx + 7)
    if idx < 0:
      return cur
    var depth = 0
    var closeIdx = -1
    for i in idx + 6 ..< cur.len:
      if cur[i] == '[':
        depth.inc()
      elif cur[i] == ']':
        depth.dec()
        if depth == 0:
          closeIdx = i
          break
    if closeIdx < 0:
      return cur
    cur = cur[0 ..< idx] & cur[idx + 7 ..< closeIdx] & cur[closeIdx + 1 .. ^1]

proc logosdelivery_get_available_configs(
    self: LogosDelivery
): Future[Result[string, string]] {.ffi.} =
  ## Returns information about the accepted `create_node` JSON config items.
  var configOptionDetails = newJArray()

  for opt in availableConfigOptions():
    if opt.hidden:
      continue
    configOptionDetails.add(
      %*{
        opt.name: publicTypeName(opt.typeName) & "(" & opt.defaultValue & ")",
        "desc": opt.desc,
      }
    )

  var jsonNode = newJObject()
  jsonNode["configOptions"] = configOptionDetails
  return ok(pretty(jsonNode))
