## The message archive a store node keeps.

{.push raises: [].}

import std/[sequtils, strutils], results
from logos_delivery/conf/conf_ontology import opt

const
  DefaultStoreRetentionPolicy* = "time:172800" ## 2 days.
  ValidRetentionPolicyTypes = ["time", "size"]

type ArchiveConf* = object
  messageDbUrl* {.opt("Database URL for the message store.").}: string =
    "sqlite://store.sqlite3"
  messageRetentionPolicy* {.
    opt(
      "Message store retention policy (time:<seconds> and/or size:<n>MB|GB, separated by ';')."
    )
  .}: string = DefaultStoreRetentionPolicy
  messageDbVacuum* {.opt("Run SQLite vacuum on startup.").}: bool
  messageDbMigration*: bool = true
  maxNumDbConnections* {.opt("Maximum number of database connections for store.").}: int =
    50

proc retentionPolicies*(self: ArchiveConf): Result[seq[string], string] =
  ## `messageRetentionPolicy` holds `;`-separated `<type>:<value>` entries. Empty: the default.
  let policies = self.messageRetentionPolicy
    .multiReplace((" ", ""), ("\t", ""))
    .split(";")
    .mapIt(it.strip())
    .filterIt(it.len > 0)
  if policies.len == 0:
    return ok(@[DefaultStoreRetentionPolicy])
  var seen: seq[string]
  for p in policies:
    let parts = p.split(":", 1)
    if parts.len != 2 or parts[1] == "":
      return err("invalid retention policy format, expected '<type>:<value>': " & p)
    let policyType = parts[0].toLowerAscii()
    if policyType notin ValidRetentionPolicyTypes:
      return err(
        "unknown retention policy type, valid types are time and size: " & policyType
      )
    if policyType in seen:
      return err("duplicated retention policy type: " & policyType)
    seen.add(policyType)
  return ok(policies)

{.pop.}
