## Throwaway instrumentation & fault-injection hooks for v0.42.0-rc.0 repro lab.
## Lives ONLY on throwaway branch `exp/repro-rc0-store-idontwant`.

import std/[tables, sets, hashes, algorithm, random]
import chronos
import ./peerid
import ./utils/opt

type
  RelayCheckRecord* = object
    checkedAtUs*: int64
    sentTo*: HashSet[PeerId]

  RoleStats* = object
    msgsUnique*: int
    msgsDup*: int
    idwSent*: int
    idwRecv*: int
    idwSavedPreRelay*: int
    idwCancelledQueued*: int
    idwCancelledBytes*: int64
    idwLate*: int
    idwLateUs*: seq[int64]
    valDupSaved*: int
    relayForwarded*: int

var
  # --- Experiment 1: PR 4850 x PR 3572 forced saturation & deterministic barriers ---
  reproDisableOptimistic* {.threadvar.}: bool
  reproBarrierTarget* {.threadvar.}: Opt[PeerId]
  reproBarrierRejectsRemaining* {.threadvar.}: int
  reproBarrierReleaseCb* {.threadvar.}: proc() {.gcsafe, raises: [].}
  reproBarrierFiredCount* {.threadvar.}: int
  reproAdmittedCodecs* {.threadvar.}: seq[(PeerId, string)]
  reproOptimisticRejections* {.threadvar.}: int
  reproStreamOpenedCount* {.threadvar.}: Table[PeerId, int]
  reproStreamClosedCount* {.threadvar.}: Table[PeerId, int]
  reproOldJoinedEviction* {.threadvar.}: bool
  reproProtectMeshOnPrune* {.threadvar.}: bool
  reproIsPeerInMeshCb* {.threadvar.}:
    proc(nodePeerId: PeerId, remotePeerId: PeerId): bool {.gcsafe, raises: [].}
  reproEvictedTotal* {.threadvar.}: int
  reproEvictedMeshPeers* {.threadvar.}: int
  reproEvictedSkippedActiveStore* {.threadvar.}: int
  reproForceSkipNextEviction* {.threadvar.}: bool

  # --- Experiment 2: LAN physics, saturation/jitter, and IDONTWANT race profiler ---
  reproWireSimEnabled* {.threadvar.}: bool
  reproLanOneWayUs* {.threadvar.}: int
  reproLanJitterUs* {.threadvar.}: int
  reproLanBytesPerMs* {.threadvar.}: int
  reproWireDelaysApplied* {.threadvar.}: int
  reproWireDelaySumUs* {.threadvar.}: int64

  reproPreValidateJitterUs* {.threadvar.}: int
  reproPreValidateNodeExtraUs* {.threadvar.}: Table[PeerId, int]
  reproMidValidateDelayUs* {.threadvar.}: int
  reproPreValidateStallsApplied* {.threadvar.}: int
  reproMidValidateDelaysApplied* {.threadvar.}: int

  reproPerNodePeerOrder* {.threadvar.}: bool
  reproNodeOrderSalts* {.threadvar.}: Table[PeerId, uint64]
  reproOrderAppliedCount* {.threadvar.}: int
  reproFloodPacingUsPerPeer* {.threadvar.}: int

  reproProfilerEnabled* {.threadvar.}: bool
  reproNodeRole* {.threadvar.}: Table[PeerId, string]
  reproRoleStats* {.threadvar.}: Table[string, RoleStats]
  reproRelayChecks* {.threadvar.}: Table[(PeerId, seq[byte]), RelayCheckRecord]
  reproRng* {.threadvar.}: Rand
  reproRngReady {.threadvar.}: bool

proc nowUs*(): int64 {.gcsafe, raises: [].} =
  Moment.now().epochNanoseconds div 1000

proc roleOf*(pid: PeerId): string {.gcsafe, raises: [].} =
  reproNodeRole.getOrDefault(pid, "unknown")

proc resetExp1Hooks*() {.gcsafe.} =
  reproDisableOptimistic = false
  reproBarrierTarget = Opt.none(PeerId)
  reproBarrierRejectsRemaining = 0
  reproBarrierReleaseCb = nil
  reproBarrierFiredCount = 0
  reproAdmittedCodecs.setLen(0)
  reproOptimisticRejections = 0
  reproStreamOpenedCount.clear()
  reproStreamClosedCount.clear()
  reproOldJoinedEviction = false
  reproProtectMeshOnPrune = false
  reproIsPeerInMeshCb = nil
  reproEvictedTotal = 0
  reproEvictedMeshPeers = 0
  reproEvictedSkippedActiveStore = 0
  reproForceSkipNextEviction = false

proc resetExp2Stats*() {.gcsafe.} =
  reproWireDelaysApplied = 0
  reproWireDelaySumUs = 0
  reproPreValidateStallsApplied = 0
  reproMidValidateDelaysApplied = 0
  reproOrderAppliedCount = 0
  reproRoleStats.clear()
  reproRelayChecks.clear()

proc nextRandInt*(maxInclusive: int): int {.gcsafe, raises: [].} =
  if maxInclusive <= 0:
    return 0
  if not reproRngReady:
    reproRng = initRand(0x42C0FFEE'i64)
    reproRngReady = true
  reproRng.rand(maxInclusive)

proc peerSortKey*(selfPeer, targetPeer: PeerId): uint64 {.gcsafe, raises: [].} =
  ## Deterministic global key when `reproPerNodePeerOrder == false` (v2.5.1),
  ## per-node salted hash when `reproPerNodePeerOrder == true` (v2.5.2 PR 3587).
  var h: uint64 = 14695981039346656037'u64
  if reproPerNodePeerOrder:
    let salt = reproNodeOrderSalts.getOrDefault(selfPeer, 0x9e3779b97f4a7c15'u64)
    h = h xor salt
    h *= 1099511628211'u64
  for b in targetPeer.data:
    h = h xor uint64(b)
    h *= 1099511628211'u64
  h

proc recordMsgRecv*(selfPeer: PeerId, isDup: bool) {.gcsafe, raises: [].} =
  if not reproProfilerEnabled:
    return
  let role = roleOf(selfPeer)
  var st = reproRoleStats.mgetOrPut(role, RoleStats())
  if isDup:
    inc st.msgsDup
  else:
    inc st.msgsUnique
  reproRoleStats[role] = st

proc recordIdwSent*(selfPeer: PeerId, count: int) {.gcsafe, raises: [].} =
  if not reproProfilerEnabled or count <= 0:
    return
  let role = roleOf(selfPeer)
  var st = reproRoleStats.mgetOrPut(role, RoleStats())
  st.idwSent += count
  reproRoleStats[role] = st

proc recordIdwSavedPreRelay*(selfPeer: PeerId) {.gcsafe, raises: [].} =
  if not reproProfilerEnabled:
    return
  let role = roleOf(selfPeer)
  var st = reproRoleStats.mgetOrPut(role, RoleStats())
  inc st.idwSavedPreRelay
  reproRoleStats[role] = st

proc recordValidationDupSaved*(selfPeer: PeerId, count: int) {.gcsafe, raises: [].} =
  if not reproProfilerEnabled or count <= 0:
    return
  let role = roleOf(selfPeer)
  var st = reproRoleStats.mgetOrPut(role, RoleStats())
  st.valDupSaved += count
  reproRoleStats[role] = st

proc recordRelayCheck*(
    selfPeer: PeerId, msgId: seq[byte], sentTo: HashSet[PeerId]
) {.gcsafe, raises: [].} =
  if not reproProfilerEnabled:
    return
  let role = roleOf(selfPeer)
  var st = reproRoleStats.mgetOrPut(role, RoleStats())
  st.relayForwarded += sentTo.len
  reproRoleStats[role] = st
  reproRelayChecks[(selfPeer, msgId)] =
    RelayCheckRecord(checkedAtUs: nowUs(), sentTo: sentTo)

proc recordIdwRecv*(
    selfPeer: PeerId, fromPeer: PeerId, msgId: seq[byte], cancelledBytes: int
) {.gcsafe, raises: [].} =
  if not reproProfilerEnabled:
    return
  let role = roleOf(selfPeer)
  var st = reproRoleStats.mgetOrPut(role, RoleStats())
  inc st.idwRecv
  if cancelledBytes > 0:
    inc st.idwCancelledQueued
    st.idwCancelledBytes += cancelledBytes.int64
  else:
    reproRelayChecks.withValue((selfPeer, msgId), rec):
      if fromPeer in rec[].sentTo:
        inc st.idwLate
        st.idwLateUs.add(nowUs() - rec[].checkedAtUs)
  reproRoleStats[role] = st

proc percentileUs*(samples: seq[int64], p: float): int64 =
  if samples.len == 0:
    return 0
  var s = samples
  s.sort()
  let idx = min(s.high, max(0, int(float(s.len - 1) * p)))
  s[idx]
