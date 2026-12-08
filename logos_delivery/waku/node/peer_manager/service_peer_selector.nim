{.push raises: [].}

import
  std/[algorithm, sequtils, sets, tables], chronicles, chronos, results, libp2p/peerid
import ../../waku_core, ./peer_manager

logScope:
  topics = "waku node service_peer_selector"

const
  FailedPeerTtl* = chronos.minutes(5)
    ## How long a failure record keeps a peer demoted while it stays in the peer
    ## store. Matches `WakuStoreClient.FailedPeerRankLastPeriod` so a transiently
    ## failed connected peer is not starved permanently while another stays healthy.
  MaxUnprunedFailures = 64
    ## Bounds `failedAt` growth when callers target explicit peers without calling
    ## `selectPeer`.

type
  FallbackTier {.pure.} = enum
    ## Which fallback group comes first when no unfailed connected peer is
    ## available. Flips on each failure or fallback attempt so neither group
    ## starves the other.
    FailedConnected
    NotConnected

  AttemptOutcome* {.pure.} = enum
    Succeeded ## Peer served the request; clears any prior failure record.
    Neutral
      ## Outcome neither proves full recovery nor indicates a peer fault (e.g.
      ## 4xx client error); clears only a fresh pre-dial marker written for this
      ## attempt.
    Failed
      ## Peer, transport, or availability fault; records failure and advances the
      ## fallback turn.

  AttemptMark* = object
    peerId: PeerId
    freshDialAt: Opt[Moment]

  FailedCandidate = tuple[peer: RemotePeerInfo, at: Moment]

  ServicePeerSelector* = object
    ## Ranks service peers for a protocol so requests prefer connected peers with
    ## no recent failure and rotate away from peers that fail or stall on dial.
    peerManager: PeerManager
    codec: string
    failedPeerTtl*: Duration = FailedPeerTtl ## Mutable for tests; see `FailedPeerTtl`.
    failedAt: Table[PeerId, Moment]
      ## Time of the last failed request, the start of an in-flight dial to a
      ## not-connected peer, or a fallback probe to an already-failed connected
      ## peer (retained if cancelled mid-attempt). Cleared on success or after
      ## `failedPeerTtl`.
    nextFallback: FallbackTier = FallbackTier.FailedConnected

func init*(
    T: type ServicePeerSelector,
    peerManager: PeerManager,
    codec: string,
    failedPeerTtl: Duration = FailedPeerTtl,
): T =
  return ServicePeerSelector(
    peerManager: peerManager, codec: codec, failedPeerTtl: failedPeerTtl
  )

func cmpByFailedAt(a, b: FailedCandidate): int =
  return cmp(a.at, b.at)

proc isKnownPeer(self: ServicePeerSelector, peerId: PeerId): bool =
  ## Matches `PeerManager.candidatePeers`: when `exclusivePeers` is configured
  ## for `codec`, only those peers are candidates; otherwise consult `peerStore`.
  self.peerManager.exclusivePeers.withValue(self.codec, exclusive):
    return exclusive[].anyIt(it.peerId == peerId)
  return self.peerManager.switch.peerStore.hasPeer(peerId, self.codec)

proc deleteStaleFailures(self: var ServicePeerSelector) =
  ## Deletes failure records that expired (`failedPeerTtl`) or belong to peers
  ## no longer known as service peers for `codec` on this node.
  if self.failedAt.len == 0:
    return
  let now = Moment.now()
  var stale: seq[PeerId]
  for peerId, at in self.failedAt.pairs:
    if now - at >= self.failedPeerTtl or not self.isKnownPeer(peerId):
      stale.add(peerId)
  for peerId in stale:
    self.failedAt.del(peerId)
    trace "Pruned stale failure record for service peer",
      peerId = shortLog(peerId), codec = self.codec

proc recordAttemptStart*(self: var ServicePeerSelector, peerId: PeerId): AttemptMark =
  ## Marks `peerId` before a request when concurrent callers should spread away
  ## from it:
  ## - Not-connected peers (a dial can take up to `DefaultDialTimeout`), storing
  ##   a fresh timestamp token if no active failure record existed.
  ## - Already-failed connected peers getting a fallback probe (a silent peer
  ##   can stall for the full RPC timeout), advancing the fallback turn without
  ##   touching healthy connected peers.
  let now = Moment.now()
  var hasActiveFailure = false
  if self.failedAt.hasKey(peerId):
    if now - self.failedAt.getOrDefault(peerId) < self.failedPeerTtl:
      hasActiveFailure = true
    else:
      self.failedAt.del(peerId)
  if self.failedAt.len > MaxUnprunedFailures:
    self.deleteStaleFailures()

  if not self.peerManager.switch.isConnected(peerId):
    self.failedAt[peerId] = now
    self.nextFallback = FallbackTier.FailedConnected
    trace "Recorded dial start for not-connected service peer",
      peerId = shortLog(peerId), codec = self.codec
    let freshDialAt =
      if not hasActiveFailure:
        Opt.some(now)
      else:
        Opt.none(Moment)
    return AttemptMark(peerId: peerId, freshDialAt: freshDialAt)
  if hasActiveFailure:
    self.failedAt[peerId] = now
    self.nextFallback = FallbackTier.NotConnected
    trace "Recorded fallback attempt for failed connected service peer",
      peerId = shortLog(peerId), codec = self.codec
  return AttemptMark(peerId: peerId, freshDialAt: Opt.none(Moment))

proc recordSuccess*(self: var ServicePeerSelector, peerId: PeerId) =
  ## Clears any failure record for `peerId`. Leaves fallback turn-taking
  ## unchanged so healthy requests do not starve fallback retries on other peers
  ## or shards.
  if peerId in self.failedAt:
    self.failedAt.del(peerId)
    trace "Cleared failure record for service peer",
      peerId = shortLog(peerId), codec = self.codec

proc recordFailure*(self: var ServicePeerSelector, peerId: PeerId) =
  ## Records a failure for `peerId` and flips the next fallback tier based on
  ## whether `peerId` is currently connected.
  if self.failedAt.len > MaxUnprunedFailures:
    self.deleteStaleFailures()
  let connected = self.peerManager.switch.isConnected(peerId)
  self.failedAt[peerId] = Moment.now()
  self.nextFallback =
    if connected: FallbackTier.NotConnected else: FallbackTier.FailedConnected
  trace "Recorded failure for service peer",
    peerId = shortLog(peerId), codec = self.codec, connected = connected

proc recordAttemptOutcome*(
    self: var ServicePeerSelector, mark: AttemptMark, outcome: AttemptOutcome
) =
  ## Applies the outcome of an attempt started with `recordAttemptStart`.
  case outcome
  of AttemptOutcome.Succeeded:
    self.recordSuccess(mark.peerId)
  of AttemptOutcome.Neutral:
    if mark.freshDialAt.isSome() and self.failedAt.hasKey(mark.peerId) and
        self.failedAt.getOrDefault(mark.peerId) == mark.freshDialAt.get():
      self.failedAt.del(mark.peerId)
      trace "Cleared pre-dial marker after neutral outcome",
        peerId = shortLog(mark.peerId), codec = self.codec
  of AttemptOutcome.Failed:
    self.recordFailure(mark.peerId)

func appendOldestFirst(
    dest: var seq[RemotePeerInfo], candidates: var seq[FailedCandidate]
) =
  if candidates.len > 1:
    candidates.sort(cmpByFailedAt)
  for item in candidates:
    dest.add(item.peer)

proc rankPeers(
    self: ServicePeerSelector,
    peers: openArray[RemotePeerInfo],
    prefer: HashSet[PeerId] = default(HashSet[PeerId]),
): seq[RemotePeerInfo] =
  ## Orders `peers` in the sequence requests should try them:
  ## 1. Connected peers with no failure record (peers in `prefer` first,
  ##    preserving shuffle order within each subgroup).
  ## 2. Failed connected peers (oldest failure first) and not-connected peers
  ##    (unfailed first preserving shuffle order, then oldest failure first),
  ##    placing `nextFallback` first.
  var connectedPreferred, connected, notConnected: seq[RemotePeerInfo]
  var connectedFailed, notConnectedFailed: seq[FailedCandidate]
  for peer in peers:
    if not self.peerManager.switch.isConnected(peer.peerId):
      self.failedAt.withValue(peer.peerId, failedAt):
        notConnectedFailed.add((peer, failedAt))
      do:
        notConnected.add(peer)
    else:
      self.failedAt.withValue(peer.peerId, failedAt):
        connectedFailed.add((peer, failedAt))
      do:
        if prefer.len > 0 and peer.peerId in prefer:
          connectedPreferred.add(peer)
        else:
          connected.add(peer)

  var ranked = newSeqOfCap[RemotePeerInfo](peers.len)
  ranked.add(connectedPreferred)
  ranked.add(connected)
  case self.nextFallback
  of FallbackTier.FailedConnected:
    ranked.appendOldestFirst(connectedFailed)
    ranked.add(notConnected)
    ranked.appendOldestFirst(notConnectedFailed)
  of FallbackTier.NotConnected:
    ranked.add(notConnected)
    ranked.appendOldestFirst(notConnectedFailed)
    ranked.appendOldestFirst(connectedFailed)
  return ranked

proc hasPeer*(
    self: ServicePeerSelector,
    shard: Opt[PubsubTopic] = Opt.none(PubsubTopic),
    exclude: HashSet[PeerId] = default(HashSet[PeerId]),
): bool =
  ## True when at least one unexcluded service peer (slot or candidate) exists
  ## for `shard`.
  let slotted = self.peerManager.slotPeer(self.codec)
  if slotted.isSome() and slotted.get().peerId notin exclude:
    return true
  let candidates = self.peerManager.selectPeers(self.codec, shard)
  if exclude.len == 0:
    return candidates.len > 0
  return candidates.anyIt(it.peerId notin exclude)

proc selectPeers*(
    self: var ServicePeerSelector,
    shard: Opt[PubsubTopic] = Opt.none(PubsubTopic),
    exclude: HashSet[PeerId] = default(HashSet[PeerId]),
    prefer: HashSet[PeerId] = default(HashSet[PeerId]),
): seq[RemotePeerInfo] =
  ## Returns unexcluded service peers for `shard`, ordered with unfailed
  ## connected peers first (prioritizing `prefer` among them), then alternating
  ## between failed connected peers (oldest failure first) and not-connected
  ## peers (unfailed first, then oldest failure first). Does not prepend the
  ## service slot peer.
  self.deleteStaleFailures()
  var candidates = self.peerManager.selectPeers(self.codec, shard)
  if exclude.len > 0:
    candidates.keepItIf(it.peerId notin exclude)
  let ranked = self.rankPeers(candidates, prefer)
  if ranked.len == 0:
    trace "No service peers available", codec = self.codec, shard = shard
  else:
    trace "Selected ranked service peers",
      codec = self.codec, shard = shard, count = ranked.len
  return ranked

proc selectPeer*(
    self: var ServicePeerSelector,
    shard: Opt[PubsubTopic] = Opt.none(PubsubTopic),
    exclude: HashSet[PeerId] = default(HashSet[PeerId]),
): Opt[RemotePeerInfo] =
  ## Returns the service slot peer when set and not in `exclude`, otherwise the
  ## highest-ranked peer from `selectPeers(shard, exclude)`.
  let slotted = self.peerManager.slotPeer(self.codec)
  if slotted.isSome() and slotted.get().peerId notin exclude:
    trace "Selected slotted service peer",
      peerId = shortLog(slotted.get().peerId), codec = self.codec
    return slotted
  let ranked = self.selectPeers(shard, exclude)
  if ranked.len > 0:
    trace "Selected ranked service peer",
      peerId = shortLog(ranked[0].peerId),
      codec = self.codec,
      connected = self.peerManager.switch.isConnected(ranked[0].peerId)
    return Opt.some(ranked[0])
  trace "No service peer available", codec = self.codec, shard = shard
  return Opt.none(RemotePeerInfo)
