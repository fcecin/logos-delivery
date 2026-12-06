import results
import libp2p/[peerid, peerstore]
import libp2p/crypto/crypto
import libp2p_mix/pool
import logos_delivery/waku/node/peer_manager

proc addTestMixPeer*(pm: PeerManager, peer: RemotePeerInfo) =
  ## Seed the pool for tests that exercise routing independently of discovery.
  pm.addPeer(peer)
  let key = peer.mixPubKey.valueOr:
    return
  var publicKey: PublicKey
  doAssert peer.peerId.extractPublicKey(publicKey)
  pm.switch.peerStore[KeyBook][peer.peerId] = publicKey
  pm.switch.peerStore[MixPubKeyBook][peer.peerId] = key
