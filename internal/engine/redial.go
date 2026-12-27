// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

package engine

import (
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"

	"github.com/rivulet-kodi/rivulet-engine/internal/logging"
)

const (
	// redialDelay lets the peers that hang up together be redialed together.
	redialDelay = time.Second
	// redialInterval is the least time between two redials of one torrent, so
	// a peer that keeps hanging up is not dialed in a loop.
	redialInterval = 10 * time.Second
	// redialMaxPeers bounds the peers remembered per torrent.
	redialMaxPeers = 200
)

// peerRedialer brings back the peers a bounded piece cache loses. BitTorrent
// has no message to take back a "have", so once every piece has completed once
// a remote seeder takes us for a seeder too and hangs up (libtorrent: "upload
// to upload connection"), although the cache has evicted much of the file.
// anacrolix forgets a peer it has dialed, so without this a seek back would
// find no one to download from until the next tracker or DHT announce.
type peerRedialer struct {
	// redial reconnects to peers, reporting false to keep them for later. Set
	// once before any torrent is added.
	redial func(ih metainfo.Hash, peers []torrent.PeerInfo) bool

	// mu is a leaf lock: lost runs under the anacrolix client lock.
	mu       sync.Mutex
	torrents map[metainfo.Hash]*lostPeers
}

type lostPeers struct {
	peers     map[string]torrent.PeerInfo // by address
	armed     bool                        // a redial is scheduled
	notBefore time.Time                   // earliest next redial
}

// add remembers a peer that hung up on ih and schedules a redial.
func (r *peerRedialer) add(ih metainfo.Hash, p torrent.PeerInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()
	l := r.torrents[ih]
	if l == nil {
		l = &lostPeers{peers: map[string]torrent.PeerInfo{}}
		if r.torrents == nil {
			r.torrents = map[metainfo.Hash]*lostPeers{}
		}
		r.torrents[ih] = l
	}
	if len(l.peers) < redialMaxPeers {
		l.peers[p.Addr.String()] = p
	}
	r.armLocked(ih, l, redialDelay)
}

// kick schedules a redial of the peers remembered for ih, if any: a piece is
// wanted again.
func (r *peerRedialer) kick(ih metainfo.Hash) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if l := r.torrents[ih]; l != nil && len(l.peers) > 0 {
		r.armLocked(ih, l, 0)
	}
}

// forget drops what is remembered for a removed torrent.
func (r *peerRedialer) forget(ih metainfo.Hash) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.torrents, ih)
}

func (r *peerRedialer) armLocked(ih metainfo.Hash, l *lostPeers, delay time.Duration) {
	if l.armed {
		return
	}
	l.armed = true
	time.AfterFunc(max(delay, time.Until(l.notBefore)), func() { r.fire(ih, l) })
}

func (r *peerRedialer) fire(ih metainfo.Hash, l *lostPeers) {
	r.mu.Lock()
	l.armed = false
	if r.torrents[ih] != l { // the torrent was removed
		r.mu.Unlock()
		return
	}
	peers := make([]torrent.PeerInfo, 0, len(l.peers))
	for _, p := range l.peers {
		peers = append(peers, p)
	}
	r.mu.Unlock()

	if !r.redial(ih, peers) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	l.notBefore = time.Now().Add(redialInterval)
	for _, p := range peers {
		delete(l.peers, p.Addr.String())
	}
}

// peerClosed is the anacrolix PeerConnClosed callback; it runs under the client
// lock, so it must not call back into the client or take m.mu. Before every
// piece has completed once a close is ordinary churn, left to anacrolix.
func (m *manager) peerClosed(c *torrent.PeerConn) {
	ih := c.Torrent().InfoHash()
	if !m.mem.allVerifiedOnce(ih) {
		return
	}
	if p, ok := redialInfo(c); ok {
		m.redialer.add(ih, p)
	}
}

// redialInfo returns how to dial c's peer again. An incoming connection comes
// from an ephemeral port, so it needs the listen port the peer advertised.
func redialInfo(c *torrent.PeerConn) (torrent.PeerInfo, bool) {
	if !strings.HasPrefix(c.Network, "tcp") && !strings.HasPrefix(c.Network, "udp") {
		return torrent.PeerInfo{}, false // WebRTC: only the tracker can reconnect it
	}
	p := torrent.PeerInfo{
		Addr:               c.RemoteAddr,
		Source:             c.Discovery,
		SupportsEncryption: c.PeerPrefersEncryption,
	}
	if c.Discovery == torrent.PeerSourceIncoming {
		addr, err := netip.ParseAddrPort(c.RemoteAddr.String())
		if err != nil || c.PeerListenPort <= 0 || c.PeerListenPort > 65535 {
			return torrent.PeerInfo{}, false
		}
		p.Addr = netip.AddrPortFrom(addr.Addr(), uint16(c.PeerListenPort))
	}
	return p, true
}

// redialPeers dials peers that hung up on ih. It first syncs anacrolix with the
// evictions, so the bitfield sent to them shows what is missing; a full one
// would have them hang up again. It reports false, dialing no one, when nothing
// is missing: the peers are needed only once a piece is evicted and read.
func (m *manager) redialPeers(ih metainfo.Hash, peers []torrent.PeerInfo) bool {
	key := ih.HexString()
	live := func() *engine {
		m.mu.RLock()
		defer m.mu.RUnlock()
		return m.engines[key]
	}
	e := live()
	if e == nil {
		return false
	}
	for _, i := range m.mem.evictedPieces(ih) {
		// A boundary piece keeps an explicit priority, so syncing it would
		// download it again at once, unread, and evict another piece for it.
		e.boundaryMu.Lock()
		_, boundary := e.bprio[i]
		e.boundaryMu.Unlock()
		if boundary {
			continue
		}
		if live() != e { // a dropped torrent must not be used
			return false
		}
		e.t.Piece(i).UpdateCompletion()
	}
	if e.t.BytesMissing() == 0 {
		return false
	}
	n := e.t.AddPeers(peers)
	logging.For("engine").Debug("redialing peers that hung up", "info_hash", key, "peers", len(peers), "added", n)
	return true
}
