// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

package engine

import (
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
)

// TestPeerRedialerSchedule: peers that hang up together are redialed together,
// kept while they are not needed until a piece is wanted again, dialed no more
// than once per interval, and forgotten with their torrent.
func TestPeerRedialerSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ih := metainfo.NewHashFromHex(scanIhOld)
		peer := func(port int) torrent.PeerInfo {
			return torrent.PeerInfo{Addr: &net.TCPAddr{IP: net.IPv4(192, 0, 2, 1), Port: port}}
		}
		needed := false
		var mu sync.Mutex
		var calls []int // peers handed to each redial; guarded by mu
		r := &peerRedialer{redial: func(_ metainfo.Hash, peers []torrent.PeerInfo) bool {
			mu.Lock()
			defer mu.Unlock()
			calls = append(calls, len(peers))
			return needed
		}}
		expect := func(when string, want ...int) {
			t.Helper()
			synctest.Wait()
			mu.Lock()
			defer mu.Unlock()
			if len(calls) != len(want) {
				t.Fatalf("%s: redials %v, want %v", when, calls, want)
			}
			for i := range want {
				if calls[i] != want[i] {
					t.Fatalf("%s: redials %v, want %v", when, calls, want)
				}
			}
			calls = nil
		}

		r.add(ih, peer(1))
		r.add(ih, peer(2))
		r.add(ih, peer(2)) // the same peer over a second connection
		time.Sleep(redialDelay)
		expect("not needed yet", 2)
		time.Sleep(time.Hour)
		expect("still not needed")

		needed = true
		r.kick(ih)
		expect("piece wanted", 2)
		r.kick(ih)
		expect("no one left to redial")

		r.add(ih, peer(1))
		time.Sleep(redialInterval - time.Millisecond)
		expect("within the interval")
		time.Sleep(time.Millisecond)
		expect("after the interval", 1)

		r.add(ih, peer(1))
		r.forget(ih)
		time.Sleep(time.Hour)
		r.kick(ih)
		expect("torrent removed")
	})
}

// TestRedialInfo: a peer that connected to us did so from an ephemeral port, so
// it can only be dialed on the listen port it advertised.
func TestRedialInfo(t *testing.T) {
	addr := &net.TCPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 50000}
	for _, tc := range []struct {
		name       string
		network    string
		source     torrent.PeerSource
		listenPort int
		want       string // "" when the peer cannot be redialed
	}{
		{"outgoing", "tcp4", torrent.PeerSourceTracker, 6881, "192.0.2.1:50000"},
		{"incoming", "tcp", torrent.PeerSourceIncoming, 6881, "192.0.2.1:6881"},
		{"incoming without a listen port", "tcp", torrent.PeerSourceIncoming, 0, ""},
		{"webrtc", "webrtc", torrent.PeerSourceTracker, 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &torrent.PeerConn{Network: tc.network, RemoteAddr: addr, Discovery: tc.source}
			c.PeerListenPort = tc.listenPort
			p, ok := redialInfo(c)
			if ok != (tc.want != "") {
				t.Fatalf("redialable = %v, want %v", ok, tc.want != "")
			}
			if ok && p.Addr.String() != tc.want {
				t.Fatalf("addr = %s, want %s", p.Addr, tc.want)
			}
		})
	}
}
