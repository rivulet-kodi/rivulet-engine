// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

package engine

import (
	"bytes"
	"errors"
	"os"
	"runtime"
	"testing"
)

// Pieces live in the cache file, extents are reused within the budget, and a
// closed torrent gives the whole file back.
func TestPieceFileStorage(t *testing.T) {
	const pieceLen = 4096
	dir := t.TempDir()
	s, err := newFileBackedStorage(dir, 2*pieceLen)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if entries, _ := os.ReadDir(dir); runtime.GOOS != "windows" && len(entries) != 0 {
		t.Errorf("cache file still has a name while open; want it unlinked")
	}
	ti, info := openMemTorrent(t, s, 1, pieceLen, 6)
	for i := range 6 {
		p := ti.Piece(info.Piece(i))
		if _, err := p.WriteAt(fillPattern(i, pieceLen), 0); err != nil {
			t.Fatal(err)
		}
		if err := p.MarkComplete(); err != nil {
			t.Fatal(err)
		}
	}
	if s.file.end != 2*pieceLen {
		t.Errorf("file grew to %d bytes, want the %d-byte budget", s.file.end, 2*pieceLen)
	}
	resident := 0
	for i := range 6 {
		p := ti.Piece(info.Piece(i))
		if !p.Completion().Complete {
			if _, err := p.ReadAt(make([]byte, pieceLen), 0); !errors.Is(err, errPieceEvicted) {
				t.Errorf("evicted piece %d: err = %v, want errPieceEvicted", i, err)
			}
			continue
		}
		resident++
		if got, err := readFull(p, pieceLen); err != nil || !bytes.Equal(got, fillPattern(i, pieceLen)) {
			t.Errorf("piece %d: wrong bytes after extent reuse (err %v)", i, err)
		}
	}
	if resident != 2 {
		t.Errorf("%d pieces resident, want 2", resident)
	}
	if err := ti.Close(); err != nil {
		t.Fatal(err)
	}
	if len(s.file.free) != 1 || s.file.free[0] != (extent{0, 2 * pieceLen}) || s.used != 0 {
		t.Errorf("after close: free %v, used %d; want the whole file free", s.file.free, s.used)
	}
}

// A piece longer than every free range evicts until one is long enough, and
// grows the file only when nothing is left to evict.
func TestPieceFileAllocFragmented(t *testing.T) {
	const n = 4096
	pf := &pieceFile{free: []extent{{0, n}, {2 * n, n}}, end: 4 * n} // [free][A][free][B]
	victims := []*memPiece{{data: fileBuf{ext: extent{n, n}}}, {data: fileBuf{ext: extent{3 * n, n}}}}
	pop := func() *memPiece {
		if len(victims) == 0 {
			return nil
		}
		v := victims[0]
		victims = victims[1:]
		return v
	}
	free := func(mp *memPiece) { pf.releaseLocked(mp.data.(fileBuf)) }

	if got := pf.allocLocked(2*n, pop, free).(fileBuf).ext; got != (extent{0, 2 * n}) || len(victims) != 1 {
		t.Errorf("alloc = %+v with %d victims left, want {0 %d} after evicting A only", got, len(victims), 2*n)
	}
	if got := pf.allocLocked(3*n, pop, free).(fileBuf).ext; got != (extent{4 * n, 3 * n}) || pf.end != 7*n {
		t.Errorf("alloc with nothing evictable = %+v (end %d), want the file grown to %d", got, pf.end, 7*n)
	}
}

func TestPieceFileReserveFails(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "android" {
		t.Skip("space is reserved up front only where fallocate exists")
	}
	if _, err := newFileBackedStorage(t.TempDir(), 1<<60); err == nil {
		t.Fatal("reserving an exabyte succeeded; want an error at start")
	}
}
