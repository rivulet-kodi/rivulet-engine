// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

package engine

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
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
// grows the file only when nothing is left to evict; the growth is given back
// once freed, and reads as zeros until written.
func TestPieceFileAllocFragmented(t *testing.T) {
	const n = 4096
	f, err := os.CreateTemp(t.TempDir(), "pieces-*.dat")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	if err := f.Truncate(4 * n); err != nil {
		t.Fatal(err)
	}
	pf := &pieceFile{f: f, free: []extent{{0, n}, {2 * n, n}}, end: 4 * n, budget: 4 * n} // [free][A][free][B]
	victims := []*memPiece{{data: fileBuf{pf, extent{n, n}}}, {data: fileBuf{pf, extent{3 * n, n}}}}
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
	grown := pf.allocLocked(3*n, pop, free).(fileBuf)
	if grown.ext != (extent{4 * n, 3 * n}) || pf.end != 7*n {
		t.Errorf("alloc with nothing evictable = %+v (end %d), want the file grown to %d", grown.ext, pf.end, 7*n)
	}
	buf := bytes.Repeat([]byte{1}, n)
	if _, err := grown.ReadAt(buf, n); err != nil || !bytes.Equal(buf, make([]byte, n)) {
		t.Errorf("unwritten bytes past the end of the file: err %v, want zeros", err)
	}
	if pf.writeFailed.Load() {
		t.Error("write failure flagged before any write failed")
	}
	pf.releaseLocked(grown)
	if st, _ := f.Stat(); pf.end != 4*n || st.Size() != 4*n || pf.free[len(pf.free)-1] != (extent{2 * n, 2 * n}) {
		t.Errorf("after freeing the growth: end %d, size %d, free %v; want the file back at its %d-byte budget", pf.end, st.Size(), pf.free, 4*n)
	}
}

// Each engine gets its own file, and one a crashed engine left behind is removed.
func TestPieceFilePerEngine(t *testing.T) {
	dir := t.TempDir()
	stale := filepath.Join(dir, "pieces-crashed.dat")
	if err := os.WriteFile(stale, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	a, err := newFileBackedStorage(dir, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Errorf("stale cache file still there (err %v)", err)
	}
	b, err := newFileBackedStorage(dir, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	if a.file.f.Name() == b.file.f.Name() {
		t.Errorf("two engines share %s", a.file.f.Name())
	}
}

// skipUnlessReserveFails skips where reserving more than any disk holds still
// succeeds: without fallocate (non-Linux, or ZFS and other filesystems that
// lack it) the file is only sized, sparsely.
func skipUnlessReserveFails(t *testing.T) {
	t.Helper()
	if s, err := newFileBackedStorage(t.TempDir(), 1<<60); err == nil {
		_ = s.Close()
		t.Skip("this filesystem does not reserve space up front")
	}
}

// A failed write (ENOSPC on a sparse file) is reported to the caller and flagged
// for the log once.
func TestPieceFileWriteFailureFlagged(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "pieces-*.dat")
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close() // every write now fails
	pf := &pieceFile{f: f}
	for range 2 {
		if _, err := (fileBuf{pf, extent{0, 4096}}).WriteAt(make([]byte, 16), 0); err == nil {
			t.Fatal("write to a closed file succeeded")
		}
	}
	if !pf.writeFailed.Load() {
		t.Error("write failure not flagged")
	}
}
