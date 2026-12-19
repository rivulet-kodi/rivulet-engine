// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

package engine

// File-backed piece buffers: the bounded piece cache (memStorage, with all of
// its scheduling, eviction order and refetch handling) keeping piece bytes in
// one cache file instead of RAM (RIVULET_HYBRID_CACHE_SIZE). A backward seek
// within the budget is then served from disk rather than re-downloaded, while
// disk use stays capped, unlike the default per-torrent file storage.
//
// The file's space is reserved up front, so a full device fails at start
// rather than mid-stream, and on Unix the file is unlinked as soon as it is
// opened, so its space returns to the system even if the process dies. Each
// resident piece owns one extent of the file; freed extents are coalesced and
// reused. Plain positioned I/O (pread/pwrite) with 64-bit offsets lets 32-bit
// devices stream files larger than 4 GiB.

import (
	"fmt"
	"os"
	"path/filepath"
)

// extent is a byte range of the cache file.
type extent struct {
	off, length int64
}

// pieceFile is the cache file and its free space. Guarded by memStorage.mu.
type pieceFile struct {
	f    *os.File
	path string   // removed on close; "" once the file is already unlinked
	free []extent // unallocated ranges, sorted by offset and coalesced
	end  int64    // file length handed out so far (beyond the budget only on overage)
}

// fileBuf is a piece buffer stored in an extent of the cache file.
type fileBuf struct {
	f   *os.File
	ext extent
}

func (b fileBuf) ReadAt(p []byte, off int64) (int, error)  { return b.f.ReadAt(p, b.ext.off+off) }
func (b fileBuf) WriteAt(p []byte, off int64) (int, error) { return b.f.WriteAt(p, b.ext.off+off) }

// newFileBackedStorage returns a memStorage bounded by capacity bytes whose
// piece bytes live in dir/pieces.dat. It fails if the space cannot be reserved.
func newFileBackedStorage(dir string, capacity int64) (*memStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("engine: piece cache file: %w", err)
	}
	path := filepath.Join(dir, "pieces.dat")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("engine: piece cache file: %w", err)
	}
	// Where the OS allows it (Unix) the name goes now and the space with the
	// last descriptor, crash or not. Elsewhere close removes it, and the next
	// start truncates one a crash left behind.
	if os.Remove(path) == nil {
		path = ""
	}
	pf := &pieceFile{f: f, path: path, free: []extent{{0, capacity}}, end: capacity}
	if err := reserveSpace(f, capacity); err != nil {
		_ = pf.close()
		return nil, fmt.Errorf("engine: piece cache file: reserving %d bytes: %w", capacity, err)
	}
	s := newMemStorage(capacity)
	s.file = pf
	return s, nil
}

// allocLocked returns an extent of n bytes. The caller has already evicted
// down to the budget; when the free space is fragmented (pieces of different
// lengths) it evicts further with pop/free until a range is long enough. With
// nothing left to evict it grows the file past the budget, the same transient
// overage the RAM store tolerates (see memstorage.go).
func (pf *pieceFile) allocLocked(n int64, pop func() *memPiece, free func(*memPiece)) pieceBuf {
	for {
		if e, ok := pf.take(n); ok {
			return fileBuf{pf.f, e}
		}
		victim := pop()
		if victim == nil {
			break
		}
		free(victim)
	}
	e := extent{pf.end, n}
	pf.end += n
	return fileBuf{pf.f, e}
}

// take carves n bytes from the first free range long enough.
func (pf *pieceFile) take(n int64) (extent, bool) {
	for i, r := range pf.free {
		if r.length < n {
			continue
		}
		if r.length == n {
			pf.free = append(pf.free[:i], pf.free[i+1:]...)
		} else {
			pf.free[i] = extent{r.off + n, r.length - n}
		}
		return extent{r.off, n}, true
	}
	return extent{}, false
}

// releaseLocked returns b's extent to the free list, merging it with its
// neighbours.
func (pf *pieceFile) releaseLocked(b fileBuf) {
	e := b.ext
	i := 0
	for i < len(pf.free) && pf.free[i].off < e.off {
		i++
	}
	pf.free = append(pf.free, extent{})
	copy(pf.free[i+1:], pf.free[i:])
	pf.free[i] = e
	if i+1 < len(pf.free) && e.off+e.length == pf.free[i+1].off {
		pf.free[i].length += pf.free[i+1].length
		pf.free = append(pf.free[:i+1], pf.free[i+2:]...)
	}
	if i > 0 && pf.free[i-1].off+pf.free[i-1].length == pf.free[i].off {
		pf.free[i-1].length += pf.free[i].length
		pf.free = append(pf.free[:i], pf.free[i+1:]...)
	}
}

func (pf *pieceFile) close() error {
	err := pf.f.Close()
	if pf.path != "" {
		_ = os.Remove(pf.path)
	}
	return err
}
