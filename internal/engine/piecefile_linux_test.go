// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

package engine

import (
	"fmt"
	"syscall"
	"testing"
)

// Where fallocate can't reserve at all the cache falls back to a sparse file;
// a real shortage still fails the start.
func TestNoFallocate(t *testing.T) {
	for err, want := range map[error]bool{
		syscall.EOPNOTSUPP: true, syscall.ENOSYS: true, syscall.EINVAL: true,
		fmt.Errorf("wrapped: %w", syscall.ENOSYS): true,
		syscall.ENOSPC: false, syscall.EFBIG: false, syscall.EDQUOT: false, nil: false,
	} {
		if got := noFallocate(err); got != want {
			t.Errorf("noFallocate(%v) = %v, want %v", err, got, want)
		}
	}
}
