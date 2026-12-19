// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

package engine

import (
	"errors"
	"os"
	"syscall"
)

// reserveSpace allocates size bytes to f, so the cache cannot run out of disk
// mid-stream. A filesystem without fallocate gets a sparse file instead.
func reserveSpace(f *os.File, size int64) error {
	err := syscall.Fallocate(int(f.Fd()), 0, 0, size)
	if errors.Is(err, syscall.EOPNOTSUPP) {
		return f.Truncate(size)
	}
	return err
}
