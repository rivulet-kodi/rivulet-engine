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
// mid-stream. Where fallocate is unavailable it gets a sparse file instead;
// a real shortage (ENOSPC, EFBIG, EDQUOT) stays an error.
func reserveSpace(f *os.File, size int64) error {
	err := syscall.Fallocate(int(f.Fd()), 0, 0, size)
	if noFallocate(err) {
		return f.Truncate(size)
	}
	return err
}

// noFallocate reports whether err means fallocate cannot reserve space here at
// all: not supported by the filesystem (EOPNOTSUPP, or EINVAL on some), or
// filtered out (ENOSYS under seccomp and on some Android kernels).
func noFallocate(err error) bool {
	return errors.Is(err, syscall.EOPNOTSUPP) || errors.Is(err, syscall.ENOSYS) || errors.Is(err, syscall.EINVAL)
}
