// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

//go:build !linux

package engine

import "os"

// reserveSpace sizes f to size bytes. Without fallocate the file may be
// sparse, so the space is not guaranteed up front on these systems.
func reserveSpace(f *os.File, size int64) error { return f.Truncate(size) }
