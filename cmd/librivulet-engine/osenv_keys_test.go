// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

package main

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// Every setting read with os.Getenv must be in osGetenvKeys: otherwise the
// library silently ignores it when it comes in ServerStart's env JSON.
func TestOSGetenvKeysComplete(t *testing.T) {
	listed := map[string]bool{}
	for _, k := range osGetenvKeys {
		listed[k] = true
	}
	read := regexp.MustCompile(`os\.(?:Getenv|LookupEnv)\("([A-Z0-9_]+)"\)`)
	root := filepath.Join("..", "..")
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if p != root && (strings.HasPrefix(d.Name(), ".") || d.Name() == "vendor") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
			return nil
		}
		src, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		for _, m := range read.FindAllSubmatch(src, -1) {
			if k := string(m[1]); !listed[k] {
				t.Errorf("%s reads %s with os.Getenv, but osGetenvKeys does not pass it through", p, k)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
