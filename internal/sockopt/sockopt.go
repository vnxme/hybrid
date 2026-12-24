// Copyright 2026 VNXME
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build aix || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris || windows || zos

// Package sockopt gets and sets integer socket options, on the platforms having them.
package sockopt

import (
	"os"
	"syscall"
)

// Get returns the value of an option of the socket of raw.
func Get(raw syscall.RawConn, level, opt int) (int, error) {
	var value int
	var sockErr error
	if err := raw.Control(func(fd uintptr) {
		value, sockErr = get(fd, level, opt)
	}); err != nil {
		return 0, err
	}
	if sockErr != nil {
		return 0, os.NewSyscallError("getsockopt", sockErr)
	}
	return value, nil
}

// Set sets an option of the socket of raw to value.
func Set(raw syscall.RawConn, level, opt, value int) error {
	var sockErr error
	if err := raw.Control(func(fd uintptr) {
		sockErr = set(fd, level, opt, value)
	}); err != nil {
		return err
	}
	return os.NewSyscallError("setsockopt", sockErr)
}
