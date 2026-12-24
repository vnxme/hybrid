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

//go:build !(aix || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris || windows || zos)

package pktinfo

import (
	"errors"
	"fmt"
	"net/netip"
	"runtime"
	"syscall"
)

const (
	// BufferSize is zero, as this platform has no packet info to hold.
	BufferSize = 0

	// Truncated is zero, as this platform reads no control messages to truncate.
	Truncated = 0
)

// errUnsupported is returned by Enable and IsV6Only, as this platform has no packet info.
var errUnsupported = fmt.Errorf("hybrid: packet info on %s: %w", runtime.GOOS, errors.ErrUnsupported)

// ChoosesSource returns false, as this platform has no packet info to choose a source address for.
func ChoosesSource(bool) bool {
	return false
}

// Marshal writes nothing, as this platform has no packet info.
func Marshal([]byte, bool, netip.Addr, int) int {
	return 0
}

// Parse finds nothing, as this platform has no packet info.
func Parse([]byte) (netip.Addr, int, bool) {
	return netip.Addr{}, 0, false
}

// Enable fails with [errors.ErrUnsupported], as this platform has no packet info.
func Enable(syscall.RawConn, bool, bool) error {
	return errUnsupported
}

// IsV6Only fails with [errors.ErrUnsupported], as this platform has no packet info.
func IsV6Only(syscall.RawConn) (bool, error) {
	return false, errUnsupported
}
