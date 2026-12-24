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

package sockopt

import (
	"errors"
	"net"
	"os"
	"syscall"
	"testing"
)

// TestGetSet ensures an option set is got back, and that the error of a system call names it, as that of an option
// the socket lacks, while a closed socket fails with net.ErrClosed.
func TestGetSet(t *testing.T) {
	u, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Skipf("ListenUDP() = %v", err)
	}
	t.Cleanup(func() { _ = u.Close() })
	raw, err := u.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}

	const level, opt = syscall.SOL_SOCKET, syscall.SO_BROADCAST
	for _, on := range []int{1, 0} {
		if err = Set(raw, level, opt, on); err != nil {
			t.Fatalf("Set(%d) = %v, want nil", on, err)
		}
		if got, err := Get(raw, level, opt); (got != 0) != (on != 0) || err != nil { // Some systems tell the bit set
			t.Errorf("Get() after Set(%d) = %d, %v, want it, nil", on, got, err)
		}
	}

	const badOpt = 0x7ffe
	var sysErr *os.SyscallError
	if v, err := Get(raw, level, badOpt); v != 0 || !errors.As(err, &sysErr) || sysErr.Syscall != "getsockopt" {
		t.Errorf("Get() of an unknown option = %d, %v, want 0, an error of getsockopt", v, err)
	}
	if err = Set(raw, level, badOpt, 1); !errors.As(err, &sysErr) || sysErr.Syscall != "setsockopt" {
		t.Errorf("Set() of an unknown option = %v, want an error of setsockopt", err)
	}

	_ = u.Close()
	if _, err = Get(raw, level, opt); !errors.Is(err, net.ErrClosed) {
		t.Errorf("Get() of a closed socket = %v, want net.ErrClosed", err)
	}
	if err = Set(raw, level, opt, 1); !errors.Is(err, net.ErrClosed) {
		t.Errorf("Set() of a closed socket = %v, want net.ErrClosed", err)
	}
}
