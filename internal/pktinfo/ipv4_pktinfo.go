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

// This file implements IPv4 packet info with IP_PKTINFO, which carries both the address and the interface index.

//go:build darwin || illumos || linux || solaris || windows || zos

package pktinfo

import (
	"net/netip"
	"runtime"
	"syscall"
	"unsafe"

	"github.com/vnxme/hybrid/internal/sockopt"
)

var (
	// BufferSize is the size of an OOB buffer that holds packet info of either IP version.
	BufferSize = max(128, cMsgIPv4PacketInfoPayload, cMsgIPv6PacketInfoPayload)

	cMsgIPv4PacketInfoLen     = cMsgHeaderSpace + cMsgIPv4PacketInfoSize
	cMsgIPv4PacketInfoPayload = cMsgHeaderSpace + cMsgAlignOf(cMsgIPv4PacketInfoSize)
)

// ChoosesSource reports whether the system chooses the source address of a packet whose packet info, for IPv4 if v4
// is set, or for IPv6 otherwise, carries an interface index, but no source address. Windows doesn't: it sends
// such a packet from the unspecified address, i.e. from 0.0.0.0 or ::.
func ChoosesSource(bool) bool {
	return runtime.GOOS != "windows"
}

// marshal4 writes an IPv4 packet info control message into the given OOB buffer,
// and returns the number of bytes written. It panics if the buffer is too short.
func marshal4(oob []byte, src netip.Addr, idx int) int {
	clear(oob[:cMsgIPv4PacketInfoPayload]) // E.g. padding, or fields the kernel ignores for sending

	hdr := (*cMsgHeader)(unsafe.Pointer(&oob[0]))
	hdr.SetLen(cMsgIPv4PacketInfoLen)
	hdr.Level, hdr.Type = cMsgIPv4PacketInfoLevel, cMsgIPv4PacketInfoType

	var src4 [4]byte // Unspecified unless src is an IPv4 address
	if src.Is4() {
		src4 = src.As4()
	}
	setPacketInfo4((*cMsgIPv4PacketInfo)(unsafe.Pointer(&oob[cMsgHeaderSpace])), src4, max(0, idx))

	return cMsgIPv4PacketInfoPayload
}

// Parse searches the given OOB buffer for a packet info control message.
// It returns a destination address, a local interface index, and true if the message has been found.
// It skips a message too short for packet info, e.g. as truncation has shortened it.
// An IPv4 destination address comes unmapped, even in IPv6 packet info on a dual-stack socket.
func Parse(oob []byte) (dst netip.Addr, idx int, ok bool) {
	for hdr, data := range cMsgs(oob) {
		switch {
		case hdr.Level == cMsgIPv4PacketInfoLevel && hdr.Type == cMsgIPv4PacketInfoType && len(data) >= cMsgIPv4PacketInfoSize:
			info := (*cMsgIPv4PacketInfo)(unsafe.Pointer(&data[0]))
			return netip.AddrFrom4(info.Addr), int(info.Ifindex), true
		case hdr.Level == cMsgIPv6PacketInfoLevel && hdr.Type == cMsgIPv6PacketInfoType && len(data) >= cMsgIPv6PacketInfoSize:
			return parse6(data)
		}
	}

	return
}

// enable4 enables IPv4 packet info for the given raw network connection.
func enable4(raw syscall.RawConn) error {
	return sockopt.Set(raw, cMsgIPv4PacketInfoLevel, cMsgIPv4PacketInfoOpt, 1)
}
