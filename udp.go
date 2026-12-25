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

package hybrid

import (
	"errors"
	"math"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"syscall"

	"github.com/vnxme/hybrid/internal/pktinfo"
)

// Packet info design.
//
// A UDP socket bound to an unspecified address, i.e. 0.0.0.0 or ::, receives the packets sent to any address
// of the host, while ReadFrom tells only the address a packet comes from, and WriteTo leaves the address a reply
// goes from to the system. So a reply may go from an address other than the one its client sent to, e.g. on a host
// with several addresses, and the client drops it. Packet info closes the gap: once it's enabled on a socket, each
// packet read comes with a control message carrying the local address it came to and the index of the interface
// it came through, and a packet written with such a message goes from the address and through the interface given.
// PacketInfoUDPConn enables it and wraps a UDPConn as a FromToUDPConn, which reads and writes the control messages
// with ReadMsgUDPAddrPort and WriteMsgUDPAddrPort, while the internal pktinfo package deals with the options and
// messages of each platform. NeedPacketInfoUDPConn tells whether a connection needs it, and ControlUDPPacketInfo
// enables it as a socket is created, e.g. by net.ListenConfig.
//
// Sockets. PacketInfoUDPConn tells an IPv4-only socket, an IPv6-only one and a dual-stack one apart once, from
// the local address and, for an IPv6 socket bound to ::, from IPV6_V6ONLY, so as to enable packet info for each
// IP version the socket accepts, and to reject a write of a version it doesn't. As a dual-stack socket reports
// the source addresses of IPv4 packets as IPv4-mapped IPv6 ones, the reads of FromToUDPConn, e.g. ReadFromTo,
// return IPv4 addresses unmapped, so that source and destination addresses are in the same form on every platform,
// while writes take either form. The methods of the UDPConn wrapped, e.g. ReadFrom, return them as it does.
// Packet info carries no port: the local port of every packet read is that of the socket, which must have one.
//
// Reading. A read takes a pooled buffer for control messages, of the size that holds packet info of either IP
// version. Other socket options may add messages of their own, which truncate packet info: then the read returns
// no local address and index (or fails on Windows, as ReadMsgUDPAddrPort does), and the buffers grow for the reads
// after it, up to 64 KiB. A read without packet info returns no local address and index rather than failing.
//
// Writing. A write without a source address and an index goes as by WriteTo, so that the system chooses both,
// and no control message is needed. Otherwise, it marshals packet info into a pooled buffer, and with an index
// alone, the system chooses the source address on the interface, except on Windows, which would send from
// the unspecified address, and on the BSDs and AIX for IPv4, whose packet info has no index: there, a write without
// a source address always goes as by WriteTo. macOS does the reverse for IPv4: given both, it would ignore the source
// address, so the index is left out there, and the packet goes through the interface of the route.
//
// Unwrapping. Unwrap returns the UDPConn as given, with packet info still enabled on its socket: reads that don't
// ask for control messages, e.g. ReadFrom, ignore it.

// packetInfoUDPConn is a FromToUDPConn wrapping a UDPConn with packet info enabled for every IP version it accepts.
type packetInfoUDPConn struct {
	UDPConn

	rdOOBSize atomic.Int32 // Size of control message buffers for reading, if grown from pktinfo.BufferSize
	port      uint16       // Local port, which every packet read is reported as sent to

	v4Only bool // Set if the socket accepts no IPv6
	v6Only bool // Set if the socket accepts no IPv4
}

// NeedPacketInfoUDPConn reports whether conn is bound to an unspecified address, so that the local
// address a packet comes to is only known from packet info, e.g. by wrapping conn with
// [PacketInfoUDPConn]. It returns false if conn already implements FromToUDPConn, if it isn't bound
// to a port, or if it doesn't provide access to the underlying socket, as PacketInfoUDPConn would fail.
func NeedPacketInfoUDPConn(conn UDPConn) bool {
	if isNilUDPConn(conn) {
		return false
	}

	if _, ok := conn.(FromToUDPConn); ok {
		return false
	}

	addr, ok := conn.LocalAddr().(*net.UDPAddr)
	if !ok {
		return false
	}

	if _, err := conn.SyscallConn(); err != nil {
		return false
	}

	ap := addr.AddrPort()
	return ap.Port() != 0 && ap.Addr().Unmap().IsUnspecified()
}

// PacketInfoUDPConn enables packet info on conn for every IP version it accepts, and wraps it
// to read the local address and interface index of each packet, and to write them with each packet.
// It returns conn as is if it already implements FromToUDPConn.
func PacketInfoUDPConn(conn UDPConn) (FromToUDPConn, error) {
	if isNilUDPConn(conn) {
		return nil, errors.New("hybrid: nil UDPConn")
	}

	if u, ok := conn.(FromToUDPConn); ok {
		return u, nil
	}

	addr, ok := conn.LocalAddr().(*net.UDPAddr)
	if !ok {
		return nil, errors.New("hybrid: UDPConn has no local *net.UDPAddr")
	}

	ap := addr.AddrPort()
	if ap.Port() == 0 { // Packets read are reported as sent to this port
		return nil, errors.New("hybrid: UDPConn isn't bound to a port")
	}

	raw, err := conn.SyscallConn()
	if err != nil {
		return nil, err
	}

	// Detect whether the connection is IPv4/IPv6-only or dual-stack. Like any address obtained
	// from a socket, the local address has 4 bytes for an IPv4 socket and 16 bytes for an IPv6 one.
	var v4Only, v6Only bool
	switch ip := ap.Addr(); {
	case ip.Is4(): // An IPv4 socket
		v4Only = true
	case !ip.Unmap().IsUnspecified(): // An IPv6 socket bound to a specific address
		v4Only, v6Only = ip.Is4In6(), !ip.Is4In6()
	default: // An IPv6 socket bound to the unspecified address, dual-stack unless IPV6_V6ONLY is set
		if v6Only, err = pktinfo.IsV6Only(raw); err != nil {
			return nil, err
		}
	}

	// Make platform-specific socket configuration calls to enable packet info
	err = pktinfo.Enable(raw, v4Only, v6Only)
	if err != nil {
		return nil, err
	}

	return &packetInfoUDPConn{
		UDPConn: conn,
		port:    ap.Port(),
		v4Only:  v4Only,
		v6Only:  v6Only,
	}, nil
}

// Unwrap returns the UDPConn given to PacketInfoUDPConn. Packet info stays enabled on its socket,
// while reads that don't ask for control messages ignore it.
func (u *packetInfoUDPConn) Unwrap() PacketConn { return u.UDPConn }

// network returns udp4 or udp6 for an IPv4-only or IPv6-only connection, or udp for a dual-stack one.
func (u *packetInfoUDPConn) network() string {
	switch {
	case u.v4Only:
		return "udp4"
	case u.v6Only:
		return "udp6"
	}
	return "udp"
}

// ReadFromTo calls ReadFromToUDPAddrPort. Like [net.UDPConn.ReadFrom], it returns nil
// instead of a nil *net.UDPAddr for an address it doesn't know, so that it compares equal to nil.
func (u *packetInfoUDPConn) ReadFromTo(b []byte) (int, net.Addr, net.Addr, int, error) {
	n, src, dst, idx, err := u.ReadFromToUDPAddrPort(b)
	return n, addrPortToAddr(src), addrPortToAddr(dst), idx, err
}

// ReadFromToUDP calls ReadFromToUDPAddrPort.
func (u *packetInfoUDPConn) ReadFromToUDP(b []byte) (int, *net.UDPAddr, *net.UDPAddr, int, error) {
	n, src, dst, idx, err := u.ReadFromToUDPAddrPort(b)
	return n, addrPortToUDPAddr(src), addrPortToUDPAddr(dst), idx, err
}

// ReadFromToUDPAddrPort calls [net.UDPConn.ReadMsgUDPAddrPort] and a platform-specific packet info parser
// to obtain dst and idx from the control messages read into a pooled buffer. If they are truncated,
// e.g. as other socket options add control messages, the buffers for subsequent reads grow up to 64 KiB.
// The truncated read returns dst and idx only if packet info fits, and on Windows, it fails like
// [net.UDPConn.ReadMsgUDPAddrPort] does. Unlike the latter, it returns IPv4 addresses unmapped
// on dual-stack sockets, so that src and dst are in the same form on any platform.
func (u *packetInfoUDPConn) ReadFromToUDPAddrPort(b []byte) (int, netip.AddrPort, netip.AddrPort, int, error) {
	stored := u.rdOOBSize.Load()
	size := int(stored)
	if size == 0 {
		size = pktinfo.BufferSize
	}
	oob, ref := getBuf(size)
	defer putBuf(ref)

	n, oobN, flags, src, err := u.ReadMsgUDPAddrPort(b, oob)
	if flags&pktinfo.Truncated != 0 && size < 1<<bufPoolMaxBits {
		// Windows reports the size control messages take, while other platforms report the size read
		u.rdOOBSize.CompareAndSwap(stored, int32(min(max(2*size, oobN), 1<<bufPoolMaxBits))) //nolint:gosec // G115
	}
	if err != nil { // Like [net.UDPConn.ReadFrom], return no addresses, as src is made of an empty sockaddr,
		// and no negative count, which Linux gives for a read past its deadline or on a closed socket.
		// TODO(golang/go#82746): return n as is once the minimum Go version includes the fix.
		return max(n, 0), netip.AddrPort{}, netip.AddrPort{}, 0, err
	}
	src = unmapAddrPort(src)
	if dst, idx, ok := pktinfo.Parse(oob[:min(oobN, len(oob))]); ok {
		return n, src, netip.AddrPortFrom(dst, u.port), idx, nil
	}
	return n, src, netip.AddrPort{}, 0, nil
}

// WriteToFrom calls WriteToFromUDP. It fails with [syscall.EINVAL] unless dst is a *net.UDPAddr,
// and src is nil or a *net.UDPAddr.
func (u *packetInfoUDPConn) WriteToFrom(b []byte, dst, src net.Addr, idx int) (int, error) {
	dstAddr, dstOk := dst.(*net.UDPAddr)
	if !dstOk {
		return 0, &net.OpError{Op: "write", Net: u.network(), Source: src, Addr: dst, Err: syscall.EINVAL}
	}

	srcAddr, srcOk := src.(*net.UDPAddr)
	if src != nil && !srcOk {
		return 0, &net.OpError{Op: "write", Net: u.network(), Source: src, Addr: dst, Err: syscall.EINVAL}
	}

	return u.WriteToFromUDP(b, dstAddr, srcAddr, idx)
}

// WriteToFromUDP calls WriteToFromUDPAddrPort.
func (u *packetInfoUDPConn) WriteToFromUDP(b []byte, dst, src *net.UDPAddr, idx int) (int, error) {
	return u.WriteToFromUDPAddrPort(b, dst.AddrPort(), src.AddrPort(), idx)
}

// WriteToFromUDPAddrPort calls a platform-specific packet info marshaler to fill a pooled control
// message buffer before it proceeds to [net.UDPConn.WriteMsgUDPAddrPort], or, if src is invalid and idx
// is zero, it calls [net.UDPConn.WriteToUDPAddrPort]. On Windows, and on the BSDs and AIX for IPv4,
// it ignores idx if src is invalid, as the system doesn't choose a source address for packet info there. On macOS,
// it ignores idx for IPv4 if src is valid, as the system would ignore src otherwise. It fails
// with [syscall.EINVAL] if idx is negative or above [math.MaxInt32], the largest index every platform has room for,
// if dst isn't of an IP version the socket accepts, or if src is valid but not of the same IP version as dst.
// Mapped IPv4 addresses count as IPv4 ones.
func (u *packetInfoUDPConn) WriteToFromUDPAddrPort(b []byte, dst, src netip.AddrPort, idx int) (n int, err error) {
	// Require dst of an IP version the socket accepts, and src, if any, of the same IP version
	srcIP := src.Addr().Unmap()
	dstBits, srcBits := dst.Addr().Unmap().BitLen(), srcIP.BitLen()
	is4 := dstBits == 32
	accepted := is4 && !u.v6Only || dstBits == 128 && !u.v4Only
	if idx < 0 || idx > math.MaxInt32 || !accepted || srcBits != 0 && srcBits != dstBits {
		return 0, &net.OpError{Op: "write", Net: u.network(), Source: addrPortToAddr(src), Addr: addrPortToAddr(dst), Err: syscall.EINVAL}
	}

	// Without src, let the system choose it, and the interface too, unless idx is set and the system
	// chooses a source address for packet info without one, which Windows doesn't, nor the BSDs and AIX for IPv4
	if !src.IsValid() && (idx == 0 || !pktinfo.ChoosesSource(is4)) {
		return u.WriteToUDPAddrPort(b, dst)
	}

	oob, ref := getBuf(pktinfo.BufferSize)
	defer putBuf(ref)
	oobN := pktinfo.Marshal(oob, is4, srcIP, idx)
	n, _, err = u.WriteMsgUDPAddrPort(b, oob[:oobN], dst)

	// Since Go 1.26, WriteMsgUDPAddrPort returns 0 bytes written on Windows, though it sends
	// the whole datagram, as WriteMsgInet4 and WriteMsgInet6 in internal/poll ignore the count.
	// TODO(golang/go#82335): remove once the minimum Go version includes the fix,
	// i.e. Go 1.28, or the 1.26 and 1.27 backports (golang/go#82337, golang/go#82338).
	if err == nil && n == 0 {
		n = len(b) // A datagram is sent either whole or not at all
	}
	return n, err
}

// isNilUDPConn reports whether conn is nil, including a nil *net.UDPConn,
// whose methods would panic instead of returning an error.
func isNilUDPConn(conn UDPConn) bool {
	return conn == nil || conn == (*net.UDPConn)(nil)
}

// Interface guards
var (
	_ FromToUDPConn       = (*packetInfoUDPConn)(nil)
	_ Wrapper[PacketConn] = (*packetInfoUDPConn)(nil)
)

// ControlUDPPacketInfo enables packet info on a UDP socket for every IP version it accepts.
// It's meant to be [net.ListenConfig.Control], or to be called from another Control function.
func ControlUDPPacketInfo(network, _ string, c syscall.RawConn) error {
	if !strings.HasPrefix(network, "udp") {
		return errors.New("hybrid: packet info on non-UDP network " + network)
	}
	v4Only := strings.HasSuffix(network, "4")
	v6Only := !v4Only && strings.HasSuffix(network, "6")
	if v6Only { // Network is udp6 for a dual-stack socket too, so check whether it accepts IPv4
		only, err := pktinfo.IsV6Only(c)
		if err != nil {
			return err
		}
		v6Only = only
	}
	return pktinfo.Enable(c, v4Only, v6Only)
}
