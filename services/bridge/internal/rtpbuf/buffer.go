// Package rtpbuf provides reusable storage for reading RTP packets.
package rtpbuf

import (
	"github.com/pion/interceptor"
	"github.com/pion/rtp"
)

// Buffer owns an RTP packet and its backing storage. The zero value is ready to
// read from a Pion TrackRemote with the default 1500-byte receive MTU.
//
// Packet, its header slices and payload are valid only until the next Read,
// including a failed Read. A caller retaining data beyond that point must copy
// it (for example with Packet.Clone). Buffer must not be copied after use or
// accessed concurrently; ownership and synchronization belong to the caller.
// Replacing Packet.Extensions during synchronous forwarding is supported.
// Interceptor attributes are discarded, as they are not owned by Buffer.
type Buffer struct {
	rtp.Packet
	data       [1500]byte
	csrc       []uint32
	extensions []rtp.Extension
}

// Read reads and unmarshals one packet. Its argument can be a *webrtc.TrackRemote
// or any reader with the same Read signature. Read and RTP parse errors are
// returned unchanged, leaving Packet empty. Larger receive MTUs are unsupported.
func (b *Buffer) Read(track interface {
	Read([]byte) (int, interceptor.Attributes, error)
}) error {
	b.Packet = rtp.Packet{}
	n, _, err := track.Read(b.data[:])
	if err != nil {
		return err
	}

	// Keep the parser's slices independently of Packet: a downstream extension
	// mapper may replace Packet.Extensions with its own reusable scratch slice.
	b.CSRC = b.csrc[:0]
	b.Extensions = b.extensions[:0]
	err = b.Packet.Unmarshal(b.data[:n])
	b.csrc, b.extensions = b.CSRC, b.Extensions
	if err != nil {
		b.Packet = rtp.Packet{}
	}
	return err
}
