package rtpbuf

import (
	"bytes"
	"io"
	"testing"

	"github.com/pion/interceptor"
	"github.com/pion/rtp"
)

type datagram []byte

func (d datagram) Read(dst []byte) (int, interceptor.Attributes, error) {
	if d == nil {
		return 0, nil, io.EOF
	}
	return copy(dst, d), nil, nil
}

func TestReadAfterHeaderRewrite(t *testing.T) {
	var b Buffer
	wire := datagram{
		0xb1, 111, 0, 1, 0, 0, 0, 2, 0, 0, 0, 3,
		0, 0, 0, 4, 0xbe, 0xde, 0, 1, 0x10, 7, 0x20, 8,
		0xf8, 1, 2, 0, 2,
	}
	if err := b.Read(wire); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b.Payload, []byte{0xf8, 1, 2}) || len(b.CSRC) != 1 || b.CSRC[0] != 4 {
		t.Fatal("incorrect CSRC or RTP padding")
	}
	// The relay replaces the input extensions with its own mapper scratch.
	out := rtp.Header{}
	if err := out.SetExtension(3, []byte{9}); err != nil {
		t.Fatal(err)
	}
	b.Extensions = out.Extensions
	if err := b.Read(wire); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out.GetExtension(3), []byte{9}) || !bytes.Equal(b.GetExtension(2), []byte{8}) {
		t.Fatal("input parsing reused the output mapper's storage")
	}
	plain := datagram{0x80, 111, 0, 2, 0, 0, 0, 5, 0, 0, 0, 3, 42}
	if err := b.Read(plain); err != nil {
		t.Fatal(err)
	}
	if b.ExtensionProfile != 0 || b.Extension || len(b.Extensions) != 0 || len(b.CSRC) != 0 || b.Padding || !bytes.Equal(b.Payload, []byte{42}) {
		t.Fatal("previous packet leaked into a short packet")
	}
	if err := b.Read(wire[:5]); err == nil || b.Payload != nil {
		t.Fatal("truncated packet exposed stale payload")
	}
	if err := b.Read(datagram(nil)); err != io.EOF {
		t.Fatalf("read error: %v", err)
	}
}
