package udpnat

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type testHandlerEx chan N.PacketConn

func (h testHandlerEx) NewPacketConnectionEx(ctx context.Context, conn N.PacketConn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	h <- conn
}

type testDiscardWriter struct{}

func (testDiscardWriter) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	buffer.Release()
	return nil
}

func TestConnReadPacketEmptyDatagrams(t *testing.T) {
	t.Parallel()

	handler := make(testHandlerEx, 1)
	service := NewEx[M.Socksaddr](60, handler)
	source := M.ParseSocksaddr("10.0.0.1:1000")
	destinations := []M.Socksaddr{
		M.ParseSocksaddr("1.1.1.1:53"),
		M.ParseSocksaddr("2.2.2.2:53"),
		M.ParseSocksaddr("3.3.3.3:53"),
		M.ParseSocksaddr("4.4.4.4:53"),
	}
	payloads := [][]byte{
		nil,
		[]byte("A"),
		nil,
		[]byte("B"),
	}

	ctx := t.Context()
	for i := range payloads {
		packet := buf.NewPacket()
		if len(payloads[i]) > 0 {
			_, _ = packet.Write(payloads[i])
		}
		service.NewPacketEx(ctx, source, packet, source, destinations[i], func(natConn N.PacketConn) N.PacketWriter {
			return testDiscardWriter{}
		})
	}

	conn := <-handler
	defer conn.Close()

	for i := range payloads {
		buffer := buf.NewSize(64)
		buffer.Resize(8, 0)
		dest, err := conn.ReadPacket(buffer)
		if err != nil {
			buffer.Release()
			t.Fatalf("packet %d: unexpected ReadPacket error: %v", i, err)
		}
		if dest != destinations[i] {
			buffer.Release()
			t.Fatalf("packet %d: destination = %v, want %v", i, dest, destinations[i])
		}
		if start := buffer.Start(); start != 8 {
			buffer.Release()
			t.Fatalf("packet %d: start = %d, want 8", i, start)
		}
		if got := string(buffer.Bytes()); got != string(payloads[i]) {
			buffer.Release()
			t.Fatalf("packet %d: payload = %q, want %q", i, got, payloads[i])
		}
		buffer.Release()
	}

	// Verify full buffer still returns io.ErrShortBuffer.
	fullPacket := buf.NewPacket()
	_, _ = fullPacket.Write([]byte("C"))
	service.NewPacketEx(ctx, source, fullPacket, source, destinations[0], func(natConn N.PacketConn) N.PacketWriter {
		return testDiscardWriter{}
	})
	fullBuf := buf.NewSize(4)
	_, _ = fullBuf.Write([]byte("1234"))
	_, err := conn.ReadPacket(fullBuf)
	fullBuf.Release()
	if !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("full buffer ReadPacket error = %v, want io.ErrShortBuffer", err)
	}
}
