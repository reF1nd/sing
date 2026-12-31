package deadline

import (
	"bytes"
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type testPacketItem struct {
	payload     []byte
	destination M.Socksaddr
	err         error
	gate        <-chan struct{}
	entered     chan<- struct{}
}

type testTimeoutPacketReader struct {
	items            chan testPacketItem
	setDeadlineCalls atomic.Int32
	onSetDeadline    func(time.Time) error
}

func (r *testTimeoutPacketReader) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	item, ok := <-r.items
	if !ok {
		return M.Socksaddr{}, io.EOF
	}
	if item.entered != nil {
		select {
		case item.entered <- struct{}{}:
		default:
		}
	}
	if item.gate != nil {
		<-item.gate
	}
	if item.err != nil {
		return item.destination, item.err
	}
	if len(item.payload) > buffer.FreeLen() {
		return item.destination, io.ErrShortBuffer
	}
	_, err := buffer.Write(item.payload)
	return item.destination, err
}

func (r *testTimeoutPacketReader) ReadFrom(p []byte) (int, net.Addr, error) {
	return 0, nil, os.ErrInvalid
}

func (r *testTimeoutPacketReader) SetReadDeadline(t time.Time) error {
	r.setDeadlineCalls.Add(1)
	if r.onSetDeadline != nil {
		return r.onSetDeadline(t)
	}
	return os.ErrInvalid
}

type testWithoutReadDeadlineReader struct {
	*testTimeoutPacketReader
}

func (*testWithoutReadDeadlineReader) NeedAdditionalReadDeadline() bool {
	return true
}

type testWrappedTimeoutPacketReader struct {
	TimeoutPacketReader
}

func (r *testWrappedTimeoutPacketReader) Upstream() any {
	return r.TimeoutPacketReader
}

func TestPacketReaderShortBufferRejectedWithoutTruncation(t *testing.T) {
	t.Parallel()

	dest1 := M.SocksaddrFrom(netip.MustParseAddr("1.1.1.1"), 53)
	dest2 := M.SocksaddrFrom(netip.MustParseAddr("8.8.8.8"), 53)
	dest3 := M.SocksaddrFrom(netip.MustParseAddr("9.9.9.9"), 53)

	upstream := &testTimeoutPacketReader{items: make(chan testPacketItem, 4)}
	upstream.items <- testPacketItem{payload: []byte("abcdef"), destination: dest1}
	upstream.items <- testPacketItem{payload: []byte("ok"), destination: dest2}
	upstream.items <- testPacketItem{payload: []byte("123456"), destination: dest3}
	close(upstream.items)

	reader := NewPacketReader(upstream)
	defer reader.Close()
	if err := reader.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}

	// Partial free space (4 bytes headroom + 2 bytes prefix + 2 bytes free < 6 bytes payload).
	smallBuf := buf.NewSize(8)
	defer smallBuf.Release()
	smallBuf.Resize(4, 0)
	_, _ = smallBuf.Write([]byte("XY"))
	gotDest, err := reader.ReadPacket(smallBuf)
	if !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("ReadPacket error = %v, want io.ErrShortBuffer", err)
	}
	if gotDest != dest1 {
		t.Fatalf("destination = %v, want %v", gotDest, dest1)
	}
	if smallBuf.Start() != 4 || string(smallBuf.Bytes()) != "XY" {
		t.Fatalf("destination buffer mutated: start=%d bytes=%q", smallBuf.Start(), smallBuf.Bytes())
	}

	// Next packet must remain readable after io.ErrShortBuffer.
	okBuf := buf.NewSize(32)
	defer okBuf.Release()
	okBuf.Resize(6, 0)
	gotDest, err = reader.ReadPacket(okBuf)
	if err != nil {
		t.Fatalf("next ReadPacket error: %v", err)
	}
	if gotDest != dest2 || okBuf.Start() != 6 || string(okBuf.Bytes()) != "ok" {
		t.Fatalf("next packet = (%v, start=%d, %q), want (%v, 6, %q)", gotDest, okBuf.Start(), okBuf.Bytes(), dest2, "ok")
	}

	// ReadFrom with a short slice must return io.ErrShortBuffer without writing partial bytes.
	dst := []byte("ZZZ")
	n, _, err := reader.ReadFrom(dst)
	if !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("ReadFrom error = %v, want io.ErrShortBuffer", err)
	}
	if n != 0 || !bytes.Equal(dst, []byte("ZZZ")) {
		t.Fatalf("ReadFrom mutated slice: n=%d dst=%q", n, dst)
	}
}

func TestPacketReaderEmptyDatagramAndHeadroom(t *testing.T) {
	t.Parallel()

	dest1 := M.SocksaddrFrom(netip.MustParseAddr("1.1.1.1"), 53)
	dest2 := M.SocksaddrFrom(netip.MustParseAddr("2.2.2.2"), 53)

	upstream := &testTimeoutPacketReader{items: make(chan testPacketItem, 2)}
	upstream.items <- testPacketItem{payload: nil, destination: dest1}
	upstream.items <- testPacketItem{payload: []byte("hello"), destination: dest2}
	close(upstream.items)

	reader := NewPacketReader(upstream)
	defer reader.Close()
	if err := reader.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}

	// Empty datagram into a full buffer succeeds (0 <= 0) without clobbering existing content.
	fullBuf := buf.NewSize(4)
	defer fullBuf.Release()
	_, _ = fullBuf.Write([]byte("1234"))
	gotDest, err := reader.ReadPacket(fullBuf)
	if err != nil {
		t.Fatalf("empty datagram ReadPacket error: %v", err)
	}
	if gotDest != dest1 || string(fullBuf.Bytes()) != "1234" {
		t.Fatalf("empty datagram got (%v, %q), want (%v, %q)", gotDest, fullBuf.Bytes(), dest1, "1234")
	}

	// Non-empty datagram preserves headroom.
	outBuf := buf.NewSize(32)
	defer outBuf.Release()
	outBuf.Resize(8, 0)
	gotDest, err = reader.ReadPacket(outBuf)
	if err != nil {
		t.Fatalf("ReadPacket error: %v", err)
	}
	if gotDest != dest2 || outBuf.Start() != 8 || string(outBuf.Bytes()) != "hello" {
		t.Fatalf("got (%v, start=%d, %q), want (%v, 8, %q)", gotDest, outBuf.Start(), outBuf.Bytes(), dest2, "hello")
	}
}

func TestPacketReaderCachedResultShortBufferAfterTimeout(t *testing.T) {
	t.Parallel()

	dest1 := M.SocksaddrFrom(netip.MustParseAddr("1.1.1.1"), 53)
	dest2 := M.SocksaddrFrom(netip.MustParseAddr("8.8.8.8"), 53)
	gate := make(chan struct{})

	upstream := &testTimeoutPacketReader{items: make(chan testPacketItem, 2)}
	upstream.items <- testPacketItem{payload: []byte("delayed-payload"), destination: dest1, gate: gate}
	upstream.items <- testPacketItem{payload: []byte("after"), destination: dest2}
	close(upstream.items)

	reader := NewPacketReader(upstream)
	defer reader.Close()
	if err := reader.SetReadDeadline(time.Now().Add(30 * time.Millisecond)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}

	firstBuf := buf.NewSize(64)
	defer firstBuf.Release()
	_, err := reader.ReadPacket(firstBuf)
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("timed-out ReadPacket error = %v, want os.ErrDeadlineExceeded", err)
	}

	// Release the in-flight async read so it caches into r.result.
	close(gate)
	if err := reader.SetReadDeadline(time.Time{}); err != nil {
		t.Fatalf("clear SetReadDeadline: %v", err)
	}

	// Wait until the background read has cached r.result.
	pr := reader.(*packetReader)
	deadline := time.Now().Add(2 * time.Second)
	for {
		pr.access.Lock()
		hasResult := pr.result != nil
		pr.access.Unlock()
		if hasResult {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for cached packet result")
		}
		time.Sleep(5 * time.Millisecond)
	}

	smallBuf := buf.NewSize(4)
	defer smallBuf.Release()
	gotDest, err := reader.ReadPacket(smallBuf)
	if !errors.Is(err, io.ErrShortBuffer) {
		t.Fatalf("cached short-buffer ReadPacket error = %v, want io.ErrShortBuffer", err)
	}
	if gotDest != dest1 || smallBuf.Len() != 0 {
		t.Fatalf("cached short-buffer got (%v, len=%d), want (%v, 0)", gotDest, smallBuf.Len(), dest1)
	}

	// Next read should fall through to direct read and deliver dest2 cleanly.
	nextBuf := buf.NewSize(32)
	defer nextBuf.Release()
	gotDest, err = reader.ReadPacket(nextBuf)
	if err != nil {
		t.Fatalf("subsequent ReadPacket error: %v", err)
	}
	if gotDest != dest2 || string(nextBuf.Bytes()) != "after" {
		t.Fatalf("subsequent packet got (%v, %q), want (%v, %q)", gotDest, nextBuf.Bytes(), dest2, "after")
	}
}

func TestPacketReaderMidReadDeadlineWithoutUnderlyingDeadline(t *testing.T) {
	t.Parallel()

	dest1 := M.SocksaddrFrom(netip.MustParseAddr("1.1.1.1"), 53)
	dest2 := M.SocksaddrFrom(netip.MustParseAddr("8.8.8.8"), 53)

	for _, wrapped := range []bool{false, true} {
		name := "direct"
		if wrapped {
			name = "wrapped_upstream"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			gate1 := make(chan struct{})
			entered1 := make(chan struct{}, 1)
			gate2 := make(chan struct{})
			entered2 := make(chan struct{}, 1)

			base := &testTimeoutPacketReader{items: make(chan testPacketItem, 2)}
			base.items <- testPacketItem{payload: []byte("first"), destination: dest1, gate: gate1, entered: entered1}
			base.items <- testPacketItem{payload: []byte("second"), destination: dest2, gate: gate2, entered: entered2}
			close(base.items)

			var raw TimeoutPacketReader = &testWithoutReadDeadlineReader{testTimeoutPacketReader: base}
			if wrapped {
				raw = &testWrappedTimeoutPacketReader{TimeoutPacketReader: raw}
			}

			reader := NewPacketReader(raw)
			defer reader.Close()
			if !reader.ReaderReplaceable() {
				t.Fatal("expected idle reader with zero deadline to be replaceable")
			}

			// First read starts with zero deadline; mid-read immediate SetReadDeadline must wake it.
			errCh := make(chan error, 1)
			go func() {
				b := buf.NewSize(32)
				defer b.Release()
				_, err := reader.ReadPacket(b)
				errCh <- err
			}()

			select {
			case <-entered1:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for first read to enter underlying ReadPacket")
			}
			if reader.ReaderReplaceable() {
				t.Fatal("expected reader with active background read not to be replaceable")
			}
			if err := reader.SetReadDeadline(time.Now()); err != nil {
				t.Fatalf("SetReadDeadline(now): %v", err)
			}
			select {
			case err := <-errCh:
				if !errors.Is(err, os.ErrDeadlineExceeded) {
					t.Fatalf("first ReadPacket error = %v, want os.ErrDeadlineExceeded", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("first ReadPacket did not wake after mid-read SetReadDeadline")
			}
			if calls := base.setDeadlineCalls.Load(); calls != 0 {
				t.Fatalf("underlying SetReadDeadline called %d times, want 0", calls)
			}

			// Extending the deadline and releasing gate1 delivers the buffered packet.
			if err := reader.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
				t.Fatalf("extend SetReadDeadline: %v", err)
			}
			close(gate1)
			out1 := buf.NewSize(32)
			defer out1.Release()
			gotDest, err := reader.ReadPacket(out1)
			if err != nil {
				t.Fatalf("ReadPacket after extend: %v", err)
			}
			if gotDest != dest1 || string(out1.Bytes()) != "first" {
				t.Fatalf("got (%v, %q), want (%v, %q)", gotDest, out1.Bytes(), dest1, "first")
			}

			// Clearing the deadline when idle restores replaceability.
			if err := reader.SetReadDeadline(time.Time{}); err != nil {
				t.Fatalf("clear SetReadDeadline: %v", err)
			}
			if !reader.ReaderReplaceable() {
				t.Fatal("expected idle reader after clearing deadline to be replaceable")
			}

			// Second zero-deadline read must also wake on a mid-read future deadline.
			errCh2 := make(chan error, 1)
			go func() {
				b := buf.NewSize(32)
				defer b.Release()
				_, err := reader.ReadPacket(b)
				errCh2 <- err
			}()

			select {
			case <-entered2:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for second read to enter underlying ReadPacket")
			}
			if err := reader.SetReadDeadline(time.Now().Add(30 * time.Millisecond)); err != nil {
				t.Fatalf("SetReadDeadline(+30ms): %v", err)
			}
			select {
			case err := <-errCh2:
				if !errors.Is(err, os.ErrDeadlineExceeded) {
					t.Fatalf("second ReadPacket error = %v, want os.ErrDeadlineExceeded", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("second ReadPacket did not wake after mid-read future SetReadDeadline")
			}
			if calls := base.setDeadlineCalls.Load(); calls != 0 {
				t.Fatalf("underlying SetReadDeadline called %d times, want 0", calls)
			}

			if err := reader.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
				t.Fatalf("extend second SetReadDeadline: %v", err)
			}
			close(gate2)
			out2 := buf.NewSize(32)
			defer out2.Release()
			gotDest, err = reader.ReadPacket(out2)
			if err != nil {
				t.Fatalf("second ReadPacket after extend: %v", err)
			}
			if gotDest != dest2 || string(out2.Bytes()) != "second" {
				t.Fatalf("got (%v, %q), want (%v, %q)", gotDest, out2.Bytes(), dest2, "second")
			}
		})
	}
}

func TestPacketReaderDirectReadStillForwardsWhenSupported(t *testing.T) {
	t.Parallel()

	gate := make(chan struct{})
	entered := make(chan struct{}, 1)
	forwarded := make(chan struct{}, 1)

	base := &testTimeoutPacketReader{
		items: make(chan testPacketItem, 1),
		onSetDeadline: func(dl time.Time) error {
			if !dl.IsZero() {
				select {
				case forwarded <- struct{}{}:
				default:
				}
				close(gate)
			}
			return nil
		},
	}
	base.items <- testPacketItem{err: os.ErrDeadlineExceeded, gate: gate, entered: entered}
	close(base.items)

	reader := NewPacketReader(base)
	defer reader.Close()
	if !reader.ReaderReplaceable() {
		t.Fatal("expected idle direct reader to be replaceable")
	}
	var _ N.ReaderWithUpstream = reader

	errCh := make(chan error, 1)
	go func() {
		b := buf.NewSize(32)
		defer b.Release()
		_, err := reader.ReadPacket(b)
		errCh <- err
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for direct ReadPacket")
	}
	if err := reader.SetReadDeadline(time.Now()); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	select {
	case <-forwarded:
	case <-time.After(2 * time.Second):
		t.Fatal("expected direct read to forward SetReadDeadline to underlying reader")
	}
	select {
	case err := <-errCh:
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("ReadPacket error = %v, want os.ErrDeadlineExceeded", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for direct ReadPacket return")
	}
}
