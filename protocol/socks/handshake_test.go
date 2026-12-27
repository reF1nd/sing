package socks

import (
	std_bufio "bufio"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing/common/auth"
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/protocol/socks/socks4"
	"github.com/sagernet/sing/protocol/socks/socks5"

	"github.com/stretchr/testify/require"
)

type testSocksHandler struct {
	tcpFn func(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc)
	udpFn func(ctx context.Context, conn N.PacketConn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc)
}

func (h *testSocksHandler) NewConnectionEx(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	if h.tcpFn != nil {
		h.tcpFn(ctx, conn, source, destination, onClose)
	}
}

func (h *testSocksHandler) NewPacketConnectionEx(ctx context.Context, conn N.PacketConn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	if h.udpFn != nil {
		h.udpFn(ctx, conn, source, destination, onClose)
	}
}

type countCloseConn struct {
	net.Conn
	closes atomic.Int32
}

func (c *countCloseConn) Close() error {
	c.closes.Add(1)
	return c.Conn.Close()
}

type handshakeFailureConn struct {
	*countCloseConn
	failures atomic.Int32
	failErr  error
}

func (c *handshakeFailureConn) HandshakeFailure(error) error {
	c.failures.Add(1)
	return c.failErr
}

type trackingPacketConn struct {
	net.PacketConn
	closes atomic.Int32
}

func (c *trackingPacketConn) Close() error {
	c.closes.Add(1)
	return c.PacketConn.Close()
}

type trackingPacketListener struct {
	last *trackingPacketConn
	mu   sync.Mutex
}

func (l *trackingPacketListener) ListenPacket(listenConfig net.ListenConfig, ctx context.Context, network string, address string) (net.PacketConn, error) {
	pc, err := listenConfig.ListenPacket(ctx, network, address)
	if err != nil {
		return nil, err
	}
	tracked := &trackingPacketConn{PacketConn: pc}
	l.mu.Lock()
	l.last = tracked
	l.mu.Unlock()
	return tracked, nil
}

func (l *trackingPacketListener) lastConn() *trackingPacketConn {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.last
}

type writeFailConn struct {
	net.Conn
	failAfter int
	writes    atomic.Int32
}

func (c *writeFailConn) Write(p []byte) (int, error) {
	if int(c.writes.Add(1)) > c.failAfter {
		return 0, errors.New("injected write error")
	}
	return c.Conn.Write(p)
}

type readNotifyConn struct {
	net.Conn
	onRead func()
	once   sync.Once
}

func (c *readNotifyConn) Read(p []byte) (int, error) {
	c.once.Do(func() {
		if c.onRead != nil {
			c.onRead()
		}
	})
	return c.Conn.Read(p)
}

type blockingCloseConn struct {
	net.Conn
	closeEntered chan struct{}
	closeRelease chan struct{}
	closes       atomic.Int32
}

func (c *blockingCloseConn) Close() error {
	if c.closes.Add(1) == 1 {
		close(c.closeEntered)
		<-c.closeRelease
	}
	return c.Conn.Close()
}

func recvWithTimeout[T any](t *testing.T, ch <-chan T, label string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", label)
		var zero T
		return zero
	}
}

func assertPeerClosed(t *testing.T, conn net.Conn, label string) {
	t.Helper()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))
	var b [1]byte
	_, err := conn.Read(b[:])
	require.Error(t, err, "%s should observe peer close", label)
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatalf("%s timed out waiting for peer close: %v", label, err)
	}
}

func newLoopbackTCPPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	accepted := make(chan net.Conn, 1)
	acceptErr := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			acceptErr <- err
			return
		}
		accepted <- conn
	}()

	client, err := net.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	select {
	case server := <-accepted:
		t.Cleanup(func() { _ = server.Close() })
		return client, server
	case err = <-acceptErr:
		require.NoError(t, err)
		return nil, nil
	case <-time.After(3 * time.Second):
		t.Fatal("timed out accepting loopback TCP connection")
		return nil, nil
	}
}

func TestHandleConnectionCancelStages(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name           string
		useShutdownCtx bool
		authenticator  *auth.Authenticator
		sendClient     func(t *testing.T, client net.Conn)
	}{
		{
			name: "version_byte_ctx",
		},
		{
			name:           "version_byte_shutdown_ctx",
			useShutdownCtx: true,
		},
		{
			name: "socks4_partial_request",
			sendClient: func(t *testing.T, client net.Conn) {
				t.Helper()
				require.NoError(t, client.SetDeadline(time.Now().Add(2*time.Second)))
				_, err := client.Write([]byte{socks4.Version, socks4.CommandConnect, 0x00, 0x50})
				require.NoError(t, err)
				require.NoError(t, client.SetDeadline(time.Time{}))
			},
		},
		{
			name:           "socks5_partial_methods",
			useShutdownCtx: true,
			sendClient: func(t *testing.T, client net.Conn) {
				t.Helper()
				require.NoError(t, client.SetDeadline(time.Now().Add(2*time.Second)))
				_, err := client.Write([]byte{socks5.Version, 0x02, socks5.AuthTypeNotRequired})
				require.NoError(t, err)
				require.NoError(t, client.SetDeadline(time.Time{}))
			},
		},
		{
			name:           "socks5_auth_credentials_wait",
			useShutdownCtx: true,
			authenticator:  auth.NewAuthenticator([]auth.User{{Username: "u", Password: "p"}}),
			sendClient: func(t *testing.T, client net.Conn) {
				t.Helper()
				require.NoError(t, client.SetDeadline(time.Now().Add(2*time.Second)))
				_, err := client.Write([]byte{socks5.Version, 0x01, socks5.AuthTypeUsernamePassword})
				require.NoError(t, err)
				var reply [2]byte
				_, err = io.ReadFull(client, reply[:])
				require.NoError(t, err)
				require.Equal(t, []byte{socks5.Version, socks5.AuthTypeUsernamePassword}, reply[:])
				require.NoError(t, client.SetDeadline(time.Time{}))
			},
		},
		{
			name: "socks5_request_wait",
			sendClient: func(t *testing.T, client net.Conn) {
				t.Helper()
				require.NoError(t, client.SetDeadline(time.Now().Add(2*time.Second)))
				_, err := client.Write([]byte{socks5.Version, 0x01, socks5.AuthTypeNotRequired})
				require.NoError(t, err)
				var reply [2]byte
				_, err = io.ReadFull(client, reply[:])
				require.NoError(t, err)
				require.Equal(t, []byte{socks5.Version, socks5.AuthTypeNotRequired}, reply[:])
				require.NoError(t, client.SetDeadline(time.Time{}))
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client, server := newLoopbackTCPPair(t)
			counted := &countCloseConn{Conn: server}

			enteredRead := make(chan struct{})
			wrapped := &readNotifyConn{
				Conn: counted,
				onRead: func() {
					close(enteredRead)
				},
			}

			connCtx, cancelConn := context.WithCancel(t.Context())
			defer cancelConn()
			shutdownCtx, cancelShutdown := context.WithCancel(t.Context())
			defer cancelShutdown()

			var handlerCalled atomic.Bool
			handler := &testSocksHandler{
				tcpFn: func(context.Context, net.Conn, M.Socksaddr, M.Socksaddr, N.CloseHandlerFunc) {
					handlerCalled.Store(true)
				},
				udpFn: func(context.Context, N.PacketConn, M.Socksaddr, M.Socksaddr, N.CloseHandlerFunc) {
					handlerCalled.Store(true)
				},
			}

			var onCloseCount atomic.Int32
			onCloseErrCh := make(chan error, 1)
			done := make(chan error, 1)
			go func() {
				if tc.useShutdownCtx {
					done <- ServeConnectionEx(connCtx, shutdownCtx, wrapped, std_bufio.NewReader(wrapped), tc.authenticator, handler, nil, time.Minute, M.SocksaddrFromNet(server.RemoteAddr()), func(it error) {
						onCloseCount.Add(1)
						onCloseErrCh <- it
					})
				} else {
					done <- HandleConnectionEx(connCtx, wrapped, std_bufio.NewReader(wrapped), tc.authenticator, handler, nil, time.Minute, M.SocksaddrFromNet(server.RemoteAddr()), nil)
				}
			}()

			recvWithTimeout(t, enteredRead, "server start reading")

			if tc.sendClient != nil {
				tc.sendClient(t, client)
			}
			// Give the server a brief moment to block on the next read.
			time.Sleep(20 * time.Millisecond)

			if tc.useShutdownCtx {
				cancelShutdown()
			} else {
				cancelConn()
			}

			err := recvWithTimeout(t, done, "SOCKS handshake exit")
			require.ErrorIs(t, err, context.Canceled)
			require.NotErrorIs(t, err, net.ErrClosed)
			require.False(t, handlerCalled.Load())
			require.Equal(t, int32(1), counted.closes.Load())
			if tc.useShutdownCtx {
				require.NoError(t, connCtx.Err())
				require.Equal(t, int32(1), onCloseCount.Load())
				onCloseErr := recvWithTimeout(t, onCloseErrCh, "onClose error")
				require.ErrorIs(t, onCloseErr, context.Canceled)
				require.NotErrorIs(t, onCloseErr, net.ErrClosed)
			}
		})
	}
}

func TestServeConnectionHandshakeFailureReportingAndSingleClose(t *testing.T) {
	t.Parallel()

	t.Run("invalid_version_reports_handshake_failure_once", func(t *testing.T) {
		t.Parallel()
		client, server := newLoopbackTCPPair(t)
		counted := &countCloseConn{Conn: server}
		reporter := &handshakeFailureConn{countCloseConn: counted}

		var onCloseCount atomic.Int32
		done := make(chan error, 1)
		go func() {
			done <- ServeConnectionEx(t.Context(), t.Context(), reporter, std_bufio.NewReader(reporter), nil, &testSocksHandler{}, nil, time.Minute, M.SocksaddrFromNet(server.RemoteAddr()), func(error) {
				onCloseCount.Add(1)
			})
		}()

		require.NoError(t, client.SetDeadline(time.Now().Add(2*time.Second)))
		_, err := client.Write([]byte{0x99})
		require.NoError(t, err)

		err = recvWithTimeout(t, done, "invalid version exit")
		require.Error(t, err)
		require.Equal(t, int32(1), reporter.failures.Load())
		require.Equal(t, int32(1), counted.closes.Load())
		require.Equal(t, int32(1), onCloseCount.Load())
	})

	t.Run("socks5_auth_failure_reports_handshake_failure_once", func(t *testing.T) {
		t.Parallel()
		client, server := newLoopbackTCPPair(t)
		counted := &countCloseConn{Conn: server}
		reporter := &handshakeFailureConn{countCloseConn: counted}
		authenticator := auth.NewAuthenticator([]auth.User{{Username: "u", Password: "p"}})

		var onCloseCount atomic.Int32
		done := make(chan error, 1)
		go func() {
			done <- ServeConnectionEx(t.Context(), t.Context(), reporter, std_bufio.NewReader(reporter), authenticator, &testSocksHandler{}, nil, time.Minute, M.SocksaddrFromNet(server.RemoteAddr()), func(error) {
				onCloseCount.Add(1)
			})
		}()

		require.NoError(t, client.SetDeadline(time.Now().Add(2*time.Second)))
		_, err := client.Write([]byte{socks5.Version, 0x01, socks5.AuthTypeNotRequired})
		require.NoError(t, err)
		var reply [2]byte
		_, err = io.ReadFull(client, reply[:])
		require.NoError(t, err)
		require.Equal(t, []byte{socks5.Version, socks5.AuthTypeNoAcceptedMethods}, reply[:])

		err = recvWithTimeout(t, done, "auth failure exit")
		require.Error(t, err)
		require.Equal(t, int32(1), reporter.failures.Load())
		require.Equal(t, int32(1), counted.closes.Load())
		require.Equal(t, int32(1), onCloseCount.Load())
	})

	t.Run("handshake_failure_error_still_closes_once", func(t *testing.T) {
		t.Parallel()
		client, server := newLoopbackTCPPair(t)
		counted := &countCloseConn{Conn: server}
		reporter := &handshakeFailureConn{
			countCloseConn: counted,
			failErr:        os.ErrInvalid,
		}

		var onCloseCount atomic.Int32
		onCloseErrCh := make(chan error, 1)
		done := make(chan error, 1)
		go func() {
			done <- ServeConnectionEx(t.Context(), t.Context(), reporter, std_bufio.NewReader(reporter), nil, &testSocksHandler{}, nil, time.Minute, M.SocksaddrFromNet(server.RemoteAddr()), func(it error) {
				onCloseCount.Add(1)
				onCloseErrCh <- it
			})
		}()

		require.NoError(t, client.SetDeadline(time.Now().Add(2*time.Second)))
		_, err := client.Write([]byte{0x99})
		require.NoError(t, err)

		err = recvWithTimeout(t, done, "handshake failure error exit")
		require.ErrorIs(t, err, os.ErrInvalid)
		require.NotErrorIs(t, err, net.ErrClosed)
		require.Equal(t, int32(1), reporter.failures.Load())
		require.Equal(t, int32(1), counted.closes.Load())
		require.Equal(t, int32(1), onCloseCount.Load())
		onCloseErr := recvWithTimeout(t, onCloseErrCh, "handshake failure onClose err")
		require.ErrorIs(t, onCloseErr, os.ErrInvalid)
		require.NotErrorIs(t, onCloseErr, net.ErrClosed)
	})
}

func TestHandleConnectionCancelBlockedWrite(t *testing.T) {
	t.Parallel()
	client, server := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	counted := &countCloseConn{Conn: server}

	connCtx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var onCloseCount atomic.Int32
	done := make(chan error, 1)
	go func() {
		done <- ServeConnectionEx(connCtx, nil, counted, std_bufio.NewReader(counted), nil, &testSocksHandler{}, nil, time.Minute, M.Socksaddr{}, func(error) {
			onCloseCount.Add(1)
		})
	}()

	// Send SOCKS5 auth request; do NOT read the server's auth response so net.Pipe Write blocks.
	require.NoError(t, client.SetWriteDeadline(time.Now().Add(2*time.Second)))
	_, err := client.Write([]byte{socks5.Version, 0x01, socks5.AuthTypeNotRequired})
	require.NoError(t, err)
	time.Sleep(20 * time.Millisecond)

	cancel()
	err = recvWithTimeout(t, done, "SOCKS blocked write exit")
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, int32(1), counted.closes.Load())
	require.Equal(t, int32(1), onCloseCount.Load())
}

func TestHandleConnectionUDPAssociateCancelAndLeakFix(t *testing.T) {
	t.Parallel()

	t.Run("cancel_waiting_first_packet", func(t *testing.T) {
		t.Parallel()
		client, server := newLoopbackTCPPair(t)
		countedTCP := &countCloseConn{Conn: server}
		pktListener := &trackingPacketListener{}
		connCtx := t.Context()
		shutdownCtx, cancelShutdown := context.WithCancel(t.Context())
		defer cancelShutdown()

		var udpCalled atomic.Bool
		handler := &testSocksHandler{
			udpFn: func(context.Context, N.PacketConn, M.Socksaddr, M.Socksaddr, N.CloseHandlerFunc) {
				udpCalled.Store(true)
			},
		}

		var onCloseCount atomic.Int32
		onCloseErrCh := make(chan error, 1)
		done := make(chan error, 1)
		go func() {
			done <- ServeConnectionEx(connCtx, shutdownCtx, countedTCP, std_bufio.NewReader(countedTCP), nil, handler, pktListener, 5*time.Minute, M.SocksaddrFromNet(server.RemoteAddr()), func(it error) {
				onCloseCount.Add(1)
				onCloseErrCh <- it
			})
		}()

		require.NoError(t, client.SetDeadline(time.Now().Add(2*time.Second)))
		resp, err := ClientHandshake5(client, socks5.CommandUDPAssociate, M.ParseSocksaddrHostPort("0.0.0.0", 0), "", "")
		require.NoError(t, err)
		require.Equal(t, socks5.ReplyCodeSuccess, resp.ReplyCode)
		require.NoError(t, client.SetDeadline(time.Time{}))

		// Cancel shutdownCtx without sending any UDP packet or closing TCP client.
		start := time.Now()
		cancelShutdown()
		err = recvWithTimeout(t, done, "SOCKS5 UDP associate cancel exit")
		require.ErrorIs(t, err, context.Canceled)
		require.NotErrorIs(t, err, net.ErrClosed)
		require.Less(t, time.Since(start), 2*time.Second)
		require.False(t, udpCalled.Load())
		require.Equal(t, int32(1), countedTCP.closes.Load())
		require.NotNil(t, pktListener.lastConn())
		require.Equal(t, int32(1), pktListener.lastConn().closes.Load())
		require.Equal(t, int32(1), onCloseCount.Load())
		onCloseErr := recvWithTimeout(t, onCloseErrCh, "UDP associate onClose error")
		require.ErrorIs(t, onCloseErr, context.Canceled)
		require.NotErrorIs(t, onCloseErr, net.ErrClosed)

		// Verify TCP control connection was closed by server (and did not merely time out).
		assertPeerClosed(t, client, "SOCKS5 UDP control TCP")
	})

	t.Run("client_tcp_close_waiting_first_packet_closes_once", func(t *testing.T) {
		t.Parallel()
		client, server := newLoopbackTCPPair(t)
		countedTCP := &countCloseConn{Conn: server}
		pktListener := &trackingPacketListener{}

		var onCloseCount atomic.Int32
		done := make(chan error, 1)
		go func() {
			done <- ServeConnectionEx(t.Context(), t.Context(), countedTCP, std_bufio.NewReader(countedTCP), nil, &testSocksHandler{}, pktListener, 5*time.Minute, M.SocksaddrFromNet(server.RemoteAddr()), func(error) {
				onCloseCount.Add(1)
			})
		}()

		require.NoError(t, client.SetDeadline(time.Now().Add(2*time.Second)))
		resp, err := ClientHandshake5(client, socks5.CommandUDPAssociate, M.ParseSocksaddrHostPort("0.0.0.0", 0), "", "")
		require.NoError(t, err)
		require.Equal(t, socks5.ReplyCodeSuccess, resp.ReplyCode)

		require.NoError(t, client.Close())
		err = recvWithTimeout(t, done, "SOCKS5 UDP associate TCP EOF exit")
		require.Error(t, err)
		require.Equal(t, int32(1), countedTCP.closes.Load())
		require.NotNil(t, pktListener.lastConn())
		require.Equal(t, int32(1), pktListener.lastConn().closes.Load())
		require.Equal(t, int32(1), onCloseCount.Load())
	})

	t.Run("write_response_failure_closes_udp_and_tcp_once", func(t *testing.T) {
		t.Parallel()
		client, server := newLoopbackTCPPair(t)
		countedTCP := &countCloseConn{Conn: server}
		pktListener := &trackingPacketListener{}
		// Fail on the 2nd write (1st write is SOCKS5 auth reply, 2nd is UDP ASSOCIATE reply).
		failing := &writeFailConn{Conn: countedTCP, failAfter: 1}

		var onCloseCount atomic.Int32
		done := make(chan error, 1)
		go func() {
			done <- ServeConnectionEx(t.Context(), t.Context(), failing, std_bufio.NewReader(failing), nil, &testSocksHandler{}, pktListener, time.Minute, M.SocksaddrFromNet(server.RemoteAddr()), func(error) {
				onCloseCount.Add(1)
			})
		}()

		require.NoError(t, client.SetDeadline(time.Now().Add(2*time.Second)))
		_, err := client.Write([]byte{socks5.Version, 0x01, socks5.AuthTypeNotRequired})
		require.NoError(t, err)
		var authReply [2]byte
		_, err = io.ReadFull(client, authReply[:])
		require.NoError(t, err)
		require.NoError(t, socks5.WriteRequest(client, socks5.Request{
			Command:     socks5.CommandUDPAssociate,
			Destination: M.ParseSocksaddrHostPort("0.0.0.0", 0),
		}))

		err = recvWithTimeout(t, done, "WriteResponse failure exit")
		require.Error(t, err)
		require.Contains(t, err.Error(), "write response")
		require.Equal(t, int32(1), countedTCP.closes.Load())
		require.NotNil(t, pktListener.lastConn())
		require.Equal(t, int32(1), pktListener.lastConn().closes.Load())
		require.Equal(t, int32(1), onCloseCount.Load())
	})
}

func TestHandleConnectionHandoffSafety(t *testing.T) {
	t.Parallel()

	t.Run("socks5_connect_handoff_survives_shutdown_cancel", func(t *testing.T) {
		t.Parallel()
		client, server := newLoopbackTCPPair(t)
		countedTCP := &countCloseConn{Conn: server}
		connCtx := t.Context()
		shutdownCtx, cancelShutdown := context.WithCancel(t.Context())
		defer cancelShutdown()

		var onCloseCount atomic.Int32
		inHandler := make(chan struct{})
		releaseHandler := make(chan struct{})
		handedConnCh := make(chan net.Conn, 1)
		handedCtxCh := make(chan context.Context, 1)
		handedOnCloseCh := make(chan N.CloseHandlerFunc, 1)
		handler := &testSocksHandler{
			tcpFn: func(ctx context.Context, conn net.Conn, _ M.Socksaddr, _ M.Socksaddr, onClose N.CloseHandlerFunc) {
				handedCtxCh <- ctx
				handedConnCh <- conn
				handedOnCloseCh <- onClose
				close(inHandler)
				// Stay inside NewConnectionEx while shutdownCtx is canceled so we prove
				// guard.handoff() disarmed cancellation BEFORE invoking handler (not via defer release).
				<-releaseHandler
			},
		}

		done := make(chan error, 1)
		go func() {
			done <- ServeConnectionEx(connCtx, shutdownCtx, countedTCP, std_bufio.NewReader(countedTCP), nil, handler, nil, time.Minute, M.SocksaddrFromNet(server.RemoteAddr()), func(error) {
				onCloseCount.Add(1)
			})
		}()

		require.NoError(t, client.SetDeadline(time.Now().Add(3*time.Second)))
		_, err := client.Write([]byte{socks5.Version, 0x01, socks5.AuthTypeNotRequired})
		require.NoError(t, err)
		var authReply [2]byte
		_, err = io.ReadFull(client, authReply[:])
		require.NoError(t, err)
		require.NoError(t, socks5.WriteRequest(client, socks5.Request{
			Command:     socks5.CommandConnect,
			Destination: M.ParseSocksaddrHostPort("127.0.0.1", 8080),
		}))

		recvWithTimeout(t, inHandler, "SOCKS5 connect handler start")

		// Cancel shutdownCtx WHILE handler.NewConnectionEx is still in flight.
		cancelShutdown()
		time.Sleep(25 * time.Millisecond)
		close(releaseHandler)

		err = recvWithTimeout(t, done, "SOCKS5 connect completion")
		require.NoError(t, err)

		handedConn := recvWithTimeout(t, handedConnCh, "handed TCP conn")
		handedCtx := recvWithTimeout(t, handedCtxCh, "handed TCP ctx")
		handedOnClose := recvWithTimeout(t, handedOnCloseCh, "handed TCP onClose")
		t.Cleanup(func() { _ = handedConn.Close() })
		require.NoError(t, handedCtx.Err())
		require.Equal(t, int32(0), countedTCP.closes.Load())
		require.Equal(t, int32(0), onCloseCount.Load())

		// Trigger LazyConn handshake success by writing payload from handler to client.
		require.NoError(t, client.SetDeadline(time.Now().Add(5*time.Second)))
		require.NoError(t, handedConn.SetDeadline(time.Now().Add(5*time.Second)))
		_, err = handedConn.Write([]byte("hello"))
		require.NoError(t, err)
		// Client first receives SOCKS5 connect response, then "hello".
		clientReader := std_bufio.NewReader(client)
		resp, err := socks5.ReadResponse(clientReader)
		require.NoError(t, err)
		require.Equal(t, socks5.ReplyCodeSuccess, resp.ReplyCode)
		payload := make([]byte, 5)
		_, err = io.ReadFull(clientReader, payload)
		require.NoError(t, err)
		require.Equal(t, "hello", string(payload))

		require.NoError(t, handedConn.Close())
		require.Equal(t, int32(1), countedTCP.closes.Load())
		handedOnClose(nil)
		require.Equal(t, int32(1), onCloseCount.Load())
	})

	t.Run("socks5_udp_associate_handoff_survives_shutdown_cancel", func(t *testing.T) {
		t.Parallel()
		client, server := newLoopbackTCPPair(t)
		countedTCP := &countCloseConn{Conn: server}
		pktListener := &trackingPacketListener{}
		connCtx := t.Context()
		shutdownCtx, cancelShutdown := context.WithCancel(t.Context())
		defer cancelShutdown()

		var onCloseCount atomic.Int32
		handedPktCh := make(chan N.PacketConn, 1)
		handedCtxCh := make(chan context.Context, 1)
		handler := &testSocksHandler{
			udpFn: func(ctx context.Context, conn N.PacketConn, _ M.Socksaddr, _ M.Socksaddr, _ N.CloseHandlerFunc) {
				handedCtxCh <- ctx
				handedPktCh <- conn
			},
		}

		done := make(chan error, 1)
		go func() {
			done <- ServeConnectionEx(connCtx, shutdownCtx, countedTCP, std_bufio.NewReader(countedTCP), nil, handler, pktListener, 5*time.Second, M.SocksaddrFromNet(server.RemoteAddr()), func(error) {
				onCloseCount.Add(1)
			})
		}()

		require.NoError(t, client.SetDeadline(time.Now().Add(3*time.Second)))
		resp, err := ClientHandshake5(client, socks5.CommandUDPAssociate, M.ParseSocksaddrHostPort("0.0.0.0", 0), "", "")
		require.NoError(t, err)
		require.Equal(t, socks5.ReplyCodeSuccess, resp.ReplyCode)
		require.NoError(t, client.SetDeadline(time.Time{}))

		udpClient, err := net.DialUDP("udp", nil, resp.Bind.UDPAddr())
		require.NoError(t, err)
		t.Cleanup(func() { _ = udpClient.Close() })
		require.NoError(t, udpClient.SetDeadline(time.Now().Add(3*time.Second)))

		// Send first SOCKS5 UDP packet: RSV(2) + FRAG(1) + ATYP(1=IPv4) + 1.1.1.1 + port(53) + "ping"
		pkt1 := []byte{0, 0, 0, 1, 1, 1, 1, 1, 0, 53, 'p', 'i', 'n', 'g'}
		_, err = udpClient.Write(pkt1)
		require.NoError(t, err)

		err = recvWithTimeout(t, done, "SOCKS5 UDP associate handoff")
		require.NoError(t, err)

		handedPkt := recvWithTimeout(t, handedPktCh, "handed UDP PacketConn")
		handedCtx := recvWithTimeout(t, handedCtxCh, "handed UDP ctx")
		t.Cleanup(func() { _ = handedPkt.Close() })

		cancelShutdown()
		time.Sleep(25 * time.Millisecond)
		require.NoError(t, handedCtx.Err())
		require.Equal(t, int32(0), countedTCP.closes.Load())
		require.NotNil(t, pktListener.lastConn())
		require.Equal(t, int32(0), pktListener.lastConn().closes.Load())
		require.Equal(t, int32(0), onCloseCount.Load())

		require.NoError(t, handedPkt.SetDeadline(time.Now().Add(3*time.Second)))

		// 1. Read cached first packet.
		b1 := buf.NewPacket()
		defer b1.Release()
		dest1, err := handedPkt.ReadPacket(b1)
		require.NoError(t, err)
		require.Equal(t, "1.1.1.1:53", dest1.String())
		require.Equal(t, "ping", string(b1.Bytes()))

		// 2. Send a SECOND real UDP packet after shutdown cancel to prove the underlying
		// UDP socket (not just CachedPacketConn) is still live!
		pkt2 := []byte{0, 0, 0, 1, 1, 1, 1, 1, 0, 53, 'p', 'o', 'n', 'g', '2'}
		_, err = udpClient.Write(pkt2)
		require.NoError(t, err)
		b2 := buf.NewPacket()
		defer b2.Release()
		dest2, err := handedPkt.ReadPacket(b2)
		require.NoError(t, err)
		require.Equal(t, "1.1.1.1:53", dest2.String())
		require.Equal(t, "pong2", string(b2.Bytes()))

		// 3. Send a reply packet back from handler to udpClient.
		replyBuf := buf.NewPacket()
		_, err = replyBuf.WriteString("reply2")
		require.NoError(t, err)
		require.NoError(t, handedPkt.WritePacket(replyBuf, M.ParseSocksaddrHostPort("1.1.1.1", 53)))

		rawReply := make([]byte, 64)
		n, err := udpClient.Read(rawReply)
		require.NoError(t, err)
		require.Equal(t, []byte{0, 0, 0, 1, 1, 1, 1, 1, 0, 53, 'r', 'e', 'p', 'l', 'y', '2'}, rawReply[:n])

		// 4. Closing handedPkt must close both UDP and TCP sockets exactly once (even after tcpMonitor unblocks).
		require.NoError(t, handedPkt.Close())
		assertPeerClosed(t, client, "SOCKS5 UDP control TCP after handler close")
		// Give tcpMonitor a brief window to finish its deferred Close() call.
		time.Sleep(20 * time.Millisecond)
		require.Equal(t, int32(1), countedTCP.closes.Load())
		require.Equal(t, int32(1), pktListener.lastConn().closes.Load())
	})

	t.Run("precanceled_context_never_invokes_handler", func(t *testing.T) {
		t.Parallel()
		_, server := newLoopbackTCPPair(t)
		countedTCP := &countCloseConn{Conn: server}
		connCtx, cancel := context.WithCancel(t.Context())
		cancel()

		var called atomic.Bool
		var onCloseCount atomic.Int32
		handler := &testSocksHandler{
			tcpFn: func(context.Context, net.Conn, M.Socksaddr, M.Socksaddr, N.CloseHandlerFunc) {
				called.Store(true)
			},
		}
		err := ServeConnectionEx(connCtx, nil, countedTCP, std_bufio.NewReader(countedTCP), nil, handler, nil, time.Minute, M.Socksaddr{}, func(error) {
			onCloseCount.Add(1)
		})
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, called.Load())
		require.Equal(t, int32(1), countedTCP.closes.Load())
		require.Equal(t, int32(1), onCloseCount.Load())
	})

	t.Run("guard_handoff_waits_for_in_flight_cancel_close", func(t *testing.T) {
		t.Parallel()
		_, server := newLoopbackTCPPair(t)
		blocking := &blockingCloseConn{
			Conn:         server,
			closeEntered: make(chan struct{}),
			closeRelease: make(chan struct{}),
		}
		ctx, cancel := context.WithCancel(t.Context())
		guard := newConnGuard(ctx, nil, sync.OnceValue(blocking.Close))

		cancel()
		recvWithTimeout(t, blocking.closeEntered, "cancel callback enter Close")

		handoffDone := make(chan error, 1)
		go func() {
			handoffDone <- guard.handoff()
		}()

		select {
		case err := <-handoffDone:
			t.Fatalf("handoff returned before in-flight Close finished: %v", err)
		case <-time.After(40 * time.Millisecond):
		}

		close(blocking.closeRelease)
		err := recvWithTimeout(t, handoffDone, "handoff after Close release")
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, int32(1), blocking.closes.Load())
	})
}
