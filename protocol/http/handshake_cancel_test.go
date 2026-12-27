package http

import (
	std_bufio "bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing/common/auth"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type funcTCPHandler func(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc)

func (f funcTCPHandler) NewConnectionEx(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	f(ctx, conn, source, destination, onClose)
}

type countCloseConn struct {
	net.Conn
	closes atomic.Int32
}

func (c *countCloseConn) Close() error {
	c.closes.Add(1)
	return c.Conn.Close()
}

func (c *countCloseConn) Upstream() any {
	return c.Conn
}

func (c *countCloseConn) ReaderReplaceable() bool {
	return true
}

func (c *countCloseConn) WriterReplaceable() bool {
	return true
}

type readNotifyHTTPConn struct {
	net.Conn
	onRead func()
	once   sync.Once
}

func (c *readNotifyHTTPConn) Read(p []byte) (int, error) {
	c.once.Do(func() {
		if c.onRead != nil {
			c.onRead()
		}
	})
	return c.Conn.Read(p)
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

func newLoopbackHTTPPair(t *testing.T) (net.Conn, net.Conn) {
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

func TestServeConnectionCancelOnIdleAndPartialRequest(t *testing.T) {
	t.Parallel()

	t.Run("partial_request_shutdown_ctx", func(t *testing.T) {
		t.Parallel()
		client, server := newLoopbackHTTPPair(t)
		counted := &countCloseConn{Conn: server}
		entered := make(chan struct{})
		wrapped := &readNotifyHTTPConn{Conn: counted, onRead: func() { close(entered) }}

		connCtx := t.Context()
		shutdownCtx, cancelShutdown := context.WithCancel(t.Context())
		defer cancelShutdown()

		var onCloseCount atomic.Int32
		done := make(chan error, 1)
		go func() {
			done <- ServeConnectionEx(connCtx, shutdownCtx, wrapped, NewReader(wrapped), nil, funcTCPHandler(func(context.Context, net.Conn, M.Socksaddr, M.Socksaddr, N.CloseHandlerFunc) {}), M.SocksaddrFromNet(server.RemoteAddr()), func(error) {
				onCloseCount.Add(1)
			})
		}()

		recvWithTimeout(t, entered, "server start reading")
		require.NoError(t, client.SetDeadline(time.Now().Add(2*time.Second)))
		_, err := client.Write([]byte("GET http://example.com/"))
		require.NoError(t, err)
		require.NoError(t, client.SetDeadline(time.Time{}))
		time.Sleep(20 * time.Millisecond)

		cancelShutdown()
		err = recvWithTimeout(t, done, "HTTP partial request cancel exit")
		require.ErrorIs(t, err, context.Canceled)
		require.NoError(t, connCtx.Err())
		require.Equal(t, int32(1), counted.closes.Load())
		require.Equal(t, int32(1), onCloseCount.Load())
	})

	t.Run("keepalive_idle_after_response", func(t *testing.T) {
		t.Parallel()
		backendLn, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = backendLn.Close() })
		go func() {
			for {
				c, acceptErr := backendLn.Accept()
				if acceptErr != nil {
					return
				}
				go func() {
					defer c.Close()
					_ = c.SetDeadline(time.Now().Add(5 * time.Second))
					req, readErr := http.ReadRequest(std_bufio.NewReader(c))
					if readErr != nil {
						return
					}
					_, _ = io.Copy(io.Discard, req.Body)
					_, _ = c.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"))
				}()
			}
		}()

		client, server := newLoopbackHTTPPair(t)
		counted := &countCloseConn{Conn: server}
		shutdownCtx, cancelShutdown := context.WithCancel(t.Context())
		defer cancelShutdown()

		handler := funcTCPHandler(func(ctx context.Context, conn net.Conn, _ M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
			backend, dialErr := net.Dial("tcp", destination.String())
			if dialErr != nil {
				_ = conn.Close()
				if onClose != nil {
					onClose(dialErr)
				}
				return
			}
			var wg sync.WaitGroup
			wg.Go(func() {
				_, _ = io.Copy(backend, conn)
				_ = backend.Close()
			})
			_, _ = io.Copy(conn, backend)
			_ = conn.Close()
			wg.Wait()
			if onClose != nil {
				onClose(nil)
			}
		})

		var onCloseCount atomic.Int32
		done := make(chan error, 1)
		go func() {
			done <- ServeConnectionEx(t.Context(), shutdownCtx, counted, NewReader(counted), nil, handler, M.SocksaddrFromNet(server.RemoteAddr()), func(error) {
				onCloseCount.Add(1)
			})
		}()

		backend := backendLn.Addr().String()
		require.NoError(t, client.SetDeadline(time.Now().Add(5*time.Second)))
		_, err = fmt.Fprintf(client, "GET http://%s/hello HTTP/1.1\r\nHost: %s\r\nProxy-Connection: keep-alive\r\n\r\n", backend, backend)
		require.NoError(t, err)
		resp, err := http.ReadResponse(std_bufio.NewReader(client), nil)
		require.NoError(t, err)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, "ok", string(body))
		require.NoError(t, client.SetDeadline(time.Time{}))

		// Keep client open and idle, then cancel shutdownCtx.
		time.Sleep(20 * time.Millisecond)
		cancelShutdown()
		err = recvWithTimeout(t, done, "keep-alive idle cancel exit")
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, int32(1), counted.closes.Load())
		require.Equal(t, int32(1), onCloseCount.Load())
	})

	t.Run("auth_407_keepalive_then_cancel", func(t *testing.T) {
		t.Parallel()
		client, server := newLoopbackHTTPPair(t)
		shutdownCtx, cancelShutdown := context.WithCancel(t.Context())
		defer cancelShutdown()

		authenticator := auth.NewAuthenticator([]auth.User{{Username: "u", Password: "p"}})
		done := make(chan error, 1)
		go func() {
			done <- ServeConnectionEx(t.Context(), shutdownCtx, server, NewReader(server), authenticator, funcTCPHandler(func(context.Context, net.Conn, M.Socksaddr, M.Socksaddr, N.CloseHandlerFunc) {}), M.SocksaddrFromNet(server.RemoteAddr()), nil)
		}()

		require.NoError(t, client.SetDeadline(time.Now().Add(5*time.Second)))
		_, err := client.Write([]byte("GET http://example.com/ HTTP/1.1\r\nHost: example.com\r\nProxy-Connection: keep-alive\r\n\r\n"))
		require.NoError(t, err)
		resp, err := http.ReadResponse(std_bufio.NewReader(client), nil)
		require.NoError(t, err)
		require.Equal(t, http.StatusProxyAuthRequired, resp.StatusCode)
		_, _ = io.Copy(io.Discard, resp.Body)
		require.NoError(t, client.SetDeadline(time.Time{}))

		time.Sleep(20 * time.Millisecond)
		cancelShutdown()
		err = recvWithTimeout(t, done, "407 keep-alive cancel exit")
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestServeConnectionNonKeepAliveForwardAndLegacyContract(t *testing.T) {
	t.Parallel()

	startBackend := func(t *testing.T) string {
		t.Helper()
		backendLn, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = backendLn.Close() })
		go func() {
			for {
				c, acceptErr := backendLn.Accept()
				if acceptErr != nil {
					return
				}
				go func() {
					defer c.Close()
					_ = c.SetDeadline(time.Now().Add(5 * time.Second))
					req, readErr := http.ReadRequest(std_bufio.NewReader(c))
					if readErr != nil {
						return
					}
					_, _ = io.Copy(io.Discard, req.Body)
					_, _ = c.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"))
				}()
			}
		}()
		return backendLn.Addr().String()
	}

	dialHandler := funcTCPHandler(func(_ context.Context, conn net.Conn, _ M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
		backend, dialErr := net.Dial("tcp", destination.String())
		if dialErr != nil {
			_ = conn.Close()
			if onClose != nil {
				onClose(dialErr)
			}
			return
		}
		var wg sync.WaitGroup
		wg.Go(func() {
			_, _ = io.Copy(backend, conn)
			_ = backend.Close()
		})
		_, _ = io.Copy(conn, backend)
		_ = conn.Close()
		wg.Wait()
		if onClose != nil {
			onClose(nil)
		}
	})

	t.Run("serve_connection_non_keepalive_calls_onclose_and_closes_once", func(t *testing.T) {
		t.Parallel()
		backend := startBackend(t)
		client, server := newLoopbackHTTPPair(t)
		counted := &countCloseConn{Conn: server}

		var onCloseCount atomic.Int32
		onCloseErrCh := make(chan error, 1)
		done := make(chan error, 1)
		go func() {
			done <- ServeConnectionEx(t.Context(), t.Context(), counted, NewReader(counted), nil, dialHandler, M.SocksaddrFromNet(server.RemoteAddr()), func(it error) {
				onCloseCount.Add(1)
				onCloseErrCh <- it
			})
		}()

		require.NoError(t, client.SetDeadline(time.Now().Add(5*time.Second)))
		_, err := fmt.Fprintf(client, "GET http://%s/once HTTP/1.1\r\nHost: %s\r\n\r\n", backend, backend)
		require.NoError(t, err)
		resp, err := http.ReadResponse(std_bufio.NewReader(client), nil)
		require.NoError(t, err)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, "ok", string(body))

		err = recvWithTimeout(t, done, "ServeConnectionEx non-keepalive exit")
		require.NoError(t, err)
		require.Equal(t, int32(1), counted.closes.Load())
		require.Equal(t, int32(1), onCloseCount.Load())
		require.NoError(t, recvWithTimeout(t, onCloseErrCh, "ServeConnectionEx onClose err"))
	})

	t.Run("legacy_handle_connection_non_keepalive_closes_and_notifies_once", func(t *testing.T) {
		t.Parallel()
		backend := startBackend(t)
		client, server := newLoopbackHTTPPair(t)
		counted := &countCloseConn{Conn: server}

		var onCloseCount atomic.Int32
		onCloseErrCh := make(chan error, 1)
		done := make(chan error, 1)
		go func() {
			done <- HandleConnectionEx(t.Context(), counted, NewReader(counted), nil, dialHandler, M.SocksaddrFromNet(server.RemoteAddr()), func(it error) {
				onCloseCount.Add(1)
				onCloseErrCh <- it
			})
		}()

		require.NoError(t, client.SetDeadline(time.Now().Add(5*time.Second)))
		_, err := fmt.Fprintf(client, "GET http://%s/legacy HTTP/1.1\r\nHost: %s\r\n\r\n", backend, backend)
		require.NoError(t, err)
		resp, err := http.ReadResponse(std_bufio.NewReader(client), nil)
		require.NoError(t, err)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, "ok", string(body))

		// Upstream 7d7c6d1 closes non-keep-alive connections inside HandleConnectionEx,
		// invokes onClose once, and returns nil.
		err = recvWithTimeout(t, done, "HandleConnectionEx non-keepalive exit")
		require.NoError(t, err)
		require.Equal(t, int32(1), counted.closes.Load())
		require.Equal(t, int32(1), onCloseCount.Load())
		require.NoError(t, recvWithTimeout(t, onCloseErrCh, "HandleConnectionEx onClose err"))
	})

	t.Run("legacy_handle_connection_keepalive_eof_closes_and_notifies_once", func(t *testing.T) {
		t.Parallel()
		backend := startBackend(t)
		client, server := newLoopbackHTTPPair(t)
		counted := &countCloseConn{Conn: server}

		var onCloseCount atomic.Int32
		onCloseErrCh := make(chan error, 1)
		done := make(chan error, 1)
		go func() {
			done <- HandleConnectionEx(t.Context(), counted, NewReader(counted), nil, dialHandler, M.SocksaddrFromNet(server.RemoteAddr()), func(it error) {
				onCloseCount.Add(1)
				onCloseErrCh <- it
			})
		}()

		require.NoError(t, client.SetDeadline(time.Now().Add(5*time.Second)))
		_, err := fmt.Fprintf(client, "GET http://%s/keepalive HTTP/1.1\r\nHost: %s\r\nProxy-Connection: keep-alive\r\n\r\n", backend, backend)
		require.NoError(t, err)
		resp, err := http.ReadResponse(std_bufio.NewReader(client), nil)
		require.NoError(t, err)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, "ok", string(body))

		require.NoError(t, client.Close())

		err = recvWithTimeout(t, done, "HandleConnectionEx keepalive EOF exit")
		require.NoError(t, err)
		require.Equal(t, int32(1), counted.closes.Load())
		require.Equal(t, int32(1), onCloseCount.Load())
		require.NoError(t, recvWithTimeout(t, onCloseErrCh, "HandleConnectionEx keepalive onClose err"))
	})

	t.Run("legacy_handle_connection_upgrade_notifies_once_and_returns_nil", func(t *testing.T) {
		t.Parallel()
		client, server := newLoopbackHTTPPair(t)
		counted := &countCloseConn{Conn: server}

		handler := funcTCPHandler(func(_ context.Context, conn net.Conn, _ M.Socksaddr, _ M.Socksaddr, onClose N.CloseHandlerFunc) {
			defer func() {
				_ = conn.Close()
				if onClose != nil {
					onClose(nil)
				}
			}()
			r := std_bufio.NewReader(conn)
			if _, readErr := http.ReadRequest(r); readErr != nil {
				return
			}
			_, _ = conn.Write([]byte("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\nhi"))
		})

		var onCloseCount atomic.Int32
		onCloseErrCh := make(chan error, 1)
		done := make(chan error, 1)
		go func() {
			done <- HandleConnectionEx(t.Context(), counted, NewReader(counted), nil, handler, M.SocksaddrFromNet(server.RemoteAddr()), func(it error) {
				onCloseCount.Add(1)
				onCloseErrCh <- it
			})
		}()

		require.NoError(t, client.SetDeadline(time.Now().Add(5*time.Second)))
		_, err := client.Write([]byte("GET http://example.com/ws HTTP/1.1\r\nHost: example.com\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"))
		require.NoError(t, err)
		reader := std_bufio.NewReader(client)
		resp, err := http.ReadResponse(reader, nil)
		require.NoError(t, err)
		require.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)
		payload, err := io.ReadAll(reader)
		require.NoError(t, err)
		require.Equal(t, "hi", string(payload))
		require.NoError(t, client.Close())

		err = recvWithTimeout(t, done, "HandleConnectionEx upgrade exit")
		require.NoError(t, err)
		require.Equal(t, int32(1), counted.closes.Load())
		require.Equal(t, int32(1), onCloseCount.Load())
		require.NoError(t, recvWithTimeout(t, onCloseErrCh, "HandleConnectionEx upgrade onClose err"))
	})

	for _, entry := range []struct {
		name  string
		serve func(ctx context.Context, conn net.Conn, onClose N.CloseHandlerFunc) error
	}{
		{
			name: "ServeConnectionEx",
			serve: func(ctx context.Context, conn net.Conn, onClose N.CloseHandlerFunc) error {
				return ServeConnectionEx(ctx, ctx, conn, NewReader(conn), nil, dialHandler, M.SocksaddrFromNet(conn.RemoteAddr()), onClose)
			},
		},
		{
			name: "HandleConnectionEx",
			serve: func(ctx context.Context, conn net.Conn, onClose N.CloseHandlerFunc) error {
				return HandleConnectionEx(ctx, conn, NewReader(conn), nil, dialHandler, M.SocksaddrFromNet(conn.RemoteAddr()), onClose)
			},
		},
	} {
		t.Run("bad_request_without_body_reuses_keepalive_"+entry.name, func(t *testing.T) {
			t.Parallel()
			backend := startBackend(t)
			client, server := newLoopbackHTTPPair(t)
			counted := &countCloseConn{Conn: server}

			var onCloseCount atomic.Int32
			onCloseErrCh := make(chan error, 1)
			done := make(chan error, 1)
			go func() {
				done <- entry.serve(t.Context(), counted, func(it error) {
					onCloseCount.Add(1)
					onCloseErrCh <- it
				})
			}()

			require.NoError(t, client.SetDeadline(time.Now().Add(5*time.Second)))
			clientReader := std_bufio.NewReader(client)

			_, err := fmt.Fprintf(client, "GET /relative HTTP/1.1\r\nHost: %s\r\nProxy-Connection: keep-alive\r\n\r\n", backend)
			require.NoError(t, err)
			resp, err := http.ReadResponse(clientReader, nil)
			require.NoError(t, err)
			require.Equal(t, http.StatusBadRequest, resp.StatusCode)
			_, err = io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			// Follow-up valid non-keep-alive request succeeds on the reused connection.
			_, err = fmt.Fprintf(client, "GET http://%s/after-400 HTTP/1.1\r\nHost: %s\r\n\r\n", backend, backend)
			require.NoError(t, err)
			resp, err = http.ReadResponse(clientReader, nil)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.StatusCode)
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			require.Equal(t, "ok", string(body))

			err = recvWithTimeout(t, done, entry.name+" 400 reuse exit")
			require.NoError(t, err)
			require.Equal(t, int32(1), counted.closes.Load())
			require.Equal(t, int32(1), onCloseCount.Load())
			require.NoError(t, recvWithTimeout(t, onCloseErrCh, entry.name+" 400 reuse onClose err"))
		})

		t.Run("bad_request_with_body_closes_connection_"+entry.name, func(t *testing.T) {
			t.Parallel()
			backend := startBackend(t)
			client, server := newLoopbackHTTPPair(t)
			counted := &countCloseConn{Conn: server}

			var onCloseCount atomic.Int32
			onCloseErrCh := make(chan error, 1)
			done := make(chan error, 1)
			go func() {
				done <- entry.serve(t.Context(), counted, func(it error) {
					onCloseCount.Add(1)
					onCloseErrCh <- it
				})
			}()

			require.NoError(t, client.SetDeadline(time.Now().Add(5*time.Second)))
			_, err := fmt.Fprintf(client, "POST /relative HTTP/1.1\r\nHost: %s\r\nProxy-Connection: keep-alive\r\nContent-Length: 5\r\n\r\nhello", backend)
			require.NoError(t, err)
			resp, err := http.ReadResponse(std_bufio.NewReader(client), nil)
			require.NoError(t, err)
			require.Equal(t, http.StatusBadRequest, resp.StatusCode)
			require.True(t, resp.Close)
			_, err = io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			err = recvWithTimeout(t, done, entry.name+" 400 with body exit")
			require.NoError(t, err)
			require.Equal(t, int32(1), counted.closes.Load())
			require.Equal(t, int32(1), onCloseCount.Load())
			require.NoError(t, recvWithTimeout(t, onCloseErrCh, entry.name+" 400 with body onClose err"))
		})
	}
}

func TestServeConnectionCancelDuringForwardAndUpgrade(t *testing.T) {
	t.Parallel()

	t.Run("forward_waiting_upstream_response", func(t *testing.T) {
		t.Parallel()
		client, server := newLoopbackHTTPPair(t)
		shutdownCtx, cancelShutdown := context.WithCancel(t.Context())
		defer cancelShutdown()

		upstreamStarted := make(chan struct{})
		upstreamExited := make(chan struct{})
		handler := funcTCPHandler(func(_ context.Context, conn net.Conn, _ M.Socksaddr, _ M.Socksaddr, onClose N.CloseHandlerFunc) {
			defer close(upstreamExited)
			close(upstreamStarted)
			// Read request then block waiting for closure without sending response.
			_, _ = io.Copy(io.Discard, conn)
			_ = conn.Close()
			if onClose != nil {
				onClose(nil)
			}
		})

		done := make(chan error, 1)
		go func() {
			done <- ServeConnectionEx(t.Context(), shutdownCtx, server, NewReader(server), nil, handler, M.SocksaddrFromNet(server.RemoteAddr()), nil)
		}()

		require.NoError(t, client.SetDeadline(time.Now().Add(2*time.Second)))
		_, err := client.Write([]byte("GET http://example.com/slow HTTP/1.1\r\nHost: example.com\r\n\r\n"))
		require.NoError(t, err)
		require.NoError(t, client.SetDeadline(time.Time{}))
		recvWithTimeout(t, upstreamStarted, "upstream handler start")
		time.Sleep(20 * time.Millisecond)

		cancelShutdown()
		err = recvWithTimeout(t, done, "forward cancel exit")
		require.ErrorIs(t, err, context.Canceled)
		recvWithTimeout(t, upstreamExited, "upstream handler exit")
	})

	t.Run("upgrade_cancel_and_single_close", func(t *testing.T) {
		t.Parallel()
		client, server := newLoopbackHTTPPair(t)
		counted := &countCloseConn{Conn: server}
		shutdownCtx, cancelShutdown := context.WithCancel(t.Context())
		defer cancelShutdown()

		upstreamStarted := make(chan struct{})
		handler := funcTCPHandler(func(_ context.Context, conn net.Conn, _ M.Socksaddr, _ M.Socksaddr, onClose N.CloseHandlerFunc) {
			close(upstreamStarted)
			// Read upgrade request then stall.
			_, _ = io.Copy(io.Discard, conn)
			_ = conn.Close()
			if onClose != nil {
				onClose(nil)
			}
		})

		var onCloseCount atomic.Int32
		done := make(chan error, 1)
		go func() {
			done <- ServeConnectionEx(t.Context(), shutdownCtx, counted, NewReader(counted), nil, handler, M.SocksaddrFromNet(server.RemoteAddr()), func(error) {
				onCloseCount.Add(1)
			})
		}()

		require.NoError(t, client.SetDeadline(time.Now().Add(2*time.Second)))
		_, err := client.Write([]byte("GET http://example.com/ws HTTP/1.1\r\nHost: example.com\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"))
		require.NoError(t, err)
		require.NoError(t, client.SetDeadline(time.Time{}))
		recvWithTimeout(t, upstreamStarted, "upgrade handler start")
		time.Sleep(20 * time.Millisecond)

		cancelShutdown()
		err = recvWithTimeout(t, done, "upgrade cancel exit")
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, int32(1), counted.closes.Load())
		require.Equal(t, int32(1), onCloseCount.Load())
	})

	t.Run("upgrade_preserves_tcp_half_close_write_shutdown", func(t *testing.T) {
		t.Parallel()
		client, server := newLoopbackHTTPPair(t)
		counted := &countCloseConn{Conn: server}
		clientTCP, ok := client.(*net.TCPConn)
		require.True(t, ok)

		// Verify onceCloseConn preserves WriterReplaceable() so bufio.CopyConn can unwrap
		// *net.TCPConn and call CloseWrite() instead of tearing down the full connection.
		guard := newConnGuard(t.Context(), nil, counted)
		_, isWriteCloser := N.UnwrapWriter(guard.onceConn()).(N.WriteCloser)
		require.True(t, isWriteCloser, "onceCloseConn must expose underlying WriteCloser")
		guard.release()

		upstreamErrCh := make(chan error, 1)
		handler := funcTCPHandler(func(_ context.Context, conn net.Conn, _ M.Socksaddr, _ M.Socksaddr, onClose N.CloseHandlerFunc) {
			defer func() {
				_ = conn.Close()
				if onClose != nil {
					onClose(nil)
				}
			}()
			r := std_bufio.NewReader(conn)
			if _, readErr := http.ReadRequest(r); readErr != nil {
				upstreamErrCh <- readErr
				return
			}
			// Send 101 + downstream payload, then close upstream side so CopyConn's
			// download goroutine hits io.EOF and propagates CloseWrite() to client TCP.
			if _, wErr := conn.Write([]byte("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\nfrom-upstream")); wErr != nil {
				upstreamErrCh <- wErr
				return
			}
			upstreamErrCh <- conn.Close()
		})

		var onCloseCount atomic.Int32
		done := make(chan error, 1)
		go func() {
			done <- ServeConnectionEx(t.Context(), t.Context(), counted, NewReader(counted), nil, handler, M.SocksaddrFromNet(server.RemoteAddr()), func(error) {
				onCloseCount.Add(1)
			})
		}()

		require.NoError(t, client.SetDeadline(time.Now().Add(5*time.Second)))
		_, err := client.Write([]byte("GET http://example.com/ws HTTP/1.1\r\nHost: example.com\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"))
		require.NoError(t, err)

		clientReader := std_bufio.NewReader(client)
		resp, err := http.ReadResponse(clientReader, nil)
		require.NoError(t, err)
		require.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)

		// Read downstream data until EOF (FIN from CloseWrite propagated through onceCloseConn).
		downstream, err := io.ReadAll(clientReader)
		require.NoError(t, err)
		require.Equal(t, "from-upstream", string(downstream))
		require.NoError(t, recvWithTimeout(t, upstreamErrCh, "upgrade upstream completion"))

		// Because onceCloseConn preserved CloseWrite(), the server half-closed rather than
		// calling full Close() on the client socket while upload is still open.
		time.Sleep(30 * time.Millisecond)
		require.Equal(t, int32(0), counted.closes.Load(), "onceCloseConn must half-close via CloseWrite instead of calling full Close()")

		// Complete client upload direction so CopyConn finishes cleanly.
		require.NoError(t, clientTCP.CloseWrite())
		require.NoError(t, recvWithTimeout(t, done, "upgrade half-close ServeConnectionEx exit"))
		require.Equal(t, int32(1), counted.closes.Load())
		require.Equal(t, int32(1), onCloseCount.Load())
	})
}

func TestServeConnectionConnectHandoffOwnership(t *testing.T) {
	t.Parallel()
	client, server := newLoopbackHTTPPair(t)
	counted := &countCloseConn{Conn: server}
	connCtx := t.Context()
	shutdownCtx, cancelShutdown := context.WithCancel(t.Context())
	defer cancelShutdown()

	var onCloseCount atomic.Int32
	handedConnCh := make(chan net.Conn, 1)
	handedCtxCh := make(chan context.Context, 1)
	handedOnCloseCh := make(chan N.CloseHandlerFunc, 1)

	handler := funcTCPHandler(func(ctx context.Context, conn net.Conn, _ M.Socksaddr, _ M.Socksaddr, onClose N.CloseHandlerFunc) {
		handedCtxCh <- ctx
		handedConnCh <- conn
		handedOnCloseCh <- onClose
	})

	done := make(chan error, 1)
	go func() {
		done <- ServeConnectionEx(connCtx, shutdownCtx, counted, NewReader(counted), nil, handler, M.SocksaddrFromNet(server.RemoteAddr()), func(error) {
			onCloseCount.Add(1)
		})
	}()

	require.NoError(t, client.SetDeadline(time.Now().Add(5*time.Second)))
	_, err := client.Write([]byte("CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\nfirst-bytes"))
	require.NoError(t, err)

	clientReader := std_bufio.NewReader(client)
	statusLine, err := clientReader.ReadString('\n')
	require.NoError(t, err)
	require.Contains(t, statusLine, "200 Connection established")
	blank, err := clientReader.ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "\r\n", blank)

	err = recvWithTimeout(t, done, "CONNECT handoff return")
	require.NoError(t, err)

	// ServeConnectionEx must NOT have closed conn or called onClose on CONNECT handoff!
	require.Equal(t, int32(0), counted.closes.Load())
	require.Equal(t, int32(0), onCloseCount.Load())

	handedConn := recvWithTimeout(t, handedConnCh, "handed CONNECT conn")
	handedCtx := recvWithTimeout(t, handedCtxCh, "handed CONNECT ctx")
	handedOnClose := recvWithTimeout(t, handedOnCloseCh, "handed CONNECT onClose")
	t.Cleanup(func() { _ = handedConn.Close() })

	// Canceling shutdownCtx AFTER handoff must NOT close handed-off conn or cancel business ctx.
	cancelShutdown()
	time.Sleep(20 * time.Millisecond)
	require.NoError(t, handedCtx.Err())
	require.Equal(t, int32(0), counted.closes.Load())

	// Buffered bytes sent after CONNECT headers must still be preserved!
	require.NoError(t, handedConn.SetDeadline(time.Now().Add(5*time.Second)))
	buf := make([]byte, len("first-bytes"))
	_, err = io.ReadFull(handedConn, buf)
	require.NoError(t, err)
	require.Equal(t, "first-bytes", string(buf))

	_, err = handedConn.Write([]byte("reply"))
	require.NoError(t, err)
	reply := make([]byte, len("reply"))
	_, err = io.ReadFull(clientReader, reply)
	require.NoError(t, err)
	require.Equal(t, "reply", string(reply))

	require.NoError(t, handedConn.Close())
	require.Equal(t, int32(1), counted.closes.Load())
	handedOnClose(nil)
	require.Equal(t, int32(1), onCloseCount.Load())
}

func TestServeConnectionCancelBlockedWriteAndBodyDiscard(t *testing.T) {
	t.Parallel()

	t.Run("blocked_407_write", func(t *testing.T) {
		t.Parallel()
		client, server := net.Pipe()
		t.Cleanup(func() {
			_ = client.Close()
			_ = server.Close()
		})
		shutdownCtx, cancelShutdown := context.WithCancel(t.Context())
		defer cancelShutdown()

		authenticator := auth.NewAuthenticator([]auth.User{{Username: "u", Password: "p"}})
		done := make(chan error, 1)
		go func() {
			done <- ServeConnectionEx(t.Context(), shutdownCtx, server, NewReader(server), authenticator, funcTCPHandler(func(context.Context, net.Conn, M.Socksaddr, M.Socksaddr, N.CloseHandlerFunc) {}), M.Socksaddr{}, nil)
		}()

		// Send unauthenticated request without reading the 407 response so net.Pipe Write blocks.
		require.NoError(t, client.SetWriteDeadline(time.Now().Add(2*time.Second)))
		_, err := client.Write([]byte("GET http://example.com/ HTTP/1.1\r\nHost: example.com\r\n\r\n"))
		require.NoError(t, err)
		time.Sleep(20 * time.Millisecond)

		cancelShutdown()
		err = recvWithTimeout(t, done, "blocked 407 write cancel exit")
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("blocked_connect_200_write_never_calls_handler", func(t *testing.T) {
		t.Parallel()
		client, server := net.Pipe()
		t.Cleanup(func() {
			_ = client.Close()
			_ = server.Close()
		})
		shutdownCtx, cancelShutdown := context.WithCancel(t.Context())
		defer cancelShutdown()

		var handlerCalled atomic.Bool
		var onCloseCount atomic.Int32
		done := make(chan error, 1)
		go func() {
			done <- ServeConnectionEx(t.Context(), shutdownCtx, server, NewReader(server), nil, funcTCPHandler(func(context.Context, net.Conn, M.Socksaddr, M.Socksaddr, N.CloseHandlerFunc) {
				handlerCalled.Store(true)
			}), M.Socksaddr{}, func(error) {
				onCloseCount.Add(1)
			})
		}()

		require.NoError(t, client.SetWriteDeadline(time.Now().Add(2*time.Second)))
		_, err := client.Write([]byte("CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n"))
		require.NoError(t, err)
		time.Sleep(20 * time.Millisecond)

		cancelShutdown()
		err = recvWithTimeout(t, done, "blocked CONNECT 200 cancel exit")
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, handlerCalled.Load())
		require.Equal(t, int32(1), onCloseCount.Load())
	})

	t.Run("stalled_request_body_discard_unblocks_on_cancel", func(t *testing.T) {
		t.Parallel()
		backendLn, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = backendLn.Close() })
		go func() {
			c, acceptErr := backendLn.Accept()
			if acceptErr != nil {
				return
			}
			defer c.Close()
			_ = c.SetDeadline(time.Now().Add(5 * time.Second))
			// Read only headers then immediately reply 413 so proxy enters body.discard().
			r := std_bufio.NewReader(c)
			for {
				line, readErr := r.ReadString('\n')
				if readErr != nil || line == "\r\n" {
					break
				}
			}
			_, _ = c.Write([]byte("HTTP/1.1 413 Payload Too Large\r\nContent-Length: 5\r\n\r\nerror"))
		}()

		client, server := newLoopbackHTTPPair(t)
		shutdownCtx, cancelShutdown := context.WithCancel(t.Context())
		defer cancelShutdown()

		handler := funcTCPHandler(func(_ context.Context, conn net.Conn, _ M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
			backend, dialErr := net.Dial("tcp", destination.String())
			if dialErr != nil {
				_ = conn.Close()
				if onClose != nil {
					onClose(dialErr)
				}
				return
			}
			var wg sync.WaitGroup
			wg.Go(func() {
				_, _ = io.Copy(backend, conn)
				_ = backend.Close()
			})
			_, _ = io.Copy(conn, backend)
			_ = conn.Close()
			wg.Wait()
			if onClose != nil {
				onClose(nil)
			}
		})

		done := make(chan error, 1)
		go func() {
			done <- ServeConnectionEx(t.Context(), shutdownCtx, server, NewReader(server), nil, handler, M.SocksaddrFromNet(server.RemoteAddr()), nil)
		}()

		backend := backendLn.Addr().String()
		// Declare 1024-byte body, send none of it; read 413 so proxy blocks in body.discard().
		require.NoError(t, client.SetDeadline(time.Now().Add(5*time.Second)))
		_, err = fmt.Fprintf(client, "POST http://%s/upload HTTP/1.1\r\nHost: %s\r\nProxy-Connection: keep-alive\r\nContent-Length: 1024\r\n\r\n", backend, backend)
		require.NoError(t, err)
		resp, err := http.ReadResponse(std_bufio.NewReader(client), nil)
		require.NoError(t, err)
		require.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
		_, _ = io.Copy(io.Discard, resp.Body)
		require.NoError(t, client.SetDeadline(time.Time{}))

		time.Sleep(20 * time.Millisecond)
		cancelShutdown()
		err = recvWithTimeout(t, done, "stalled body.discard cancel exit")
		require.ErrorIs(t, err, context.Canceled)
	})
}
