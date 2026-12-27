package http

import (
	"context"
	"io"
	"net"
	"sync"
)

const (
	guardActive uint8 = iota
	guardCanceling
	guardHandedOff
	guardClosed
)

type connGuard struct {
	ctx         context.Context
	shutdownCtx context.Context
	conn        net.Conn
	closeOnce   func() error
	access      sync.Mutex
	state       uint8
	cancelDone  chan struct{}
	canceled    bool
	stopCtx     func() bool
	stopScope   func() bool
}

func newConnGuard(ctx context.Context, shutdownCtx context.Context, conn net.Conn) *connGuard {
	g := &connGuard{
		ctx:         ctx,
		shutdownCtx: shutdownCtx,
		conn:        conn,
		closeOnce:   sync.OnceValue(conn.Close),
	}
	stopCtx := context.AfterFunc(ctx, g.onCancel)
	var stopScope func() bool
	if shutdownCtx != nil && shutdownCtx != ctx {
		stopScope = context.AfterFunc(shutdownCtx, g.onCancel)
	}
	g.access.Lock()
	if g.state == guardActive {
		g.stopCtx = stopCtx
		g.stopScope = stopScope
		g.access.Unlock()
		return g
	}
	g.access.Unlock()
	stopCtx()
	if stopScope != nil {
		stopScope()
	}
	return g
}

func (g *connGuard) ctxErr() error {
	if err := g.ctx.Err(); err != nil {
		return err
	}
	if g.shutdownCtx != nil {
		return g.shutdownCtx.Err()
	}
	return nil
}

func (g *connGuard) cancelErr() error {
	if err := g.ctxErr(); err != nil {
		return err
	}
	return context.Canceled
}

func (g *connGuard) wasCanceled() bool {
	g.access.Lock()
	canceled := g.canceled
	g.access.Unlock()
	return canceled
}

func (g *connGuard) onceConn() net.Conn {
	return &onceCloseConn{
		Conn:      g.conn,
		closeOnce: g.closeOnce,
	}
}

func (g *connGuard) onCancel() {
	g.access.Lock()
	if g.state != guardActive {
		g.access.Unlock()
		return
	}
	stopCtx, stopScope, done := g.beginCloseLocked(true)
	g.access.Unlock()
	g.finishClose(stopCtx, stopScope, done)
}

func (g *connGuard) beginCloseLocked(canceled bool) (func() bool, func() bool, chan struct{}) {
	g.state = guardCanceling
	if canceled {
		g.canceled = true
	}
	done := make(chan struct{})
	g.cancelDone = done
	stopCtx, stopScope := g.stopCtx, g.stopScope
	g.stopCtx = nil
	g.stopScope = nil
	return stopCtx, stopScope, done
}

func (g *connGuard) finishClose(stopCtx func() bool, stopScope func() bool, done chan struct{}) error {
	if stopCtx != nil {
		stopCtx()
	}
	if stopScope != nil {
		stopScope()
	}
	err := g.closeOnce()
	g.access.Lock()
	g.state = guardClosed
	close(done)
	g.access.Unlock()
	return err
}

func (g *connGuard) checkCanceled() error {
	g.access.Lock()
	switch g.state {
	case guardActive:
		if err := g.ctxErr(); err != nil {
			stopCtx, stopScope, done := g.beginCloseLocked(true)
			g.access.Unlock()
			g.finishClose(stopCtx, stopScope, done)
			return err
		}
		g.access.Unlock()
		return nil
	case guardCanceling:
		done := g.cancelDone
		g.access.Unlock()
		<-done
		return g.cancelErr()
	case guardClosed:
		g.access.Unlock()
		return g.cancelErr()
	default:
		g.access.Unlock()
		return nil
	}
}

func (g *connGuard) handoff() error {
	g.access.Lock()
	switch g.state {
	case guardActive:
		if err := g.ctxErr(); err != nil {
			stopCtx, stopScope, done := g.beginCloseLocked(true)
			g.access.Unlock()
			g.finishClose(stopCtx, stopScope, done)
			return err
		}
		g.state = guardHandedOff
		stopCtx, stopScope := g.stopCtx, g.stopScope
		g.stopCtx = nil
		g.stopScope = nil
		g.access.Unlock()
		if stopCtx != nil {
			stopCtx()
		}
		if stopScope != nil {
			stopScope()
		}
		return nil
	case guardCanceling:
		done := g.cancelDone
		g.access.Unlock()
		<-done
		return g.cancelErr()
	case guardClosed:
		g.access.Unlock()
		return g.cancelErr()
	default:
		g.access.Unlock()
		return nil
	}
}

func (g *connGuard) close() error {
	g.access.Lock()
	switch g.state {
	case guardActive:
		stopCtx, stopScope, done := g.beginCloseLocked(false)
		g.access.Unlock()
		return g.finishClose(stopCtx, stopScope, done)
	case guardCanceling:
		done := g.cancelDone
		g.access.Unlock()
		<-done
		return g.closeOnce()
	case guardClosed:
		g.access.Unlock()
		return g.closeOnce()
	default:
		g.access.Unlock()
		return g.closeOnce()
	}
}

func (g *connGuard) release() {
	g.access.Lock()
	switch g.state {
	case guardActive:
		g.state = guardHandedOff
		stopCtx, stopScope := g.stopCtx, g.stopScope
		g.stopCtx = nil
		g.stopScope = nil
		g.access.Unlock()
		if stopCtx != nil {
			stopCtx()
		}
		if stopScope != nil {
			stopScope()
		}
	case guardCanceling:
		done := g.cancelDone
		g.access.Unlock()
		<-done
	default:
		g.access.Unlock()
	}
}

type onceCloseConn struct {
	net.Conn
	closeOnce func() error
}

func (c *onceCloseConn) Close() error {
	return c.closeOnce()
}

func (c *onceCloseConn) Upstream() any {
	return c.Conn
}

func (c *onceCloseConn) ReaderReplaceable() bool {
	return true
}

func (c *onceCloseConn) WriterReplaceable() bool {
	return true
}

func withShutdownContext(ctx context.Context, shutdownCtx context.Context) (context.Context, context.CancelFunc) {
	merged, cancel := context.WithCancelCause(ctx)
	if shutdownCtx == nil || shutdownCtx == ctx {
		return merged, func() {
			cancel(nil)
		}
	}
	stop := context.AfterFunc(shutdownCtx, func() {
		cancel(context.Cause(shutdownCtx))
	})
	return merged, func() {
		stop()
		cancel(nil)
	}
}

func watchClosers(ctx context.Context, shutdownCtx context.Context, closers ...io.Closer) func() {
	closeAll := sync.OnceFunc(func() {
		for _, closer := range closers {
			_ = closer.Close()
		}
	})
	stopCtx := context.AfterFunc(ctx, closeAll)
	var stopScope func() bool
	if shutdownCtx != nil && shutdownCtx != ctx {
		stopScope = context.AfterFunc(shutdownCtx, closeAll)
	}
	return func() {
		stopCtx()
		if stopScope != nil {
			stopScope()
		}
	}
}
