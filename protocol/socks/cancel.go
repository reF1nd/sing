package socks

import (
	"context"
	"net"
	"slices"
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
	closeTCP    func() error
	access      sync.Mutex
	state       uint8
	closers     []func() error
	cancelDone  chan struct{}
	canceled    bool
	stopCtx     func() bool
	stopScope   func() bool
}

func newConnGuard(ctx context.Context, shutdownCtx context.Context, closeTCP func() error) *connGuard {
	g := &connGuard{
		ctx:         ctx,
		shutdownCtx: shutdownCtx,
		closeTCP:    closeTCP,
		closers:     []func() error{closeTCP},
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

func (g *connGuard) addCloseFn(closeFn func() error) bool {
	g.access.Lock()
	if g.state != guardActive {
		done := g.cancelDone
		g.access.Unlock()
		_ = closeFn()
		if done != nil {
			<-done
		}
		return false
	}
	if g.ctxErr() != nil {
		g.closers = append(g.closers, closeFn)
		closers, stopCtx, stopScope, done := g.beginCloseLocked(true)
		g.access.Unlock()
		g.finishClose(closers, stopCtx, stopScope, done)
		return false
	}
	g.closers = append(g.closers, closeFn)
	g.access.Unlock()
	return true
}

func (g *connGuard) onCancel() {
	g.access.Lock()
	if g.state != guardActive {
		g.access.Unlock()
		return
	}
	closers, stopCtx, stopScope, done := g.beginCloseLocked(true)
	g.access.Unlock()
	g.finishClose(closers, stopCtx, stopScope, done)
}

func (g *connGuard) beginCloseLocked(canceled bool) ([]func() error, func() bool, func() bool, chan struct{}) {
	g.state = guardCanceling
	if canceled {
		g.canceled = true
	}
	done := make(chan struct{})
	g.cancelDone = done
	closers := slices.Clone(g.closers)
	stopCtx, stopScope := g.stopCtx, g.stopScope
	g.stopCtx = nil
	g.stopScope = nil
	return closers, stopCtx, stopScope, done
}

func (g *connGuard) finishClose(closers []func() error, stopCtx func() bool, stopScope func() bool, done chan struct{}) {
	if stopCtx != nil {
		stopCtx()
	}
	if stopScope != nil {
		stopScope()
	}
	for _, closeFn := range closers {
		_ = closeFn()
	}
	g.access.Lock()
	g.state = guardClosed
	close(done)
	g.access.Unlock()
}

func (g *connGuard) checkCanceled() error {
	g.access.Lock()
	switch g.state {
	case guardActive:
		if err := g.ctxErr(); err != nil {
			closers, stopCtx, stopScope, done := g.beginCloseLocked(true)
			g.access.Unlock()
			g.finishClose(closers, stopCtx, stopScope, done)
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
			closers, stopCtx, stopScope, done := g.beginCloseLocked(true)
			g.access.Unlock()
			g.finishClose(closers, stopCtx, stopScope, done)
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

// claimClose atomically determines whether the guard already closed the
// connection (or a concurrent cancel is closing it now), or transfers sole
// close ownership to the caller so it can report handshake failure and close
// the connection once.
func (g *connGuard) claimClose() (alreadyClosed bool, canceled bool) {
	g.access.Lock()
	switch g.state {
	case guardActive:
		if g.ctxErr() != nil {
			closers, stopCtx, stopScope, done := g.beginCloseLocked(true)
			g.access.Unlock()
			g.finishClose(closers, stopCtx, stopScope, done)
			return true, true
		}
		g.state = guardClosed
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
		return false, false
	case guardCanceling:
		done := g.cancelDone
		g.access.Unlock()
		<-done
		return true, g.wasCanceled()
	case guardClosed:
		canceled = g.canceled
		g.access.Unlock()
		return true, canceled
	default:
		g.access.Unlock()
		return false, false
	}
}

func (g *connGuard) closeAll() {
	g.access.Lock()
	switch g.state {
	case guardActive:
		closers, stopCtx, stopScope, done := g.beginCloseLocked(false)
		g.access.Unlock()
		g.finishClose(closers, stopCtx, stopScope, done)
	case guardCanceling:
		done := g.cancelDone
		g.access.Unlock()
		<-done
	default:
		g.access.Unlock()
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

type onceCloseReporter struct {
	conn      net.Conn
	closeOnce func() error
}

func (r *onceCloseReporter) Close() error {
	return r.closeOnce()
}

func (r *onceCloseReporter) Upstream() any {
	return r.conn
}
