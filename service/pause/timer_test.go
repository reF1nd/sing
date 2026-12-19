package pause

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing/service"
)

func drainTicker(ticker *time.Ticker) {
	for {
		select {
		case <-ticker.C:
		default:
			return
		}
	}
}

func assertNoTick(t *testing.T, ticker *time.Ticker, wait time.Duration) {
	t.Helper()
	select {
	case <-ticker.C:
		t.Fatal("ticker fired unexpectedly while pause manager remained paused")
	case <-time.After(wait):
	}
}

func assertTick(t *testing.T, ticker *time.Ticker, wait time.Duration) {
	t.Helper()
	select {
	case <-ticker.C:
	case <-time.After(wait):
		t.Fatal("ticker did not fire after all pause reasons cleared")
	}
}

func TestRegisterTickerOverlappingPauseStates(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name        string
		firstPause  func(Manager)
		secondPause func(Manager)
		firstWake   func(Manager)
		secondWake  func(Manager)
	}{
		{
			name:        "device_pause_then_network_pause_network_wake_keeps_stopped",
			firstPause:  Manager.DevicePause,
			secondPause: Manager.NetworkPause,
			firstWake:   Manager.NetworkWake,
			secondWake:  Manager.DeviceWake,
		},
		{
			name:        "network_pause_then_device_pause_device_wake_keeps_stopped",
			firstPause:  Manager.NetworkPause,
			secondPause: Manager.DevicePause,
			firstWake:   Manager.DeviceWake,
			secondWake:  Manager.NetworkWake,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := WithDefaultManager(t.Context())
			manager := service.FromContext[Manager](ctx)

			const interval = 40 * time.Millisecond
			ticker := time.NewTicker(interval)
			defer ticker.Stop()

			var resumeCalls atomic.Int32
			element := RegisterTicker(manager, ticker, interval, func() {
				resumeCalls.Add(1)
			})
			defer manager.UnregisterCallback(element)

			tc.firstPause(manager)
			tc.secondPause(manager)
			drainTicker(ticker)

			// Waking only one reason while the other remains active must not
			// resume or reset the ticker.
			tc.firstWake(manager)
			if !manager.IsPaused() {
				t.Fatal("expected manager to remain paused after partial wake")
			}
			if got := resumeCalls.Load(); got != 0 {
				t.Fatalf("expected 0 resume callbacks while still paused, got %d", got)
			}
			assertNoTick(t, ticker, 120*time.Millisecond)

			// Clearing the remaining pause reason resumes the ticker once.
			tc.secondWake(manager)
			if manager.IsPaused() {
				t.Fatal("expected manager to be active after final wake")
			}
			if got := resumeCalls.Load(); got != 1 {
				t.Fatalf("expected 1 resume callback after full wake, got %d", got)
			}
			assertTick(t, ticker, 250*time.Millisecond)
		})
	}
}

func TestRegisterTickerAlreadyPausedOnRegister(t *testing.T) {
	t.Parallel()

	ctx := WithDefaultManager(t.Context())
	manager := service.FromContext[Manager](ctx)
	manager.DevicePause()

	const interval = 40 * time.Millisecond
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var resumeCalls atomic.Int32
	element := RegisterTicker(manager, ticker, interval, func() {
		resumeCalls.Add(1)
	})
	defer manager.UnregisterCallback(element)
	drainTicker(ticker)

	assertNoTick(t, ticker, 120*time.Millisecond)

	manager.NetworkPause()
	manager.NetworkWake()
	if got := resumeCalls.Load(); got != 0 {
		t.Fatalf("expected 0 resume callbacks while device still paused, got %d", got)
	}
	assertNoTick(t, ticker, 120*time.Millisecond)

	manager.DeviceWake()
	if got := resumeCalls.Load(); got != 1 {
		t.Fatalf("expected 1 resume callback after device wake, got %d", got)
	}
	assertTick(t, ticker, 250*time.Millisecond)
}

func TestRegisterTickerConcurrentPauseWakeRegistration(t *testing.T) {
	t.Parallel()

	ctx := WithDefaultManager(t.Context())
	manager := service.FromContext[Manager](ctx)

	const workers = 8
	const iterations = 40
	var wg sync.WaitGroup
	wg.Go(func() {
		for range iterations {
			manager.DevicePause()
			manager.NetworkPause()
			manager.NetworkWake()
			manager.DeviceWake()
		}
	})
	for range workers {
		wg.Go(func() {
			for range iterations / 2 {
				ticker := time.NewTicker(time.Hour)
				element := RegisterTicker(manager, ticker, time.Hour, func() {})
				manager.UnregisterCallback(element)
				ticker.Stop()
			}
		})
	}
	wg.Wait()
}
