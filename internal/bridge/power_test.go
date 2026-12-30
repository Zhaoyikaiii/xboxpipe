package bridge

import (
	"bytes"
	"context"
	"errors"
	"log"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"xboxpipe/internal/rtc"
	"xboxpipe/internal/transport"
	"xboxpipe/internal/xal"
	"xboxpipe/internal/xhome"
)

func TestTraySleepAndWake(t *testing.T) {
	for _, tc := range []struct {
		name              string
		sleepErr, wakeErr error
	}{
		{"success", nil, nil},
		{"sleep unconfirmed", xal.ErrPowerUnknown, nil},
		{"still on", xal.ErrStillOn, nil},
		{"wake rejected", nil, xal.ErrPowerRejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateSettings(t)
			b := New(Options{Tray: true, Reconnect: true})
			defer b.Stop()
			updates := make(chan State, 20)
			b.OnChange(func() { updates <- b.State() })
			var calls []string
			connect := func(ctx context.Context) error {
				calls = append(calls, "connect")
				b.mu.Lock()
				b.state.ConsoleID = "selected"
				b.mu.Unlock()
				b.status(Connected, nil)
				<-ctx.Done()
				calls = append(calls, "cleanup")
				return ctx.Err()
			}
			power := func(ctx context.Context, id string, wake bool) error {
				if id != "selected" || ctx.Err() != nil {
					t.Error("invalid command target or context")
				}
				if wake {
					calls = append(calls, "wake")
					return tc.wakeErr
				}
				calls = append(calls, "sleep")
				return tc.sleepErr
			}
			done := make(chan error, 1)
			go func() { done <- b.runAttempts(b.ctx, connect, power) }()
			expect := func(status Status) State {
				t.Helper()
				select {
				case s := <-updates:
					if s.Status != status {
						t.Fatalf("got %s, want %s", s.Status, status)
					}
					return s
				case <-time.After(2 * time.Second):
					t.Fatal("waiting for", status)
					return State{}
				}
			}
			expect(Connecting)
			expect(Connected)
			if b.RequestPower("wrong", false) == nil || b.RequestPower("selected", true) == nil {
				t.Fatal("invalid request accepted")
			}
			if err := b.RequestPower("selected", false); err != nil {
				t.Fatal(err)
			}
			expect(Suspending)
			if tc.sleepErr != nil {
				msg := expect(PowerFailed).LastError
				if msg == "" || tc.sleepErr == xal.ErrStillOn && msg != "睡眠未生效，主机仍开机" {
					t.Fatal("incorrect power error", msg)
				}
			} else {
				expect(Paused)
			}
			if b.RequestPower("selected", false) == nil {
				t.Fatal("sleep repeated")
			}
			if err := b.RequestPower("selected", true); err != nil {
				t.Fatal(err)
			}
			expect(Waking)
			want := []string{"connect", "sleep", "cleanup", "wake"}
			if tc.wakeErr != nil {
				expect(PowerFailed)
			} else {
				expect(Connecting)
				expect(Connected)
				want = append(want, "connect", "cleanup")
			}
			b.Stop()
			if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			if !slices.Equal(calls, want) {
				t.Fatal(calls)
			}
		})
	}
}

func TestRestartConsent(t *testing.T) {
	isolateSettings(t)
	b := New(Options{Tray: true})
	defer b.Stop()
	b.state.ConsoleID = "one"
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	b.attemptCancel = cancel
	for _, err := range []error{xhome.ErrProvisionFailed, context.DeadlineExceeded, errStreamUnavailable} {
		b.status(Error, err)
		if !b.State().CanRestart() || b.State().StreamTimedOut || ctx.Err() != nil {
			t.Fatal("ordinary errors should offer a manual action without claiming a timeout or sending a command")
		}
	}
	b.status(Error, errors.Join(errStreamUnavailable, xhome.ErrStreamingServiceTimeout))
	shown := b.State()
	wrong := shown
	wrong.ConsoleID = "other"
	if b.RequestRestart(wrong) == nil || ctx.Err() != nil {
		t.Fatal("stale target")
	}
	b.status(Connected, nil)
	if b.RequestRestart(shown) == nil || ctx.Err() != nil {
		t.Fatal("stream recovered while dialog was open")
	}
	b.status(Error, xhome.ErrStreamingServiceTimeout)
	b.counters = &rtc.Counters{}
	if b.RequestRestart(shown) == nil {
		t.Fatal("live peer")
	}
	b.counters = nil
	if err := b.RequestRestart(shown); err != nil || b.State().Status != Restarting || ctx.Err() == nil {
		t.Fatal("confirmation not handled", err)
	}
	next, stop := context.WithCancel(t.Context())
	defer stop()
	b.attemptCancel = stop
	b.Reconnect()
	if b.RequestRestart(shown) == nil || b.RequestPower("one", true) == nil || next.Err() != nil {
		t.Fatal("restart interrupted or repeated")
	}
	commands := 0
	conn := &connection{console: xhome.Console{ID: "one", Power: "On"}, restart: func(context.Context) error { commands++; return xal.ErrPowerRejected }}
	if b.restartAndWait(next, conn, "other") == nil || commands != 0 {
		t.Fatal("console changed")
	}
	if b.restartAndWait(next, conn, "one") == nil || commands != 1 {
		t.Fatal("rejection should stop before reconnect")
	}
}

func TestIdleRestart(t *testing.T) {
	isolateSettings(t)
	b := New(Options{Tray: true, Proxy: "!"})
	defer b.Stop()
	if b.LookupRestartConsole() == nil || b.State().Status != Idle || b.RequestRestart(b.State()) == nil || len(b.startRequest) != 0 {
		t.Fatal("an unresolved Xbox must stay idle")
	}
	b.state.ConsoleID, b.state.Console = "one", "Xbox"
	shown := b.State()
	if err := b.RequestRestart(shown); err != nil || len(b.startRequest) != 1 || b.RequestRestart(shown) == nil {
		t.Fatal("expected one confirmed request", err)
	}
	b.Reconnect()
	if s := b.State(); s.Status != Restarting || s.ConsoleID != "one" || len(b.startRequest) != 1 {
		t.Fatal("a second click changed the queued command")
	}
}

func TestRestartDuringStream(t *testing.T) {
	for _, status := range []Status{Connected, Preparing, Reconnecting} {
		t.Run(string(status), func(t *testing.T) {
			isolateSettings(t)
			b := New(Options{Tray: true, Reconnect: true})
			defer b.Stop()
			first := make(chan State, 1)
			next := make(chan State, 1)
			attempts := 0
			connect := func(ctx context.Context) error {
				attempts++
				if attempts == 1 {
					b.mu.Lock()
					b.state.ConsoleID = "one"
					if status == Connected {
						b.counters = &rtc.Counters{}
					}
					b.mu.Unlock()
					b.status(status, nil)
					first <- b.State()
					<-ctx.Done()
					b.mu.Lock()
					b.counters = nil
					b.mu.Unlock()
					b.status(Disconnected, nil) // delayed teardown of the old session
					return ctx.Err()
				}
				next <- b.State()
				<-ctx.Done()
				return ctx.Err()
			}
			done := make(chan error, 1)
			go func() { done <- b.runAttempts(b.ctx, connect, nil) }()
			shown := <-first
			if err := b.RequestRestart(shown); err != nil || b.RequestRestart(shown) == nil {
				t.Fatal("expected one command", err)
			}
			select {
			case s := <-next:
				if s.Status != Restarting || s.ConsoleID != "one" {
					t.Fatal("lost the confirmed target")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("confirmed restart stalled")
			}
			b.Stop()
			if err := <-done; err != nil || attempts != 2 {
				t.Fatal(err, attempts)
			}
		})
	}
}

type sleepTestPeer struct {
	gamepad
	attempts int
	rejected bool
}

func (p *sleepTestPeer) TurnOffFromMenu(ctx context.Context, report func(string)) error {
	p.attempts++
	if p.rejected {
		return errors.New("unrecognized menu")
	}
	report("turn_off_selected")
	return nil
}

func TestPowerMenuGuards(t *testing.T) {
	for _, tc := range []struct {
		name             string
		attempts, checks int
	}{
		{"confirmed", 1, 1}, {"still on", 1, 1}, {"unverified", 1, 0}, {"peer gone", 0, 1},
		{"in use", 0, 0}, {"wrong console", 0, 0}, {"canceled", 0, 0}, {"wrong state", 0, 0}, {"unknown", 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			p := &sleepTestPeer{rejected: tc.name == "unverified"}
			b := &Controller{opts: Options{Tray: true}, state: State{Status: Suspending, ConsoleID: "selected"}, counters: &rtc.Counters{}}
			b.input.peer = p
			var prior error = xal.ErrStillOn
			switch tc.name {
			case "wrong console":
				b.state.ConsoleID = "other"
			case "wrong state":
				b.state.Status = Connected
			case "peer gone":
				b.input.peer = nil
				b.counters = nil
			case "in use":
				b.input.sender = &sender{}
			case "canceled":
				cancel()
			case "unknown":
				prior = xal.ErrPowerUnknown
			}
			checks := 0
			confirm := func(ctx context.Context, id string) error {
				if !b.State().ConfirmingPower || id != "selected" || ctx.Err() != nil {
					t.Fatal("missing confirmation state")
				}
				checks++
				if tc.name == "still on" {
					return xal.ErrStillOn
				}
				return nil
			}
			err := b.tryPowerMenu(ctx, "selected", confirm, prior)
			success := tc.name == "confirmed" || tc.name == "peer gone"
			if (err == nil) != success || p.attempts != tc.attempts || checks != tc.checks || b.State().ConfirmingPower {
				t.Fatal(err, p.attempts, checks)
			}
		})
	}
}

func TestSleepFailureKeepsStream(t *testing.T) {
	isolateSettings(t)
	var logs bytes.Buffer
	b := New(Options{Tray: true, Reconnect: true, Diagnostics: log.New(&logs, "", 0)})
	defer b.Stop()
	updates := make(chan State, 16)
	b.OnChange(func() { updates <- b.State() })
	var sessions, commands atomic.Int32
	streamClosed := make(chan struct{})
	connected := func(ctx context.Context) error {
		sessions.Add(1)
		b.mu.Lock()
		b.state.ConsoleID = "selected"
		b.counters = &rtc.Counters{}
		b.mu.Unlock()
		b.status(Connected, nil)
		<-ctx.Done()
		b.mu.Lock()
		b.counters = nil
		b.mu.Unlock()
		close(streamClosed)
		return ctx.Err()
	}
	submit, proceed := make(chan struct{}), make(chan struct{})
	power := func(ctx context.Context, id string, wake bool) error {
		if wake || id != "selected" || commands.Add(1) != 1 {
			t.Error("unexpected command")
		}
		close(submit)
		select {
		case <-proceed:
		case <-ctx.Done():
			return ctx.Err()
		}
		return &xal.PowerError{Stage: "command", Err: errors.Join(&transport.StatusError{Code: 500, Endpoint: "private"}, xal.ErrStillOn)}
	}
	done := make(chan error, 1)
	go func() { done <- b.runAttempts(b.ctx, connected, power) }()
	wait := func(s Status) State {
		t.Helper()
		deadline := time.After(2 * time.Second)
		for {
			select {
			case v := <-updates:
				if v.Status == s {
					return v
				}
			case <-deadline:
				t.Fatal("waiting for", s)
			}
		}
	}
	wait(Connected)
	if err := b.RequestPower("selected", false); err != nil {
		t.Fatal(err)
	}
	wait(Suspending)
	select {
	case <-submit:
	case <-time.After(time.Second):
		t.Fatal("no command")
	}
	if b.RequestPower("selected", false) == nil {
		t.Fatal("second request accepted while pending")
	}
	close(proceed)
	s := wait(Connected)
	if !strings.Contains(s.LastError, "500") || !strings.Contains(s.LastError, "仍开机") || sessions.Load() != 1 || commands.Load() != 1 {
		t.Fatal(s.LastError, sessions.Load(), commands.Load())
	}
	select {
	case <-streamClosed:
		t.Fatal("working stream was torn down")
	default:
	}
	b.Stop()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown blocked")
	}
	if text := logs.String(); !strings.Contains(text, "stage=command") || !strings.Contains(text, "HTTP 500") || strings.Contains(text, "private") || strings.Contains(text, "selected") {
		t.Fatal(text)
	}
}

func TestSleepWaitsForConfirmationAfterPeerExit(t *testing.T) {
	for _, outcome := range []error{nil, xal.ErrPowerUnknown} {
		isolateSettings(t)
		b := New(Options{Tray: true, Reconnect: true})
		peerGone := make(chan struct{})
		closing := make(chan struct{})
		status := make(chan Status, 16)
		b.OnChange(func() { status <- b.State().Status })
		sessions := 0
		connect := func(ctx context.Context) error {
			sessions++
			b.mu.Lock()
			b.state.ConsoleID = "selected"
			b.counters = &rtc.Counters{}
			b.mu.Unlock()
			b.status(Connected, nil)
			select {
			case <-closing:
			case <-ctx.Done():
				t.Error("peer canceled before power request")
			}
			b.mu.Lock()
			b.counters = nil
			b.mu.Unlock()
			close(peerGone)
			return rtc.ErrConsoleDisconnected
		}
		power := func(ctx context.Context, id string, wake bool) error {
			close(closing)
			select {
			case <-peerGone:
			case <-time.After(time.Second):
				t.Error("peer failed to close")
			}
			if ctx.Err() != nil || wake || id != "selected" {
				t.Error("lost pending request after peer exit")
			}
			return outcome
		}
		done := make(chan error, 1)
		go func() { done <- b.runAttempts(b.ctx, connect, power) }()
		expect := func(want Status) {
			t.Helper()
			select {
			case got := <-status:
				if got != want {
					t.Fatalf("got %s, want %s", got, want)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("waiting for", want)
			}
		}
		expect(Connecting)
		expect(Connected)
		if err := b.RequestPower("selected", false); err != nil {
			t.Fatal(err)
		}
		expect(Suspending)
		if outcome == nil {
			expect(Paused)
		} else {
			expect(PowerFailed)
		}
		b.Stop()
		if err := <-done; err != nil || sessions != 1 {
			t.Fatal(err, sessions)
		}
	}
}
