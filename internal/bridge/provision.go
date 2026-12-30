package bridge

import (
	"context"
	"errors"
	"strings"
	"time"

	"xboxpipe/internal/transport"
	"xboxpipe/internal/xal"
	"xboxpipe/internal/xhome"
)

var (
	errProvisionStalled  = errors.New("stream provisioning stalled")
	errStreamUnavailable = errors.New("串流未就绪，请点右上角重连")
)

// prepareStream owns each session until it is ready. A play request can wake
// the console, so never replace a stalled session without a fresh power check.
func (b *Controller) prepareStream(ctx context.Context, conn *connection) (*xhome.Session, error) {
	unavailable := errStreamUnavailable
	for attempt := 1; ; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// Allow an in-flight request to return its session path for cleanup
		// even if the user cancels while the service is creating it.
		play, finish := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
		session, err := conn.service.Start(play, conn.console.ID)
		finish()
		b.opts.diagnostic("session start result=%q attempt=%d", result(err), attempt)
		if err != nil {
			if attempt > 1 && !rejected(err) {
				return nil, unavailable
			}
			return nil, err
		}
		start := time.Now()
		err = b.provision(ctx, session, conn, attempt)
		if err == nil {
			return session, nil
		}
		b.opts.diagnostic("provision result=%q elapsed_ms=%d", result(err), time.Since(start).Milliseconds())
		cleanupErr := b.cleanup(session)
		if errors.Is(ctx.Err(), context.Canceled) {
			return nil, ctx.Err()
		}
		if !b.opts.Tray || rejected(err) {
			return nil, err
		}
		if errors.Is(err, xhome.ErrStreamingServiceTimeout) {
			// Don't lose the agent diagnosis if the retry just says Failed.
			unavailable = errors.Join(errStreamUnavailable, xhome.ErrStreamingServiceTimeout)
		}
		if attempt > 1 || cleanupErr != nil || ctx.Err() != nil {
			return nil, unavailable
		}
		if !errors.Is(err, errProvisionStalled) && !errors.Is(err, xhome.ErrProvisionFailed) && !errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		if !b.opts.Reconnect {
			return nil, unavailable
		}
		if !b.checkConsoleOn(ctx, conn) {
			return nil, unavailable
		}
		if errors.Is(err, xhome.ErrStreamingServiceTimeout) && conn.startManagement != nil {
			b.status(Recovering, nil)
			repair, stop := context.WithTimeout(ctx, 25*time.Second)
			startErr := conn.startManagement(repair)
			stop()
			stage := powerStage(startErr)
			b.opts.diagnostic("stream management start result=%q stage=%s", result(startErr), stage)
			// The agent timed out and the recovery command was denied. A
			// second long provisioning wait would hide the actionable error.
			if stage == "command" && (transport.IsStatus(startErr, 401) || transport.IsStatus(startErr, 403)) {
				return nil, unavailable
			}
			// Other failures still allow one ordinary retry on an awake console.
			if errors.Is(startErr, xal.ErrConsoleNotOn) || ctx.Err() != nil || !b.checkConsoleOn(ctx, conn) {
				return nil, unavailable
			}
		}
		b.status(Reconnecting, nil)
	}
}

func consoleOn(c xhome.Console) bool {
	return c.ID != "" && strings.EqualFold(c.Power, "On")
}

func (b *Controller) checkConsoleOn(ctx context.Context, conn *connection) bool {
	b.status(CheckingPower, nil)
	check, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	list, err := conn.service.Consoles(check)
	for _, c := range list {
		if err == nil && strings.EqualFold(c.ID, conn.console.ID) && consoleOn(c) {
			conn.console.Power = c.Power
			b.opts.diagnostic("provision retry power check result=ok on=true")
			return true
		}
	}
	b.opts.diagnostic("provision retry power check result=%q on=false", result(err))
	return false
}

func (b *Controller) provision(ctx context.Context, session *xhome.Session, conn *connection, attempt int) error {
	fastRetry := attempt == 1 && b.opts.Reconnect && consoleOn(conn.console)
	var previous string
	var since time.Time
	var shown time.Duration
	return session.Provision(ctx, conn.transfer, func(state string) error {
		changed := previous != state
		if changed {
			previous, since = state, time.Now()
			b.log("xHome: %s", state)
			switch state {
			case "WaitingForServer", "WaitingForResources", "Provisioning", "ReadyToConnect", "Provisioned", "Failed", "Error":
				b.opts.diagnostic("provision state=%s", state)
			default:
				b.opts.diagnostic("provision state=other")
			}
		}
		if !b.opts.Tray || state == "Provisioned" || state == "Failed" || state == "Error" {
			return nil
		}
		wait := time.Since(since).Truncate(time.Second)
		// The console agent may report a service startup failure after
		// 30–35 s. Tearing down at 20 s discards that actionable response.
		if fastRetry && state == "Provisioning" && wait >= 45*time.Second {
			return errProvisionStalled
		}
		if changed || wait != shown {
			shown = wait
			b.mu.Lock()
			if b.restartPending {
				b.mu.Unlock()
				return context.Canceled
			}
			b.state.Status = Preparing
			if attempt > 1 {
				b.state.Status = Reconnecting
			}
			b.state.StreamWait = wait
			b.state.ConsoleStatus.Power = conn.console.Power
			b.mu.Unlock()
			b.notify()
		}
		return nil
	})
}
