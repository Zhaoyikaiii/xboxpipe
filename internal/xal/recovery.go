package xal

import (
	"context"
	"errors"
	"strings"
	"time"
)

var ErrConsoleNotOn = errors.New("Xbox is not confirmed on")

// Recovery is only for an already awake, paired console. Never toggle remote
// features, sign the player out, or send StopStreaming to another client.
func (r *ConsoleReader) recoveryCommand(ctx context.Context, id, kind, command string) error {
	s, err := r.readDevice(ctx, id)
	if err != nil {
		return &PowerError{"state", err}
	}
	if !strings.EqualFold(s.Power, "On") {
		return ErrConsoleNotOn
	}
	if s.Remote == nil || !*s.Remote || s.Streaming == nil || !*s.Streaming {
		return ErrRemoteDisabled
	}
	op, err := r.submitCommand(ctx, id, kind, command, []object{{}})
	if err != nil {
		return &PowerError{"command", err}
	}
	if err := r.waitPower(ctx, id, op); err != nil {
		return &PowerError{"operation", err}
	}
	return nil
}

// StartStreamingManagement requests a service start, never a power operation.
// Only the next xHome session can establish whether streaming is healthy.
func (r *ConsoleReader) StartStreamingManagement(ctx context.Context, id string) error {
	return r.recoveryCommand(ctx, id, "GameStreaming", "StartStreamingManagementService")
}

// Restart is user-confirmed. Acknowledgement can precede shutdown by several
// seconds. Require sustained On readings after the transition, or a full boot
// grace period when the management service keeps reporting the pre-boot state.
func (r *ConsoleReader) Restart(ctx context.Context, id string) error {
	if err := r.recoveryCommand(ctx, id, "Power", "Reboot"); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	start := time.Now()
	var online time.Time
	seenOffline := false
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return &PowerError{"state", ctx.Err()}
		case <-tick.C:
		}
		s, err := r.readDevice(ctx, id)
		if err != nil {
			if errors.Is(err, ErrRemoteDisabled) {
				return err
			}
			online = time.Time{}
			continue
		}
		if !strings.EqualFold(s.Power, "On") {
			if s.Power != "" && !strings.EqualFold(s.Power, "Unknown") {
				seenOffline = true
			}
			online = time.Time{}
			continue
		}
		if online.IsZero() {
			online = time.Now()
		}
		if (seenOffline || time.Since(start) >= time.Minute) && time.Since(online) >= 10*time.Second {
			return nil
		}
	}
}
