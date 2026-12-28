package audio

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Frame is one 20 ms mono Opus input frame. Channel sends copy the samples.
type Frame [Rate / 50]int16

type Device struct {
	Index    int
	Name, ID string
	Default  bool
}

// Device arrival can generate a burst of notifications while the driver
// creates the endpoint and chooses a default. Give it a moment to settle.
// Recheck periodically even if a notification was missed.
func watchOutputChanges(ctx context.Context, changes <-chan struct{}, refresh func()) {
	interval := 15 * time.Second
	if changes == nil {
		interval = time.Second
	}
	refresh()
	timer := time.NewTimer(interval)
	defer timer.Stop()
	pending := false
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-changes:
			if !pending {
				timer.Reset(180 * time.Millisecond)
				pending = true
			}
		case <-timer.C:
			refresh()
			if pending {
				// Some drivers announce the endpoint before it is usable.
				timer.Reset(time.Second)
				pending = false
			} else {
				timer.Reset(interval)
			}
		}
	}
}

func Select(devices []Device, name string) (Device, error) {
	var matches []Device
	for _, d := range devices {
		if (name == "" && d.Default) || name == strconv.Itoa(d.Index) || name == d.ID {
			return d, nil
		}
		if name != "" && strings.EqualFold(name, d.Name) {
			matches = append(matches, d)
		}
	}
	if len(matches) == 0 && name != "" {
		for _, d := range devices {
			if strings.Contains(strings.ToLower(d.Name), strings.ToLower(name)) {
				matches = append(matches, d)
			}
		}
	}
	if len(matches) == 1 {
		return matches[0], nil
	}
	if len(matches) > 1 {
		return Device{}, fmt.Errorf("ambiguous device %q, use its index", name)
	}
	return Device{}, fmt.Errorf("no active device matching %q, check devices", name)
}
