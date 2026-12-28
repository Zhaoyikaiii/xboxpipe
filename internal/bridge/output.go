package bridge

import (
	"context"
	"runtime"
	"slices"
	"time"

	"xboxpipe/internal/audio"
)

// outputRoute belongs to the controller, not the Xbox session. The tray can
// see a headset arrive while idle, during setup or between reconnections.
type outputRoute struct {
	pin    string // --device or a menu choice, resolved to a stable ID once
	system bool   // follow only the system default, ignoring other arrivals

	initialized bool
	devices     []audio.Device
	recent      []string // newly active outputs, oldest first
	active      audio.Device
}

func (r *outputRoute) automatic() bool { return r.pin == "" && !r.system }

func outputByID(ds []audio.Device, id string) audio.Device {
	for _, d := range ds {
		if d.ID == id {
			return d
		}
	}
	return audio.Device{}
}

func (r *outputRoute) update(ds []audio.Device) error {
	if !r.initialized && r.pin != "" {
		d, err := audio.Select(ds, r.pin)
		if err != nil {
			return err
		}
		r.pin = d.ID
	}
	def, _ := audio.Select(ds, "")
	if r.initialized && r.automatic() {
		// Only compare stable IDs. Reordering, renaming and repeated Windows
		// notifications must never restart an otherwise working renderer.
		r.recent = slices.DeleteFunc(r.recent, func(id string) bool {
			return outputByID(ds, id).ID == ""
		})
		prev, _ := audio.Select(r.devices, "")
		newDefault := def.ID != "" && outputByID(r.devices, def.ID).ID == ""
		// Switching the default between existing devices takes precedence.
		// A driver promoting a newly connected or already active headset
		// must preserve the previous output for when the headset goes away.
		if def.ID != "" && prev.ID != "" && def.ID != prev.ID && !newDefault &&
			def.ID != r.active.ID && outputByID(ds, prev.ID).ID != "" {
			r.recent = nil
		}
		for _, d := range ds {
			if !d.Default && outputByID(r.devices, d.ID).ID == "" {
				r.recent = append(r.recent, d.ID)
			}
		}
		// Prefer the new default if a single plug exposes several endpoints.
		if newDefault {
			r.recent = append(r.recent, def.ID)
		}
	}
	r.initialized, r.devices = true, ds
	r.active = def
	if r.active.ID == "" && len(ds) > 0 {
		r.active = ds[0]
	}
	if d := outputByID(ds, r.pin); d.ID != "" {
		r.active = d
	} else if n := len(r.recent); n != 0 {
		r.active = outputByID(ds, r.recent[n-1])
	}
	return nil
}

func (b *Controller) OutputDevice() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.output.pin
}

func (b *Controller) AutomaticOutput() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.output.automatic()
}

// SetOutputDevice pins a device. An empty name follows the system default.
func (b *Controller) SetOutputDevice(name string) error {
	_, err := b.refreshOutput(&outputRoute{pin: name, system: name == ""})
	return err
}

func (b *Controller) SetAutomaticOutput() error {
	_, err := b.refreshOutput(&outputRoute{})
	return err
}

// Serialize enumeration with explicit selections. Never hold the controller
// lock while waiting for a device driver, or call the UI under either lock.
func (b *Controller) refreshOutput(choice *outputRoute) (audio.Device, error) {
	b.outputScan.Lock()
	ds, err := audio.Devices()
	if err != nil {
		b.outputScan.Unlock()
		return audio.Device{}, err
	}
	d, changed, err := b.applyOutputs(ds, choice)
	b.outputScan.Unlock()
	if changed {
		b.notify()
	}
	return d, err
}

func (b *Controller) applyOutputs(ds []audio.Device, choice *outputRoute) (audio.Device, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	next := b.output
	if choice != nil {
		next = *choice
	}
	if err := next.update(ds); err != nil {
		return audio.Device{}, false, err
	}
	d := next.active
	name := d.Name
	if d.ID == "" {
		name = "等待输出设备…"
	}
	moved := d.ID != b.output.active.ID
	changed := moved || name != b.state.OutputName || choice != nil
	b.output, b.state.OutputName = next, name
	if moved {
		b.state.OutputRetrying = false
		signal(b.outputWake)
	}
	return d, changed, nil
}

func (b *Controller) setOutputRetrying(id string, retrying bool) {
	b.mu.Lock()
	changed := b.output.active.ID == id && b.state.OutputRetrying != retrying
	if changed {
		b.state.OutputRetrying = retrying
	}
	b.mu.Unlock()
	if changed {
		b.notify()
	}
}

func (b *Controller) watchOutputs() func() {
	ctx, cancel := context.WithCancel(b.ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		audio.WatchOutputs(ctx, func() {
			// The Mac menu has no output picker. Avoid polling Core Audio
			// while idle. Windows uses event notifications even before play.
			if runtime.GOOS == "darwin" && b.State().Status != Connected {
				return
			}
			// A transient enumeration error leaves the current sink playing.
			_, _ = b.refreshOutput(nil)
		})
	}()
	return func() {
		cancel()
		<-done
	}
}

type outputPlayer func(context.Context, audio.Device, *audio.Ring, func(string)) error

// Only one consumer may own ring.gain. Join the old renderer before starting
// the new one. A removed or temporarily unavailable endpoint never closes
// the remote stream, even if WASAPI fails before its removal notification.
func (b *Controller) play(ctx context.Context, ring *audio.Ring, play outputPlayer) error {
	backoff := 250 * time.Millisecond
	for ctx.Err() == nil {
		b.mu.Lock()
		select {
		case <-b.outputWake:
		default:
		}
		d := b.output.active
		b.mu.Unlock()
		if d.ID == "" {
			b.opts.diagnostic("audio output waiting")
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-b.outputWake:
				continue
			}
		}

		render, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		start := time.Now()
		go func() {
			done <- play(render, d, ring, func(info string) {
				b.setOutputRetrying(d.ID, false)
				b.log("Audio output: %s (%s)", d.Name, info)
				b.opts.diagnostic("audio output ready")
			})
		}()
		select {
		case <-ctx.Done():
			cancel()
			<-done
			return ctx.Err()
		case <-b.outputWake:
			cancel()
			<-done
			backoff = 250 * time.Millisecond
		case err := <-done:
			cancel()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if time.Since(start) > 5*time.Second {
				backoff = 250 * time.Millisecond
			}
			b.setOutputRetrying(d.ID, true)
			b.opts.diagnostic("audio output retry result=%q delay=%s", result(err), backoff)
			b.log("Audio output stopped: %v", err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-b.outputWake:
				backoff = 250 * time.Millisecond
			case <-time.After(backoff):
				_, _ = b.refreshOutput(nil)
				backoff = min(4*time.Second, backoff*2)
			}
		}
	}
	return ctx.Err()
}
