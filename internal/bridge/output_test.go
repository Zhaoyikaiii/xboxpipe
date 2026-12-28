package bridge

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"xboxpipe/internal/audio"
)

func TestOutputRoute(t *testing.T) {
	speakers := audio.Device{Index: 1, Name: "Speakers", ID: "speaker", Default: true}
	phone := audio.Device{Index: 2, Name: "Headphones", ID: "h1"}
	usb := audio.Device{Index: 3, Name: "Headphones", ID: "h2"}
	remote := audio.Device{Index: 4, Name: "Display", ID: "hdmi"}
	check := func(r *outputRoute, want string, ds ...audio.Device) {
		t.Helper()
		if err := r.update(ds); err != nil || r.active.ID != want {
			t.Fatalf("got %+v err=%v, want %q", r, err, want)
		}
	}

	var auto outputRoute
	check(&auto, "speaker", remote, speakers)
	check(&auto, "h1", remote, speakers, phone)
	check(&auto, "h1", phone, speakers, remote)
	check(&auto, "h2", phone, speakers, remote, usb)
	check(&auto, "h1", phone, speakers, remote)
	check(&auto, "speaker", speakers, remote)
	check(&auto, "")
	check(&auto, "speaker", speakers, remote)
	check(&auto, "h1", speakers, remote, phone)
	speakers.Default, remote.Default = false, true
	check(&auto, "hdmi", speakers, remote, phone)
	check(&auto, "hdmi", remote, phone, speakers)
	remote.Default, speakers.Default = false, true
	check(&auto, "speaker", speakers, remote, phone)
	check(&auto, "h2", remote, phone, usb) // former default gone, new device present
	check(&auto, "speaker", speakers)

	system := outputRoute{system: true}
	check(&system, "speaker", speakers)
	check(&system, "speaker", speakers, phone)
	speakers.Default, phone.Default = false, true
	check(&system, "h1", speakers, phone)
	check(&system, "speaker", speakers)
	speakers.Default, phone.Default = true, false
	pinned := outputRoute{pin: "2"}
	check(&pinned, "h1", speakers, phone)
	phone.Index, usb.Index = 3, 2
	check(&pinned, "h1", usb, phone, speakers)
	check(&pinned, "speaker", usb, speakers)
	check(&pinned, "h1", usb, speakers, phone)
	if pinned.pin != "h1" || pinned.automatic() {
		t.Fatal("forgot manual selection after reconnect")
	}
}

func TestOutputHeadsetDefault(t *testing.T) {
	// Some drivers select the new default immediately, others report it
	// after the device becomes active. Both should restore the first headset.
	for _, delayed := range []bool{false, true} {
		var r outputRoute
		speaker := audio.Device{ID: "speaker", Default: true}
		first := audio.Device{ID: "usb"}
		second := audio.Device{ID: "bluetooth"}
		check := func(want string, ds ...audio.Device) {
			t.Helper()
			if err := r.update(ds); err != nil || r.active.ID != want {
				t.Fatalf("delayed=%t got %+v err=%v, want %q", delayed, r, err, want)
			}
		}
		check("speaker", speaker)
		check("usb", speaker, first)
		if delayed {
			check("bluetooth", speaker, first, second)
		}
		speaker.Default, second.Default = false, true
		check("bluetooth", speaker, first, second)
		speaker.Default = true
		check("usb", speaker, first)
		check("speaker", speaker)
	}
}

func TestOutputSelection(t *testing.T) {
	b := &Controller{outputWake: make(chan struct{}, 1)}
	d := audio.Device{ID: "id", Default: true, Name: "Speakers"}
	if _, changed, err := b.applyOutputs([]audio.Device{d}, nil); err != nil || !changed || len(b.outputWake) != 1 || !b.AutomaticOutput() {
		t.Fatal("initial route", b.State(), err)
	}
	<-b.outputWake
	d.Name = "Headphones"
	if _, changed, err := b.applyOutputs([]audio.Device{d}, nil); err != nil || !changed || b.State().OutputName != d.Name || len(b.outputWake) != 0 {
		t.Fatal("a rename should only refresh the label", b.State(), err)
	}
	if _, _, err := b.applyOutputs([]audio.Device{d}, &outputRoute{pin: "gone"}); err == nil || b.State().OutputName != d.Name || !b.AutomaticOutput() {
		t.Fatal("invalid menu choice changed the route")
	}
	if _, _, err := b.applyOutputs([]audio.Device{d}, &outputRoute{pin: d.ID}); err != nil || b.OutputDevice() != d.ID || b.AutomaticOutput() || len(b.outputWake) != 0 {
		t.Fatal("pinning the current output interrupted playback", err)
	}
}

func TestOutputHotplug(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &Controller{outputWake: make(chan struct{}, 1), state: State{Status: Connected, MicEnabled: true}}
		speakers := audio.Device{ID: "s", Name: "Speakers", Default: true}
		phone := audio.Device{ID: "h", Name: "Headphones"}
		var live atomic.Int32
		starts := make(chan string, 10)
		fail := make(chan struct{})
		ring := audio.NewRing(30, &audio.Levels{})
		player := func(ctx context.Context, d audio.Device, r *audio.Ring, ready func(string)) error {
			if live.Add(1) != 1 || r != ring {
				t.Error("renderers overlapped or switched rings")
			}
			defer live.Add(-1)
			ready("fake")
			starts <- d.ID
			select {
			case <-ctx.Done():
				time.Sleep(15 * time.Millisecond) // emulate driver shutdown
				return ctx.Err()
			case <-fail:
				return errors.New("device invalidated")
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- b.play(ctx, ring, player) }()
		change := func(ds ...audio.Device) {
			t.Helper()
			if _, _, err := b.applyOutputs(ds, nil); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
		expect := func(want string) {
			t.Helper()
			time.Sleep(20 * time.Millisecond)
			synctest.Wait()
			if want != "" {
				select {
				case got := <-starts:
					if got != want {
						t.Fatalf("started %q, want %q", got, want)
					}
				default:
					t.Fatalf("missing start for %q", want)
				}
			}
			if len(starts) != 0 || len(done) != 0 {
				t.Fatal("extra renderer start or remote session interrupted")
			}
		}
		change(speakers)
		expect("s")
		change(speakers, phone)
		expect("h")
		change(phone, speakers)
		expect("")
		fail <- struct{}{} // playback can stop before the device notification
		synctest.Wait()
		if !b.State().OutputRetrying {
			t.Fatal("missing local output retry indication")
		}
		change(speakers)
		expect("s")
		if b.State().OutputRetrying {
			t.Fatal("stale retry indication after device change")
		}
		change()
		expect("")
		if live.Load() != 0 || b.State().OutputName != "等待输出设备…" {
			t.Fatal("no device should pause only local playback")
		}
		change(speakers)
		expect("s")
		change(speakers, phone)
		change(speakers) // unplug while the old driver is still stopping
		expect("s")
		if s := b.State(); s.OutputName != speakers.Name || !s.MicEnabled || s.Status != Connected {
			t.Fatal("hotplug altered the stream or microphone", s)
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) || live.Load() != 0 {
			t.Fatal("renderer left behind", err)
		}
	})
}
