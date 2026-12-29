package kbm

import (
	"testing"

	"xboxpipe/internal/rtc"
)

func TestTouchpadCollections(t *testing.T) {
	mouse := collectionParent("\\\\?\\HID#SYNA3580&Col01#4&1234&0&0000#{mouse}")
	pad := collectionParent("\\\\?\\HID#SYNA3580&COL02#4&1234&0&0001#{digitizer}")
	if mouse == "" || mouse != pad {
		t.Fatal("sibling mouse and digitizer collections not matched")
	}
	for _, path := range []string{"", "unrecognized", "\\\\?\\HID#SYNA3580&Col01#4&5678&0&0000#{mouse}", "\\\\?\\HID#VID_046A&PID_0331&MI_01&Col01#4&1234&0&0000#{mouse}"} {
		if collectionParent(path) == pad {
			t.Fatal("matched unrelated hardware")
		}
	}
	// Enumerate metadata, never register for or read user input.
	t.Logf("touchpad mouse collections on this computer: %d", len(touchpadMice()))
}

func TestRawMouseSources(t *testing.T) {
	out := make(chan Event, 32)
	c := &Capture{events: out, touchpads: map[uintptr]bool{42: true}}
	c.input.useNative = true
	c.input.native = *NewNativeTracker(1)
	for _, id := range []uintptr{0, 42} {
		c.mouseInput(id, rawMouse{X: 7, Y: 9, Buttons: 120<<16 | 0x401})
		c.mouseInput(id, rawMouse{Buttons: 0x802 | 120<<16})
	}
	c.sample()
	if len(out) != 0 {
		t.Fatal("touchpad movement, tap or scrolling leaked")
	}
	for i, bit := range []uint8{rtc.MouseButtonLeft, rtc.MouseButtonRight, rtc.MouseButtonMiddle, rtc.MouseButtonX1, rtc.MouseButtonX2} {
		down := uint32(1) << (2 * i)
		c.mouseInput(9, rawMouse{X: 3, Y: -4, Buttons: 0xff88<<16 | 0x400 | down})
		c.mouseInput(42, rawMouse{Buttons: down << 1})
		c.mouseInput(9, rawMouse{Buttons: 120<<16 | 0x800 | down<<1})
		if len(out) != 2 {
			t.Fatalf("mouse button %d events=%d", i, len(out))
		}
		a, b := <-out, <-out
		if a.Kind != EventMouse || a.Mouse.Buttons != bit || a.Mouse.X != 6 || a.Mouse.Y != -8 || a.Mouse.WheelY != -120 ||
			b.Mouse.Buttons != 0 || b.Mouse.WheelX != 120 {
			t.Fatal(a, b)
		}
	}
	c.mouseInput(9, rawMouse{Flags: 1, X: 65535, Y: 1})
	c.bypass.Store(true)
	c.mouseInput(9, rawMouse{X: 12, Buttons: 1})
	c.sample()
	if len(out) != 0 {
		t.Fatal("unexpected absolute or released input")
	}
}

func TestTouchpadGamepad(t *testing.T) {
	out := make(chan Event, 4)
	c := &Capture{events: out, touchpads: map[uintptr]bool{42: true}}
	c.input.mapper = *NewMapper(1)
	c.mouseInput(42, rawMouse{X: 8, Buttons: 1})
	c.mouseInput(0, rawMouse{Y: 5, Buttons: 4})
	c.sample()
	if len(out) != 0 {
		t.Fatal("touchpad moved virtual controller")
	}
	c.mouseInput(9, rawMouse{X: 8, Buttons: 1})
	c.mouseInput(42, rawMouse{X: -8, Buttons: 2})
	c.sample()
	if len(out) != 1 {
		t.Fatal("mouse missing")
	}
	if ev := <-out; ev.Gamepad.RightThumbX <= 0 || ev.Gamepad.RightTrigger == 0 {
		t.Fatal(ev)
	}
	c.mouseInput(9, rawMouse{Buttons: 2})
	c.sample()
	if len(out) != 1 || (<-out).Gamepad.RightTrigger != 0 {
		t.Fatal("stuck trigger")
	}
}
