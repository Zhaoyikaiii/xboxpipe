package kbm

import (
	"syscall"
	"unsafe"
)

var (
	registerRaw = user.NewProc("RegisterRawInputDevices")
	getRaw      = user.NewProc("GetRawInputData")
)

type rawDevice struct {
	Page, Usage uint16
	Flags       uint32
	Target      uintptr
}
type rawHeader struct {
	Kind, Size    uint32
	Device, Param uintptr
}
type rawMouse struct {
	Flags, Padding      uint16
	Buttons, RawButtons uint32
	X, Y                int32
	Extra               uint32
}
type rawKeyboard struct {
	Scan, Flags, Reserved, VK uint16
	Message, Extra            uint32
}
type rawPacket struct {
	Header rawHeader
	Mouse  rawMouse
}

const (
	mouseUsage    = 2
	keyboardUsage = 6
)

func rawSink(hwnd uintptr, usage uint16) error {
	device := rawDevice{1, usage, 0x100, hwnd} // RIDEV_INPUTSINK
	if hwnd == 0 {
		device.Flags = 1 // RIDEV_REMOVE
	} else if usage == mouseUsage {
		device.Flags |= 0x2000 // RIDEV_DEVNOTIFY
	}
	if ok, _, err := registerRaw.Call(uintptr(unsafe.Pointer(&device)), 1, unsafe.Sizeof(device)); ok == 0 {
		return err
	}
	return nil
}

func (c *Capture) raw(handle uintptr) {
	var packet rawPacket
	size := uint32(unsafe.Sizeof(packet))
	// SyscallN keeps the packet and argument array on this thread's stack,
	// including at high mouse polling rates.
	n, _, _ := syscall.SyscallN(getRaw.Addr(), handle, 0x10000003, uintptr(unsafe.Pointer(&packet)), uintptr(unsafe.Pointer(&size)), unsafe.Sizeof(packet.Header))
	if uint32(n) == 0xffffffff {
		return
	}
	switch packet.Header.Kind {
	case 0:
		if n >= unsafe.Sizeof(packet) {
			c.mouseInput(packet.Header.Device, packet.Mouse)
		}
	case 1:
		// RegisterHotKey cannot distinguish left/right modifier taps. Only the
		// explicit RightCtrl setting uses raw keyboard input, never a dormant hook.
		if c.hotkeys[ControlToggle].VK != RightCtrl || c.keyboard != 0 || c.isActive() || n < unsafe.Sizeof(packet.Header)+unsafe.Sizeof(rawKeyboard{}) {
			return
		}
		key := (*rawKeyboard)(unsafe.Pointer(&packet.Mouse))
		if key.VK == 17 && key.Flags&2 != 0 { // RI_KEY_E0
			if key.Flags&1 == 0 {
				c.rightDown = true
			} else if c.rightDown {
				c.rightDown = false
				go c.change(true, nil)
			}
		} else if key.Flags&1 == 0 {
			c.rightDown = false
		}
	}
}

func (c *Capture) mouseInput(device uintptr, m rawMouse) {
	// Windows can report precision touchpad gestures with a null hDevice.
	if device == 0 || c.touchpads[device] || !c.isActive() || c.bypass.Load() || c.input.exiting {
		return
	}
	s := &c.input
	if m.Flags&1 == 0 { // relative motion only
		if s.useNative {
			s.native.Move(m.X, m.Y)
		} else {
			s.mapper.Move(m.X, m.Y)
		}
	}
	flags := uint16(m.Buttons)
	if flags == 0 {
		return
	}
	if s.useNative {
		delta := int32(int16(m.Buttons >> 16))
		if flags&0x400 != 0 { // RI_MOUSE_WHEEL
			s.native.Wheel(0, delta)
		}
		if flags&0x800 != 0 { // RI_MOUSE_HWHEEL
			s.native.Wheel(delta, 0)
		}
	}
	// Each button owns two consecutive flags, down then up.
	for i, v := range [...]uint32{MouseLeft, MouseRight, MouseMiddle, MouseX1, MouseX2} {
		for j := range 2 {
			if flags&(1<<(2*i+j)) != 0 {
				if _, ev, emit := s.keyEvent(v, j == 0); emit {
					c.emit(ev)
				}
			}
		}
	}
}
