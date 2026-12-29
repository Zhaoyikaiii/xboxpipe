package kbm

import (
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

var (
	rawDeviceList = user.NewProc("GetRawInputDeviceList")
	rawDeviceInfo = user.NewProc("GetRawInputDeviceInfoW")
)

type rawListEntry struct {
	handle uintptr
	kind   uint32
}

// A Precision Touchpad can expose both a mouse and a digitizer collection.
// Match the physical instance, never a vendor or a display name. E.g. the
// SYNA3580 mouse has &Col01 and ends in &0000, its touchpad has &Col02/&0001.
func collectionParent(path string) string {
	parts := strings.SplitN(strings.ToUpper(path), "#", 4)
	if len(parts) < 3 {
		return ""
	}
	model, col, ok := strings.Cut(parts[1], "&COL")
	if !ok || model == "" || len(col) != 2 {
		return ""
	}
	instance := parts[2]
	if i := strings.LastIndexByte(instance, '&'); i > 0 && len(instance)-i == 5 {
		instance = instance[:i]
	}
	if instance == "" {
		return ""
	}
	return parts[0] + "#" + model + "#" + instance
}

func rawParent(handle uintptr) string {
	var path [1024]uint16
	size := uint32(len(path)) // RIDI_DEVICENAME measures UTF-16 characters
	n, _, _ := rawDeviceInfo.Call(handle, 0x20000007, uintptr(unsafe.Pointer(&path[0])), uintptr(unsafe.Pointer(&size)))
	if n == 0 || n >= uintptr(len(path)) {
		return ""
	}
	return collectionParent(windows.UTF16ToString(path[:n]))
}

func isTouchpadCollection(handle uintptr) bool {
	// RID_DEVICE_INFO contains a 24-byte union. The HID member starts
	// with vendor, product and version, then usage page and usage.
	var info struct {
		Size, Kind, Vendor, Product, Version uint32
		Page, Usage                          uint16
		_                                    [8]byte
	}
	size := uint32(unsafe.Sizeof(info))
	info.Size = size
	n, _, _ := rawDeviceInfo.Call(handle, 0x2000000b, uintptr(unsafe.Pointer(&info)), uintptr(unsafe.Pointer(&size)))
	return n == unsafe.Sizeof(info) && info.Kind == 2 && info.Page == 0x0d && info.Usage == 5
}

// Enumerate only when capture starts or hardware changes. Mouse packets
// need just a handle lookup, including at high polling rates.
func touchpadMice() map[uintptr]bool {
	var count uint32
	size := unsafe.Sizeof(rawListEntry{})
	for range 3 {
		if n, _, _ := rawDeviceList.Call(0, uintptr(unsafe.Pointer(&count)), size); n != 0 || count == 0 {
			return nil
		}
		devices := make([]rawListEntry, count)
		n, _, err := rawDeviceList.Call(uintptr(unsafe.Pointer(&devices[0])), uintptr(unsafe.Pointer(&count)), size)
		if n > uintptr(len(devices)) {
			if err == windows.ERROR_INSUFFICIENT_BUFFER {
				continue
			}
			return nil
		}
		parents := make(map[string]bool)
		for _, d := range devices[:n] {
			if d.kind == 2 && isTouchpadCollection(d.handle) {
				if parent := rawParent(d.handle); parent != "" {
					parents[parent] = true
				}
			}
		}
		pads := make(map[uintptr]bool)
		for _, d := range devices[:n] {
			if d.kind == 0 && len(parents) > 0 && parents[rawParent(d.handle)] {
				pads[d.handle] = true
			}
		}
		return pads
	}
	return nil
}
