//go:build windows

// Package console switches the Windows console to UTF-8 so Cyrillic log
// output is not garbled (mirrors the sys.stdout UTF-8 reconfigure in
// mattermost_parser.py).
package console

import "syscall"

// Setup enables UTF-8 output on Windows consoles.
func Setup() {
	kernel32 := syscall.NewLazyDLL("kernel32.dll")
	setCP := kernel32.NewProc("SetConsoleOutputCP")
	_, _, _ = setCP.Call(uintptr(65001))
}
