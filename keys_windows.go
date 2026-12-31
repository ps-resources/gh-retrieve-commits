package main

import (
	"os"

	"golang.org/x/sys/windows"
)

// readKeysImmediately turns off line buffering and echo. Ctrl-C keeps working.
func readKeysImmediately(in *os.File) (restore func(), err error) {
	console := windows.Handle(in.Fd())
	var original uint32
	if err := windows.GetConsoleMode(console, &original); err != nil {
		return nil, err
	}
	mode := original &^ (windows.ENABLE_LINE_INPUT | windows.ENABLE_ECHO_INPUT)
	if err := windows.SetConsoleMode(console, mode); err != nil {
		return nil, err
	}
	return func() { windows.SetConsoleMode(console, original) }, nil
}
