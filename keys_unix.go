//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package main

import (
	"errors"
	"os"
	"os/signal"

	"golang.org/x/sys/unix"
)

// readKeysImmediately turns off line buffering and echo. Ctrl-C and newlines in
// output keep working, which they would not in raw mode.
func readKeysImmediately(in *os.File) (restore func(), err error) {
	fd := int(in.Fd())
	// Changing the terminal from the background would stop the process.
	foreground := func() bool {
		group, err := unix.IoctlGetInt(fd, unix.TIOCGPGRP)
		return err == nil && group == unix.Getpgrp()
	}
	if !foreground() {
		return nil, errors.New("not in the foreground of a terminal")
	}
	original, err := unix.IoctlGetTermios(fd, getTermios)
	if err != nil {
		return nil, err
	}
	mode := *original
	mode.Lflag &^= unix.ICANON | unix.ECHO
	mode.Cc[unix.VMIN], mode.Cc[unix.VTIME] = 1, 0
	if err := unix.IoctlSetTermios(fd, setTermios, &mode); err != nil {
		return nil, err
	}

	// After Ctrl-Z and bg, make reads fail instead of stopping the process.
	signal.Ignore(unix.SIGTTIN)
	// After Ctrl-Z and fg, the shell may have reset the terminal.
	resumed := make(chan os.Signal, 1)
	signal.Notify(resumed, unix.SIGCONT)
	go func() {
		for range resumed {
			if foreground() {
				unix.IoctlSetTermios(fd, setTermios, &mode)
			}
		}
	}()
	return func() {
		signal.Stop(resumed)
		if foreground() {
			unix.IoctlSetTermios(fd, setTermios, original)
		}
	}, nil
}
