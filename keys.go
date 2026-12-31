package main

import (
	"io"
	"os"
	"os/signal"
	"syscall"
)

// watchKeys calls onKey for each key pressed, without waiting for Enter. It does
// nothing unless both in and the output are terminals. stop restores in.
func watchKeys(in *os.File, out io.Writer, onKey func(key byte)) (stop func(), ok bool) {
	file, isFile := out.(*os.File)
	if !isFile {
		return nil, false
	}
	if info, err := file.Stat(); err != nil || info.Mode()&os.ModeCharDevice == 0 {
		return nil, false
	}
	restore, err := readKeysImmediately(in)
	if err != nil {
		return nil, false
	}

	interrupted := make(chan os.Signal, 1)
	signal.Notify(interrupted, os.Interrupt, syscall.SIGTERM)
	go func() {
		sig := <-interrupted
		restore()
		code := 1
		if number, ok := sig.(syscall.Signal); ok {
			code = 128 + int(number)
		}
		os.Exit(code)
	}()
	go func() {
		key := make([]byte, 1)
		for {
			if n, err := in.Read(key); err != nil {
				return
			} else if n == 1 {
				onKey(key[0])
			}
		}
	}()
	return restore, true
}
