package main

import (
	"os"
	"syscall"
)

// A single writer owns a replica even across two overlapping deployments.
func lockReplica(path string) (func(), error) {
	f, err := os.OpenFile(path+".worker.lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, err
	}
	return func() { f.Close() }, nil
}
