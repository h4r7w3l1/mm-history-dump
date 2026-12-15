//go:build !linux

package main

import "errors"

func lockReplica(_ string) (func(), error) {
	return nil, errors.New("mm-sync-worker requires the Linux container")
}
