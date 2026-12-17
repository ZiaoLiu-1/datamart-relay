package intake

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"

	"datamart-relay/internal/live"
)

// All replicas on this host mount the same state directory. Lock before
// starting a heartbeat or opening a socket, including during a rolling restart.
func singleton(role string) (*os.File, error) {
	if err := os.MkdirAll(live.Dir(), 0700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(live.Dir(), role+".lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, errors.New(role + " lock unavailable")
	}
	return f, nil
}
