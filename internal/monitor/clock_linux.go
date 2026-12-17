package monitor

import "syscall"

// Read-only adjtimex (Modes=0) checks the host kernel discipline from Docker.
func synced() any {
	var t syscall.Timex
	state, err := syscall.Adjtimex(&t)
	if err != nil {
		return nil
	}
	return state != 5 && t.Status&0x40 == 0
}
