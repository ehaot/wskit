//go:build windows

package bench

import "syscall"

// processCPUSeconds 返回当前进程累计用户态 + 内核态 CPU 秒数
func processCPUSeconds() float64 {
	h, err := syscall.GetCurrentProcess()
	if err != nil {
		return 0
	}
	var creation, exit, kernel, user syscall.Filetime
	if err := syscall.GetProcessTimes(h, &creation, &exit, &kernel, &user); err != nil {
		return 0
	}
	ticks := func(ft syscall.Filetime) uint64 {
		return uint64(ft.HighDateTime)<<32 | uint64(ft.LowDateTime)
	}
	// FILETIME 以 100ns 为单位
	return float64(ticks(kernel)+ticks(user)) * 100 / 1e9
}
