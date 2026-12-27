// Single-instance lock (0.4.2) + critical-section audit.
//
// Two taskboard processes on one ledger (double procd start, manual
// run next to the service, upgrade script starting a second copy)
// would each load-mutate-save and silently lose each other's tasks;
// saveMu only serializes within a process. So startup takes an
// exclusive non-blocking flock on <db>.lock and holds the fd for
// the process lifetime (the kernel releases it on any exit,
// including SIGKILL/power loss — no stale-lock cleanup, ever).
// A second instance fails fast with the holder's pid instead of
// corrupting the board. TASKBOARD_INSTANCE_LOCK=off is the escape
// hatch (e.g. exotic filesystems without flock); doctor reports
// lock state read-only and never takes it, so the upgrade gate can
// run while the old instance is up.
//
// Critical-section audit (0.4.2). Lock order, never reversed:
//
//	mu (tool dispatch; held across load/mutate/saveDB fsync)
//	 ├─ presenceMu  (touchPresence / list_agents; leaf)
//	 ├─ eph.mu      (progress/steer; held across steer.log fsync)
//	 ├─ saveMu      (saveDB + loadDB restore; leaf)
//	 └─ nonceMu     (signURL insert; leaf)
//	nonceMu alone in fileHandler verify; waitMu alone (wait_tasks
//	cap); upload/download semaphores alone (transfer streaming,
//	no mu held). waitTasks polls under mu, then reads its private
//	DB copy unlocked — safe, the copy is never shared.
//
// Known costs, accepted for the router budget: mu is held across
// ledger/steer fsync, so one slow eMMC flush stalls tool calls
// (health no longer queues behind it — checkLedger is lock-free).
// eph.mu across steer.log append+fsync is the same trade: steer is
// rare and consequential, correctness over latency.
package main

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
)

// instanceLockFile is held open for the process lifetime.
var instanceLockFile *os.File

func instanceLockPath() string { return dbPath + ".lock" }

func instanceLockEnabled() bool {
	v := os.Getenv("TASKBOARD_INSTANCE_LOCK")
	return v != "off" && v != "0" && !strings.EqualFold(v, "false")
}

// acquireInstanceLock takes the flock or returns a descriptive
// error naming the holder pid when known.
func acquireInstanceLock() error {
	if !instanceLockEnabled() {
		return nil
	}
	path := instanceLockPath()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return fmt.Errorf("open %s: %w", path, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		holder := readLockPID(path)
		f.Close()
		if holder > 0 {
			return fmt.Errorf("another taskboard instance (pid %d) already holds %s; refusing to share one ledger (TASKBOARD_INSTANCE_LOCK=off overrides)", holder, path)
		}
		return fmt.Errorf("another taskboard instance already holds %s; refusing to share one ledger (TASKBOARD_INSTANCE_LOCK=off overrides)", path)
	}
	// Record pid for doctor / error messages. Best effort: the
	// flock, not the file content, is the lock.
	f.Truncate(0)
	f.Seek(0, 0)
	fmt.Fprintf(f, "%d\n", os.Getpid())
	f.Sync()
	instanceLockFile = f
	return nil
}

func readLockPID(path string) int {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	n, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil {
		return 0
	}
	return n
}

// instanceLockState is doctor's read-only view: it never takes the
// lock (that would disturb a running instance / the upgrade gate).
func instanceLockState() string {
	if !instanceLockEnabled() {
		return "off (TASKBOARD_INSTANCE_LOCK)"
	}
	pid := readLockPID(instanceLockPath())
	if pid <= 0 {
		return "free (no holder recorded)"
	}
	if _, err := os.Stat(fmt.Sprintf("/proc/%d", pid)); err == nil {
		return fmt.Sprintf("held by pid %d", pid)
	}
	return fmt.Sprintf("free (stale pid %d, flock released on exit)", pid)
}
