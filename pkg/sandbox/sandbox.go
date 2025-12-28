package sandbox

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"time"
)

// SandboxConfig defines limits for the task
type SandboxConfig struct {
	MemoryLimitMB int
	CgroupName    string
}

// Run executes a command in an isolated environment
func Run(ctx context.Context, config SandboxConfig, cmdName string, args []string) (string, error) {
	// 1. Prepare Command with Namespaces
	cmd := exec.CommandContext(ctx, cmdName, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags: syscall.CLONE_NEWUTS | syscall.CLONE_NEWPID | syscall.CLONE_NEWNS,
	}

	// 2. Setup Stdout/Stderr capture
	// In a real system, we'd stream this. For prototype, capture to buffer or simple file.
	// We'll let the caller handle streaming via the returned combined output for simplicity here,
	// or return a buffer. Let's return output as string for this specific simple interface.
	output, err := cmd.CombinedOutput()
	
	// NOTE: Getting the PID to add to Cgroup is tricky with CombinedOutput because it waits.
	// We need Start(), then add PID, then Wait().
	// Re-doing with Start/Wait pattern.
	
	cmd = exec.CommandContext(ctx, cmdName, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags: syscall.CLONE_NEWUTS | syscall.CLONE_NEWPID | syscall.CLONE_NEWNS,
	}
	
	// We need to set up pipes manually if we want to read output
	// But to keep it simple and fulfill the "CombinedOutput" style:
	// Let's us piping.
	
	// Actually, strictly speaking, to enforce Cgroups on the *process*, we should add the *current* process 
	// to cgroups and then fork, or use a "cgroup procs" write.
	// The standard way for a manager is: Start process -> paused? No, standard exec doesn't pause.
	// Race condition: Process starts and consumes memory before we add it to Cgroup.
	// Solution: Use a "launcher" pattern or write to cgroup.procs immediately after Start() 
	// which is 'good enough' for a prototype, or use cgroup v2 "cgroup.procs" of the *parent* 
	// if we isolate the worker thread? No.
	// 
	// Better approach for prototype: 
	// Using `cmd.Start()`, getting `cmd.Process.Pid`, adding to cgroup, then `cmd.Wait()`.
	// There is a small window where it runs unrestricted. 
	// To fix this strictly, passing 'cgroup' via CreateProcess attributes (not easily supported in pure Go os/exec without cgo or unsafe).
	// We will proceed with the "Start -> Add -> Wait" approach as acceptable for this level of prototype.

	// Ensure Cgroup exists
	cgroupPath := filepath.Join("/sys/fs/cgroup", "nomad-zero", config.CgroupName)
	if err := setupCgroup(cgroupPath, config.MemoryLimitMB); err != nil {
		return "", fmt.Errorf("failed to list cgroup: %v", err)
	}
	// Cleanup cgroup after run
	defer cleanupCgroup(cgroupPath)

	outPipe, err := cmd.StdoutPipe()
	if err != nil {
		return "", err
	}
	cmd.Stderr = cmd.Stdout // Merge stderr to stdout

	if err := cmd.Start(); err != nil {
		return "", fmt.Errorf("cmd start failed: %v", err)
	}

	// Add PID to Cgroup
	if err := addToCgroup(cgroupPath, cmd.Process.Pid); err != nil {
		// Try to kill if we can't contain
		cmd.Process.Kill()
		return "", fmt.Errorf("failed to add to cgroup: %v", err)
	}

	// Read output
	outputBytes, err := io.ReadAll(outPipe)
	if err != nil {
		// Log error but continue to wait
	}

	waitErr := cmd.Wait()
	
	fullOutput := string(outputBytes)
	if waitErr != nil {
		fullOutput += fmt.Sprintf("\nCommand exited with error: %v", waitErr)
	}

	return fullOutput, waitErr
}

// setupCgroup creates the directory and sets limits
func setupCgroup(path string, memMB int) error {
	// user must be root or use cgroup delegation. Assuming root for prototype.
	if err := os.MkdirAll(path, 0755); err != nil {
		return err
	}

	// memory.max
	limitBytes := int64(memMB) * 1024 * 1024
	memMax := filepath.Join(path, "memory.max")
	if err := os.WriteFile(memMax, []byte(strconv.FormatInt(limitBytes, 10)), 0644); err != nil {
		return fmt.Errorf("failed to write memory limit: %v", err)
	}
	
	// Add other controllers if needed (cpu etc)
	// ensuring subtree monitoring if nested...
	return nil
}

// addToCgroup writes the PID to cgroup.procs
func addToCgroup(path string, pid int) error {
	procsFile := filepath.Join(path, "cgroup.procs")
	return os.WriteFile(procsFile, []byte(strconv.Itoa(pid)), 0644)
}

// cleanupCgroup removes the directory
func cleanupCgroup(path string) {
	// Usually processes must be gone. os.Remove works on directory if empty of procs.
	// we just try.
	os.Remove(path) 
}

// Helper for io.ReadAll since we didn't import io
import "io"
