//go:build unix

package transport_test

import (
	"bytes"
	"path/filepath"
	"syscall"
	"testing"
)

func TestCommandTreeAfterExit(t *testing.T) {
	t.Parallel()
	heartbeat := filepath.Join(t.TempDir(), "heartbeat")
	var stderr bytes.Buffer
	command := helperCommand(t, "tree-exit", helperFileEnv+"="+heartbeat)
	command.Stderr = &stderr
	agent := startHelper(t, command, nil)
	waitForHeartbeat(t, agent, heartbeat)
	if err := closeWithin(t, agent); err != nil {
		t.Fatalf("Close: %v, stderr: %s", err, stderr.String())
	}
	checkHeartbeatStopped(t, heartbeat)
}

func TestCommandKeepsSysProcAttr(t *testing.T) {
	t.Parallel()
	command := helperCommand(t, "echo")
	attributes := &syscall.SysProcAttr{}
	command.SysProcAttr = attributes
	agent := startHelper(t, command, nil)
	if command.SysProcAttr != attributes || attributes.Setpgid {
		t.Errorf("StartCommand changed the SysProcAttr of the caller: %+v", command.SysProcAttr)
	}
	if err := closeWithin(t, agent); err != nil {
		t.Fatal(err)
	}
}

func TestCommandProcessGroup(t *testing.T) {
	t.Parallel()
	agent := startHelper(t, helperCommand(t, "echo"), nil)
	pid := agent.Process().Pid
	group, err := syscall.Getpgid(pid)
	if err != nil {
		t.Fatal(err)
	}
	if group != pid {
		t.Errorf("process group of the agent: got %d, want %d", group, pid)
	}
	if err := closeWithin(t, agent); err != nil {
		t.Fatal(err)
	}
}
