package transport

import (
	"errors"
	"os"
	"os/exec"
	"testing"
)

func internalHelper(t *testing.T, mode string, options *CommandOptions) *Command {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command(executable)
	command.Env = append(os.Environ(), "ACP_TRANSPORT_HELPER="+mode, "GORACE=atexit_sleep_ms=0")
	agent, err := StartCommand(command, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = agent.Process().Kill()
		_ = agent.Close()
	})
	return agent
}

func TestCommandKeepsExitStatus(t *testing.T) {
	t.Parallel()
	agent := internalHelper(t, "exit", nil)
	if err := agent.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	var exitErr *exec.ExitError
	if !errors.As(agent.waitErr, &exitErr) || exitErr.ExitCode() != 3 {
		t.Fatalf("wait error: got %v, want exit status 3", agent.waitErr)
	}
}

func TestCommandCloseAfterExit(t *testing.T) {
	t.Parallel()
	for range 10 {
		agent := internalHelper(t, "quit", &CommandOptions{ShutdownGrace: 1})
		if _, err := agent.command.Process.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := agent.Close(); err != nil {
			t.Fatalf("Close after the agent exited: %v", err)
		}
	}
}
