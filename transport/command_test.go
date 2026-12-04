package transport_test

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-acp/acp/transport"
)

const (
	helperModeEnv  = "ACP_TRANSPORT_HELPER"
	helperFileEnv  = "ACP_TRANSPORT_HELPER_FILE"
	helperLifetime = 30 * time.Second
	closeLimit     = 10 * time.Second
	testGrace      = 200 * time.Millisecond
)

func TestMain(m *testing.M) {
	if mode := os.Getenv(helperModeEnv); mode != "" {
		os.Exit(runHelper(mode))
	}
	os.Exit(m.Run())
}

func runHelper(mode string) int {
	go func() {
		time.Sleep(helperLifetime)
		os.Exit(3)
	}()
	switch mode {
	case "echo":
		return helperEcho()
	case "hang":
		_, _ = io.Copy(io.Discard, os.Stdin)
		select {}
	case "tree":
		if err := startHeartbeat(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		_, _ = io.Copy(io.Discard, os.Stdin)
		select {}
	case "tree-exit":
		if err := startHeartbeat(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		_, _ = io.Copy(io.Discard, os.Stdin)
		return 0
	case "exit":
		_, _ = io.Copy(io.Discard, os.Stdin)
		return 3
	case "quit":
		return 0
	case "crash":
		return 3
	case "heartbeat":
		return helperHeartbeat()
	case "agent":
		return helperAgent(helperSessions{})
	case "crash-agent":
		return helperAgent(crashingSessions{})
	}
	fmt.Fprintf(os.Stderr, "unknown helper mode %q\n", mode)
	return 2
}

func helperEcho() int {
	stdio := transport.Stdio(nil)
	for {
		message, err := stdio.ReadMessage()
		if errors.Is(err, io.EOF) {
			if err := stdio.Close(); err != nil {
				fmt.Fprintln(os.Stderr, err)
				return 1
			}
			return 0
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		if err := stdio.WriteMessage(message); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}
}

type heartbeatStarted struct {
	PID int `json:"pid"`
}

func startHeartbeat() error {
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	grandchild := exec.Command(executable)
	grandchild.Env = append(os.Environ(), helperModeEnv+"=heartbeat")
	grandchild.Stderr = os.Stderr
	if err := grandchild.Start(); err != nil {
		return err
	}
	message, err := json.Marshal(heartbeatStarted{PID: grandchild.Process.Pid})
	if err != nil {
		return err
	}
	_, err = os.Stdout.Write(append(message, '\n'))
	return err
}

func helperHeartbeat() int {
	file, err := os.OpenFile(os.Getenv(helperFileEnv), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	for {
		if _, err := file.Write([]byte{'.'}); err != nil {
			return 1
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func helperCommand(t *testing.T, mode string, env ...string) *exec.Cmd {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command(executable)
	command.Env = append(os.Environ(), helperModeEnv+"="+mode, "GORACE=atexit_sleep_ms=0")
	command.Env = append(command.Env, env...)
	return command
}

func startHelper(t *testing.T, command *exec.Cmd, options *transport.CommandOptions) *transport.Command {
	t.Helper()
	agent, err := transport.StartCommand(command, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = agent.Process().Kill()
		_ = agent.Close()
	})
	return agent
}

func closeWithin(t *testing.T, agent *transport.Command) error {
	t.Helper()
	start := time.Now()
	err := agent.Close()
	if elapsed := time.Since(start); elapsed > closeLimit {
		t.Errorf("Close took %v, want less than %v", elapsed, closeLimit)
	}
	return err
}

func TestCommandEcho(t *testing.T) {
	t.Parallel()
	var stderr bytes.Buffer
	command := helperCommand(t, "echo")
	command.Stderr = &stderr
	agent := startHelper(t, command, nil)
	want := `{"jsonrpc":"2.0","method":"echo","params":{"text":"hello"}}`
	if err := agent.WriteMessage([]byte(want)); err != nil {
		t.Fatal(err)
	}
	message, err := agent.ReadMessage()
	if err != nil || string(message) != want {
		t.Fatalf("read %s, %v", message, err)
	}
	if err := closeWithin(t, agent); err != nil {
		t.Fatalf("Close: %v, stderr: %s", err, stderr.String())
	}
	if err := agent.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
	if _, err := agent.ReadMessage(); err == nil {
		t.Error("read after Close: got nil error")
	}
}

func TestCommandHang(t *testing.T) {
	t.Parallel()
	agent := startHelper(t, helperCommand(t, "hang"), &transport.CommandOptions{ShutdownGrace: testGrace})
	err := closeWithin(t, agent)
	if err == nil || !strings.Contains(err.Error(), "was killed") {
		t.Fatalf("Close: got %v, want the killed error", err)
	}
	if again := agent.Close(); again == nil || again.Error() != err.Error() {
		t.Errorf("second Close: got %v, want %v", again, err)
	}
}

func TestCommandTree(t *testing.T) {
	t.Parallel()
	heartbeat := filepath.Join(t.TempDir(), "heartbeat")
	var stderr bytes.Buffer
	command := helperCommand(t, "tree", helperFileEnv+"="+heartbeat)
	command.Stderr = &stderr
	agent := startHelper(t, command, &transport.CommandOptions{ShutdownGrace: testGrace})
	waitForHeartbeat(t, agent, heartbeat)
	err := closeWithin(t, agent)
	if err == nil || !strings.Contains(err.Error(), "was killed") {
		t.Fatalf("Close: got %v, want the killed error", err)
	}
	checkHeartbeatStopped(t, heartbeat)
}

func waitForHeartbeat(t *testing.T, agent *transport.Command, heartbeat string) {
	t.Helper()
	message, err := agent.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	var started heartbeatStarted
	if err := json.Unmarshal(message, &started); err != nil || started.PID == 0 {
		t.Fatalf("decode %s: %v", message, err)
	}
	t.Cleanup(func() {
		if grandchild, err := os.FindProcess(started.PID); err == nil {
			_ = grandchild.Kill()
		}
	})
	deadline := time.Now().Add(closeLimit)
	for heartbeatSize(t, heartbeat) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the grandchild did not start its heartbeat")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func checkHeartbeatStopped(t *testing.T, heartbeat string) {
	t.Helper()
	deadline := time.Now().Add(closeLimit)
	size, stable := heartbeatSize(t, heartbeat), 0
	for stable < 5 {
		if time.Now().After(deadline) {
			t.Fatal("the grandchild still writes its heartbeat after Close")
		}
		time.Sleep(50 * time.Millisecond)
		next := heartbeatSize(t, heartbeat)
		if next == size {
			stable++
		} else {
			size, stable = next, 0
		}
	}
}

func heartbeatSize(t *testing.T, heartbeat string) int64 {
	t.Helper()
	info, err := os.Stat(heartbeat)
	if errors.Is(err, os.ErrNotExist) {
		return 0
	}
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

func readUntilEnd(t *testing.T, agent *transport.Command) {
	t.Helper()
	for {
		if _, err := agent.ReadMessage(); err != nil {
			return
		}
	}
}

func checkExitError(t *testing.T, err error, code int) {
	t.Helper()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("got %v, want an *exec.ExitError", err)
	}
	if code >= 0 && exitErr.ExitCode() != code {
		t.Fatalf("exit code: got %d, want %d", exitErr.ExitCode(), code)
	}
}

func TestCommandCrashReturnsExitError(t *testing.T) {
	t.Parallel()
	agent := startHelper(t, helperCommand(t, "crash"), nil)
	readUntilEnd(t, agent)
	err := closeWithin(t, agent)
	checkExitError(t, err, 3)
	if again := agent.Close(); again != err {
		t.Errorf("second Close: got %v, want %v", again, err)
	}
}

func TestCommandKilledAgentReturnsExitError(t *testing.T) {
	t.Parallel()
	agent := startHelper(t, helperCommand(t, "hang"), nil)
	if err := agent.Process().Kill(); err != nil {
		t.Fatal(err)
	}
	readUntilEnd(t, agent)
	checkExitError(t, closeWithin(t, agent), -1)
}

func TestCommandRequestedCloseIgnoresExitStatus(t *testing.T) {
	t.Parallel()
	agent := startHelper(t, helperCommand(t, "exit"), nil)
	read := make(chan struct{})
	go func() {
		defer close(read)
		readUntilEnd(t, agent)
	}()
	if err := closeWithin(t, agent); err != nil {
		t.Fatalf("Close: %v", err)
	}
	<-read
	if err := agent.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
}

func TestCommandStartFails(t *testing.T) {
	t.Parallel()
	missing := filepath.Join(t.TempDir(), "missing-agent-"+strconv.Itoa(os.Getpid()))
	if _, err := transport.StartCommand(exec.Command(missing), nil); err == nil {
		t.Fatal("StartCommand of a missing program: got nil error")
	}
}
