//go:build windows

package transport

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"time"
)

const taskkillTimeout = 3 * time.Second

func prepareCommand(*exec.Cmd) bool {
	return false
}

func (t *Command) killTree() error {
	ctx, cancel := context.WithTimeout(context.Background(), taskkillTimeout)
	defer cancel()
	pid := strconv.Itoa(t.command.Process.Pid)
	taskkill := exec.CommandContext(ctx, taskkillPath(), "/T", "/F", "/PID", pid)
	taskkill.WaitDelay = time.Second
	if taskkill.Run() == nil {
		return nil
	}
	err := t.command.Process.Kill()
	if errors.Is(err, syscall.EINVAL) {
		return os.ErrProcessDone
	}
	return err
}

func (*Command) killGroup() {}

func taskkillPath() string {
	if root := os.Getenv("SystemRoot"); root != "" {
		return filepath.Join(root, "System32", "taskkill.exe")
	}
	return "taskkill.exe"
}
