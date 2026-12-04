//go:build unix

package transport

import (
	"os/exec"
	"syscall"
)

func prepareCommand(command *exec.Cmd) bool {
	if command.SysProcAttr == nil {
		command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		return true
	}
	attributes := command.SysProcAttr
	return attributes.Setsid || (attributes.Setpgid && attributes.Pgid == 0)
}

func (t *Command) killTree() error {
	err := t.command.Process.Kill()
	t.killGroup()
	return err
}

func (t *Command) killGroup() {
	if t.processGroup {
		_ = syscall.Kill(-t.command.Process.Pid, syscall.SIGKILL)
	}
}
