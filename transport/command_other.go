//go:build !unix && !windows

package transport

import "os/exec"

func prepareCommand(*exec.Cmd) bool {
	return false
}

func (t *Command) killTree() error {
	return t.command.Process.Kill()
}

func (*Command) killGroup() {}
