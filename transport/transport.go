package transport

import (
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/jsonrpc"
)

const DefaultMaxMessageSize = jsonrpc.DefaultMaxMessageSize

type StreamOptions struct {
	MaxMessageSize int
}

func NewStream(stream io.ReadWriteCloser, options *StreamOptions) acp.Transport {
	return newStream(stream, options)
}

func newStream(stream io.ReadWriteCloser, options *StreamOptions) *jsonrpc.Stream {
	framed := jsonrpc.NewStream(stream)
	if options != nil {
		framed.MaxMessageSize = options.MaxMessageSize
	}
	return framed
}

func Stdio(options *StreamOptions) acp.Transport {
	return newStream(&stdioStream{chunks: make(chan stdioChunk), closed: make(chan struct{})}, options)
}

type stdioStream struct {
	startOnce sync.Once
	closeOnce sync.Once
	chunks    chan stdioChunk
	closed    chan struct{}
	pending   []byte
	readErr   error
}

type stdioChunk struct {
	data []byte
	err  error
}

func (t *stdioStream) readLoop() {
	buffer := make([]byte, 64<<10)
	for {
		n, err := os.Stdin.Read(buffer)
		chunk := stdioChunk{data: append([]byte(nil), buffer[:n]...), err: err}
		select {
		case t.chunks <- chunk:
		case <-t.closed:
			return
		}
		if err != nil {
			return
		}
	}
}

func (t *stdioStream) Read(data []byte) (int, error) {
	t.startOnce.Do(func() { go t.readLoop() })
	for len(t.pending) == 0 {
		if t.readErr != nil {
			return 0, t.readErr
		}
		select {
		case chunk := <-t.chunks:
			t.pending, t.readErr = chunk.data, chunk.err
		case <-t.closed:
			return 0, io.EOF
		}
	}
	n := copy(data, t.pending)
	t.pending = t.pending[n:]
	return n, nil
}

func (*stdioStream) Write(data []byte) (int, error) {
	return os.Stdout.Write(data)
}

func (t *stdioStream) Close() error {
	var err error
	t.closeOnce.Do(func() {
		close(t.closed)
		err = os.Stdout.Close()
	})
	return err
}

const DefaultShutdownGrace = 5 * time.Second

const (
	maxCommandWaitDelay = time.Second
	commandExitMargin   = time.Second
)

type CommandOptions struct {
	ShutdownGrace time.Duration

	MaxMessageSize int
}

type Command struct {
	command       *exec.Cmd
	stdin         io.WriteCloser
	stdout        io.ReadCloser
	stream        *jsonrpc.Stream
	shutdownGrace time.Duration
	processGroup  bool

	closeOnce sync.Once
	closeErr  error
	waitErr   error

	stateMutex   sync.Mutex
	closeStarted bool
	outputEnded  bool
}

func StartCommand(command *exec.Cmd, options *CommandOptions) (*Command, error) {
	if options == nil {
		options = &CommandOptions{}
	}
	grace := options.ShutdownGrace
	if grace <= 0 {
		grace = DefaultShutdownGrace
	}
	stdin, err := command.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := command.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if command.WaitDelay == 0 {
		command.WaitDelay = min(grace, maxCommandWaitDelay)
	}
	processGroup := prepareCommand(command)
	if err := command.Start(); err != nil {
		return nil, fmt.Errorf("acp: start agent: %w", err)
	}
	transport := &Command{
		command:       command,
		stdin:         stdin,
		stdout:        stdout,
		shutdownGrace: grace,
		processGroup:  processGroup,
	}
	transport.stream = newStream(&commandStream{transport: transport}, &StreamOptions{MaxMessageSize: options.MaxMessageSize})
	return transport, nil
}

func (t *Command) ReadMessage() (jsontext.Value, error) {
	return t.stream.ReadMessage()
}

func (t *Command) WriteMessage(message jsontext.Value) error {
	return t.stream.WriteMessage(message)
}

type commandStream struct{ transport *Command }

func (s *commandStream) Read(data []byte) (int, error) {
	n, err := s.transport.stdout.Read(data)
	if err != nil {
		s.transport.endOutput()
	}
	return n, err
}

func (s *commandStream) Write(data []byte) (int, error) { return s.transport.stdin.Write(data) }
func (s *commandStream) Close() error                   { return s.transport.Close() }

func (t *Command) endOutput() {
	t.stateMutex.Lock()
	defer t.stateMutex.Unlock()
	if !t.closeStarted {
		t.outputEnded = true
	}
}

func (t *Command) startClose() bool {
	t.stateMutex.Lock()
	defer t.stateMutex.Unlock()
	t.closeStarted = true
	return t.outputEnded
}

func (t *Command) Close() error {
	t.closeOnce.Do(t.close)
	return t.closeErr
}

func (t *Command) close() {
	unrequested := t.startClose()
	_ = t.stdin.Close()
	exited := make(chan error, 1)
	go func() { exited <- t.command.Wait() }()
	grace := time.NewTimer(t.shutdownGrace)
	defer grace.Stop()
	select {
	case err := <-exited:
		t.finish(err)
		var exitErr *exec.ExitError
		if unrequested && errors.As(t.waitErr, &exitErr) {
			t.closeErr = fmt.Errorf("acp: agent exited: %w", t.waitErr)
		}
		return
	case <-grace.C:
	}
	switch err := t.killTree(); {
	case errors.Is(err, os.ErrProcessDone):
	case err != nil:
		t.closeErr = fmt.Errorf("acp: kill agent: %w", err)
	default:
		t.closeErr = fmt.Errorf("acp: agent did not exit within %v and was killed", t.shutdownGrace)
	}
	limit := time.NewTimer(t.command.WaitDelay + commandExitMargin)
	defer limit.Stop()
	select {
	case err := <-exited:
		t.finish(err)
	case <-limit.C:
		t.killGroup()
	}
}

func (t *Command) finish(waitErr error) {
	if errors.Is(waitErr, exec.ErrWaitDelay) {
		waitErr = nil
	}
	t.waitErr = waitErr
	t.killGroup()
}

func (t *Command) Process() *os.Process {
	return t.command.Process
}

func Pipe() (client, agent acp.Transport) {
	shared := &pipeShared{done: make(chan struct{})}
	toAgent, toClient := make(chan jsontext.Value), make(chan jsontext.Value)
	return &pipeEnd{in: toClient, out: toAgent, shared: shared},
		&pipeEnd{in: toAgent, out: toClient, shared: shared}
}

type pipeShared struct {
	done      chan struct{}
	closeOnce sync.Once
}

type pipeEnd struct {
	in     <-chan jsontext.Value
	out    chan<- jsontext.Value
	shared *pipeShared
}

func (p *pipeEnd) ReadMessage() (jsontext.Value, error) {
	select {
	case message := <-p.in:
		return message, nil
	case <-p.shared.done:
		return nil, io.EOF
	}
}

func (p *pipeEnd) WriteMessage(message jsontext.Value) error {
	select {
	case <-p.shared.done:
		return io.ErrClosedPipe
	default:
	}
	select {
	case p.out <- message:
		return nil
	case <-p.shared.done:
		return io.ErrClosedPipe
	}
}

func (p *pipeEnd) Close() error {
	p.shared.closeOnce.Do(func() { close(p.shared.done) })
	return nil
}
