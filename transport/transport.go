// Package transport has the transports of ACP over byte streams: one
// JSON-RPC message per line, over any stream ([NewStream]), over standard
// input and output for an Agent ([Stdio]), and to an Agent subprocess for
// a Client ([StartCommand]). [Pipe] connects a Client and an Agent in one
// process.
//
// A transport that frames messages itself, such as one over WebSocket,
// implements acp.Transport directly.
package transport

import (
	"encoding/json/jsontext"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/jsonrpc"
)

// DefaultMaxMessageSize is the default limit for one incoming message: 64
// MiB.
const DefaultMaxMessageSize = jsonrpc.DefaultMaxMessageSize

// StreamOptions configures a stream transport. The zero value, or nil,
// gives the defaults.
type StreamOptions struct {
	// MaxMessageSize limits one incoming message, in bytes, not counting
	// its line ending. A longer line is dropped, and ReadMessage returns
	// an error that matches acp.ErrMessageTooLarge. Zero means
	// DefaultMaxMessageSize.
	MaxMessageSize int
}

// NewStream returns a transport over a byte stream that carries one
// JSON-RPC message per line, as the stdio transport of ACP defines. Lines
// end with "\n" or "\r\n"; blank lines are skipped. Close closes stream,
// and it must interrupt a blocked Read and Write of stream.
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

// Stdio returns the transport of an Agent that a Client launched
// as a subprocess: the Agent reads standard input and writes standard
// output. Write logs to standard error, never to standard output.
//
// Close closes standard output and makes Read return io.EOF at once. A
// read of standard input that blocks cannot be interrupted, so it stays in
// a goroutine until the input has data or ends, which is harmless in a
// process that exits after Close.
func Stdio(options *StreamOptions) acp.Transport {
	return newStream(&stdioStream{chunks: make(chan stdioChunk), closed: make(chan struct{})}, options)
}

// stdioStream is standard input and output as one byte stream.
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

// readLoop reads standard input in its own goroutine, so that Read can
// return when the transport is closed.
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

// Close closes standard output and ends Read.
func (t *stdioStream) Close() error {
	var err error
	t.closeOnce.Do(func() {
		close(t.closed)
		err = os.Stdout.Close()
	})
	return err
}

// DefaultShutdownGrace is how long Command.Close waits for the
// Agent to exit after it closes the Agent's standard input.
const DefaultShutdownGrace = 5 * time.Second

// CommandOptions configures a Command. The zero value, or nil, gives the
// defaults.
type CommandOptions struct {
	// ShutdownGrace is how long Close waits for the process to exit before
	// it kills it. Zero means DefaultShutdownGrace.
	ShutdownGrace time.Duration
	// MaxMessageSize limits one message from the Agent, as
	// [StreamOptions.MaxMessageSize] does.
	MaxMessageSize int
}

// Command is the Client side of the stdio transport: an acp.Transport to
// an Agent that runs as a subprocess.
type Command struct {
	command       *exec.Cmd
	stdin         io.WriteCloser
	stdout        io.ReadCloser
	stream        *jsonrpc.Stream
	shutdownGrace time.Duration

	closeOnce sync.Once
	closeErr  error
}

// StartCommand starts command with pipes for its standard input and
// output. The command's Stderr is left as the caller set it; nil discards
// the Agent's logs.
func StartCommand(command *exec.Cmd, options *CommandOptions) (*Command, error) {
	stdin, err := command.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := command.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := command.Start(); err != nil {
		return nil, fmt.Errorf("acp: start agent: %w", err)
	}
	if options == nil {
		options = &CommandOptions{}
	}
	transport := &Command{command: command, stdin: stdin, stdout: stdout, shutdownGrace: options.ShutdownGrace}
	transport.stream = newStream(&commandStream{transport: transport}, &StreamOptions{MaxMessageSize: options.MaxMessageSize})
	return transport, nil
}

// ReadMessage reads the next line of the Agent's standard output.
func (t *Command) ReadMessage() (jsontext.Value, error) {
	return t.stream.ReadMessage()
}

// WriteMessage writes a line to the Agent's standard input.
func (t *Command) WriteMessage(message jsontext.Value) error {
	return t.stream.WriteMessage(message)
}

// commandStream is the byte stream of a Command: the Agent's
// standard output and input. Its Close is not used: Command.Close
// ends the process.
type commandStream struct{ transport *Command }

func (s *commandStream) Read(data []byte) (int, error)  { return s.transport.stdout.Read(data) }
func (s *commandStream) Write(data []byte) (int, error) { return s.transport.stdin.Write(data) }
func (s *commandStream) Close() error                   { return s.transport.Close() }

// Close ends the connection as the stdio transport describes: it closes
// the Agent's standard input, waits for the process to exit, and kills it
// after the grace period. It returns nil when the process exits on its
// own, even with a non-zero status.
func (t *Command) Close() error {
	t.closeOnce.Do(func() {
		_ = t.stdin.Close()
		// The exit status does not matter here: an Agent that exits after
		// its input closed has shut down as the spec describes.
		exited := make(chan struct{})
		go func() {
			_ = t.command.Wait()
			close(exited)
		}()
		grace := t.shutdownGrace
		if grace <= 0 {
			grace = DefaultShutdownGrace
		}
		timer := time.NewTimer(grace)
		defer timer.Stop()
		select {
		case <-exited:
		case <-timer.C:
			if err := t.command.Process.Kill(); err != nil {
				t.closeErr = fmt.Errorf("acp: kill agent: %w", err)
			}
			<-exited
			if t.closeErr == nil {
				t.closeErr = fmt.Errorf("acp: agent did not exit within %v and was killed", grace)
			}
		}
	})
	return t.closeErr
}

// Process returns the Agent process.
func (t *Command) Process() *os.Process {
	return t.command.Process
}

// Pipe returns two connected in-memory transports, as net.Pipe does for
// network connections: a message that one end writes, the other end
// reads. There is no buffer and no framing: WriteMessage waits until the
// other end reads the message. Close of either end ends both: ReadMessage
// returns io.EOF, and WriteMessage returns io.ErrClosedPipe.
//
// Use it to run a Client and an Agent in one process, for example in
// tests.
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
