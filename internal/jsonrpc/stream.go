package jsonrpc

import (
	"bufio"
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"io"
	"sync"
)

// DefaultMaxMessageSize is the default limit for one incoming message of a
// Stream.
const DefaultMaxMessageSize = 64 << 20

// ErrMessageTooLarge is returned by a transport's ReadMessage for one
// message over its size limit. The transport dropped that message and can
// read the next one.
var ErrMessageTooLarge = errors.New("jsonrpc: message too large")

// Transport carries whole messages.
type Transport interface {
	// ReadMessage returns the next message. It returns io.EOF at the end
	// of input, and an error that matches ErrMessageTooLarge for a message
	// that it dropped. Any other error ends the input. Only one goroutine
	// calls it.
	ReadMessage() (jsontext.Value, error)
	// WriteMessage writes one message. Only one goroutine calls it.
	WriteMessage(message jsontext.Value) error
	// Close closes the transport. It must interrupt a blocked ReadMessage
	// and WriteMessage.
	Close() error
}

// Stream is a Transport over a byte stream: one message per line, as the
// stdio transport of ACP defines.
type Stream struct {
	// MaxMessageSize limits one incoming message, in bytes, not counting
	// its line ending. Zero means DefaultMaxMessageSize. Set it before the
	// first ReadMessage.
	MaxMessageSize int

	stream io.ReadWriteCloser
	reader *bufio.Reader
	// err is a read error to return after the message too large that
	// came with it.
	err error

	writeMutex sync.Mutex
}

// NewStream returns a Stream over stream. Close closes stream.
func NewStream(stream io.ReadWriteCloser) *Stream {
	return &Stream{stream: stream, reader: bufio.NewReader(stream)}
}

// ReadMessage returns the next line without its line ending ("\n" or
// "\r\n"). It skips blank lines. A line over the limit is dropped, and
// ReadMessage returns ErrMessageTooLarge for it. A last line without a
// line ending is a message.
func (s *Stream) ReadMessage() (jsontext.Value, error) {
	if s.err != nil {
		return nil, s.err
	}
	limit := s.MaxMessageSize
	if limit <= 0 {
		limit = DefaultMaxMessageSize
	}
	// Keep at most the limit plus the longest line ending, and check the
	// limit after the line ending is removed.
	const maxLineEnding = 2
	var line []byte
	tooLong := false
	for {
		chunk, err := s.reader.ReadSlice('\n')
		switch {
		case tooLong:
		case len(line)+len(chunk) > limit+maxLineEnding:
			tooLong, line = true, nil
		default:
			line = append(line, chunk...)
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if !tooLong {
			line = bytes.TrimSuffix(line, []byte("\n"))
			line = bytes.TrimSuffix(line, []byte("\r"))
			if len(line) > limit {
				tooLong, line = true, nil
			}
		}
		if tooLong {
			s.err = err
			return nil, ErrMessageTooLarge
		}
		if len(bytes.TrimSpace(line)) > 0 {
			if err != nil {
				s.err = err
			}
			return line, nil
		}
		if err != nil {
			s.err = err
			return nil, err
		}
		line = line[:0]
	}
}

// WriteMessage writes message and a newline in one Write call. A message
// with a raw newline would break the framing, so it is an error.
func (s *Stream) WriteMessage(message jsontext.Value) error {
	if bytes.IndexByte(message, '\n') >= 0 {
		return errors.New("jsonrpc: message has a raw newline")
	}
	line := make([]byte, 0, len(message)+1)
	line = append(append(line, message...), '\n')
	s.writeMutex.Lock()
	defer s.writeMutex.Unlock()
	_, err := s.stream.Write(line)
	return err
}

// Close closes the byte stream.
func (s *Stream) Close() error {
	return s.stream.Close()
}
