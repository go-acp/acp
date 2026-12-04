package jsonrpc

import (
	"bufio"
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"io"
	"sync"
)

const DefaultMaxMessageSize = 64 << 20

var ErrMessageTooLarge = errors.New("jsonrpc: message too large")

type Transport interface {
	ReadMessage() (jsontext.Value, error)

	WriteMessage(message jsontext.Value) error

	Close() error
}

type Stream struct {
	MaxMessageSize int

	stream io.ReadWriteCloser
	reader *bufio.Reader

	err error

	writeMutex sync.Mutex
}

func NewStream(stream io.ReadWriteCloser) *Stream {
	return &Stream{stream: stream, reader: bufio.NewReader(stream)}
}

func (s *Stream) ReadMessage() (jsontext.Value, error) {
	if s.err != nil {
		return nil, s.err
	}
	limit := s.MaxMessageSize
	if limit <= 0 {
		limit = DefaultMaxMessageSize
	}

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

func (s *Stream) Close() error {
	return s.stream.Close()
}
