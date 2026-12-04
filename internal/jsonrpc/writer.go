package jsonrpc

import (
	"io"
	"sync"
	"time"
)

type writer struct {
	output Transport

	mutex   sync.Mutex
	queue   []queuedMessage
	stopped bool
	err     error
	signal  chan struct{}

	drainExpired bool

	writing bool
	idle    *sync.Cond
	done    chan struct{}
}

type queuedMessage struct {
	data    []byte
	written func(error)
}

func newWriter(output Transport) *writer {
	w := &writer{
		output: output,
		signal: make(chan struct{}, 1),
		done:   make(chan struct{}),
	}
	w.idle = sync.NewCond(&w.mutex)
	return w
}

func (w *writer) enqueue(data []byte, written func(error)) bool {
	w.mutex.Lock()
	if w.stopped {
		w.mutex.Unlock()
		return false
	}
	if w.err != nil {
		err := w.err
		w.mutex.Unlock()
		if written != nil {
			written(err)
		}
		return true
	}
	w.queue = append(w.queue, queuedMessage{data: data, written: written})
	w.mutex.Unlock()
	w.notify()
	return true
}

func (w *writer) notify() {
	select {
	case w.signal <- struct{}{}:
	default:
	}
}

func (w *writer) run() {
	defer close(w.done)
	for {
		w.mutex.Lock()
		for len(w.queue) == 0 && !w.stopped {
			w.idle.Broadcast()
			w.mutex.Unlock()
			<-w.signal
			w.mutex.Lock()
		}
		if w.stopped {
			w.failQueued(io.ErrClosedPipe)
			w.idle.Broadcast()
			w.mutex.Unlock()
			return
		}
		message := w.queue[0]
		w.queue[0] = queuedMessage{}
		w.queue = w.queue[1:]
		previousErr := w.err
		w.writing = true
		w.mutex.Unlock()

		err := previousErr
		if err == nil {
			err = w.output.WriteMessage(message.data)
		}
		if message.written != nil {
			message.written(err)
		}
		w.mutex.Lock()
		w.writing = false
		if err != nil && previousErr == nil {
			w.err = err
			w.failQueued(err)
		}
		w.mutex.Unlock()
	}
}

func (w *writer) failQueued(err error) {
	for _, message := range w.queue {
		if message.written != nil {
			message.written(err)
		}
	}
	w.queue = nil
}

func (w *writer) drain(timeout time.Duration) {
	w.mutex.Lock()
	w.drainExpired = false
	w.mutex.Unlock()
	timer := time.AfterFunc(timeout, func() {
		w.mutex.Lock()
		w.drainExpired = true
		w.mutex.Unlock()
		w.idle.Broadcast()
	})
	defer timer.Stop()
	w.mutex.Lock()
	defer w.mutex.Unlock()
	for (len(w.queue) > 0 || w.writing) && !w.stopped && w.err == nil && !w.drainExpired {
		w.idle.Wait()
	}
}

func (w *writer) requestStop() {
	w.mutex.Lock()
	w.stopped = true
	w.mutex.Unlock()
	w.notify()
}

func (w *writer) join(timeout time.Duration) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-w.done:
	case <-timer.C:
	}
}
