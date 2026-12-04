package agent

import "errors"

// ErrSessionClosed is returned when the Agent sends a message for a
// session after it answered session/close for it on this connection.
var ErrSessionClosed = errors.New("acp: the session is closed on this connection")
