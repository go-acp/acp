package agent

import "errors"

var ErrSessionClosed = errors.New("acp: the session is closed on this connection")
