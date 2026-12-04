package client

import "errors"

// ErrPromptOutcomeUnknown is returned by [Conn.Prompt] when its context or
// the connection ended and no response arrived. The prompt may have been
// inserted. Retry it with the same idempotency key, or ask the user.
var ErrPromptOutcomeUnknown = errors.New("acp: the prompt may have been inserted")
