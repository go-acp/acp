package agent

import (
	"context"
	"log/slog"
	"time"

	"github.com/go-acp/acp"
)

type Handler interface {
	NewSession(ctx context.Context, request *acp.NewSessionRequest) (*acp.NewSessionResponse, error)

	ResumeSession(ctx context.Context, request *acp.ResumeSessionRequest) (*acp.ResumeSessionResponse, error)

	ListSessions(ctx context.Context, request *acp.ListSessionsRequest) (*acp.ListSessionsResponse, error)

	CloseSession(ctx context.Context, request *acp.CloseSessionRequest) (*acp.CloseSessionResponse, error)
}

type PromptHandler interface {
	Handler

	Prompt(ctx context.Context, call *PromptCall)

	Cancel(ctx context.Context, notification *acp.CancelSessionNotification)
}

type SessionServer interface {
	Handler

	ServeSession(ctx context.Context, session Session) error
}

type SessionDeleter interface {
	DeleteSession(ctx context.Context, request *acp.DeleteSessionRequest) (*acp.DeleteSessionResponse, error)
}

type SessionTitleSetter interface {
	SetSessionTitle(ctx context.Context, request *acp.SetSessionTitleRequest) (*acp.SetSessionTitleResponse, error)
}

type SessionStatusReporter interface {
	SessionStatus(ctx context.Context, request *acp.SessionStatusRequest) (*acp.SessionStatusResponse, error)
}

type SessionOptionsResolver interface {
	SessionOptions(ctx context.Context, request *acp.SessionOptionsRequest) (*acp.SessionOptionsResponse, error)
}

type SessionArchiver interface {
	ArchiveSession(ctx context.Context, request *acp.ArchiveSessionRequest) (*acp.ArchiveSessionResponse, error)
	UnarchiveSession(ctx context.Context, request *acp.UnarchiveSessionRequest) (*acp.UnarchiveSessionResponse, error)
}

type SessionForker interface {
	ForkSession(ctx context.Context, request *acp.ForkSessionRequest) (*acp.ForkSessionResponse, error)
}

type ConfigOptionSetter interface {
	SetConfigOption(ctx context.Context, request *acp.SetSessionConfigOptionRequest) (*acp.SetSessionConfigOptionResponse, error)
}

type ToolCallCanceller interface {
	CancelToolCall(ctx context.Context, request *acp.CancelToolCallRequest) (*acp.CancelToolCallResponse, error)
}

type TerminalCanceller interface {
	CancelTerminal(ctx context.Context, request *acp.CancelTerminalRequest) (*acp.CancelTerminalResponse, error)
}

type PromptKeyLookup interface {
	LookupPromptKey(ctx context.Context, sessionID acp.SessionID, key acp.IdempotencyKey) (acp.MessageID, bool, error)
}

type Authenticator interface {
	Login(ctx context.Context, request *acp.LoginAuthRequest) (*acp.LoginAuthResponse, error)
	Logout(ctx context.Context, request *acp.LogoutAuthRequest) (*acp.LogoutAuthResponse, error)
}

type Options struct {
	Info acp.Implementation

	Capabilities acp.AgentCapabilities

	AuthMethods []acp.AuthMethod

	Logger *slog.Logger

	StrictDecoding bool

	Recorder Recorder

	AcceptContent func(block *acp.OtherContentBlock) bool

	AcceptMCPServer func(server *acp.OtherMCPServer) bool

	CommittedPromptGrace time.Duration
}

type Recorder interface {
	Apply(sessionID acp.SessionID, update acp.SessionUpdate)
}

type Forgetter interface {
	Forget(sessionID acp.SessionID)
}

type CurrentSource interface {
	Recorder
	Current(sessionID acp.SessionID) []acp.SessionUpdate
}

type HistorySource interface {
	Recorder
	History(sessionID acp.SessionID) []acp.SessionUpdate
}

type Conn interface {
	Serve(server SessionServer) error

	ServePrompts(handler PromptHandler) error

	Close() error

	Done() <-chan struct{}

	ClientInitialization() *acp.InitializeRequest

	Session(sessionID acp.SessionID) Session

	CallExtension(ctx context.Context, method string, params, result any) error

	NotifyExtension(ctx context.Context, method string, params any) error

	CreateElicitation(ctx context.Context, request *acp.CreateElicitationRequest) (*acp.CreateElicitationResponse, error)

	CompleteElicitation(ctx context.Context, notification *acp.CompleteElicitationNotification) error
}

type Session interface {
	Context() context.Context

	NextPrompt(ctx context.Context) (*QueuedPrompt, error)

	TryNextPrompt() (*QueuedPrompt, bool)

	RunTurn(ctx context.Context, work func(ctx context.Context) (acp.StopReason, error)) error

	SetBackground(ctx context.Context, items []acp.BackgroundWork) error

	SyncState(ctx context.Context) error

	RestoreState(state acp.StateUpdate) error

	Replay(ctx context.Context, history []acp.SessionUpdate) error

	ID() acp.SessionID

	Conn() Conn

	Update(ctx context.Context, update acp.SessionUpdate) error

	UpdateWithMeta(ctx context.Context, update acp.SessionUpdate, meta acp.Meta) error

	RequestPermission(ctx context.Context, request *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error)

	CreateElicitation(ctx context.Context, request *acp.CreateElicitationRequest) (*acp.CreateElicitationResponse, error)

	CompleteElicitation(ctx context.Context, notification *acp.CompleteElicitationNotification) error
}
