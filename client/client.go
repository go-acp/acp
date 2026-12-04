package client

import (
	"context"
	"log/slog"
	"time"

	"github.com/go-acp/acp"
)

type Handler interface {
	SessionUpdate(ctx context.Context, notification *acp.UpdateSessionNotification)

	RequestPermission(ctx context.Context, request *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error)
}

type ElicitationHandler interface {
	CreateElicitation(ctx context.Context, request *acp.CreateElicitationRequest) (*acp.CreateElicitationResponse, error)

	CompleteElicitation(ctx context.Context, notification *acp.CompleteElicitationNotification)
}

type Observer interface {
	ObserveUpdate(notification *acp.UpdateSessionNotification)

	ObserveRequest(method string, params any)

	ObserveCall(method string, params any)

	ObserveResult(method string, params, result any, err error)
}

type DisconnectObserver interface {
	ObserveDisconnect(err error)
}

const DefaultPromptCancelGrace = 5 * time.Second

type Options struct {
	Logger *slog.Logger

	StrictDecoding bool

	PromptCancelGrace time.Duration

	Observer Observer
}

type Conn interface {
	Close() error

	Wait() error

	Done() <-chan struct{}

	Initialize(ctx context.Context, request *acp.InitializeRequest) (*acp.InitializeResponse, error)

	AgentInitialization() *acp.InitializeResponse

	NewSession(ctx context.Context, request *acp.NewSessionRequest) (*acp.NewSessionResponse, error)

	ResumeSession(ctx context.Context, request *acp.ResumeSessionRequest) (*acp.ResumeSessionResponse, error)

	ListSessions(ctx context.Context, request *acp.ListSessionsRequest) (*acp.ListSessionsResponse, error)

	CloseSession(ctx context.Context, request *acp.CloseSessionRequest) (*acp.CloseSessionResponse, error)

	DeleteSession(ctx context.Context, request *acp.DeleteSessionRequest) (*acp.DeleteSessionResponse, error)

	SetConfigOption(ctx context.Context, request *acp.SetSessionConfigOptionRequest) (*acp.SetSessionConfigOptionResponse, error)

	SetSessionTitle(ctx context.Context, request *acp.SetSessionTitleRequest) (*acp.SetSessionTitleResponse, error)

	SessionStatus(ctx context.Context, request *acp.SessionStatusRequest) (*acp.SessionStatusResponse, error)

	SessionOptions(ctx context.Context, request *acp.SessionOptionsRequest) (*acp.SessionOptionsResponse, error)

	ArchiveSession(ctx context.Context, request *acp.ArchiveSessionRequest) (*acp.ArchiveSessionResponse, error)

	UnarchiveSession(ctx context.Context, request *acp.UnarchiveSessionRequest) (*acp.UnarchiveSessionResponse, error)

	ForkSession(ctx context.Context, request *acp.ForkSessionRequest) (*acp.ForkSessionResponse, error)

	Prompt(ctx context.Context, request *acp.PromptRequest) (*acp.PromptResponse, error)

	CancelSession(ctx context.Context, notification *acp.CancelSessionNotification) error

	CancelToolCall(ctx context.Context, request *acp.CancelToolCallRequest) (*acp.CancelToolCallResponse, error)

	CancelTerminal(ctx context.Context, request *acp.CancelTerminalRequest) (*acp.CancelTerminalResponse, error)

	Login(ctx context.Context, request *acp.LoginAuthRequest) (*acp.LoginAuthResponse, error)

	Logout(ctx context.Context, request *acp.LogoutAuthRequest) (*acp.LogoutAuthResponse, error)

	CallExtension(ctx context.Context, method string, params, result any) error

	NotifyExtension(ctx context.Context, method string, params any) error
}
