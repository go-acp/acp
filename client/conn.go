package client

import (
	"context"
	"crypto/rand"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"sync"
	"time"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/acprpc"
	"github.com/go-acp/acp/internal/jsonrpc"
)

type unimplementedHandler struct{}

func (unimplementedHandler) SessionUpdate(context.Context, *acp.UpdateSessionNotification) {}

func (unimplementedHandler) RequestPermission(context.Context, *acp.RequestPermissionRequest) (*acp.RequestPermissionResponse, error) {
	return &acp.RequestPermissionResponse{Outcome: &acp.CancelledPermissionOutcome{}}, nil
}

type clientConn struct {
	acprpc.Endpoint
	handler     Handler
	observer    Observer
	cancelGrace time.Duration

	sendMutex    sync.Mutex
	disconnected bool

	mutex          sync.Mutex
	initialized    *acp.InitializeResponse
	clientRequest  *acp.InitializeRequest
	sentOtherCalls bool
}

func New(transport acp.Transport, handler Handler, options *Options) Conn {
	if options == nil {
		options = &Options{}
	}
	if handler == nil {
		handler = unimplementedHandler{}
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	conn := &clientConn{
		handler:     handler,
		observer:    options.Observer,
		cancelGrace: options.PromptCancelGrace,
	}
	if conn.cancelGrace <= 0 {
		conn.cancelGrace = DefaultPromptCancelGrace
	}
	conn.Strict = options.StrictDecoding
	conn.Logger = logger
	rpcOptions := jsonrpc.Options{
		Handler: &clientDispatcher{conn: conn},
		Logger:  logger,
	}
	if observer, ok := options.Observer.(DisconnectObserver); ok {
		rpcOptions.Disconnected = func(err error) { conn.observeDisconnect(observer, err) }
	}
	conn.RPC = jsonrpc.New(transport, rpcOptions)
	conn.RPC.Start()
	return conn
}

func (c *clientConn) observeDisconnect(observer DisconnectObserver, err error) {
	if errors.Is(err, io.EOF) {
		err = fmt.Errorf("acp: the Agent ended the connection: %w", err)
	}
	c.sendMutex.Lock()
	defer c.sendMutex.Unlock()
	c.disconnected = true
	observer.ObserveDisconnect(err)
}

func (c *clientConn) Close() error {
	return c.RPC.Close()
}

func (c *clientConn) Wait() error {
	return c.RPC.Wait()
}

func (c *clientConn) Done() <-chan struct{} {
	return c.RPC.InputDone()
}

func (c *clientConn) Initialize(ctx context.Context, request *acp.InitializeRequest) (*acp.InitializeResponse, error) {
	c.mutex.Lock()
	sentOther := c.sentOtherCalls
	c.mutex.Unlock()
	if sentOther {
		return nil, errors.New("acp: initialize cannot be repeated after another request")
	}
	if request.ProtocolVersion == 0 {
		request.ProtocolVersion = acp.ProtocolVersion2
	}

	if capabilities := request.Capabilities; capabilities != nil && capabilities.Elicitation != nil {
		if _, ok := c.handler.(ElicitationHandler); !ok {
			return nil, errors.New("acp: the capabilities advertise elicitation but the handler does not implement ElicitationHandler")
		}
	}
	response := new(acp.InitializeResponse)
	if err := c.call(ctx, acp.MethodInitialize, request, response); err != nil {
		return nil, err
	}
	if response.ProtocolVersion != acp.ProtocolVersion2 {
		return nil, fmt.Errorf("acp: the Agent selected protocol version %d; this package implements version %d only: %w", response.ProtocolVersion, acp.ProtocolVersion2, acp.ErrorCodeUnsupportedProtocolVersion)
	}
	c.mutex.Lock()
	c.initialized = response
	c.clientRequest = request
	c.mutex.Unlock()
	return response, nil
}

func (c *clientConn) AgentInitialization() *acp.InitializeResponse {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.initialized
}

func (c *clientConn) call(ctx context.Context, method string, params, result any) error {
	if jsonrpc.IsOrdered(ctx) {
		return acp.ErrBlockingCall
	}
	if method != acp.MethodInitialize {
		c.markSent()
	}
	call, err := c.start(ctx, method, params, result)
	if err != nil {
		return err
	}
	raw, err := call.Await(ctx)
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			call.Cancel()
			call.Abandon()
		}
		return acprpc.FromRPCError(err)
	}
	return call.decode(raw)
}

type clientCall struct {
	*jsonrpc.Call

	decode func(raw jsontext.Value) error
}

func (c *clientConn) start(ctx context.Context, method string, params, result any) (*clientCall, error) {
	encoded, err := acprpc.EncodeValue(params)
	if err != nil {
		return nil, fmt.Errorf("acp: %s: encode params: %w", method, err)
	}
	observer := c.observer
	if observer == nil {
		call, err := c.RPC.Request(ctx, method, encoded)
		if err != nil {
			return nil, acprpc.FromRPCError(err)
		}
		return &clientCall{Call: call, decode: func(raw jsontext.Value) error { return c.DecodeResult(method, raw, result) }}, nil
	}

	params = shallowCopy(params)
	decoded := newLike(result)

	var decodeErr error
	onResponse := func(raw jsontext.Value, err error) {
		if err == nil {
			err = c.DecodeResult(method, raw, decoded)
			decodeErr = err
		}
		if err != nil {
			observer.ObserveResult(method, params, nil, acprpc.FromRPCError(err))
			return
		}
		observer.ObserveResult(method, params, decoded, nil)
	}
	call, err := c.sendObserved(ctx, method, params, encoded, onResponse)
	if err != nil {
		return nil, err
	}
	return &clientCall{Call: call, decode: func(jsontext.Value) error {
		if decodeErr == nil {
			copyInto(result, decoded)
		}
		return decodeErr
	}}, nil
}

func (c *clientConn) sendObserved(ctx context.Context, method string, params any, encoded jsontext.Value, onResponse func(jsontext.Value, error)) (*jsonrpc.Call, error) {
	c.sendMutex.Lock()
	defer c.sendMutex.Unlock()
	if c.disconnected {
		return nil, acp.ErrClosed
	}
	c.observer.ObserveCall(method, params)
	call, err := c.RPC.RequestObserved(ctx, method, encoded, onResponse)
	if err != nil {
		err = acprpc.FromRPCError(err)
		c.observer.ObserveResult(method, params, nil, err)
		return nil, err
	}
	return call, nil
}

func shallowCopy(value any) any {
	pointer := reflect.ValueOf(value)
	if pointer.Kind() != reflect.Pointer || pointer.IsNil() {
		return value
	}
	copied := reflect.New(pointer.Elem().Type())
	copied.Elem().Set(pointer.Elem())
	return copied.Interface()
}

func newLike(value any) any {
	pointer := reflect.ValueOf(value)
	if pointer.Kind() != reflect.Pointer || pointer.IsNil() {
		return value
	}
	return reflect.New(pointer.Elem().Type()).Interface()
}

func copyInto(destination, source any) {
	if destination == source {
		return
	}
	reflect.ValueOf(destination).Elem().Set(reflect.ValueOf(source).Elem())
}

func (c *clientConn) notify(ctx context.Context, method string, params any) error {
	c.markSent()
	return c.Notify(ctx, method, params)
}

func (c *clientConn) markSent() {
	c.mutex.Lock()
	c.sentOtherCalls = true
	c.mutex.Unlock()
}

func (c *clientConn) ready(requireSession bool) (*acp.InitializeResponse, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.initialized == nil {
		return nil, acp.ErrNotInitialized
	}
	if requireSession && (c.initialized.Capabilities == nil || c.initialized.Capabilities.Session == nil) {
		return nil, fmt.Errorf("%w: capabilities.session", acp.ErrNotSupported)
	}
	return c.initialized, nil
}

func sessionCapabilities(initialized *acp.InitializeResponse) *acp.SessionCapabilities {
	return initialized.Capabilities.Session
}

func checkSetup(initialized *acp.InitializeResponse, additionalDirectories []acp.AbsolutePath, systemPrompt *acp.SystemPrompt, configOptions []acp.InitialSessionConfigOption) error {
	capabilities := sessionCapabilities(initialized)

	if len(configOptions) > 0 && capabilities.Options == nil {
		return fmt.Errorf("%w: session.options", acp.ErrNotSupported)
	}
	if len(additionalDirectories) > 0 && capabilities.AdditionalDirectories == nil {
		return fmt.Errorf("%w: session.additionalDirectories", acp.ErrNotSupported)
	}
	if systemPrompt != nil {
		if capabilities.SystemPrompt == nil {
			return fmt.Errorf("%w: session.systemPrompt", acp.ErrNotSupported)
		}
		if systemPrompt.Mode == acp.SystemPromptModeOverride && (capabilities.SystemPrompt.Mode == nil || capabilities.SystemPrompt.Mode.Override == nil) {
			return fmt.Errorf("%w: session.systemPrompt.mode.override", acp.ErrNotSupported)
		}
	}
	return nil
}

func (c *clientConn) NewSession(ctx context.Context, request *acp.NewSessionRequest) (*acp.NewSessionResponse, error) {
	initialized, err := c.ready(true)
	if err != nil {
		return nil, err
	}
	if err := checkSetup(initialized, request.AdditionalDirectories, request.SystemPrompt, request.ConfigOptions); err != nil {
		return nil, err
	}
	response := new(acp.NewSessionResponse)
	return response, c.call(ctx, acp.MethodSessionNew, request, response)
}

func (c *clientConn) ResumeSession(ctx context.Context, request *acp.ResumeSessionRequest) (*acp.ResumeSessionResponse, error) {
	initialized, err := c.ready(true)
	if err != nil {
		return nil, err
	}
	if err := checkSetup(initialized, request.AdditionalDirectories, request.SystemPrompt, request.ConfigOptions); err != nil {
		return nil, err
	}
	response := new(acp.ResumeSessionResponse)
	return response, c.call(ctx, acp.MethodSessionResume, request, response)
}

func (c *clientConn) ListSessions(ctx context.Context, request *acp.ListSessionsRequest) (*acp.ListSessionsResponse, error) {
	initialized, err := c.ready(true)
	if err != nil {
		return nil, err
	}
	if request.Archived != "" && sessionCapabilities(initialized).Archive == nil {
		return nil, fmt.Errorf("%w: session.archive", acp.ErrNotSupported)
	}
	response := new(acp.ListSessionsResponse)
	return response, c.call(ctx, acp.MethodSessionList, request, response)
}

func (c *clientConn) CloseSession(ctx context.Context, request *acp.CloseSessionRequest) (*acp.CloseSessionResponse, error) {
	if _, err := c.ready(true); err != nil {
		return nil, err
	}
	response := new(acp.CloseSessionResponse)
	err := c.call(ctx, acp.MethodSessionClose, request, response)
	if errors.Is(err, acp.ErrorCodeResourceNotFound) {
		return response, nil
	}
	return response, err
}

func (c *clientConn) DeleteSession(ctx context.Context, request *acp.DeleteSessionRequest) (*acp.DeleteSessionResponse, error) {
	initialized, err := c.ready(true)
	if err != nil {
		return nil, err
	}
	if sessionCapabilities(initialized).Delete == nil {
		return nil, fmt.Errorf("%w: session.delete", acp.ErrNotSupported)
	}
	response := new(acp.DeleteSessionResponse)
	err = c.call(ctx, acp.MethodSessionDelete, request, response)
	if errors.Is(err, acp.ErrorCodeResourceNotFound) {
		return response, nil
	}
	return response, err
}

func (c *clientConn) SetConfigOption(ctx context.Context, request *acp.SetSessionConfigOptionRequest) (*acp.SetSessionConfigOptionResponse, error) {
	if _, err := c.ready(true); err != nil {
		return nil, err
	}
	response := new(acp.SetSessionConfigOptionResponse)
	return response, c.call(ctx, acp.MethodSessionSetConfigOption, request, response)
}

func (c *clientConn) Prompt(ctx context.Context, request *acp.PromptRequest) (*acp.PromptResponse, error) {
	if jsonrpc.IsOrdered(ctx) {

		return nil, acp.ErrBlockingCall
	}
	initialized, err := c.ready(true)
	if err != nil {
		return nil, err
	}
	if err := checkPromptContent(sessionCapabilities(initialized).Prompt, request.Prompt); err != nil {
		return nil, err
	}
	if request.IdempotencyKey == "" {
		request.IdempotencyKey = acp.IdempotencyKey(newUUID())
	}
	c.markSent()
	response := new(acp.PromptResponse)
	call, err := c.start(ctx, acp.MethodSessionPrompt, request, response)
	if err != nil {
		return nil, err
	}
	raw, err := call.Await(ctx)
	if err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		call.Cancel()
		graceCtx, cancel := context.WithTimeout(jsonrpc.WithoutOrdered(context.WithoutCancel(ctx)), c.cancelGrace)
		defer cancel()
		raw, err = call.Await(graceCtx)
		if graceCtx.Err() != nil && errors.Is(err, graceCtx.Err()) {
			call.Abandon()
			return nil, fmt.Errorf("%w (idempotencyKey %q): %w", ErrPromptOutcomeUnknown, request.IdempotencyKey, ctx.Err())
		}
	}
	if err == nil {
		err = call.decode(raw)
	} else {
		err = acprpc.FromRPCError(err)
	}
	if errors.Is(err, acp.ErrClosed) || errors.Is(err, acp.ErrInvalidResponse) {
		return nil, fmt.Errorf("%w (idempotencyKey %q): %w", ErrPromptOutcomeUnknown, request.IdempotencyKey, err)
	}
	if err != nil {
		return nil, err
	}
	return response, nil
}

func checkPromptContent(capabilities *acp.PromptCapabilities, blocks []acp.ContentBlock) error {
	if len(blocks) == 0 {
		return errors.New("acp: a prompt must have at least one content block")
	}
	if capabilities == nil {
		capabilities = &acp.PromptCapabilities{}
	}
	for index, block := range blocks {
		switch block.(type) {
		case *acp.ImageContent:
			if capabilities.Image == nil {
				return fmt.Errorf("%w: session.prompt.image", acp.ErrNotSupported)
			}
		case *acp.AudioContent:
			if capabilities.Audio == nil {
				return fmt.Errorf("%w: session.prompt.audio", acp.ErrNotSupported)
			}
		case *acp.EmbeddedResource:
			if capabilities.EmbeddedContext == nil {
				return fmt.Errorf("%w: session.prompt.embeddedContext", acp.ErrNotSupported)
			}
		case *acp.SkillReference:

			if capabilities.Skill == nil {
				return fmt.Errorf("%w: session.prompt.skill", acp.ErrNotSupported)
			}
			if capabilities.Skill.Inline == nil && index > 0 {
				return fmt.Errorf("%w: session.prompt.skill.inline", acp.ErrNotSupported)
			}
		}
	}
	return nil
}

func (c *clientConn) CancelSession(ctx context.Context, notification *acp.CancelSessionNotification) error {
	if _, err := c.ready(true); err != nil {
		return err
	}
	return c.notify(ctx, acp.MethodSessionCancel, notification)
}

func (c *clientConn) CancelToolCall(ctx context.Context, request *acp.CancelToolCallRequest) (*acp.CancelToolCallResponse, error) {
	if _, err := c.ready(true); err != nil {
		return nil, err
	}
	response := new(acp.CancelToolCallResponse)
	return response, c.call(ctx, acp.MethodToolCallCancel, request, response)
}

func (c *clientConn) CancelTerminal(ctx context.Context, request *acp.CancelTerminalRequest) (*acp.CancelTerminalResponse, error) {
	if _, err := c.ready(true); err != nil {
		return nil, err
	}
	response := new(acp.CancelTerminalResponse)
	return response, c.call(ctx, acp.MethodTerminalCancel, request, response)
}

func (c *clientConn) Login(ctx context.Context, request *acp.LoginAuthRequest) (*acp.LoginAuthResponse, error) {
	initialized, err := c.ready(false)
	if err != nil {
		return nil, err
	}
	if len(initialized.AuthMethods) == 0 {
		return nil, fmt.Errorf("%w: authMethods", acp.ErrNotSupported)
	}

	for _, method := range initialized.AuthMethods {
		if terminal, ok := method.(*acp.AuthMethodTerminal); ok && terminal != nil && terminal.MethodID == request.MethodID {
			return nil, fmt.Errorf("%w: auth/login with terminal method %q", acp.ErrNotSupported, request.MethodID)
		}
	}
	response := new(acp.LoginAuthResponse)
	return response, c.call(ctx, acp.MethodAuthLogin, request, response)
}

func (c *clientConn) Logout(ctx context.Context, request *acp.LogoutAuthRequest) (*acp.LogoutAuthResponse, error) {
	initialized, err := c.ready(false)
	if err != nil {
		return nil, err
	}
	if len(initialized.AuthMethods) == 0 {
		return nil, fmt.Errorf("%w: authMethods", acp.ErrNotSupported)
	}
	response := new(acp.LogoutAuthResponse)
	return response, c.call(ctx, acp.MethodAuthLogout, request, response)
}

func (c *clientConn) CallExtension(ctx context.Context, method string, params, result any) error {
	if !acprpc.IsExtensionMethod(method) {
		return fmt.Errorf("acp: custom method %q must begin with \"_\"", method)
	}
	if _, err := c.ready(false); err != nil {
		return err
	}
	return c.call(ctx, method, params, result)
}

func (c *clientConn) NotifyExtension(ctx context.Context, method string, params any) error {
	if !acprpc.IsExtensionMethod(method) {
		return fmt.Errorf("acp: custom method %q must begin with \"_\"", method)
	}
	if _, err := c.ready(false); err != nil {
		return err
	}
	return c.notify(ctx, method, params)
}

type clientDispatcher struct {
	conn *clientConn
}

func (d *clientDispatcher) Notification(ctx context.Context, request *jsonrpc.Request) {
	conn := d.conn
	switch {
	case request.Method == acp.MethodSessionUpdate:
		notification := new(acp.UpdateSessionNotification)
		if err := conn.Decode(request.Params, notification); err != nil {
			conn.Logger.WarnContext(ctx, "acp: dropped a malformed session/update", slog.String("error", err.Error()))
			return
		}
		if conn.observer != nil {
			conn.observer.ObserveUpdate(notification)
		}
		conn.handler.SessionUpdate(ctx, notification)
	case request.Method == acp.MethodElicitationComplete:
		handler, ok := conn.handler.(ElicitationHandler)
		if !ok {
			return
		}
		notification := new(acp.CompleteElicitationNotification)
		if err := conn.Decode(request.Params, notification); err != nil {
			conn.Logger.WarnContext(ctx, "acp: dropped a malformed elicitation/complete", slog.String("error", err.Error()))
			return
		}
		handler.CompleteElicitation(ctx, notification)
	case acprpc.IsExtensionMethod(request.Method):
		if handler, ok := conn.handler.(acp.ExtensionHandler); ok {
			handler.HandleExtensionNotification(ctx, request.Method, request.Params)
		}
	}
}

func (d *clientDispatcher) Request(ctx context.Context, request *jsonrpc.Request, reply jsonrpc.Reply) {
	conn := d.conn
	switch {
	case request.Method == acp.MethodSessionRequestPermission:
		params := new(acp.RequestPermissionRequest)
		if err := conn.Decode(request.Params, params); err != nil {
			acprpc.InvalidParams(reply, err)
			return
		}
		if err := acprpc.CheckPermissionRequest(params, acprpc.IsAbsoluteOnAnyOS); err != nil {
			_ = acprpc.ReplyWith(reply, nil, err)
			return
		}
		d.observe(ctx, request.Method, params)
		conn.RPC.Go(func() {
			handlerCtx := jsonrpc.WithoutOrdered(ctx)
			response, err := conn.handler.RequestPermission(handlerCtx, params)
			acprpc.LogHandlerError(conn.Logger, err)
			if err != nil && handlerCtx.Err() != nil {
				response, err = &acp.RequestPermissionResponse{Outcome: &acp.CancelledPermissionOutcome{}}, nil
			}
			_ = acprpc.ReplyWith(reply, response, err)
		})
	case request.Method == acp.MethodElicitationCreate:
		handler, ok := conn.handler.(ElicitationHandler)
		elicitation := conn.elicitationCapabilities()
		if !ok || elicitation == nil {
			acprpc.MethodNotFound(reply, request.Method)
			return
		}
		params := new(acp.CreateElicitationRequest)
		if err := conn.Decode(request.Params, params); err != nil {
			acprpc.InvalidParams(reply, err)
			return
		}

		if params.Mode == acp.ElicitationModeForm && elicitation.Form == nil ||
			params.Mode == acp.ElicitationModeURL && elicitation.URL == nil ||
			!params.Mode.Known() {
			_ = acprpc.ReplyWith(reply, nil, acp.InvalidParamsError("elicitation mode %q is not supported", params.Mode))
			return
		}
		if err := acprpc.CheckElicitationScope(params); err != nil {
			_ = acprpc.ReplyWith(reply, nil, err)
			return
		}
		if params.Mode == acp.ElicitationModeForm {
			if err := acprpc.CheckElicitationForm(params.RequestedSchema); err != nil {
				_ = acprpc.ReplyWith(reply, nil, err)
				return
			}
		}
		d.observe(ctx, request.Method, params)
		conn.RPC.Go(func() {
			handlerCtx := jsonrpc.WithoutOrdered(ctx)
			response, err := handler.CreateElicitation(handlerCtx, params)
			acprpc.LogHandlerError(conn.Logger, err)
			if err != nil && handlerCtx.Err() != nil {
				response, err = &acp.CreateElicitationResponse{Action: acp.ElicitationActionCancel}, nil
			}
			_ = acprpc.ReplyWith(reply, response, err)
		})
	case acprpc.IsExtensionMethod(request.Method):
		handler, ok := conn.handler.(acp.ExtensionHandler)
		if !ok {
			acprpc.MethodNotFound(reply, request.Method)
			return
		}
		conn.RPC.Go(func() {
			result, err := handler.HandleExtension(jsonrpc.WithoutOrdered(ctx), request.Method, request.Params)
			acprpc.LogHandlerError(conn.Logger, err)
			_ = acprpc.ReplyWith(reply, result, err)
		})
	default:
		acprpc.MethodNotFound(reply, request.Method)
	}
}

func (d *clientDispatcher) observe(_ context.Context, method string, params any) {
	if observer := d.conn.observer; observer != nil {
		observer.ObserveRequest(method, params)
	}
}

func (c *clientConn) elicitationCapabilities() *acp.ElicitationCapabilities {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.clientRequest == nil || c.clientRequest.Capabilities == nil {
		return nil
	}
	return c.clientRequest.Capabilities.Elicitation
}

func newUUID() string {
	var data [16]byte
	_, _ = rand.Read(data[:])
	data[6] = data[6]&0x0f | 0x40
	data[8] = data[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", data[0:4], data[4:6], data[6:8], data[8:10], data[10:16])
}
