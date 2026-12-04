package agent

import (
	"encoding/json/jsontext"
	"encoding/json/v2"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/acprpc"
	"github.com/go-acp/acp/internal/jsonrpc"
)

func (c *agentConn) initialize(request *jsonrpc.Request, reply jsonrpc.Reply) {
	c.mutex.Lock()
	repeatedTooLate := c.otherRequest
	c.mutex.Unlock()
	if repeatedTooLate {
		_ = reply(nil, &jsonrpc.Error{Code: int64(acp.ErrorCodeInvalidRequest), Message: "Invalid request: initialize cannot be repeated after another request"})
		return
	}
	var version struct {
		ProtocolVersion jsontext.Value `json:"protocolVersion"`
	}
	if request.Params == nil || json.Unmarshal(request.Params, &version) != nil {
		_ = acprpc.ReplyWith(reply, nil, acp.InvalidParamsError("params must be an object"))
		return
	}
	var requested acp.ProtocolVersion

	if version.ProtocolVersion.Kind() != '0' || json.Unmarshal(version.ProtocolVersion, &requested) != nil {
		_ = acprpc.ReplyWith(reply, nil, acp.InvalidParamsError("protocolVersion must be an integer from 0 to 65535"))
		return
	}
	if requested < acp.ProtocolVersion2 {
		data, _ := json.Marshal(&acp.UnsupportedProtocolVersionErrorData{Requested: requested, Supported: []acp.ProtocolVersion{acp.ProtocolVersion2}})
		_ = acprpc.ReplyWith(reply, nil, &acp.Error{Code: acp.ErrorCodeUnsupportedProtocolVersion, Message: "Unsupported protocol version", Data: data})
		return
	}
	params := new(acp.InitializeRequest)
	if err := acprpc.Unmarshal(request.Params, params, c.Strict && requested == acp.ProtocolVersion2); err != nil {
		if requested == acp.ProtocolVersion2 {
			acprpc.InvalidParams(reply, err)
			return
		}

		params = &acp.InitializeRequest{ProtocolVersion: requested}
	}
	response := &acp.InitializeResponse{
		ProtocolVersion: acp.ProtocolVersion2,
		Info:            c.options.Info,
		Capabilities:    &c.options.Capabilities,
		AuthMethods:     advertisedAuthMethods(c.options.AuthMethods, params.Capabilities),
	}

	c.mutex.Lock()
	_ = acprpc.ReplyWith(reply, response, nil)
	c.initialized = true
	c.clientRequest = params
	c.mutex.Unlock()
}

func (c *agentConn) acceptsLogin(methodID acp.AuthMethodID) bool {
	for _, method := range c.advertisedToClient() {
		switch method := method.(type) {
		case *acp.AuthMethodAgent:
			if method != nil && method.MethodID == methodID {
				return true
			}
		case *acp.OtherAuthMethod:
			if method != nil && otherAuthMethodID(method) == methodID {
				return true
			}
		}
	}
	return false
}

func (c *agentConn) advertisedToClient() []acp.AuthMethod {
	c.mutex.Lock()
	var capabilities *acp.ClientCapabilities
	if c.clientRequest != nil {
		capabilities = c.clientRequest.Capabilities
	}
	c.mutex.Unlock()
	return advertisedAuthMethods(c.options.AuthMethods, capabilities)
}

func advertisedAuthMethods(methods []acp.AuthMethod, capabilities *acp.ClientCapabilities) []acp.AuthMethod {
	if len(methods) == 0 || capabilities != nil && capabilities.Auth != nil && capabilities.Auth.Terminal != nil {
		return methods
	}
	advertised := make([]acp.AuthMethod, 0, len(methods))
	for _, method := range methods {
		if _, terminal := method.(*acp.AuthMethodTerminal); !terminal {
			advertised = append(advertised, method)
		}
	}
	return advertised
}
