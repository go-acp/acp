package agent

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/go-acp/acp"
	"github.com/go-acp/acp/internal/acprpc"
)

type setupMembers struct {
	cwd                   acp.AbsolutePath
	additionalDirectories []acp.AbsolutePath
	servers               []acp.MCPServer
	systemPrompt          *acp.SystemPrompt
	configOptions         []acp.InitialSessionConfigOption
}

func (c *agentConn) validateSetup(setup setupMembers) error {
	if err := c.validateWorkspace(setup.cwd, setup.additionalDirectories); err != nil {
		return err
	}
	if err := c.validateMCPServers(setup.servers); err != nil {
		return err
	}
	if err := c.validateInitialConfigOptions(setup.configOptions); err != nil {
		return err
	}
	capabilities := c.options.Capabilities.Session
	if systemPrompt := setup.systemPrompt; systemPrompt != nil {

		if capabilities.SystemPrompt == nil {
			return acp.InvalidParamsError("systemPrompt is not supported")
		}
		if err := validateSystemPrompt(capabilities.SystemPrompt, systemPrompt); err != nil {
			return err
		}
	}
	return nil
}

func (c *agentConn) validateWorkspace(cwd acp.AbsolutePath, additionalDirectories []acp.AbsolutePath) error {
	if !filepath.IsAbs(string(cwd)) {
		return acp.InvalidParamsError("cwd %q is not an absolute path", cwd)
	}

	if c.options.Capabilities.Session.AdditionalDirectories != nil {
		for _, directory := range additionalDirectories {
			if !filepath.IsAbs(string(directory)) {
				return acp.InvalidParamsError("additional directory %q is not an absolute path", directory)
			}
		}
	}
	return nil
}

func (c *agentConn) validateInitialConfigOptions(entries []acp.InitialSessionConfigOption) error {
	if len(entries) == 0 || c.options.Capabilities.Session.Options == nil {
		return nil
	}
	seen := make(map[acp.SessionConfigID]bool, len(entries))
	for _, entry := range entries {
		if seen[entry.ConfigID] {
			return acp.InvalidParamsError("configOptions has configId %q more than once", entry.ConfigID)
		}
		seen[entry.ConfigID] = true
	}
	return nil
}

func (c *agentConn) validateMCPServers(servers []acp.MCPServer) error {
	mcpCapabilities := c.options.Capabilities.Session.MCP
	names := map[string]bool{}
	for _, server := range servers {
		var name string
		switch server := server.(type) {
		case *acp.MCPServerStdio:
			if mcpCapabilities == nil || mcpCapabilities.Stdio == nil {
				return acp.InvalidParamsError("MCP server %q: stdio transport is not supported", server.Name)
			}
			if !filepath.IsAbs(string(server.Command)) {
				return acp.InvalidParamsError("MCP server %q: command %q is not an absolute path", server.Name, server.Command)
			}
			name = server.Name
		case *acp.MCPServerHTTP:
			if mcpCapabilities == nil || mcpCapabilities.HTTP == nil {
				return acp.InvalidParamsError("MCP server %q: http transport is not supported", server.Name)
			}
			name = server.Name
		case *acp.MCPServerACP:

			if mcpCapabilities == nil || mcpCapabilities.ACP == nil {
				return acp.InvalidParamsError("MCP server %q: acp transport is not supported", server.Name)
			}
			name = server.Name
		case *acp.OtherMCPServer:
			if c.options.AcceptMCPServer == nil || !c.options.AcceptMCPServer(server) {
				return acp.InvalidParamsError("MCP server transport %q is not supported", server.Type)
			}
			name = otherMCPServerName(server)
		default:
			return acp.InvalidParamsError("unsupported MCP server")
		}
		if names[name] {
			return acp.InvalidParamsError("MCP server name %q is not unique", name)
		}
		names[name] = true
	}
	return nil
}

func validateSystemPrompt(capabilities *acp.SessionSystemPromptCapabilities, systemPrompt *acp.SystemPrompt) error {
	switch systemPrompt.Mode {
	case acp.SystemPromptModeAppend:
	case acp.SystemPromptModeOverride:
		if capabilities.Mode == nil || capabilities.Mode.Override == nil {
			return acp.InvalidParamsError("systemPrompt mode %q is not supported", systemPrompt.Mode)
		}
	default:
		return acp.InvalidParamsError("systemPrompt mode %q is not supported", systemPrompt.Mode)
	}
	if len(systemPrompt.Content) == 0 {
		return acp.InvalidParamsError("systemPrompt content is empty")
	}
	for _, block := range systemPrompt.Content {
		if _, ok := block.(*acp.TextContent); !ok {
			return acp.InvalidParamsError("systemPrompt supports only text content")
		}
	}
	return nil
}

func (c *agentConn) validatePrompt(raw jsontext.Value, request *acp.PromptRequest) error {
	if len(request.Prompt) == 0 {
		return acp.InvalidParamsError("prompt is empty")
	}
	capabilities := c.options.Capabilities.Session.Prompt
	if capabilities == nil {
		capabilities = &acp.PromptCapabilities{}
	}
	for index, block := range request.Prompt {
		switch block := block.(type) {
		case *acp.TextContent, *acp.ResourceLink:
		case *acp.ImageContent:
			if capabilities.Image == nil {
				return acp.InvalidParamsError("image content is not supported")
			}
		case *acp.AudioContent:
			if capabilities.Audio == nil {
				return acp.InvalidParamsError("audio content is not supported")
			}
		case *acp.EmbeddedResource:
			if capabilities.EmbeddedContext == nil {
				return acp.InvalidParamsError("embedded resource content is not supported")
			}
		case *acp.SkillReference:

			if capabilities.Skill == nil {
				return acp.InvalidParamsError("skill content is not supported")
			}
			if capabilities.Skill.Inline == nil && index > 0 {
				return acp.InvalidParamsError("skill content is supported only as the first block")
			}
		case *acp.OtherContentBlock:
			if c.options.AcceptContent == nil || !c.options.AcceptContent(block) {
				return acp.InvalidParamsError("content type %q is not supported", block.Type)
			}
		default:
			return acp.InvalidParamsError("unsupported content")
		}
	}

	keyLength := utf8.RuneCountInString(string(request.IdempotencyKey))
	if keyLength == 0 && acprpc.HasNonNullMember(raw, "idempotencyKey") || keyLength > 255 {
		return acp.InvalidParamsError("idempotencyKey must have 1 to 255 characters")
	}
	return nil
}

func (c *agentConn) validateArchiveFilter(raw jsontext.Value, filter acp.SessionArchiveFilter) error {
	if filter == "" && !acprpc.HasNonNullMember(raw, "archived") {
		return nil
	}
	if c.options.Capabilities.Session.Archive == nil {
		return nil
	}
	if !filter.Known() && !strings.HasPrefix(string(filter), "_") {
		return acp.InvalidParamsError("archived filter %q is not supported", filter)
	}
	return nil
}

func otherMCPServerName(server *acp.OtherMCPServer) string {
	var envelope struct {
		Name string `json:"name"`
	}
	if len(server.Raw) == 0 || json.Unmarshal(server.Raw, &envelope) != nil {
		return ""
	}
	return envelope.Name
}

func otherAuthMethodID(method *acp.OtherAuthMethod) acp.AuthMethodID {
	var envelope struct {
		MethodID acp.AuthMethodID `json:"methodId"`
	}
	if len(method.Raw) == 0 || json.Unmarshal(method.Raw, &envelope) != nil {
		return ""
	}
	return envelope.MethodID
}
