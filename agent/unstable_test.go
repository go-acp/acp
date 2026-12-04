package agent

import (
	"errors"
	"strings"
	"testing"

	"github.com/go-acp/acp"
)

// The methods that only the unstable schema has are in the generated
// method table. The SDK implements the unstable session methods (see
// unstable_sessions_test.go), but not the providers, auth status, MCP over
// ACP and proxy methods. The Agent must answer those as it answers any
// method it does not implement: -32601 for a request, nothing for a
// notification. Advertising a capability does not change that.
func TestUnstableMethodsNotImplementedByAgent(t *testing.T) {
	t.Parallel()
	for _, advertised := range []bool{false, true} {
		options := &Options{}
		if advertised {
			options.Capabilities.Auth = &acp.AgentAuthCapabilities{Status: &acp.AuthStatusCapabilities{}}
			options.Capabilities.Providers = &acp.ProvidersCapabilities{}
		}
		clientConn := newSpecRawClient(t, newSpecAgent(), options)
		clientConn.roundTrip(initializeV2)
		// The Agent receives mcp/message only as a notification: it is
		// ignored, and the next request is answered.
		clientConn.send(`{"jsonrpc":"2.0","method":"mcp/message","params":{"serverId":"s","requestId":"r","method":"notifications/progress"}}`)
		clientConn.send(`{"jsonrpc":"2.0","method":"proxy/successor","params":{"method":"session/cancel","params":{"sessionId":"s"}}}`)
		requests := []string{
			`"method":"providers/list","params":{}`,
			`"method":"providers/set","params":{"providerId":"p","apiType":"openai","baseUrl":"https://e.example"}`,
			`"method":"providers/disable","params":{"providerId":"p"}`,
			`"method":"auth/status","params":{}`,
			`"method":"mcp/message","params":{"serverId":"s","requestId":"r","method":"tools/list"}`,
			`"method":"proxy/initialize","params":{"protocolVersion":2,"info":{"name":"c","version":"1"}}`,
			`"method":"proxy/successor","params":{"method":"session/list","params":{}}`,
		}
		for index, request := range requests {
			id := strings.Repeat("9", index+1)
			got := clientConn.roundTrip(`{"jsonrpc":"2.0","id":` + id + `,` + request + `}`)
			if !strings.Contains(got, `"id":`+id+`,"error":{"code":-32601`) {
				t.Errorf("advertised=%v: %s\ngot: %s\nwant -32601", advertised, request, got)
			}
		}
	}
}

// A skill content block and an acp MCP server are gated by the
// capabilities that the unstable schema defines for them:
// session.prompt.skill (only the first block, unless
// session.prompt.skill.inline) and session.mcp.acp. Without them, the
// Agent rejects them with -32602, as it rejected them as custom values
// before the types covered the unstable schema.
func TestUnstableContentAndMCPServerGating(t *testing.T) {
	t.Parallel()
	skillFirst := `[{"type":"skill","name":"review"},{"type":"text","text":"x"}]`
	skillSecond := `[{"type":"text","text":"x"},{"type":"skill","name":"review"}]`
	tests := []struct {
		name         string
		capabilities *acp.PromptCapabilities
		prompt       string
		want         string
	}{
		{"skill without capability", nil, skillFirst, `"code":-32602`},
		{"skill first", &acp.PromptCapabilities{Skill: &acp.PromptSkillCapabilities{}}, skillFirst, `"messageId"`},
		{"skill second without inline", &acp.PromptCapabilities{Skill: &acp.PromptSkillCapabilities{}}, skillSecond, `"code":-32602`},
		{"skill second with inline", &acp.PromptCapabilities{Skill: &acp.PromptSkillCapabilities{Inline: &acp.PromptSkillInlineCapabilities{}}}, skillSecond, `"messageId"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			clientConn := rawPromptClient(t, true, test.capabilities)
			clientConn.send(`{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"sess_1","prompt":` + test.prompt + `}}`)
			if got := clientConn.receiveResponse(2); !strings.Contains(got, test.want) {
				t.Fatalf("got %s\nwant it to contain %s", got, test.want)
			}
		})
	}
	acpServer := `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/w","mcpServers":[{"type":"acp","name":"tools","serverId":"srv"}]}}`
	for _, advertised := range []bool{false, true} {
		options := &Options{Info: acp.Implementation{Name: "test-agent", Version: "1.0.0"}}
		options.Capabilities.Session = &acp.SessionCapabilities{MCP: &acp.MCPCapabilities{}}
		if advertised {
			options.Capabilities.Session.MCP.ACP = &acp.MCPACPCapabilities{}
		}
		clientConn := newRawClient(t, options)
		clientConn.roundTrip(initializeV2)
		got := clientConn.roundTrip(acpServer)
		if want := `"code":-32602`; !advertised && !strings.Contains(got, want) {
			t.Errorf("acp MCP server without session.mcp.acp: got %s, want %s", got, want)
		}
		if want := `"sessionId":"sess_1"`; advertised && !strings.Contains(got, want) {
			t.Errorf("acp MCP server with session.mcp.acp: got %s, want %s", got, want)
		}
	}
}

// The Client answers the unstable requests it does not implement with
// -32601, and ignores the unstable notifications.
func TestUnstableMethodsNotImplementedByClient(t *testing.T) {
	t.Parallel()
	clientConn, agent := newRawAgent(t, nil)
	if _, err := initializeRawAgent(t, clientConn, agent, rawAgentInitialized); err != nil {
		t.Fatal(err)
	}
	agent.send(`{"jsonrpc":"2.0","method":"auth/status_update","params":{"state":"authenticated"}}`)
	agent.send(`{"jsonrpc":"2.0","method":"proxy/successor","params":{"method":"session/update","params":{}}}`)
	tests := []string{
		`{"jsonrpc":"2.0","id":"a","method":"mcp/message","params":{"serverId":"s","requestId":"r","method":"tools/list"}}`,
		`{"jsonrpc":"2.0","id":"b","method":"proxy/initialize","params":{"protocolVersion":2,"info":{"name":"c","version":"1"}}}`,
		`{"jsonrpc":"2.0","id":"c","method":"proxy/successor","params":{"method":"session/request_permission","params":{}}}`,
	}
	for _, request := range tests {
		got := agent.roundTrip(request)
		if !strings.Contains(got, `"error":{"code":-32601`) {
			t.Errorf("%s\ngot: %s\nwant -32601", request, got)
		}
	}
}

// client.Conn.Prompt checks a skill content block against the Agent's
// session.prompt.skill capability, as it checks image, audio and embedded
// resources.
func TestUnstableClientChecksSkillContent(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		capabilities string
		prompt       []acp.ContentBlock
		supported    bool
	}{
		{"no capability", `{}`, []acp.ContentBlock{&acp.SkillReference{Name: "review"}}, false},
		{"first block", `{"skill":{}}`, []acp.ContentBlock{&acp.SkillReference{Name: "review"}, acp.Text("x")}, true},
		{"second block", `{"skill":{}}`, []acp.ContentBlock{acp.Text("x"), &acp.SkillReference{Name: "review"}}, false},
		{"second block inline", `{"skill":{"inline":{}}}`, []acp.ContentBlock{acp.Text("x"), &acp.SkillReference{Name: "review"}}, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			clientConn, agent := newRawAgent(t, nil)
			result := `"result":{"protocolVersion":2,"info":{"name":"a","version":"1"},"capabilities":{"session":{"prompt":` + test.capabilities + `}}}`
			if _, err := initializeRawAgent(t, clientConn, agent, result); err != nil {
				t.Fatal(err)
			}
			if test.supported {
				// The check passes and the prompt is sent; the raw Agent does
				// not answer it, so the test only reads the request.
				go func() {
					_, _ = clientConn.Prompt(testContext(t), &acp.PromptRequest{SessionID: "s", Prompt: test.prompt})
				}()
				if got := agent.receive(); !strings.Contains(got, `"type":"skill"`) {
					t.Fatalf("got %s, want a session/prompt with the skill block", got)
				}
				return
			}
			_, err := clientConn.Prompt(testContext(t), &acp.PromptRequest{SessionID: "s", Prompt: test.prompt})
			if !errors.Is(err, acp.ErrNotSupported) {
				t.Fatalf("Prompt: %v, want ErrNotSupported", err)
			}
		})
	}
}

// Regression: unstable updates that need a Client capability fail without
// it, instead of reaching a Client that cannot show them.
func TestUnstableUpdatesNeedClientCapabilities(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name         string
		capabilities *acp.ClientCapabilities
		update       acp.SessionUpdate
		want         bool
	}{
		{"suggestions without capability", nil, &acp.PromptSuggestionsUpdate{Suggestions: []acp.PromptSuggestion{}}, false},
		{"suggestions", &acp.ClientCapabilities{Session: &acp.ClientSessionCapabilities{PromptSuggestions: &acp.PromptSuggestionsCapabilities{}}},
			&acp.PromptSuggestionsUpdate{Suggestions: []acp.PromptSuggestion{{Prompt: []acp.ContentBlock{acp.Text("next")}}}}, true},
		{"suggestion with an image", &acp.ClientCapabilities{Session: &acp.ClientSessionCapabilities{PromptSuggestions: &acp.PromptSuggestionsCapabilities{}}},
			&acp.PromptSuggestionsUpdate{Suggestions: []acp.PromptSuggestion{{Prompt: []acp.ContentBlock{&acp.ImageContent{Data: "AA==", MimeType: "image/png"}}}}}, false},
		{"skill without capability", nil, &acp.AvailableCommandsUpdate{AvailableCommands: []acp.AvailableCommand{&acp.Skill{Name: "review"}}}, false},
		{"skill", &acp.ClientCapabilities{Session: &acp.ClientSessionCapabilities{Commands: &acp.CommandsCapabilities{Skill: &acp.CommandsSkillCapabilities{}}}},
			&acp.AvailableCommandsUpdate{AvailableCommands: []acp.AvailableCommand{&acp.Skill{Name: "review"}}}, true},
	} {
		agent := &servingAgent{finished: make(chan acp.SessionID, 8)}
		_, clientConn, _ := newAgentHarnessWithCapabilities(t, agent, func(conn Conn) { agent.conn = conn }, test.capabilities)
		ctx := testContext(t)
		session, err := clientConn.NewSession(ctx, &acp.NewSessionRequest{Cwd: "/w"})
		if err != nil {
			t.Fatal(err)
		}
		err = agent.conn.Session(session.SessionID).Update(ctx, test.update)
		if got := err == nil; got != test.want {
			t.Errorf("%s: Update error %v", test.name, err)
		}
		if err != nil && !errors.Is(err, acp.ErrNotSupported) {
			t.Errorf("%s: error %v does not match acp.ErrNotSupported", test.name, err)
		}
	}
}
