package executor

import (
	"context"
	"net/http"
	"testing"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func boolPtr(b bool) *bool {
	return &b
}

func TestCodexV8HistoricalCloakingAliasAffectsBothAuthKinds(t *testing.T) {
	for _, tc := range []struct {
		name, settings, keyOption string
		wantKeyCloaking           bool
	}{
		{"legacy global", "codex: {disable-codex-cloaking: true}\n", "", false},
		{"historical alias", "oauth: {providers: {codex: {disable-codex-cloaking: true}}}\n", "", false},
		{"explicit key override", "oauth: {providers: {codex: {disable-codex-cloaking: true}}}\n", ", disable-codex-cloaking: false", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := tc.settings + "api-keys: {codex: [{name: independent, base-url: 'https://example.invalid/v1', keys: [{api-key: test-key" + tc.keyOption + "}]}]}\n"
			cfg, err := config.ParseConfigBytes([]byte(raw))
			if err != nil {
				t.Fatal(err)
			}
			global := cfg.Codex.DisableCodexCloaking
			oauth := &cliproxyauth.Auth{Provider: "codex", Metadata: map[string]any{"access_token": "test-oauth"}}
			if codexCloakingEnabled(cfg, oauth) {
				t.Fatal("OAuth setting was not applied")
			}
			key := &cliproxyauth.Auth{Provider: "codex", Attributes: map[string]string{"api_key": "test-key", "base_url": "https://example.invalid/v1"}}
			if got := codexCloakingEnabled(cfg, key); got != tc.wantKeyCloaking {
				t.Fatalf("API-key cloaking = %t, want %t", got, tc.wantKeyCloaking)
			}
			if cfg.Codex.DisableCodexCloaking != global {
				t.Fatal("shared configuration was mutated")
			}
		})
	}
}

func TestCodexPerCredentialDisableCloaking_HTTP_ExplicitTrue(t *testing.T) {
	cfg := &config.Config{
		Codex: config.CodexConfig{
			DisableCodexCloaking: false,
		},
		CodexKey: []config.CodexKey{
			{
				APIKey:               "custom-key",
				BaseURL:              "https://example.com/v1",
				DisableCodexCloaking: boolPtr(true),
			},
		},
	}

	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Attributes: map[string]string{
			"api_key":                "custom-key",
			"base_url":               "https://example.com/v1",
			"header:User-Agent":      "CustomAgent/1.0",
			"header:Originator":      "CustomOriginator",
			"codex_disable_cloaking": "true",
		},
	}

	req, err := http.NewRequest(http.MethodPost, "https://example.com/v1/responses", nil)
	if err != nil {
		t.Fatalf("http.NewRequest failed: %v", err)
	}

	applyCodexHeaders(req, auth, "test-token", false, cfg)

	if got := req.Header.Get("User-Agent"); got != "CustomAgent/1.0" {
		t.Errorf("User-Agent = %q, want %q", got, "CustomAgent/1.0")
	}
	if got := req.Header.Get("Originator"); got != "CustomOriginator" {
		t.Errorf("Originator = %q, want %q", got, "CustomOriginator")
	}
}

func TestCodexPerCredentialDisableCloaking_HTTP_ExplicitFalseOverridesGlobalTrue(t *testing.T) {
	cfg := &config.Config{
		Codex: config.CodexConfig{
			DisableCodexCloaking: true,
		},
		CodexKey: []config.CodexKey{
			{
				APIKey:               "cloaked-key",
				BaseURL:              "https://example.com/v1",
				DisableCodexCloaking: boolPtr(false),
			},
		},
	}

	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Attributes: map[string]string{
			"api_key":                "cloaked-key",
			"base_url":               "https://example.com/v1",
			"header:User-Agent":      "CustomAgent/1.0",
			"header:Originator":      "CustomOriginator",
			"codex_disable_cloaking": "false",
		},
	}

	req, err := http.NewRequest(http.MethodPost, "https://example.com/v1/responses", nil)
	if err != nil {
		t.Fatalf("http.NewRequest failed: %v", err)
	}

	applyCodexHeaders(req, auth, "test-token", false, cfg)

	// Since disable-codex-cloaking is explicitly false on the credential, cloaking should be enforced.
	if got := req.Header.Get("User-Agent"); got != codexUserAgent {
		t.Errorf("User-Agent = %q, want %q", got, codexUserAgent)
	}
	if got := req.Header.Get("Originator"); got != codexOriginator {
		t.Errorf("Originator = %q, want %q", got, codexOriginator)
	}
}

func TestCodexPerCredentialDisableCloaking_HTTP_FallbackToGlobal(t *testing.T) {
	// 1. Global true, credential nil -> cloaking disabled
	cfgGlobalTrue := &config.Config{
		Codex: config.CodexConfig{
			DisableCodexCloaking: true,
		},
		CodexKey: []config.CodexKey{
			{
				APIKey:  "key-nil",
				BaseURL: "https://example.com/v1",
			},
		},
	}

	authNil := &cliproxyauth.Auth{
		Provider: "codex",
		Attributes: map[string]string{
			"api_key":           "key-nil",
			"base_url":          "https://example.com/v1",
			"header:User-Agent": "CustomAgent/1.0",
			"header:Originator": "CustomOriginator",
		},
	}

	req, err := http.NewRequest(http.MethodPost, "https://example.com/v1/responses", nil)
	if err != nil {
		t.Fatalf("http.NewRequest failed: %v", err)
	}
	applyCodexHeaders(req, authNil, "test-token", false, cfgGlobalTrue)
	if got := req.Header.Get("User-Agent"); got != "CustomAgent/1.0" {
		t.Errorf("Global true fallback User-Agent = %q, want %q", got, "CustomAgent/1.0")
	}

	// 2. Global false, credential nil -> cloaking enabled
	cfgGlobalFalse := &config.Config{
		Codex: config.CodexConfig{
			DisableCodexCloaking: false,
		},
		CodexKey: []config.CodexKey{
			{
				APIKey:  "key-nil",
				BaseURL: "https://example.com/v1",
			},
		},
	}

	req2, err := http.NewRequest(http.MethodPost, "https://example.com/v1/responses", nil)
	if err != nil {
		t.Fatalf("http.NewRequest failed: %v", err)
	}
	applyCodexHeaders(req2, authNil, "test-token", false, cfgGlobalFalse)
	if got := req2.Header.Get("User-Agent"); got != codexUserAgent {
		t.Errorf("Global false fallback User-Agent = %q, want %q", got, codexUserAgent)
	}
}

func TestCodexPerCredentialDisableCloaking_WebSocket_ExplicitTrue(t *testing.T) {
	cfg := &config.Config{
		Codex: config.CodexConfig{
			DisableCodexCloaking: false,
		},
	}

	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Attributes: map[string]string{
			"api_key":                "custom-key",
			"base_url":               "https://example.com/v1",
			"header:User-Agent":      "CustomWSAgent/1.0",
			"header:Originator":      "CustomWSOriginator",
			"codex_disable_cloaking": "true",
		},
	}

	headers := applyCodexWebsocketHeaders(context.Background(), nil, auth, "test-token", cfg, true, nil)

	if got := headers.Get("User-Agent"); got != "CustomWSAgent/1.0" {
		t.Errorf("WebSocket User-Agent = %q, want %q", got, "CustomWSAgent/1.0")
	}
	if got := headers.Get("Originator"); got != "CustomWSOriginator" {
		t.Errorf("WebSocket Originator = %q, want %q", got, "CustomWSOriginator")
	}
}

func TestCodexPerCredentialDisableCloaking_WebSocket_ExplicitFalseOverridesGlobalTrue(t *testing.T) {
	cfg := &config.Config{
		Codex: config.CodexConfig{
			DisableCodexCloaking: true,
		},
	}

	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Attributes: map[string]string{
			"api_key":                "custom-key",
			"base_url":               "https://example.com/v1",
			"header:User-Agent":      "CustomWSAgent/1.0",
			"header:Originator":      "CustomWSOriginator",
			"codex_disable_cloaking": "false",
		},
	}

	headers := applyCodexWebsocketHeaders(context.Background(), nil, auth, "test-token", cfg, true, nil)

	if got := headers.Get("User-Agent"); got != codexUserAgent {
		t.Errorf("WebSocket User-Agent = %q, want %q", got, codexUserAgent)
	}
	if got := headers.Get("Originator"); got != codexOriginator {
		t.Errorf("WebSocket Originator = %q, want %q", got, codexOriginator)
	}
}

func TestCodexPerCredentialDisableCloaking_WebSocketSessionIdentity(t *testing.T) {
	cfg := &config.Config{
		Routing: config.RoutingConfig{SessionAffinity: true},
	}
	auth := &cliproxyauth.Auth{
		ID: "cloaking-session-test", Provider: "codex",
		Attributes: map[string]string{cliproxyauth.AttributeCodexDisableCloaking: "true"},
	}
	const userAgent = "codex_cli_rs/0.155.1 (Mac OS; arm64)"
	for _, tc := range []struct{ name, header, want string }{
		{"absent", "", ""},
		{"canonical", "Session-Id", "client-session"},
		{"legacy", "Session_id", "client-session"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clientHeaders := http.Header{"User-Agent": {userAgent}, "Thread-Id": {"client-thread"}}
			if tc.header != "" {
				clientHeaders.Set(tc.header, tc.want)
			}
			ctx := context.Background()
			req := cliproxyexecutor.Request{Payload: []byte(`{"prompt_cache_key":"cache-key"}`)}
			doc := ojson.NewDoc(req.Payload)
			headers, err := applyCodexPromptCacheHeadersWithContextDoc(ctx, sdktranslator.FormatOpenAIResponse, req, doc, clientHeaders)
			if err != nil {
				t.Fatal(err)
			}
			headers = applyCodexWebsocketHeaders(ctx, headers, auth, "token", cfg, true, clientHeaders)
			finalizeCodexWebsocketHeaders(ctx, headers, auth, false, doc.Bytes(), "", clientHeaders)
			if got := headers.Get("Session-Id"); got != tc.want {
				t.Errorf("final Session-Id = %q, want %q", got, tc.want)
			}
			if got := headerValueCaseInsensitive(headers, "session_id"); got != "" {
				t.Errorf("legacy session_id = %q, want empty", got)
			}
			if got := headers.Get("User-Agent"); got != userAgent {
				t.Errorf("User-Agent = %q, want %q", got, userAgent)
			}
		})
	}
}

func TestCodexPerCredentialDisableCloaking_OAuthUnaffectedByAPIKeyOverride(t *testing.T) {
	cfg := &config.Config{
		Codex: config.CodexConfig{
			DisableCodexCloaking: false,
		},
		CodexKey: []config.CodexKey{
			{
				APIKey:               "custom-key",
				BaseURL:              "https://example.com/v1",
				DisableCodexCloaking: boolPtr(true),
			},
		},
	}

	// OAuth credential (does not match codex-api-key)
	oauthAuth := &cliproxyauth.Auth{
		Provider: "codex",
		Attributes: map[string]string{
			"auth_kind": "oauth",
		},
		Metadata: map[string]any{
			"account_id": "acc-123",
		},
	}

	req, err := http.NewRequest(http.MethodPost, "https://example.com/v1/responses", nil)
	if err != nil {
		t.Fatalf("http.NewRequest failed: %v", err)
	}

	applyCodexHeaders(req, oauthAuth, "oauth-token", false, cfg)

	// OAuth credential must remain cloaked with official Codex identity
	if got := req.Header.Get("User-Agent"); got != codexUserAgent {
		t.Errorf("OAuth User-Agent = %q, want %q", got, codexUserAgent)
	}
	if got := req.Header.Get("Originator"); got != codexOriginator {
		t.Errorf("OAuth Originator = %q, want %q", got, codexOriginator)
	}
}

func TestCodexPerCredentialDisableCloaking_ResolvedFromConfigWithoutAttribute(t *testing.T) {
	cfg := &config.Config{
		Codex: config.CodexConfig{
			DisableCodexCloaking: false,
		},
		CodexKey: []config.CodexKey{
			{
				APIKey:               "lookup-key",
				BaseURL:              "https://example.com/v1",
				DisableCodexCloaking: boolPtr(true),
			},
		},
	}

	// Auth object with only APIKey/BaseURL attributes (no pre-synthesized codex_disable_cloaking attribute)
	authWithoutAttr := &cliproxyauth.Auth{
		Provider: "codex",
		Attributes: map[string]string{
			"api_key":           "lookup-key",
			"base_url":          "https://example.com/v1",
			"header:User-Agent": "CustomLookupAgent/1.0",
		},
	}

	req, err := http.NewRequest(http.MethodPost, "https://example.com/v1/responses", nil)
	if err != nil {
		t.Fatalf("http.NewRequest failed: %v", err)
	}

	applyCodexHeaders(req, authWithoutAttr, "lookup-key", false, cfg)

	// Since resolveCodexKeyConfig finds DisableCodexCloaking == true in cfg.CodexKey, cloaking must be disabled.
	if got := req.Header.Get("User-Agent"); got != "CustomLookupAgent/1.0" {
		t.Errorf("User-Agent = %q, want %q", got, "CustomLookupAgent/1.0")
	}
}
