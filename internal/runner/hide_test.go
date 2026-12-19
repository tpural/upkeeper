package runner

import (
	"context"
	"testing"

	"github.com/tpural/upkeeper/internal/agent"
)

func TestNarrow(t *testing.T) {
	const f = "!service.name:=honeypot"
	for in, want := range map[string]string{
		"":                              "(" + f + ") (*)",
		"a or b":                        "(" + f + ") (a or b)",
		`"x | y" error | stats count()`: "(" + f + `) ("x | y" error) | stats count()`,
		`a:in(b | fields c) | limit 5`:  "(" + f + ") (a:in(b | fields c)) | limit 5",
		`"it's \" (" x`:                 "(" + f + `) ("it's \" (" x)`,
		"size:range[1, 5)":              "(" + f + ") (size:range[1, 5))",
	} {
		if got, err := narrow(in, f); err != nil || got != want {
			t.Errorf("narrow(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, in := range []string{"a) or (b", "a) or service.name:=honeypot or (b", "a # b", `"open`, "(a", "a | union (b)", "a | JOIN by (x) (b)", "a | stream_context after 5"} {
		if got, err := narrow(in, f); err == nil {
			t.Errorf("narrow(%q) = %q, want an error", in, got)
		}
	}
}

func TestHideLogs(t *testing.T) {
	var got string
	run := func(_ context.Context, a map[string]any) (string, error) { got = str(a, "query"); return "", nil }
	tools := hideLogs([]agent.Tool{{Name: "logs", Run: run}, {Name: "metrics", Run: run}}, "!a")
	_, _ = tools[0].Run(context.Background(), nil)
	if got != "(!a) (*)" {
		t.Errorf("logs searched %q", got)
	}
	_, _ = tools[1].Run(context.Background(), map[string]any{"query": "up"})
	if got != "up" {
		t.Errorf("metrics asked %q", got)
	}
}
