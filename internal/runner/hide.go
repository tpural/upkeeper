package runner

import (
	"context"
	"errors"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/tpural/upkeeper/internal/agent"
)

// logTools are the tools that take a LogsQL query.
var logTools = []string{"logs", "log_fields"}

// otherLogs are pipes that read logs the query's own filter doesn't cover.
var otherLogs = regexp.MustCompile(`(?i)\b(union|join|stream_context)\b`)

// hideLogs makes the log tools search only what filter matches, whatever the
// model asks for.
func hideLogs(tools []agent.Tool, filter string) []agent.Tool {
	if filter == "" {
		return tools
	}
	out := slices.Clone(tools)
	for i, t := range out {
		if !slices.Contains(logTools, t.Name) {
			continue
		}
		run := t.Run
		out[i].Run = func(ctx context.Context, args map[string]any) (string, error) {
			q, err := narrow(str(args, "query"), filter)
			if err != nil {
				return "", err
			}
			args = maps.Clone(args)
			if args == nil {
				args = map[string]any{}
			}
			args["query"] = q
			return run(ctx, args)
		}
	}
	return out
}

// narrow is the LogsQL query with filter also required. The query's filter
// goes in brackets, so an `or` in it can't get around that; its pipes stay
// outside.
func narrow(query, filter string) (string, error) {
	query = strings.TrimSpace(query)
	if query == "" {
		query = "*"
	}
	end, depth, quote := len(query), 0, rune(0)
	escaped := false
scan:
	for i, c := range query {
		switch {
		case escaped:
			escaped = false
		case quote != 0:
			if c == '\\' && quote != '`' {
				escaped = true
			} else if c == quote {
				quote = 0
			}
		case c == '"' || c == '\'' || c == '`':
			quote = c
		case c == '#':
			return "", errors.New("leave comments (#) out of the query, or put the # in quotes")
		case c == '(' || c == '[' || c == '{':
			depth++
		case c == ')' || c == ']' || c == '}':
			// Ranges may close with the other kind: [1, 5).
			if depth--; depth < 0 {
				return "", errors.New("the query closes a bracket it didn't open")
			}
		case c == '|' && depth == 0:
			end = i
			break scan
		}
	}
	if end == len(query) && (quote != 0 || depth != 0) {
		return "", errors.New("the query has an open quote or bracket")
	}
	if otherLogs.MatchString(query[end:]) {
		return "", errors.New("union, join and stream_context aren't available: make two searches")
	}
	return strings.TrimSpace("(" + filter + ") (" + strings.TrimSpace(query[:end]) + ") " + query[end:]), nil
}
