package knowledge

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/detection/analysis"
	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/detection/group"
)

type readFunc func(context.Context, Selection) (Input, error)

func (r readFunc) KnowledgeInput(ctx context.Context, s Selection) (Input, error) {
	return r(ctx, s)
}

func TestConclusionHTTPDistinguishesPublicationAndErrors(t *testing.T) {
	engine, err := New()
	if err != nil {
		t.Fatal(err)
	}
	const execution = "12345678-1234-4234-8234-123456789abc"
	const query = "?execution_id=" + execution + "&group_id=a12&tick=2022-01-18T08:02:40Z"
	for _, tc := range []struct {
		name, method, query, code string
		readerError               error
		status                    int
		call                      bool
	}{
		{"unpublished", "GET", query, "unpublished", nil, http.StatusOK, true},
		{"off grid", "GET", strings.Replace(query, ":40Z", ":41Z", 1), "invalid_selection", nil, 400, false},
		{"duplicate", "GET", query + "&group_id=a02", "invalid_selection", nil, 400, false},
		{"bad event", "GET", query + "&event_id=bad", "invalid_selection", nil, 400, false},
		{"outside", "GET", query, "tick_outside_context", ErrOutsideScope, 400, true},
		{"unknown", "GET", query, "unknown_context", ErrNotFound, 404, true},
		{"store unavailable", "GET", query, "service_unavailable", errors.New("db down"), 503, true},
		{"method", "POST", query, "method_not_allowed", nil, 405, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := Handler(readFunc(func(_ context.Context, s Selection) (Input, error) {
				if !tc.call || s.ExecutionID != execution || s.Group != "a12" {
					t.Fatalf("unexpected store call %+v", s)
				}
				return Input{ExecutionID: s.ExecutionID, Group: s.Group, Tick: s.Tick,
					Identity: group.RBI2Identity{Groups: 16, Window: analysis.NIRWindows()[1]}}, tc.readerError
			}), engine, slog.New(slog.DiscardHandler))
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, httptest.NewRequest(tc.method, ConclusionPath+tc.query, nil))
			if w.Code != tc.status {
				t.Fatalf("HTTP %d: %s", w.Code, w.Body)
			}
			if tc.status == 200 {
				var conclusion Conclusion
				if err := json.Unmarshal(w.Body.Bytes(), &conclusion); err != nil || conclusion.Status != tc.code ||
					len(conclusion.Findings) != 1 || conclusion.Findings[0].RuleID != "D05" || len(conclusion.Reasons) != 1 {
					t.Fatalf("invalid unpublished answer: %s (%v)", w.Body, err)
				}
			} else {
				var body map[string]string
				if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || body["code"] != tc.code {
					t.Fatalf("invalid error answer: %s (%v)", w.Body, err)
				}
			}
		})
	}
}
