package knowledge

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/detection/analysis"
	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/detection/group"
	events "github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/events/domain"
	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/telemetry/domain"
	topology "github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/topology/domain"
)

const ConclusionPath = "/v1/knowledge/conclusion"

var (
	ErrNotFound     = errors.New("execution, group or event not found")
	ErrOutsideScope = errors.New("tick outside the registered window or positive event interval")
)

type Reader interface {
	KnowledgeInput(context.Context, Selection) (Input, error)
}

func ValidateContext(s Selection, id group.RBI2Identity, event *group.RBI2Event) error {
	partition, err := topology.PartitionForGroup(s.Group)
	if err != nil || partition >= id.Groups {
		return ErrNotFound
	}
	if !id.Window.Contains(s.Tick) {
		return ErrOutsideScope
	}
	if s.EventID == "" {
		return nil
	}
	if event == nil || event.ID != s.EventID || event.Group != s.Group {
		return ErrNotFound
	}
	if event.RunID != id.RunID || event.KernelConfigID != id.ConfigID || event.Version != group.RBI2Version ||
		event.DeltaSeconds != id.DeltaSeconds {
		return errors.New("registered event identity mismatch")
	}
	if s.Tick.Before(event.Detected) || !s.Tick.Before(event.LastPositive.Add(analysis.Step)) {
		return ErrOutsideScope
	}
	return nil
}

func selection(r *http.Request) (Selection, bool) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return Selection{}, false
	}
	for key, values := range q {
		if len(values) != 1 || (key != "execution_id" && key != "group_id" && key != "tick" && key != "event_id") {
			return Selection{}, false
		}
	}
	t, timeErr := time.Parse(time.RFC3339, q.Get("tick"))
	s := Selection{ExecutionID: q.Get("execution_id"), Group: q.Get("group_id"), Tick: t.UTC(), EventID: q.Get("event_id")}
	_, groupErr := topology.PartitionForGroup(s.Group)
	return s, timeErr == nil && domain.OnGrid(s.Tick) && events.ValidExecution(s.ExecutionID) && groupErr == nil &&
		(!q.Has("event_id") || validSHA(s.EventID))
}

func Handler(reader Reader, engine *Engine, log *slog.Logger) http.Handler {
	// Requests are initiated by the operator. Reserve pool capacity for result
	// intake and bound snapshot file reads under simultaneous GUI requests.
	inflight := make(chan struct{}, 4)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		respondError := func(status int, code, message string) {
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": code, "message": message})
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			respondError(http.StatusMethodNotAllowed, "method_not_allowed", "Допустим только запрос GET.")
			return
		}
		s, ok := selection(r)
		if !ok {
			respondError(http.StatusBadRequest, "invalid_selection", "Некорректный execution, группа, такт или ID события.")
			return
		}
		select {
		case inflight <- struct{}{}:
			defer func() { <-inflight }()
		default:
			respondError(http.StatusServiceUnavailable, "busy", "Экспертный сервис занят. Повторите запрос.")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		input, err := reader.KnowledgeInput(ctx, s)
		if err == nil {
			var conclusion Conclusion
			conclusion, err = engine.Analyze(input)
			if err == nil {
				_ = json.NewEncoder(w).Encode(conclusion)
				return
			}
		}
		switch {
		case errors.Is(err, ErrNotFound):
			respondError(http.StatusNotFound, "unknown_context", "Запуск, группа или событие не найдены.")
		case errors.Is(err, ErrOutsideScope):
			respondError(http.StatusBadRequest, "tick_outside_context", "Такт вне окна запуска или положительного интервала события.")
		default:
			log.WarnContext(ctx, "knowledge conclusion unavailable", "execution_id", s.ExecutionID, "group_id", s.Group, "error", err)
			respondError(http.StatusServiceUnavailable, "service_unavailable", "Экспертное заключение временно недоступно.")
		}
	})
}
