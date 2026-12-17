package knowledge

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/detection/group"
	events "github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/events/domain"
)

// Input contains only results published in the same execution. Results includes
// the selected slice and any referenced source ticks available to its reader.
type Input struct {
	ExecutionID string
	Identity    group.RBI2Identity
	Group       string
	Tick        time.Time
	Event       *group.RBI2Event
	Results     []events.GroupResult
}

type Selection struct {
	ExecutionID string
	Group       string
	Tick        time.Time
	EventID     string
}

type AnalysisContext struct {
	ExecutionID   string      `json:"execution_id"`
	RunID         string      `json:"run_id"`
	Group         string      `json:"group"`
	Tick          time.Time   `json:"tick"`
	DeltaSeconds  int         `json:"delta_seconds"`
	Groups        int         `json:"groups"`
	Vote          group.State `json:"vote,omitempty"`
	EventID       string      `json:"event_id,omitempty"`
	EventDetected *time.Time  `json:"event_detected,omitempty"`
	EventLast     *time.Time  `json:"event_last_positive,omitempty"`
	EventClosed   *time.Time  `json:"event_closed,omitempty"`
}

type Finding struct {
	RuleID         string   `json:"rule_id"`
	Scope          string   `json:"scope"`
	Subject        string   `json:"subject"`
	Fact           string   `json:"fact"`
	Value          string   `json:"value"`
	Summary        string   `json:"summary"`
	Recommendation string   `json:"recommendation"`
	EvidenceIDs    []string `json:"evidence_ids"`
	PriorityHosts  []string `json:"priority_hosts,omitempty"`
}

type Evidence struct {
	ID      string    `json:"id"`
	Kind    string    `json:"kind"`
	Group   string    `json:"group"`
	Tick    time.Time `json:"tick"`
	Summary string    `json:"summary"`
	Details any       `json:"details,omitempty"`
}

type Conclusion struct {
	RulesVersion string          `json:"rules_version"`
	Context      AnalysisContext `json:"context"`
	Status       string          `json:"status"`
	Situation    string          `json:"situation"`
	Findings     []Finding       `json:"findings"`
	Evidence     []Evidence      `json:"evidence"`
	Trace        []Step          `json:"trace"`
	Sources      []Source        `json:"sources"`
	Reasons      []string        `json:"reasons"`
}

type scope struct {
	id, subject    string
	facts          Facts
	evidenceIDs    []string
	priorityHosts  []string
	reason         string
	summary        string
	recommendation string
}

func (e *Engine) Analyze(input Input) (Conclusion, error) {
	frame, err := newFrame(input)
	if err != nil {
		return Conclusion{}, err
	}
	if input.Event != nil && frame.target != nil &&
		(frame.target.Evidence == nil || frame.target.Evidence.EventID != input.Event.ID) {
		return Conclusion{}, fmt.Errorf("published tick and selected event disagree")
	}
	out := Conclusion{
		RulesVersion: e.version,
		Context: AnalysisContext{
			ExecutionID: input.ExecutionID, RunID: input.Identity.RunID, Group: input.Group, Tick: input.Tick.UTC(),
			DeltaSeconds: input.Identity.DeltaSeconds, Groups: input.Identity.Groups,
		},
		Findings: []Finding{}, Evidence: []Evidence{}, Trace: []Step{}, Sources: []Source{}, Reasons: []string{},
	}
	if input.Event != nil {
		out.Context.EventID = input.Event.ID
		out.Context.EventDetected, out.Context.EventLast, out.Context.EventClosed = &input.Event.Detected, &input.Event.LastPositive, &input.Event.Closed
	} else if frame.target != nil && frame.target.Evidence != nil {
		out.Context.EventID = frame.target.Evidence.EventID
	}
	scopes := []scope{frame.decision()}
	out.Status = "unpublished"
	out.Situation = "Результат по выбранной группе и такту пока недоступен."
	if frame.target != nil {
		out.Context.Vote = frame.target.Temporal.Vote
		out.Status = "no_findings"
		out.Situation = situation(frame.target.Temporal.Vote)
		scopes = append(scopes, frame.spatial())
		if frame.target.Temporal.Vote == group.Positive {
			r := frame.rWitness(frame.target)
			scopes = append(scopes, frame.nodeSets(r))
			scopes = append(scopes, frame.physical(e.reference, r)...)
			scopes = append(scopes, frame.peers(r)...)
		}
	}

	rules := make(map[string]Rule, len(e.rules))
	for _, rule := range e.rules {
		rules[rule.ID] = rule
	}
	usedSources := make(map[string]Source)
	usedEvidence := make(map[string]bool)
	var hasAvailableFinding, hasUnavailableFinding bool
	for _, s := range scopes {
		for _, step := range e.infer(s) {
			out.Trace = append(out.Trace, step)
			for _, id := range step.EvidenceIDs {
				usedEvidence[id] = true
			}
			for _, id := range step.SourceIDs {
				usedSources[id] = e.sources[id]
			}
			rule := rules[step.RuleID]
			if rule.Recommendation == "" {
				continue
			}
			summary, recommendation := rule.Summary, rule.Recommendation
			if rule.Insufficient && s.recommendation != "" {
				summary, recommendation = s.summary, s.recommendation
			}
			out.Findings = append(out.Findings, Finding{RuleID: rule.ID, Scope: s.id, Subject: s.subject,
				Fact: rule.Derive, Value: rule.Value, Summary: summary, Recommendation: recommendation,
				EvidenceIDs: s.evidenceIDs, PriorityHosts: s.priorityHosts})
			if rule.Insufficient {
				if s.facts["kind"] == "sets" && s.facts["r_availability"] == "negative" {
					continue
				}
				hasUnavailableFinding = true
				reason := s.reason
				if reason == "" {
					reason = rule.Summary
				}
				out.Reasons = append(out.Reasons, fmt.Sprintf("%s — %s", s.subject, reason))
			} else {
				hasAvailableFinding = true
			}
		}
	}
	for _, entry := range frame.evidence {
		if usedEvidence[entry.ID] || entry.Kind == "decision" || entry.Kind == "if_coverage" {
			out.Evidence = append(out.Evidence, entry)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(usedSources)) {
		out.Sources = append(out.Sources, usedSources[id])
	}
	if frame.target != nil {
		switch {
		case hasAvailableFinding && hasUnavailableFinding:
			out.Status = "partial"
		case hasUnavailableFinding:
			out.Status = "insufficient"
		case hasAvailableFinding:
			out.Status = "complete"
		}
	}
	return out, nil
}

func situation(vote group.State) string {
	switch vote {
	case group.Positive:
		return "Детектор подтвердил групповую аномалию. Экспертная оценка относится к выбранному такту и его исходным свидетельствам."
	case group.Unknown:
		return "Итог детектора неопределён. Доступные наблюдения можно использовать для проверки полноты и контекста."
	default:
		return "На выбранном такте групповая аномалия не подтверждена."
	}
}
