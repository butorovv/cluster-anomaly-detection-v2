// Package knowledge explains published Summit results using production rules.
package knowledge

import (
	"cmp"
	"embed"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
)

//go:embed rules.json sources.json d1-reference.json
var assets embed.FS

type Facts map[string]string

type Source struct {
	ID        string `json:"id"`
	Statement string `json:"statement"`
	Reference string `json:"reference"`
}

type Rule struct {
	ID             string   `json:"id"`
	Priority       int      `json:"priority"`
	When           Facts    `json:"when"`
	WhenAny        []Facts  `json:"when_any,omitempty"`
	Derive         string   `json:"derive"`
	Value          string   `json:"value"`
	Summary        string   `json:"summary"`
	Recommendation string   `json:"recommendation,omitempty"`
	SourceIDs      []string `json:"source_ids"`
	Insufficient   bool     `json:"insufficient,omitempty"`
}

type Check struct {
	Fact     string `json:"fact"`
	Expected string `json:"expected"`
	Actual   string `json:"actual"`
	Passed   bool   `json:"passed"`
	Producer string `json:"producer,omitempty"`
}

type Step struct {
	RuleID      string   `json:"rule_id"`
	Scope       string   `json:"scope"`
	Fact        string   `json:"fact"`
	Value       string   `json:"value"`
	Priority    int      `json:"priority"`
	Alternative int      `json:"alternative,omitempty"`
	Checks      []Check  `json:"checks"`
	Conflict    []string `json:"conflict_set"`
	SourceIDs   []string `json:"source_ids"`
	EvidenceIDs []string `json:"evidence_ids"`
}

type Engine struct {
	version   string
	rules     []Rule
	sources   map[string]Source
	reference reference
}

func New() (*Engine, error) {
	var book struct {
		Version string `json:"version"`
		Rules   []Rule `json:"rules"`
	}
	var sources []Source
	var ref reference
	for file, target := range map[string]any{
		"rules.json": &book, "sources.json": &sources, "d1-reference.json": &ref,
	} {
		data, err := assets.ReadFile(file)
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal(data, target); err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
	}
	if err := ref.validate(); err != nil {
		return nil, err
	}
	return newEngine(book.Version, book.Rules, sources, ref)
}

func newEngine(version string, rules []Rule, sources []Source, ref reference) (*Engine, error) {
	if version == "" || len(rules) == 0 {
		return nil, fmt.Errorf("knowledge rules and version required")
	}
	e := &Engine{version: version, rules: slices.Clone(rules), sources: make(map[string]Source), reference: ref}
	for _, source := range sources {
		if _, exists := e.sources[source.ID]; exists || source.ID == "" || source.Statement == "" || source.Reference == "" {
			return nil, fmt.Errorf("invalid knowledge source %q", source.ID)
		}
		e.sources[source.ID] = source
	}
	ids := make(map[string]bool)
	for _, rule := range e.rules {
		if ids[rule.ID] || rule.ID == "" || rule.Derive == "" || rule.Value == "" ||
			len(rule.When) == 0 || len(rule.SourceIDs) == 0 || (rule.Recommendation != "" && rule.Summary == "") ||
			(rule.Insufficient && rule.Recommendation == "") {
			return nil, fmt.Errorf("invalid knowledge rule %q", rule.ID)
		}
		ids[rule.ID] = true
		for _, alternative := range rule.WhenAny {
			if len(alternative) == 0 {
				return nil, fmt.Errorf("rule %s has an empty alternative", rule.ID)
			}
		}
		for _, sourceID := range rule.SourceIDs {
			if _, ok := e.sources[sourceID]; !ok {
				return nil, fmt.Errorf("rule %s has unknown source %q", rule.ID, sourceID)
			}
		}
	}
	slices.SortFunc(e.rules, func(a, b Rule) int {
		if byPriority := cmp.Compare(b.Priority, a.Priority); byPriority != 0 {
			return byPriority
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return e, nil
}

// RuleIDs returns the complete, deterministic denominator for rule coverage.
func (e *Engine) RuleIDs() []string {
	ids := make([]string, 0, len(e.rules))
	for _, rule := range e.rules {
		ids = append(ids, rule.ID)
	}
	slices.Sort(ids)
	return ids
}

func match(conditions, memory Facts) bool {
	for key, expected := range conditions {
		if actual, present := memory[key]; !present || actual != expected {
			return false
		}
	}
	return true
}

func checks(conditions, memory, producers Facts) []Check {
	result := make([]Check, 0, len(conditions))
	for _, key := range slices.Sorted(maps.Keys(conditions)) {
		actual := memory[key]
		result = append(result, Check{Fact: key, Expected: conditions[key], Actual: actual, Passed: true, Producer: producers[key]})
	}
	return result
}

func (e *Engine) infer(s scope) []Step {
	type candidate struct {
		rule        Rule
		alternative int
	}
	memory := maps.Clone(s.facts)
	producers := make(Facts)
	trace := make([]Step, 0)
	for {
		var conflict []candidate
		for _, rule := range e.rules {
			if _, derived := memory[rule.Derive]; derived || !match(rule.When, memory) {
				continue
			}
			if len(rule.WhenAny) == 0 {
				conflict = append(conflict, candidate{rule: rule})
			}
			for i, alternative := range rule.WhenAny {
				if match(alternative, memory) {
					conflict = append(conflict, candidate{rule, i + 1})
					break
				}
			}
		}
		if len(conflict) == 0 {
			return trace
		}
		winner := conflict[0]
		rule := winner.rule
		step := Step{RuleID: rule.ID, Scope: s.id, Fact: rule.Derive, Value: rule.Value, Priority: rule.Priority,
			Alternative: winner.alternative, Checks: checks(rule.When, memory, producers),
			SourceIDs: rule.SourceIDs, EvidenceIDs: s.evidenceIDs}
		if winner.alternative > 0 {
			step.Checks = append(step.Checks, checks(rule.WhenAny[winner.alternative-1], memory, producers)...)
		}
		for _, alternative := range conflict {
			step.Conflict = append(step.Conflict, alternative.rule.ID)
		}
		trace = append(trace, step)
		// Every iteration fills a previously empty slot in a finite, request-local memory.
		memory[rule.Derive], producers[rule.Derive] = rule.Value, rule.ID
	}
}
