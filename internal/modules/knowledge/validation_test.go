package knowledge

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/detection/group"
	events "github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/events/domain"
)

type syntheticGold struct {
	Name           string   `json:"name"`
	Rule           string   `json:"rule"`
	Facts          Facts    `json:"facts"`
	Recommendation string   `json:"recommendation"`
	Sources        []string `json:"sources"`
}

type summitGold struct {
	Delta     int                 `json:"delta"`
	Group     string              `json:"group"`
	Timestamp time.Time           `json:"timestamp"`
	Vote      group.State         `json:"vote"`
	Rules     []string            `json:"rules"`
	Forbidden []string            `json:"forbidden"`
	Scopes    map[string]string   `json:"scopes"`
	Hosts     map[string][]string `json:"priority_hosts"`
	Event     []group.RBI2Event   `json:"event"`
}

type archivedTick struct {
	Raw      []group.Raw                `json:"raw"`
	Temporal []group.RBI2TemporalResult `json:"temporal"`
	Evidence []group.RBI2Evidence       `json:"evidence"`
}

// These values express the agreed diagnostic classes independently of the rules file.
var expectedValues = map[string]string{
	"F01": "same_direction", "F02": "opposite_directions", "F03": "temperature_only",
	"F04": "power_only", "F05": "component_and_psu", "F06": "physical_unavailable", "F07": "both_within_d1",
	"S01": "observed_local", "S02": "observed_across_groups", "S03": "external_only", "S04": "extent_unavailable", "S05": "target_first",
	"C01": "shared_positive_tick", "C02": "synchronous_r", "C03": "different_r_manifestation", "C04": "r_time_lag", "C05": "r_comparison_unavailable",
	"I01": "equal_r_if", "I02": "partial_r_if", "I03": "disjoint_r_if", "I04": "node_comparison_unavailable",
	"D01": "carried_witness", "D02": "b_i2_without_r", "D03": "unknown_vote", "D04": "single_unconfirmed_vote", "D05": "result_unavailable",
}

func readGold(t *testing.T, name string, dst any) {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, dst); err != nil {
		t.Fatal(err)
	}
}

type scorecard struct {
	correct, substantive, explained int
	fired                           map[string]bool
}

func (s *scorecard) observe(ok, substantive, explained bool, trace []Step) {
	for _, step := range trace {
		s.fired[step.RuleID] = true
	}
	if ok {
		s.correct++
	}
	if substantive {
		s.substantive++
	}
	if explained {
		s.explained++
	}
}

func TestKnowledgeValidation(t *testing.T) {
	var synthetic []syntheticGold
	var summit []summitGold
	var identities map[string]group.RBI2Identity
	var archive map[string]map[string]archivedTick
	readGold(t, "synthetic-facts", &synthetic)
	readGold(t, "summit", &summit)
	readGold(t, "identities", &identities)
	readGold(t, "summit-executions", &archive)
	if len(synthetic) != 32 || len(summit) != 12 {
		t.Fatalf("want 32 synthetic + 12 Summit; got %d + %d", len(synthetic), len(summit))
	}
	engine, err := New()
	if err != nil {
		t.Fatal(err)
	}
	knownRules := make(map[string]Rule)
	for _, rule := range engine.rules {
		knownRules[rule.ID] = rule
	}
	gold := make(map[string]syntheticGold)
	scores := scorecard{fired: make(map[string]bool)}
	for _, spec := range synthetic {
		gold[spec.Rule] = spec
		t.Run("synthetic/"+spec.Rule+"/"+spec.Name, func(t *testing.T) {
			want := []string{spec.Rule}
			if slices.Contains([]string{"C02", "C03", "C04", "C05"}, spec.Rule) {
				want = append(want, "C01")
			}
			if spec.Rule == "S05" {
				want = append(want, "S02")
			}
			slices.Sort(want)
			trace := engine.infer(scope{id: spec.Name, facts: spec.Facts, evidenceIDs: []string{"fixture"}})
			actual := make([]string, 0, len(trace))
			memory := maps.Clone(spec.Facts)
			producers := make(map[string]string)
			correct, explained, substantive := true, true, false
			for _, step := range trace {
				actual = append(actual, step.RuleID)
				rule := knownRules[step.RuleID]
				if step.Value != expectedValues[step.RuleID] {
					correct = false
				}
				if step.RuleID == spec.Rule {
					correct = correct && strings.Contains(rule.Recommendation, spec.Recommendation)
					explained = explained && slices.Equal(step.SourceIDs, spec.Sources)
					substantive = rule.Recommendation != "" && rule.Summary != ""
				}
				explained = explained && len(step.Checks) > 0 && slices.Equal(step.EvidenceIDs, []string{"fixture"})
				for _, c := range step.Checks {
					explained = explained && c.Passed && memory[c.Fact] == c.Expected &&
						c.Actual == c.Expected && c.Producer == producers[c.Fact]
				}
				memory[step.Fact], producers[step.Fact] = step.Value, step.RuleID
			}
			slices.Sort(actual)
			// All additional conclusions in the synthetic scope are forbidden.
			correct = correct && slices.Equal(want, actual)
			scores.observe(correct, substantive, explained && substantive, trace)
			if !correct || !substantive || !explained {
				t.Errorf("facts=%v expected rules=%v action containing %q, sources=%v; actual=%v trace=%+v",
					spec.Facts, want, spec.Recommendation, spec.Sources, actual, trace)
			}
		})
	}

	for _, spec := range summit {
		t.Run(fmt.Sprintf("summit/delta%d/%s/%s", spec.Delta, spec.Group, spec.Timestamp.Format(time.TimeOnly)), func(t *testing.T) {
			key := fmt.Sprint(spec.Delta)
			id, ok := identities[key]
			if !ok || !id.Window.Contains(spec.Timestamp) {
				t.Fatal("Summit identity or timestamp missing")
			}
			input := Input{ExecutionID: "summit-gold", Identity: id, Group: spec.Group, Tick: spec.Timestamp}
			if len(spec.Event) > 0 {
				input.Event = &spec.Event[0]
			}
			for _, at := range archive[key] {
				temporals := make(map[string]group.RBI2TemporalResult)
				evidence := make(map[string]*group.RBI2Evidence)
				for _, v := range at.Temporal {
					temporals[v.Group] = v
				}
				for i := range at.Evidence {
					v := &at.Evidence[i]
					evidence[v.Raw.Group] = v
				}
				for _, raw := range at.Raw {
					v, ok := temporals[raw.Group]
					if !ok {
						t.Fatalf("missing Temporal for %s/%s", raw.Group, raw.Timestamp)
					}
					input.Results = append(input.Results, events.GroupResult{Raw: raw, Temporal: v, Evidence: evidence[raw.Group]})
				}
			}
			out, err := engine.Analyze(input)
			if err != nil {
				t.Fatal(err)
			}
			stored := make(map[string]Evidence)
			var originalVote group.State
			for _, evidence := range out.Evidence {
				stored[evidence.ID] = evidence
				if original, ok := evidence.Details.(group.RBI2TemporalResult); ok {
					originalVote = original.Vote
				}
			}
			explained := originalVote == spec.Vote
			substantive := false
			steps := make(map[[2]string]Step)
			producers := make(map[[2]string]Step)
			for _, step := range out.Trace {
				current := [2]string{step.Scope, step.RuleID}
				_, duplicate := steps[current]
				explained = explained && !duplicate && len(step.Checks) > 0 &&
					len(step.SourceIDs) > 0 && len(step.EvidenceIDs) > 0
				for _, id := range step.EvidenceIDs {
					explained = explained && stored[id].Summary != "" && !stored[id].Tick.IsZero()
				}
				for _, check := range step.Checks {
					explained = explained && check.Passed && check.Expected == check.Actual
					if check.Producer != "" {
						prior := producers[[2]string{step.Scope, check.Fact}]
						explained = explained && prior.RuleID == check.Producer && prior.Value == check.Actual
					}
				}
				steps[current] = step
				producers[[2]string{step.Scope, step.Fact}] = step
			}
			correct := originalVote == spec.Vote && (input.Event == nil || out.Context.EventID == input.Event.ID)
			found := make(map[string]bool)
			for _, finding := range out.Findings {
				step, linked := steps[[2]string{finding.Scope, finding.RuleID}]
				explained = explained && linked && step.Fact == finding.Fact && step.Value == finding.Value &&
					slices.Equal(step.EvidenceIDs, finding.EvidenceIDs)
				substantive = substantive || (linked && finding.Summary != "" && finding.Recommendation != "" &&
					(!knownRules[finding.RuleID].Insufficient || len(out.Reasons) > 0))
				if slices.Contains(spec.Forbidden, finding.RuleID) {
					correct = false
				}
				expectedScope, scoped := spec.Scopes[finding.RuleID]
				expectedHosts, checkHosts := spec.Hosts[finding.RuleID]
				if slices.Contains(spec.Rules, finding.RuleID) && finding.Value == expectedValues[finding.RuleID] &&
					strings.Contains(finding.Recommendation, gold[finding.RuleID].Recommendation) &&
					(!scoped || finding.Scope == expectedScope) && (!checkHosts || slices.Equal(finding.PriorityHosts, expectedHosts)) {
					found[finding.RuleID] = true
					explained = explained && slices.Equal(step.SourceIDs, gold[finding.RuleID].Sources)
				}
			}
			if len(spec.Rules) == 0 && spec.Vote == group.Negative {
				quiet := out.Status == "no_findings" && len(out.Findings) == 0 && originalVote == group.Negative
				correct = correct && quiet
				substantive = quiet && out.Situation != ""
			}
			for _, rule := range spec.Rules {
				correct = correct && found[rule]
			}
			if slices.Contains(spec.Rules, "D01") {
				explained = explained && slices.ContainsFunc(out.Evidence, func(e Evidence) bool {
					t, ok := e.Details.(group.RBI2TemporalResult)
					return ok && t.R.Witness != nil && t.R.Witness.Equal(spec.Timestamp.Add(-10*time.Second))
				})
			}
			scores.observe(correct, substantive, explained, out.Trace)
			if !correct || !substantive || !explained {
				t.Errorf("expected vote=%s rules=%v forbidden=%v; actual vote=%s status=%s findings=%+v trace=%+v",
					spec.Vote, spec.Rules, spec.Forbidden, originalVote, out.Status, out.Findings, out.Trace)
			}
		})
	}
	var uncovered []string
	for _, id := range engine.RuleIDs() {
		if !scores.fired[id] {
			uncovered = append(uncovered, id)
		}
	}
	total := len(synthetic) + len(summit)
	t.Logf("correctness %d/%d; substantive coverage %d/%d; fired-rule coverage %d/%d; explanation quality %d/%d",
		scores.correct, total, scores.substantive, total, len(engine.RuleIDs())-len(uncovered), len(engine.RuleIDs()), scores.explained, total)
	if len(uncovered) != 0 {
		t.Errorf("rules never fired: %v", uncovered)
	}
}
