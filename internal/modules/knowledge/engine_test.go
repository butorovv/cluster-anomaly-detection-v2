package knowledge

import (
	"reflect"
	"testing"

	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/detection/group"
)

func TestForwardChainPriorityORAndIndependentFacts(t *testing.T) {
	rules := []Rule{
		{ID: "Z-tie", Priority: 20, When: Facts{"signal": "yes"}, Derive: "category", Value: "wrong", SourceIDs: []string{"s"}},
		{ID: "A-tie", Priority: 20, When: Facts{"signal": "yes"}, WhenAny: []Facts{{"x": "no"}, {"x": "yes"}}, Derive: "category", Value: "known", SourceIDs: []string{"s"}},
		{ID: "H-chain", Priority: 30, When: Facts{"category": "known"}, Derive: "second", Value: "yes", SourceIDs: []string{"s"}},
		{ID: "I-independent", Priority: 10, When: Facts{"signal": "yes"}, Derive: "independent", Value: "yes", SourceIDs: []string{"s"}},
		{ID: "R-cycle", Priority: 40, When: Facts{"second": "yes"}, Derive: "signal", Value: "no", SourceIDs: []string{"s"}},
		{ID: "X-missing", Priority: 50, When: Facts{"missing": ""}, Derive: "other", Value: "unexpected", SourceIDs: []string{"s"}},
	}
	engine, err := newEngine("test", rules, []Source{{ID: "s", Statement: "ground", Reference: "fixture"}}, reference{})
	if err != nil {
		t.Fatal(err)
	}
	input := scope{id: "unit", facts: Facts{"signal": "yes", "x": "yes"}, evidenceIDs: []string{"E01"}}
	got := engine.infer(input)
	if len(got) != 3 || got[0].RuleID != "A-tie" || got[1].RuleID != "H-chain" || got[2].RuleID != "I-independent" {
		t.Fatalf("unexpected steps: %+v", got)
	}
	if got[0].Alternative != 2 || !reflect.DeepEqual(got[0].Conflict, []string{"A-tie", "Z-tie", "I-independent"}) ||
		got[1].Checks[0].Producer != "A-tie" || !reflect.DeepEqual(got, engine.infer(input)) ||
		len(input.facts) != 2 || input.facts["signal"] != "yes" {
		t.Fatalf("bad trace or mutated input: %+v, %+v", got, input.facts)
	}
}

func TestD1ReferenceBoundaryAndProvenance(t *testing.T) {
	engine, err := New()
	if err != nil {
		t.Fatal(err)
	}
	ref := engine.reference
	id := group.RBI2Identity{ProfileSHA256: ref.ProfileSHA256, InputSHA256: map[string]string{ref.SourceKey: ref.SourceSHA256}}
	raw := group.Raw{HostValues: map[string]group.HostVector{"a02n09": {}}}
	if got := ref.assess(id, raw, "a02n09", 3); got.Class != "unavailable" || got.Reason != "вырожденная нулевая граница D1" {
		t.Fatalf("degenerate reference: %+v", got)
	}
	// Exact binary fractions exercise equality without relying on rounding in real D1.
	ref.Hosts = map[string]hostReference{"a01n01": {2880, []float64{10, 0, 0, 0, 0}, []float64{0.5, 0, 0, 0, 0}}}
	for _, test := range []struct {
		value float64
		class string
	}{{9.25, "down"}, {9.5, "within"}, {10.5, "within"}, {10.75, "up"}} {
		raw.HostValues["a01n01"] = group.HostVector{test.value}
		if got := ref.assess(id, raw, "a01n01", 0); got.Class != test.class {
			t.Errorf("%g: class %s, expected %s", test.value, got.Class, test.class)
		}
	}
	id.InputSHA256[ref.SourceKey] = "foreign"
	if got := ref.assess(id, raw, "a01n01", 0); got.Class != "unavailable" || got.Reason == "" {
		t.Fatalf("foreign reference: %+v", got)
	}
}
