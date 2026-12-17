package knowledge

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/detection/analysis"
	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/detection/group"
	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/detection/local"
	events "github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/events/domain"
)

func TestAcceptanceIFCoverage(t *testing.T) {
	engine, err := New()
	if err != nil {
		t.Fatal(err)
	}
	window := analysis.NIRWindows()[1]
	tick := window.Start
	for _, spec := range []struct {
		name                 string
		localKnown           int
		localPositive        bool
		outsidePositive      bool
		missingOutsideGroup  bool
		rule, status, reason string
	}{
		{"missing inside with positive outside", 17, false, true, false, "S04", "insufficient", "17 из 18"},
		{"positive inside and partial zero outside", 18, true, false, true, "S04", "insufficient", "36 из 54"},
		{"partial inside with positive on both sides", 17, true, true, false, "S02", "complete", ""},
		{"positive only outside with complete inside", 18, false, true, false, "S03", "complete", ""},
		{"complete coverage and all quiet", 18, false, false, false, "", "no_findings", ""},
	} {
		t.Run(spec.name, func(t *testing.T) {
			in := Input{Identity: group.RBI2Identity{Groups: 4, Window: window}, Group: "a01", Tick: tick}
			for i := 1; i <= 4; i++ {
				if i == 4 && spec.missingOutsideGroup {
					continue
				}
				name := fmt.Sprintf("a%02d", i)
				raw := group.Raw{Group: name, Timestamp: tick}
				known := group.HostsPerGroup
				if i == 1 {
					known = spec.localKnown
				}
				for j := 1; j <= known; j++ {
					positive := j == 1 && ((i == 1 && spec.localPositive) || (i == 2 && spec.outsidePositive))
					raw.Local = append(raw.Local, local.LocalResult{
						Hostname: fmt.Sprintf("%sn%02d", name, j), GroupID: name, Timestamp: tick,
						IsAvailable: true, IsAnomaly: &positive,
					})
				}
				in.Results = append(in.Results, events.GroupResult{Raw: raw, Temporal: group.RBI2TemporalResult{
					Group: name, Timestamp: tick, Vote: group.Negative,
				}})
			}
			got, err := engine.Analyze(in)
			if err != nil {
				t.Fatal(err)
			}
			var rules []string
			for _, finding := range got.Findings {
				rules = append(rules, finding.RuleID)
			}
			var want []string
			if spec.rule != "" {
				want = []string{spec.rule}
			}
			if got.Status != spec.status || !slices.Equal(rules, want) ||
				(spec.reason != "" && !strings.Contains(strings.Join(got.Reasons, " "), spec.reason)) ||
				(spec.reason == "" && len(got.Reasons) != 0) {
				t.Fatalf("want status %s, rules %v, reason %q; got %s, %v, %v", spec.status, want, spec.reason, got.Status, rules, got.Reasons)
			}
		})
	}
}

func TestAcceptanceWitnessWindow(t *testing.T) {
	tick := analysis.NIRWindows()[1].Start.Add(time.Minute)
	atBoundary := tick.Add(-30 * time.Second)
	expired := tick.Add(-40 * time.Second)
	future := tick.Add(10 * time.Second)
	out := WitnessTicks([]events.GroupResult{{Temporal: group.RBI2TemporalResult{
		Group: "a01", Timestamp: tick, DeltaSeconds: 30,
		R:  group.Occurrence{State: group.Positive, Witness: &atBoundary},
		B:  group.Occurrence{State: group.Positive, Witness: &expired},
		I2: group.Occurrence{State: group.Positive, Witness: &future},
	}}})
	if len(out) != 1 || out[0].Group != "a01" || !out[0].Tick.Equal(atBoundary) {
		t.Fatalf("expected exactly the witness at δ, got %+v", out)
	}
}

func TestAcceptancePresentationUsesActualChannelAndRAvailability(t *testing.T) {
	var archive map[string]map[string]archivedTick
	var identities map[string]group.RBI2Identity
	readGold(t, "summit-executions", &archive)
	readGold(t, "identities", &identities)
	engine, err := New()
	if err != nil {
		t.Fatal(err)
	}
	input := func(name, stamp string) Input {
		t.Helper()
		tick, err := time.Parse(time.RFC3339, stamp)
		if err != nil {
			t.Fatal(err)
		}
		at := archive["0"][stamp]
		out := Input{Identity: identities["0"], Group: name, Tick: tick}
		for i, raw := range at.Raw {
			if raw.Group == name {
				out.Results = []events.GroupResult{{Raw: raw, Temporal: at.Temporal[i]}}
				return out
			}
		}
		t.Fatal("missing source row")
		return Input{}
	}
	analyze := func(in Input) Conclusion {
		t.Helper()
		out, err := engine.Analyze(in)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	find := func(out Conclusion, id, scope string) Finding {
		t.Helper()
		i := slices.IndexFunc(out.Findings, func(f Finding) bool { return f.RuleID == id && f.Scope == scope })
		if i < 0 {
			t.Fatalf("missing finding %s on %s", id, scope)
		}
		return out.Findings[i]
	}
	t.Run("power remains within D1 but is below its median", func(t *testing.T) {
		out := analyze(input("a12", "2022-01-18T08:02:40Z"))
		finding := find(out, "F03", "physical/a12n11/GPU")
		i := slices.IndexFunc(out.Evidence, func(e Evidence) bool { return slices.Contains(finding.EvidenceIDs, e.ID) })
		if i < 0 {
			t.Fatal("missing physical evidence")
		}
		power := out.Evidence[i].Details.(map[string]any)["power"].(channelAssessment)
		if power.Class != "within" || power.DeviationD1 == nil || *power.DeviationD1 >= 0 {
			t.Fatalf("expected power below median and within D1, got %+v", power)
		}
	})
	t.Run("negative R is different from a missing witness", func(t *testing.T) {
		in := input("a16", "2022-01-18T09:14:20Z")
		out := analyze(in)
		negative := find(out, "I04", "sets")
		if !strings.Contains(negative.Summary, "Negative") || strings.Contains(negative.Recommendation, "Проверьте ссылку") {
			t.Fatalf("negative R was treated as missing evidence: %+v", negative)
		}
		if slices.ContainsFunc(out.Findings, func(f Finding) bool { return f.RuleID == "F06" }) {
			t.Fatal("F06 fired on negative R")
		}
		in.Results[0].Temporal.R = group.Occurrence{State: group.Positive}
		out = analyze(in)
		missing := find(out, "F06", "physical")
		if !strings.Contains(missing.Recommendation, "исходного R") ||
			!strings.Contains(strings.Join(out.Reasons, " "), "отсутствует ссылка") {
			t.Fatalf("missing R reference was not explained: %+v %v", missing, out.Reasons)
		}
	})
	t.Run("missing measurement is distinct from a missing witness", func(t *testing.T) {
		in := input("a12", "2022-01-18T08:02:40Z")
		delete(in.Results[0].Raw.HostValues, "a12n11")
		out := analyze(in)
		finding := find(out, "F06", "physical/a12n11/GPU")
		if !strings.Contains(finding.Summary, "измерения") ||
			!strings.Contains(strings.Join(out.Reasons, " "), "нет полного агрегированного наблюдения") {
			t.Fatalf("missing measurement was not explained: %+v %v", finding, out.Reasons)
		}
	})
	t.Run("peer with negative R needs no missing-data investigation", func(t *testing.T) {
		const stamp = "2022-01-18T12:29:50Z"
		in := input("a02", stamp)
		in.Results = append(in.Results, input("a11", stamp).Results...)
		at := archive["0"][stamp]
		for i := range in.Results {
			for j := range at.Evidence {
				if at.Evidence[j].Raw.Group == in.Results[i].Raw.Group {
					in.Results[i].Evidence = &at.Evidence[j]
					break
				}
			}
		}
		out := analyze(in)
		peer := find(out, "C05", "peer/a11")
		if !strings.Contains(peer.Summary, "Negative") || strings.Contains(peer.Recommendation, "недоступности R") {
			t.Fatalf("negative peer R was treated as missing evidence: %+v", peer)
		}
	})
}
