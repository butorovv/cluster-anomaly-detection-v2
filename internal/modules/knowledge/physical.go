package knowledge

import (
	"encoding/hex"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/detection/analysis"
	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/detection/group"
	topology "github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/topology/domain"
)

var channelNames = [...]string{"gpu_total_W", "cpu_total_W", "psu_ac_total_W", "gpu_mean_C", "cpu_mean_C"}

func validSHA(s string) bool {
	if len(s) != 64 || s != strings.ToLower(s) {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

type hostReference struct {
	Observations int       `json:"observations"`
	Median       []float64 `json:"median"`
	Q99          []float64 `json:"q99"`
}

type reference struct {
	Version       string                   `json:"version"`
	SourceKey     string                   `json:"source_key"`
	SourceSHA256  string                   `json:"source_sha256"`
	ProfileSHA256 string                   `json:"profile_sha256"`
	Window        analysis.Window          `json:"window"`
	Quantile      float64                  `json:"quantile"`
	Channels      []string                 `json:"channels"`
	Hosts         map[string]hostReference `json:"hosts"`
}

func (r reference) validate() error {
	if r.Version == "" || !validSHA(r.SourceSHA256) || !validSHA(r.ProfileSHA256) ||
		r.SourceKey != "data/prepared/summit-D1-pilot/D1.parquet" || r.Window != analysis.NIRWindows()[0] ||
		r.Quantile != .99 || !slices.Equal(r.Channels, channelNames[:]) || len(r.Hosts) != 16*group.HostsPerGroup {
		return fmt.Errorf("invalid knowledge D1 reference metadata")
	}
	for host, ref := range r.Hosts {
		if _, _, err := topology.ParseHostname(host); err != nil || len(ref.Median) != len(channelNames) ||
			len(ref.Q99) != len(channelNames) || ref.Observations < 1 || ref.Observations > 2880 {
			return fmt.Errorf("invalid knowledge D1 reference for %q", host)
		}
		for i, median := range ref.Median {
			if !analysis.Finite(median) || !analysis.Finite(ref.Q99[i]) || ref.Q99[i] < 0 {
				return fmt.Errorf("invalid knowledge D1 reference channel %q for %q", channelNames[i], host)
			}
		}
	}
	return nil
}

type channelAssessment struct {
	Channel      string   `json:"channel"`
	Class        string   `json:"class"`
	Value        *float64 `json:"value,omitempty"`
	MedianD1     *float64 `json:"median_d1,omitempty"`
	BorderD1     *float64 `json:"q99_d1,omitempty"`
	DeviationD1  *float64 `json:"deviation_d1,omitempty"`
	Observations int      `json:"observations,omitempty"`
	Reason       string   `json:"reason,omitempty"`
}

func (r reference) assess(identity group.RBI2Identity, raw group.Raw, host string, i int) channelAssessment {
	c := channelAssessment{Channel: channelNames[i], Class: "unavailable"}
	vector, observed := raw.HostValues[host]
	if !observed || !analysis.Finite(vector[i]) {
		c.Reason = "нет полного агрегированного наблюдения"
		return c
	}
	c.Value = &vector[i]
	if identity.ProfileSHA256 != r.ProfileSHA256 || identity.InputSHA256[r.SourceKey] != r.SourceSHA256 {
		c.Reason = "SHA профиля или исходного Parquet отличается от справочника D1"
		return c
	}
	ref, ok := r.Hosts[host]
	if !ok {
		c.Reason = "узел отсутствует в справочнике D1"
		return c
	}
	median, limit := ref.Median[i], ref.Q99[i]
	c.MedianD1, c.BorderD1, c.Observations = &median, &limit, ref.Observations
	delta := vector[i] - median
	c.DeviationD1 = &delta
	if limit == 0 {
		c.Reason = "вырожденная нулевая граница D1"
		return c
	}
	c.Class = "within"
	if math.Abs(delta) > limit {
		c.Class = "up"
		if delta < 0 {
			c.Class = "down"
		}
	}
	return c
}

func (c channelAssessment) outside() bool { return c.Class == "up" || c.Class == "down" }

func (c channelAssessment) describe() string {
	if c.Reason != "" {
		return c.Channel + " — " + c.Reason
	}
	direction := "на уровне медианы"
	if *c.DeviationD1 > 0 {
		direction = "выше медианы"
	} else if *c.DeviationD1 < 0 {
		direction = "ниже медианы"
	}
	band := "в диапазоне D1"
	if c.outside() {
		band = "вне диапазона D1"
	}
	return fmt.Sprintf("%s: %.6g, медиана D1 %.6g, q99 |Δ| %.6g. %s (%+.6g), %s",
		c.Channel, *c.Value, *c.MedianD1, *c.BorderD1, direction, *c.DeviationD1, band)
}

func (f *frame) physical(ref reference, source rSource) []scope {
	if source.row == nil {
		if f.target.Temporal.R.State != group.Positive {
			return nil
		}
		message := source.reason
		if message == "" {
			message = "Нет исходного такта R для сопоставления каналов."
		}
		return []scope{{
			id: "physical", subject: f.Group + ", физические каналы", reason: message,
			facts:          Facts{"kind": "physical", "temperature": "unavailable", "power": "unavailable"},
			summary:        "Сравнение температуры и мощности недоступно без валидного исходного R.",
			recommendation: "Проверьте указанную причину недоступности исходного R и вернитесь к физическим каналам после её устранения.",
			evidenceIDs:    []string{f.addEvidence("physical_reference", f.Group, f.Tick, message, map[string]any{"availability": source.availability})},
		}}
	}
	var out []scope
	channel := source.row.Raw.R.Channel
	for _, host := range source.hosts {
		measurements := [5]channelAssessment{}
		for i := range measurements {
			measurements[i] = ref.assess(f.Identity, source.row.Raw, host, i)
		}
		for i, component := range []string{"GPU", "CPU"} {
			if channel != 2 && channel != i && channel != 3+i {
				continue
			}
			power, temp, psu := measurements[i], measurements[3+i], measurements[2]
			subject := host + " · " + component
			summary := subject + ", " + utc(source.time) + ". " + power.describe() + ". " + temp.describe() + ". " + psu.describe() + "."
			var reasons []string
			for _, assessment := range []channelAssessment{power, temp} {
				if assessment.Reason != "" {
					reasons = append(reasons, assessment.Channel+" — "+assessment.Reason)
				}
			}
			out = append(out, scope{id: "physical/" + host + "/" + component, subject: subject,
				facts: Facts{"kind": "physical", "temperature": temp.Class, "power": power.Class,
					"both_outside": yes(temp.outside() && power.outside()), "same_sign": yes(temp.Class == power.Class)},
				reason: strings.Join(reasons, "; "), priorityHosts: []string{host},
				summary:        "Для сравнения температуры и мощности не хватает измерения или применимой границы D1.",
				recommendation: "Проверьте указанные канал и границу D1 на исходном такте. При несовместимом профиле сверьте справочник.",
				evidenceIDs: []string{f.addEvidence("physical_reference", f.Group, source.time, summary, map[string]any{
					"host": host, "component": component, "power": power, "temperature": temp, "psu": psu,
					"reference": ref.Version, "profile_sha256": ref.ProfileSHA256, "source_sha256": ref.SourceSHA256,
					"training_window": ref.Window,
				})},
			})
		}
		psu, gpu, cpu := measurements[2], measurements[0], measurements[1]
		subject := host + " · PSU"
		summary := subject + ", " + utc(source.time) + ". " + psu.describe() + ". " + gpu.describe() + ". " + cpu.describe() + "."
		out = append(out, scope{id: "psu/" + host, subject: subject,
			facts:         Facts{"kind": "psu", "psu_outside": yes(psu.outside()), "component_outside": yes(gpu.outside() || cpu.outside())},
			priorityHosts: []string{host},
			evidenceIDs: []string{f.addEvidence("physical_reference", f.Group, source.time, summary,
				map[string]any{"host": host, "psu": psu, "gpu_power": gpu, "cpu_power": cpu})},
		})
	}
	return out
}
