package knowledge

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/detection/group"
	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/detection/local"
	events "github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/events/domain"
	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/telemetry/domain"
	topology "github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/topology/domain"
)

type resultKey struct {
	group string
	tick  int64
}

type frame struct {
	Input
	target   *events.GroupResult
	results  map[resultKey]*events.GroupResult
	evidence []Evidence
}

func newFrame(input Input) (*frame, error) {
	f := &frame{Input: input, results: make(map[resultKey]*events.GroupResult, len(input.Results)), evidence: []Evidence{}}
	for i := range input.Results {
		row := &input.Results[i]
		partition, err := topology.PartitionForGroup(row.Raw.Group)
		if err != nil || partition >= input.Identity.Groups || row.Raw.Group != row.Temporal.Group ||
			!row.Raw.Timestamp.Equal(row.Temporal.Timestamp) || !domain.OnGrid(row.Raw.Timestamp) ||
			row.Temporal.DeltaSeconds != input.Identity.DeltaSeconds ||
			(input.Identity.Window.Valid() && !input.Identity.Window.Contains(row.Raw.Timestamp)) {
			return nil, fmt.Errorf("incompatible group result %q at %s", row.Raw.Group, row.Raw.Timestamp)
		}
		if row.Evidence != nil && (row.Temporal.Vote != group.Positive || row.Evidence.Version != group.RBI2Version ||
			(input.Identity.RunID != "" && row.Evidence.RunID != input.Identity.RunID)) {
			return nil, fmt.Errorf("incompatible RBI2 evidence for %q at %s", row.Raw.Group, row.Raw.Timestamp)
		}
		key := resultKey{row.Raw.Group, row.Raw.Timestamp.Unix()}
		if f.results[key] != nil {
			return nil, fmt.Errorf("duplicate diagnostic tick %q at %s", row.Raw.Group, row.Raw.Timestamp)
		}
		f.results[key] = row
	}
	f.target = f.at(input.Group, input.Tick)
	return f, nil
}

func (f *frame) at(group string, tick time.Time) *events.GroupResult {
	return f.results[resultKey{group, tick.Unix()}]
}

func (f *frame) addEvidence(kind, group string, at time.Time, summary string, details any) string {
	id := fmt.Sprintf("E%02d", len(f.evidence)+1)
	f.evidence = append(f.evidence, Evidence{ID: id, Kind: kind, Group: group, Tick: at.UTC(), Summary: summary, Details: details})
	return id
}

func yes(value bool) string {
	if value {
		return "yes"
	}
	return "no"
}

func coverage(complete bool) string {
	if complete {
		return "complete"
	}
	return "partial"
}

func utc(t time.Time) string { return t.UTC().Format("15:04:05 UTC") }

func hostList(hosts []string) string {
	if len(hosts) == 0 {
		return "нет"
	}
	return strings.Join(hosts, ", ")
}

func stateText(state group.State) string {
	switch state {
	case group.Positive:
		return "положительное"
	case group.Negative:
		return "отрицательное"
	default:
		return "неопределённое"
	}
}

func sourceReason(reason string) string {
	switch reason {
	case "incomplete_group":
		return "неполные агрегированные наблюдения группы"
	case "missing_profile", "invalid_b_profile", "rank_deficient_or_invalid_profile", "nonfinite_r", "invalid_distance":
		return "профиль или оценка критерия непригодны"
	case "missing_local_results", "unavailable_local_results", "missing_local_decisions":
		return "неполные локальные IF-решения"
	case "":
		return "причина в записи не указана"
	default:
		return reason
	}
}

func (f *frame) sourceTick(t group.RBI2TemporalResult, occ group.Occurrence) *events.GroupResult {
	if occ.State != group.Positive || occ.Witness == nil || occ.Witness.After(t.Timestamp) ||
		t.Timestamp.Sub(*occ.Witness) > time.Duration(t.DeltaSeconds)*time.Second || !domain.OnGrid(*occ.Witness) {
		return nil
	}
	return f.at(t.Group, *occ.Witness)
}

// WitnessTicks tells readers which extra source rows to retrieve for a selected
// slice. The conclusion itself validates the witness and uses its exact tick.
func WitnessTicks(rows []events.GroupResult) []Selection {
	var out []Selection
	seen := make(map[resultKey]bool)
	for _, row := range rows {
		t := row.Temporal
		for _, occ := range []group.Occurrence{t.R, t.B, t.I2} {
			if occ.State != group.Positive || occ.Witness == nil || !occ.Witness.Before(t.Timestamp) ||
				t.Timestamp.Sub(*occ.Witness) > time.Duration(t.DeltaSeconds)*time.Second || !domain.OnGrid(*occ.Witness) {
				continue
			}
			k := resultKey{t.Group, occ.Witness.Unix()}
			if !seen[k] {
				out = append(out, Selection{Group: t.Group, Tick: occ.Witness.UTC()})
				seen[k] = true
			}
		}
	}
	return out
}

func (f *frame) decision() scope {
	s := scope{id: "decision", subject: fmt.Sprintf("%s, %s", f.Group, utc(f.Tick)),
		facts: Facts{"kind": "decision", "published": yes(f.target != nil)}}
	if f.target == nil {
		s.reason = "Опубликованная строка выбранной группы на указанном такте отсутствует."
		s.evidenceIDs = []string{f.addEvidence("publication", f.Group, f.Tick, s.reason, nil)}
		return s
	}
	t := f.target.Temporal
	s.facts["vote"] = string(t.Vote)
	s.facts["single_vote"] = yes(len(t.ActiveVotes) == 1)
	s.facts["r_active"], s.facts["b_active"], s.facts["i2_active"] =
		yes(t.R.State == group.Positive), yes(t.B.State == group.Positive), yes(t.I2.State == group.Positive)
	details := []string{fmt.Sprintf("Решение %s, активные голоса %s, δ = %d с.",
		stateText(t.Vote), hostList(t.ActiveVotes), t.DeltaSeconds)}
	var reasons []string
	carried := false
	for _, item := range []struct {
		name       string
		occurrence group.Occurrence
		raw        group.State
		reason     string
	}{
		{"R", t.R, f.target.Raw.R.State, f.target.Raw.R.Reason},
		{"B", t.B, f.target.Raw.B.State, f.target.Raw.B.Reason},
		{"I2", t.I2, t.LocalI2.State, t.LocalI2.Reason},
	} {
		line := fmt.Sprintf("%s: на выбранном такте %s, в голосовании %s", item.name, stateText(item.raw), stateText(item.occurrence.State))
		if item.occurrence.Witness != nil && item.occurrence.State == group.Positive {
			age := t.Timestamp.Sub(*item.occurrence.Witness)
			line += fmt.Sprintf(", исходный такт %s (возраст %d с)", utc(*item.occurrence.Witness), int(age/time.Second))
			carried = carried || (age > 0 && age <= time.Duration(t.DeltaSeconds)*time.Second)
			if f.sourceTick(t, item.occurrence) == nil {
				line += ", исходная строка недоступна"
			}
		}
		if item.raw == group.Unknown || item.occurrence.State == group.Unknown {
			cause := sourceReason(item.reason)
			if item.raw != group.Unknown {
				cause = "неопределённость предыдущего такта в пределах δ"
			}
			line += ", " + cause
			reasons = append(reasons, item.name+" — "+cause)
		}
		details = append(details, line+".")
	}
	s.facts["carried"] = yes(carried)
	if t.GapStart != nil {
		details = append(details, "Обнаружен разрыв сетки с "+utc(*t.GapStart)+".")
	}
	s.reason = strings.Join(reasons, "; ")
	s.evidenceIDs = []string{f.addEvidence("decision", f.Group, f.Tick, strings.Join(details, "\n"), t)}
	if t.Vote == group.Positive && t.R.State != group.Positive && t.B.State == group.Positive && t.I2.State == group.Positive {
		if row := f.sourceTick(t, t.I2); row != nil && row.Temporal.LocalI2.State == group.Positive {
			s.priorityHosts = row.Temporal.LocalI2.PositiveHosts
			msg := "Положительные IF-узлы на исходном такте I2: " + hostList(s.priorityHosts) + "."
			s.evidenceIDs = append(s.evidenceIDs, f.addEvidence("i2_source", f.Group, row.Raw.Timestamp, msg, row.Temporal.LocalI2))
		}
	}
	return s
}

type rSource struct {
	row          *events.GroupResult
	time         time.Time
	hosts        []string
	reason       string
	availability string
}

func (f *frame) rWitness(result *events.GroupResult) rSource {
	t := result.Temporal
	out := rSource{reason: "В решении нет активного положительного R.", availability: "inactive"}
	if t.R.State != group.Positive {
		switch result.Raw.R.State {
		case group.Negative:
			out.reason = "R отработал на выбранном такте и вернул Negative. Узлов-свидетелей положительного R на этом такте нет."
			out.availability = "negative"
		case group.Unknown:
			out.reason = "R вернул Unknown. Причина: " + sourceReason(result.Raw.R.Reason) + "."
			out.availability = "unknown"
		}
		return out
	}
	out.reason = "У активного R отсутствует ссылка на исходный такт."
	out.availability = "witness_missing"
	if t.R.Witness != nil {
		out.time = t.R.Witness.UTC()
		out.reason = "Исходная строка положительного R недоступна или её время несовместимо с δ. Указанный такт: " + utc(out.time) + "."
		out.availability = "witness_unavailable"
	}
	row := f.sourceTick(t, t.R)
	if row == nil {
		return out
	}
	r := row.Raw.R
	out.availability = "witness_invalid"
	if r.State != group.Positive || r.Channel < 0 || r.Channel >= len(channelNames) || (r.Direction != -1 && r.Direction != 1) {
		out.reason = "Исходная строка не содержит валидного положительного канала и направления R."
		return out
	}
	hosts := make(map[string]bool)
	for _, set := range [][]group.Witness{r.Pair, r.Witnesses} {
		for _, w := range set {
			g, _, err := topology.ParseHostname(w.Hostname)
			if err == nil && g == t.Group && w.Channel == r.Channel && w.Direction == r.Direction {
				hosts[w.Hostname] = true
			}
		}
	}
	if len(hosts) < 2 {
		out.reason = "В исходном R недостаёт узлов-свидетелей общего канала и направления."
		return out
	}
	out.row, out.hosts, out.reason, out.availability = row, slices.Sorted(maps.Keys(hosts)), "", "available"
	return out
}

func (f *frame) spatial() scope {
	s := scope{id: "space", subject: f.Group + ", масштаб IF на выбранном такте", facts: Facts{"kind": "space"}}
	target := f.target.Raw.IF
	var outsideKnown, outsidePositive int
	var outsideGroups, incomplete []string
	for i := 1; i <= f.Identity.Groups; i++ {
		name := fmt.Sprintf("a%02d", i)
		if name == f.Group {
			continue
		}
		row := f.at(name, f.Tick)
		if row == nil {
			incomplete = append(incomplete, name+" (нет строки)")
			continue
		}
		known, positives := ifNodes(row.Raw.Local, name, f.Tick)
		outsideKnown += known
		outsidePositive += len(positives)
		if known < group.HostsPerGroup {
			incomplete = append(incomplete, fmt.Sprintf("%s (%d/18)", name, known))
		}
		if len(positives) > 0 {
			outsideGroups = append(outsideGroups, fmt.Sprintf("%s (%s)", name, hostList(positives)))
		}
	}
	insideKnown, insidePositive := ifNodes(f.target.Raw.Local, f.Group, f.Tick)
	expectedOutside := (f.Identity.Groups - 1) * group.HostsPerGroup
	insideComplete := insideKnown == group.HostsPerGroup
	outsideComplete := expectedOutside > 0 && outsideKnown == expectedOutside
	s.facts["coverage"] = coverage(insideComplete && outsideComplete)
	s.facts["inside_coverage"] = coverage(insideComplete)
	s.facts["outside_coverage"] = coverage(outsideComplete)
	s.facts["internal_if"], s.facts["external_if"] = yes(len(insidePositive) > 0), yes(outsidePositive > 0)
	s.facts["greater_inside"] = yes(target.S != nil && target.OutsideS != nil && target.E != nil && *target.E > 0 &&
		len(insidePositive)*outsideKnown > outsidePositive*insideKnown)
	s.priorityHosts = insidePositive
	var missing []string
	if !insideComplete {
		missing = append(missing, fmt.Sprintf("В выбранной группе известны %d из %d IF-решений.", insideKnown, group.HostsPerGroup))
	}
	if !outsideComplete {
		missing = append(missing, fmt.Sprintf("Вне группы известны %d из %d IF-решений. Неполные группы: %s.",
			outsideKnown, expectedOutside, hostList(incomplete)))
	}
	s.reason = strings.Join(missing, " ")
	line := fmt.Sprintf("Внутри %d из %d известных IF-решений положительны. Вне %d из %d. Внешние положительные IF: %s.",
		len(insidePositive), insideKnown, outsidePositive, outsideKnown, hostList(outsideGroups))
	if target.S != nil && target.OutsideS != nil && target.E != nil {
		line += fmt.Sprintf(" Сохранённые доли s = %.4f, outside_s = %.4f, e = %.4f.", *target.S, *target.OutsideS, *target.E)
	}
	if s.reason != "" {
		line += " " + s.reason
	}
	s.evidenceIDs = []string{f.addEvidence("if_coverage", f.Group, f.Tick, line, map[string]any{
		"if": target, "inside_known": insideKnown, "positive_hosts": insidePositive, "outside_known": outsideKnown,
		"outside_positive": outsidePositive, "outside_expected": expectedOutside, "outside_positive_groups": outsideGroups,
		"incomplete_groups": incomplete,
	})}
	return s
}

func ifNodes(results []local.LocalResult, name string, tick time.Time) (int, []string) {
	decisions := make(map[string]bool)
	duplicates := make(map[string]bool)
	for _, r := range results {
		g, _, err := topology.ParseHostname(r.Hostname)
		if err != nil || g != name || r.GroupID != name || !r.Timestamp.Equal(tick) {
			continue
		}
		if duplicates[r.Hostname] {
			delete(decisions, r.Hostname)
			continue
		}
		duplicates[r.Hostname] = true
		if r.IsAvailable && r.IsAnomaly != nil {
			decisions[r.Hostname] = *r.IsAnomaly
		}
	}
	positive := []string{}
	for _, host := range slices.Sorted(maps.Keys(decisions)) {
		if decisions[host] {
			positive = append(positive, host)
		}
	}
	return len(decisions), positive
}

func (f *frame) nodeSets(r rSource) scope {
	s := scope{id: "sets", subject: f.Group + ", сопоставление R и IF", facts: Facts{"kind": "sets", "comparable": "no"}}
	if r.row == nil {
		s.reason = r.reason
		s.facts["r_availability"] = r.availability
		s.summary = r.reason
		switch r.availability {
		case "negative", "inactive":
			s.recommendation = "Опирайтесь на доступные свидетельства B и I2."
		case "unknown":
			s.recommendation = "Проверьте указанную причину неопределённости R."
		default:
			s.recommendation = "Проверьте ссылку и запись на исходном такте активного R."
		}
		at := f.Tick
		if !r.time.IsZero() {
			at = r.time
		}
		s.evidenceIDs = []string{f.addEvidence("r_if_sets", f.Group, at, s.reason, map[string]any{"availability": r.availability})}
		return s
	}
	known, positive := ifNodes(r.row.Raw.Local, f.Group, r.time)
	var common, onlyR, onlyIF []string
	for _, h := range r.hosts {
		if slices.Contains(positive, h) {
			common = append(common, h)
		} else {
			onlyR = append(onlyR, h)
		}
	}
	for _, h := range positive {
		if !slices.Contains(r.hosts, h) {
			onlyIF = append(onlyIF, h)
		}
	}
	s.facts["comparable"] = yes(known == group.HostsPerGroup)
	s.facts["sets_equal"] = yes(len(onlyR) == 0 && len(onlyIF) == 0)
	s.facts["nonempty_intersection"] = yes(len(common) > 0)
	s.priorityHosts = common
	if known == group.HostsPerGroup && len(common) == 0 {
		s.priorityHosts = r.hosts
	}
	labelIF := "Только R по известным решениям IF"
	if known == group.HostsPerGroup {
		labelIF = "Только R"
	}
	line := fmt.Sprintf("На %s, R %s (%s), узлы R: %s. Известно %d/18 локальных решений IF, положительные: %s. Общие: %s. %s: %s. Только IF: %s.",
		utc(r.time), channelNames[r.row.Raw.R.Channel], direction(r.row.Raw.R.Direction),
		hostList(r.hosts), known, hostList(positive), hostList(common), labelIF, hostList(onlyR), hostList(onlyIF))
	if i2 := f.target.Temporal.I2.Witness; i2 != nil && !i2.Equal(r.time) {
		line += " Активное I2 ссылается на " + utc(*i2) + ". Для сопоставления использованы локальные решения на такте R."
	}
	s.reason = fmt.Sprintf("На %s известны только %d из 18 локальных решений IF.", utc(r.time), known)
	s.summary = "Исходное R доступно, но покрытие IF на его такте неполное."
	s.recommendation = "Проверьте покрытие IF на исходном такте R. Используйте доступные локальные решения."
	s.evidenceIDs = []string{f.addEvidence("r_if_sets", f.Group, r.time, line, map[string]any{
		"comparable": known == group.HostsPerGroup,
		"r":          r.row.Raw.R, "if_known": known, "r_hosts": r.hosts, "if_hosts": positive,
		"intersection": common, "only_r": onlyR, "only_if": onlyIF, "i2_witness_time": f.target.Temporal.I2.Witness,
	})}
	return s
}

func direction(sign int) string {
	if sign < 0 {
		return "ниже опоры"
	}
	return "выше опоры"
}

func (f *frame) peers(target rSource) []scope {
	var out []scope
	if f.target.Evidence == nil || f.target.Evidence.EventID == "" {
		return out
	}
	for i := 1; i <= f.Identity.Groups; i++ {
		name := fmt.Sprintf("a%02d", i)
		if name == f.Group {
			continue
		}
		peer := f.at(name, f.Tick)
		if peer == nil || peer.Temporal.Vote != group.Positive || peer.Evidence == nil || peer.Evidence.EventID == "" ||
			peer.Evidence.EventID == f.target.Evidence.EventID {
			continue
		}
		other := f.rWitness(peer)
		s := scope{id: "peer/" + name, subject: f.Group + " и " + name,
			facts: Facts{"kind": "peer", "positive_overlap": "yes", "both_r": yes(target.row != nil && other.row != nil)}}
		line := fmt.Sprintf("События групп %s и %s имеют общий положительный такт %s. δ = %d с.",
			f.Group, name, utc(f.Tick), f.Identity.DeltaSeconds)
		data := map[string]any{"target_event_id": f.target.Evidence.EventID, "peer_event_id": peer.Evidence.EventID, "peer_group": name,
			"delta_seconds": f.Identity.DeltaSeconds}
		var unavailable, missingGroups []string
		var negativeR bool
		for _, side := range []struct {
			key, name string
			w         rSource
		}{{"target", f.Group, target}, {"peer", name, other}} {
			if side.w.row == nil {
				unavailable = append(unavailable, side.name+" — "+side.w.reason)
				if side.w.availability == "negative" {
					negativeR = true
				} else {
					missingGroups = append(missingGroups, side.name)
				}
				continue
			}
			r := side.w.row.Raw.R
			line += fmt.Sprintf(" %s: исходный R %s (%s), %s, узлы %s.", side.name, channelNames[r.Channel],
				direction(r.Direction), utc(side.w.time), hostList(side.w.hosts))
			data[side.key+"_r_time"], data[side.key+"_r_channel"], data[side.key+"_r_direction"], data[side.key+"_r_hosts"] =
				side.w.time, channelNames[r.Channel], r.Direction, side.w.hosts
		}
		if len(unavailable) == 0 {
			s.facts["same_tick"] = yes(target.time.Equal(other.time))
			s.facts["same_channel"] = yes(target.row.Raw.R.Channel == other.row.Raw.R.Channel)
			s.facts["same_direction"] = yes(target.row.Raw.R.Direction == other.row.Raw.R.Direction)
			lag := int(other.time.Sub(target.time) / time.Second)
			data["peer_minus_target_seconds"] = lag
			if lag != 0 {
				line += fmt.Sprintf(" Лаг %s относительно %s: %+d с.", name, f.Group, lag)
			}
		} else {
			s.reason = strings.Join(unavailable, " ")
			line += " " + s.reason
			if negativeR {
				s.summary = "Установлено временное совпадение. Сопоставить положительные проявления R нельзя. " + s.reason
				s.recommendation = "Сопоставьте доступные свидетельства групп на общем такте."
				if len(missingGroups) != 0 {
					s.recommendation += " Проверьте указанную причину недоступности R для " + strings.Join(missingGroups, ", ") + "."
				}
			}
		}
		s.evidenceIDs = []string{f.addEvidence("peer_event", f.Group, f.Tick, line, data)}
		out = append(out, s)
	}
	return out
}
