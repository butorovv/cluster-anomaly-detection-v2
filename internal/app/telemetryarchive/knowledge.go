package telemetryarchive

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/detection/analysis"
	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/detection/group"
	events "github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/events/domain"
	"github.com/butorovv/cluster-anomaly-detection-v2/internal/modules/knowledge"
)

// KnowledgeInput supplies the same published results when Qt is viewing a
// verified snapshot and its Master may have been stopped.
func (c *Catalog) KnowledgeInput(ctx context.Context, selected knowledge.Selection) (knowledge.Input, error) {
	out := knowledge.Input{ExecutionID: selected.ExecutionID, Group: selected.Group, Tick: selected.Tick}
	dir, demo, _, err := c.loadDemo(selected.ExecutionID)
	if errors.Is(err, errUnknownRun) {
		return out, knowledge.ErrNotFound
	}
	if err != nil {
		return out, err
	}
	snapshot, err := c.loadSnapshot(ctx, dir, demo)
	if os.IsNotExist(err) {
		return out, knowledge.ErrNotFound
	}
	if err != nil {
		return out, err
	}
	out.Identity = group.RBI2Identity{
		Version: group.RBI2Version, RunID: snapshot.summary.RunID, ConfigID: snapshot.summary.ConfigID,
		ProfileSHA256: demo.Profile, InputSHA256: map[string]string{SummitAsset: demo.Input},
		Groups: snapshot.summary.GroupCount, Window: analysis.Window{Start: demo.Start, End: demo.End},
	}
	if out.Identity.RunID == "" || out.Identity.ConfigID == "" {
		return out, fmt.Errorf("snapshot scientific identity unavailable")
	}
	cached := make(map[int]events.ResultPage)
	readPage := func(index int) (events.ResultPage, error) {
		if err := ctx.Err(); err != nil {
			return events.ResultPage{}, err
		}
		if page, ok := cached[index]; ok {
			return page, nil
		}
		var page events.ResultPage
		path := filepath.Join(snapshot.dataDir, "results-"+strconv.Itoa(index)+".json")
		if err := readJSON(path, 24<<20, &page); err != nil {
			return page, err
		}
		cached[index] = page
		return page, nil
	}
	readTick := func(tick time.Time, name string) ([]events.GroupResult, error) {
		var rows []events.GroupResult
		if span, ok := snapshot.pages[tick.Unix()]; ok {
			for index := span.first; index <= span.last; index++ {
				page, err := readPage(index)
				if err != nil {
					return nil, err
				}
				for _, item := range page.Items {
					if item.Raw.Timestamp.Equal(tick) && (name == "" || item.Raw.Group == name) {
						rows = append(rows, item)
					}
				}
			}
		}
		return rows, nil
	}
	out.Results, err = readTick(selected.Tick, "")
	if err != nil {
		return out, err
	}
	if len(out.Results) > 0 {
		out.Identity.DeltaSeconds = out.Results[0].Temporal.DeltaSeconds
	} else if len(snapshot.pages) > 0 {
		page, err := readPage(0)
		if err != nil {
			return out, err
		}
		if len(page.Items) == 0 {
			return out, fmt.Errorf("verified snapshot has an empty first result page")
		}
		out.Identity.DeltaSeconds = page.Items[0].Temporal.DeltaSeconds
	}
	if selected.EventID != "" {
		out.Event, err = snapshot.readEvent(ctx, selected.EventID)
		if err != nil {
			return out, err
		}
		if len(snapshot.pages) == 0 && out.Event != nil {
			out.Identity.DeltaSeconds = out.Event.DeltaSeconds
		}
	}
	if err := knowledge.ValidateContext(selected, out.Identity, out.Event); err != nil {
		return out, err
	}
	for _, ref := range knowledge.WitnessTicks(out.Results) {
		rows, err := readTick(ref.Tick, ref.Group)
		if err != nil {
			return out, err
		}
		out.Results = append(out.Results, rows...)
	}
	return out, nil
}

func (s *savedPublication) readEvent(ctx context.Context, id string) (*group.RBI2Event, error) {
	for low, high := 0, s.events; low < high; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		mid := low + (high-low)/2
		var page []group.RBI2Event
		path := filepath.Join(s.dataDir, "events-"+strconv.Itoa(mid)+".json")
		if err := readJSON(path, 24<<20, &page); err != nil {
			return nil, err
		}
		if len(page) == 0 {
			return nil, fmt.Errorf("empty saved event page")
		}
		switch {
		case id < page[0].ID:
			high = mid
		case id > page[len(page)-1].ID:
			low = mid + 1
		default:
			for _, event := range page {
				if event.ID == id {
					return &event, nil
				}
			}
			return nil, knowledge.ErrNotFound
		}
	}
	return nil, knowledge.ErrNotFound
}
