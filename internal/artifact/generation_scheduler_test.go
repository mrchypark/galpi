package artifact

import (
	"context"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

type paceTestObservation struct{ calls map[string]int }

func (o *paceTestObservation) Mature(_ context.Context, key string, retention time.Duration) (bool, error) {
	if retention != minimumGenerationDuration {
		return false, nil
	}
	o.calls[key]++
	return o.calls[key] >= 2, nil
}

func TestGenerationAdvancesArePacedAcrossNodes(t *testing.T) {
	ctx := context.Background()
	_, generation, state := newGenerationSweepRhiza(t)
	observation := &paceTestObservation{calls: map[string]int{}}
	first := pacedGenerationState{generationSweepState: state, observation: observation, epoch: revisionHash([]byte("first"))}
	second := pacedGenerationState{generationSweepState: state, observation: observation, epoch: revisionHash([]byte("second"))}
	if advanced, err := first.AdvanceIfCurrent(ctx, "paced-one", 0); err != nil || advanced {
		t.Fatalf("early advance=%v err=%v", advanced, err)
	}
	if advanced, err := second.AdvanceIfCurrent(ctx, "paced-two", 0); err != nil || advanced {
		t.Fatalf("second node advanced early=%v err=%v", advanced, err)
	}
	if advanced, err := first.AdvanceIfCurrent(ctx, "paced-one-mature", 0); err != nil || !advanced {
		t.Fatalf("mature advance=%v err=%v", advanced, err)
	}
	if advanced, err := second.AdvanceIfCurrent(ctx, "paced-two-mature", 0); err != nil || advanced {
		t.Fatalf("stale node advanced=%v err=%v", advanced, err)
	}
	if advanced, err := first.AdvanceIfCurrent(ctx, "paced-three", 1); err != nil || advanced {
		t.Fatalf("next generation advanced early=%v err=%v", advanced, err)
	}
	if current, err := generation.Generation(ctx); err != nil || current != 1 {
		t.Fatalf("generation=%d err=%v", current, err)
	}
}

func TestGenerationPacingEpochDoesNotReuseMatureCounterMarker(t *testing.T) {
	ctx := context.Background()
	_, generation, state := newGenerationSweepRhiza(t)
	observation := &paceTestObservation{calls: map[string]int{}}
	old := pacedGenerationState{generationSweepState: state, observation: observation, epoch: revisionHash([]byte("before-restore"))}
	if advanced, err := old.AdvanceIfCurrent(ctx, "paced-old-first", 0); err != nil || advanced {
		t.Fatalf("first old advance=%v err=%v", advanced, err)
	}
	if advanced, err := old.AdvanceIfCurrent(ctx, "paced-old-mature", 0); err != nil || !advanced {
		t.Fatalf("mature old advance=%v err=%v", advanced, err)
	}

	// Model a Rhiza restore to the previous counter while the artifact prefix,
	// including the old pacing marker, remains ahead.
	if _, err := generation.index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "rewind-generation", SQL: "UPDATE galpi_upload_generation SET generation=0 WHERE id=1"}); err != nil {
		t.Fatal(err)
	}
	current := pacedGenerationState{generationSweepState: state, observation: observation, epoch: revisionHash([]byte("after-restore"))}
	if advanced, err := current.AdvanceIfCurrent(ctx, "paced-new-first", 0); err != nil || advanced {
		t.Fatalf("restored generation reused a mature marker: advanced=%v err=%v", advanced, err)
	}
	if advanced, err := current.AdvanceIfCurrent(ctx, "paced-new-mature", 0); err != nil || !advanced {
		t.Fatalf("new pacing epoch did not mature: advanced=%v err=%v", advanced, err)
	}
}
