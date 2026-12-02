package artifact

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"time"
)

type generationScheduler struct {
	stop context.CancelFunc
	done chan struct{}
}

const minimumGenerationDuration = 10 * time.Minute

type pacedGenerationState struct {
	generationSweepState
	observation generationSweepObservation
	epoch       string
}

func (s pacedGenerationState) AdvanceIfCurrent(ctx context.Context, id string, expected int64) (bool, error) {
	if !validRevisionHash(s.epoch) {
		return false, errors.New("invalid generation pacing epoch")
	}
	key := fmt.Sprintf("enroute/v2/%d/%s/%064d/%064d", expected, s.epoch, 0, 0)
	mature, err := s.observation.Mature(ctx, key, minimumGenerationDuration)
	if err != nil || !mature {
		return false, err
	}
	return s.generationSweepState.AdvanceIfCurrent(ctx, id, expected)
}

func startGenerationScheduler(ctx context.Context, index *revisionStore, config MaintenanceGCConfig) (*generationScheduler, error) {
	if index == nil || config.Interval <= 0 || config.Limit < 1 || config.Limit > revisionBodyMetadataPageMaximum {
		return nil, errors.New("invalid generation collection configuration")
	}
	sweeper, err := newRuntimeGenerationSweeper(index, nil)
	if err != nil {
		return nil, err
	}
	runCtx, stop := context.WithCancel(ctx)
	scheduler := &generationScheduler{stop: stop, done: make(chan struct{})}
	go func() {
		defer close(scheduler.done)
		ticker := time.NewTicker(config.Interval)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				cursor := ""
				for {
					result, err := sweeper.Sweep(runCtx, cursor, config.Limit)
					if err != nil {
						if runCtx.Err() == nil {
							log.Printf("generation collection failed: %v", err)
						}
						break
					}
					cursor = result.NextCursor
					if cursor == "" || runCtx.Err() != nil {
						break
					}
				}
			}
		}
	}()
	return scheduler, nil
}

func newRuntimeGenerationSweeper(index *revisionStore, observation generationSweepObservation) (*generationSweeper, error) {
	if index == nil {
		return nil, errors.New("revision store is required")
	}
	source, ok := index.objects.(revisionBodyMetadataLister)
	if !ok {
		return nil, errors.New("object storage does not support generation listing")
	}
	protector, ok := index.objects.(generationBodyProtector)
	if !ok {
		return nil, errors.New("object storage does not support recovery protection")
	}
	state, err := newRhizaGenerationSweepState(index.index)
	if err != nil {
		return nil, err
	}
	state.protector = protector
	if observation == nil {
		observation = providerGenerationSweepObservation{open: protector.GenerationObservation}
	}
	recovery := func(ctx context.Context, key string) error {
		claimed, err := protector.ClaimGenerationBody(ctx, key)
		if err != nil {
			return err
		}
		if !claimed {
			return errGenerationRecoveryProtected
		}
		return nil
	}
	advanceObservation := providerGenerationSweepObservation{open: protector.GenerationAdvanceObservation}
	epoch, err := newGenerationPacingEpoch()
	if err != nil {
		return nil, err
	}
	return newGenerationSweeper(source, index.objects, pacedGenerationState{generationSweepState: state, observation: advanceObservation, epoch: epoch}, observation, recovery)
}

// newGenerationPacingEpoch prevents a restarted scheduler from accepting an
// already-mature counter marker after Rhiza state is restored to an older
// generation while the artifact prefix remains ahead.
func newGenerationPacingEpoch() (string, error) {
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", fmt.Errorf("generate generation pacing epoch: %w", err)
	}
	return revisionHash(nonce[:]), nil
}

func (s *generationScheduler) Stop(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.stop()
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
