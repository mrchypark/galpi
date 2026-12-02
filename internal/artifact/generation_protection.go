package artifact

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// A protection record outlives every Rhiza recovery point. The live owner may
// retire it only after proving no reference committed and fencing the attempt.
type generationBodyProtector interface {
	ProtectGenerationBody(context.Context, string) error
	RetireUnreferencedBody(context.Context, string) error
	GenerationBodyProtected(context.Context, string) (bool, error)
	GenerationBodyCollected(context.Context, string) (bool, error)
	ClaimGenerationBody(context.Context, string) (bool, error)
	GenerationObservation(string) (*sweepObservationStore, error)
	GenerationAdvanceObservation(string) (*sweepObservationStore, error)
}

// retireUnreferencedBody is valid only for the original writer after it proves
// that this unique key was never referenced and cannot be submitted again.
func retireUnreferencedBody(ctx context.Context, o revisionObjects, key string) error {
	store, err := generationProtectionStore(o, "protected", key)
	if err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		value, err := store.Load(ctx)
		if errors.Is(err, errSweepObservationNotFound) {
			_, err = store.CompareAndSwap(ctx, "", []byte("collect:"+key))
			if errors.Is(err, errSweepObservationConflict) {
				continue
			}
			return err
		}
		if err != nil {
			return err
		}
		switch string(value.Body) {
		case "collect:" + key:
			return nil
		case "protected:" + key:
			_, err = store.CompareAndSwap(ctx, value.Token, []byte("collect:"+key))
			if errors.Is(err, errSweepObservationConflict) {
				continue
			}
			return err
		default:
			return errors.New("invalid generation arbitration record")
		}
	}
}

var errGenerationBodyCollected = errors.New("generation body has been claimed for collection")

func generationMarkerName(prefix, kind, key string) (string, error) {
	if _, ok := revisionBodyGeneration(key); !ok || !strings.HasPrefix(key, "enroute/v2/") {
		return "", errors.New("invalid protected generation body key")
	}
	return strings.TrimSuffix(prefix, "/") + "/gc/" + kind + "/" + revisionHash([]byte(key)), nil
}

func generationProtectionStore(o revisionObjects, kind, key string) (*sweepObservationStore, error) {
	var prefix string
	switch s := o.(type) {
	case *s3RevisionObjects:
		prefix = s.prefix
		name, err := generationMarkerName(prefix, kind, key)
		if err != nil {
			return nil, err
		}
		return newS3SweepObservationStore(s.client, s.bucket, name)
	case *gcsRevisionObjects:
		prefix = s.prefix
		name, err := generationMarkerName(prefix, kind, key)
		if err != nil {
			return nil, err
		}
		return newGCSSweepObservationStore(s.client, s.bucket, name)
	case *azureRevisionObjects:
		prefix = s.prefix
		name, err := generationMarkerName(prefix, kind, key)
		if err != nil {
			return nil, err
		}
		return newAzureSweepObservationStore(s.client, s.bucket, name)
	default:
		return nil, errors.New("generation protection unsupported")
	}
}

func protectGenerationBody(ctx context.Context, o revisionObjects, key string) error {
	store, err := generationProtectionStore(o, "protected", key)
	if err != nil {
		return err
	}
	_, err = store.CompareAndSwap(ctx, "", []byte("protected:"+key))
	if err == nil {
		return nil
	}
	if !errors.Is(err, errSweepObservationConflict) {
		return err
	}
	protected, err := generationBodyProtected(ctx, o, key)
	if err != nil {
		return err
	}
	if !protected {
		return errGenerationBodyCollected
	}
	return nil
}

func generationBodyState(ctx context.Context, o revisionObjects, key string) (string, error) {
	store, err := generationProtectionStore(o, "protected", key)
	if err != nil {
		return "", err
	}
	value, err := store.Load(ctx)
	if errors.Is(err, errSweepObservationNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	switch string(value.Body) {
	case "protected:" + key:
		return "protected", nil
	case "collect:" + key:
		return "collect", nil
	default:
		return "", fmt.Errorf("invalid generation arbitration record")
	}
}

func generationBodyProtected(ctx context.Context, o revisionObjects, key string) (bool, error) {
	state, err := generationBodyState(ctx, o, key)
	return state == "protected", err
}

func generationBodyCollected(ctx context.Context, o revisionObjects, key string) (bool, error) {
	state, err := generationBodyState(ctx, o, key)
	return state == "collect", err
}

// Claim and Protect compete for the same object. A successful
// deletion claim prevents a delayed writer from publishing this key even if
// Rhiza's generation is later restored to an earlier value.
func claimGenerationBody(ctx context.Context, o revisionObjects, key string) (bool, error) {
	store, err := generationProtectionStore(o, "protected", key)
	if err != nil {
		return false, err
	}
	_, err = store.CompareAndSwap(ctx, "", []byte("collect:"+key))
	if err == nil {
		return true, nil
	}
	if !errors.Is(err, errSweepObservationConflict) {
		return false, err
	}
	value, err := store.Load(ctx)
	if err != nil {
		return false, err
	}
	switch string(value.Body) {
	case "protected:" + key:
		return false, nil
	case "collect:" + key:
		return true, nil
	default:
		return false, errors.New("invalid generation arbitration record")
	}
}

func (s *s3RevisionObjects) ProtectGenerationBody(ctx context.Context, key string) error {
	return protectGenerationBody(ctx, s, key)
}
func (s *s3RevisionObjects) RetireUnreferencedBody(ctx context.Context, key string) error {
	return retireUnreferencedBody(ctx, s, key)
}
func (s *s3RevisionObjects) GenerationBodyProtected(ctx context.Context, key string) (bool, error) {
	return generationBodyProtected(ctx, s, key)
}
func (s *s3RevisionObjects) GenerationBodyCollected(ctx context.Context, key string) (bool, error) {
	return generationBodyCollected(ctx, s, key)
}
func (s *s3RevisionObjects) ClaimGenerationBody(ctx context.Context, key string) (bool, error) {
	return claimGenerationBody(ctx, s, key)
}
func (s *s3RevisionObjects) GenerationObservation(key string) (*sweepObservationStore, error) {
	return generationProtectionStore(s, "observed", key)
}
func (s *s3RevisionObjects) GenerationAdvanceObservation(key string) (*sweepObservationStore, error) {
	return generationProtectionStore(s, "advance", key)
}
func (s *gcsRevisionObjects) ProtectGenerationBody(ctx context.Context, key string) error {
	return protectGenerationBody(ctx, s, key)
}
func (s *gcsRevisionObjects) RetireUnreferencedBody(ctx context.Context, key string) error {
	return retireUnreferencedBody(ctx, s, key)
}
func (s *gcsRevisionObjects) GenerationBodyProtected(ctx context.Context, key string) (bool, error) {
	return generationBodyProtected(ctx, s, key)
}
func (s *gcsRevisionObjects) GenerationBodyCollected(ctx context.Context, key string) (bool, error) {
	return generationBodyCollected(ctx, s, key)
}
func (s *gcsRevisionObjects) ClaimGenerationBody(ctx context.Context, key string) (bool, error) {
	return claimGenerationBody(ctx, s, key)
}
func (s *gcsRevisionObjects) GenerationObservation(key string) (*sweepObservationStore, error) {
	return generationProtectionStore(s, "observed", key)
}
func (s *gcsRevisionObjects) GenerationAdvanceObservation(key string) (*sweepObservationStore, error) {
	return generationProtectionStore(s, "advance", key)
}
func (s *azureRevisionObjects) ProtectGenerationBody(ctx context.Context, key string) error {
	return protectGenerationBody(ctx, s, key)
}
func (s *azureRevisionObjects) RetireUnreferencedBody(ctx context.Context, key string) error {
	return retireUnreferencedBody(ctx, s, key)
}
func (s *azureRevisionObjects) GenerationBodyProtected(ctx context.Context, key string) (bool, error) {
	return generationBodyProtected(ctx, s, key)
}
func (s *azureRevisionObjects) GenerationBodyCollected(ctx context.Context, key string) (bool, error) {
	return generationBodyCollected(ctx, s, key)
}
func (s *azureRevisionObjects) ClaimGenerationBody(ctx context.Context, key string) (bool, error) {
	return claimGenerationBody(ctx, s, key)
}
func (s *azureRevisionObjects) GenerationObservation(key string) (*sweepObservationStore, error) {
	return generationProtectionStore(s, "observed", key)
}
func (s *azureRevisionObjects) GenerationAdvanceObservation(key string) (*sweepObservationStore, error) {
	return generationProtectionStore(s, "advance", key)
}
