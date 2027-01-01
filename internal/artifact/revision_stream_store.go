package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/mrchypark/galpi/internal/revision"
)

// revisionObjectStreams is the production object-storage contract. Implementations
// must stream object bodies and preserve immutable PutIfAbsent semantics.
type revisionObjectStreams interface {
	PutReaderIfAbsent(context.Context, string, io.ReadSeeker, int64) error
	OpenReader(context.Context, string) (io.ReadCloser, error)
}

const revisionReadBodyLimit int64 = maxConfiguredBodyBytes

func (s *revisionStore) verifyRevisionObject(ctx context.Context, key, want string) (err error) {
	r, err := s.objects.OpenReader(ctx, key)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, r.Close()) }()
	h := sha256.New()
	n, err := io.CopyBuffer(h, io.LimitReader(&contextReader{ctx: ctx, r: r}, revisionReadBodyLimit+1), make([]byte, 32<<10))
	if err != nil {
		return err
	}
	if n > revisionReadBodyLimit || fmt.Sprintf("%x", h.Sum(nil)) != want {
		return errors.New("invalid revision object digest")
	}
	return nil
}

func (s *revisionStore) sameRevisionBody(ctx context.Context, record revision.RevisionRecord, body *stagedRevisionBody) (err error) {
	key, err := revisionBodyObjectKey(record)
	if err != nil {
		return err
	}
	r, err := s.objects.OpenReader(ctx, key)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, r.Close()) }()
	if _, err := body.Seek(0, io.SeekStart); err != nil {
		return err
	}
	h := sha256.New()
	left, right := make([]byte, 32<<10), make([]byte, 32<<10)
	var total int64
	mismatch := false
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, readErr := r.Read(left)
		if n > 0 {
			total += int64(n)
			if total > revisionReadBodyLimit {
				return errors.New("revision object exceeds read limit")
			}
			_, _ = h.Write(left[:n])
			read, err := io.ReadFull(body, right[:n])
			if err != nil || read != n || !bytes.Equal(left[:n], right[:n]) {
				mismatch = true
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return readErr
		}
		if n == 0 {
			return io.ErrNoProgress
		}
	}
	if extra, err := body.Read(right[:1]); err != io.EOF || extra != 0 || total != body.size {
		mismatch = true
	}
	if fmt.Sprintf("%x", h.Sum(nil)) != record.BodyHash {
		return errors.New("invalid revision object digest")
	}
	if mismatch {
		return errors.New("immutable revision object collision")
	}
	if _, err := body.Seek(0, io.SeekStart); err != nil {
		return err
	}
	return nil
}

func (s *revisionStore) openRevisionBody(ctx context.Context, record revision.RevisionRecord) (io.ReadCloser, int64, error) {
	body, err := s.stageRevisionObjectIn(ctx, record, "")
	if err != nil {
		return nil, 0, err
	}
	return body, body.size, nil
}

// openRevisionBodyIn stages and SHA-256 verifies the revision body directly
// into dir so disk caching avoids double-spooling across /tmp and cache dir.
func (s *revisionStore) openRevisionBodyIn(ctx context.Context, record revision.RevisionRecord, dir string) (*os.File, int64, error) {
	body, err := s.stageRevisionObjectIn(ctx, record, dir)
	if err != nil {
		return nil, 0, err
	}
	return body.file, body.size, nil
}

func (s *revisionStore) stageRevisionObjectIn(ctx context.Context, record revision.RevisionRecord, dir string) (*stagedRevisionBody, error) {
	key, err := revisionBodyObjectKey(record)
	if err != nil {
		return nil, err
	}
	r, err := s.objects.OpenReader(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("read revision object: %w", err)
	}
	body, stageErr := stageRevisionBodyIn(ctx, r, revisionReadBodyLimit, dir)
	closeErr := r.Close()
	if stageErr != nil {
		return nil, stageErr
	}
	if closeErr != nil {
		_ = body.Close()
		return nil, closeErr
	}
	if body.hash != record.BodyHash {
		_ = body.Close()
		return nil, errors.New("invalid revision object digest")
	}
	return body, nil
}

// A different node may win the same operation while this node uploads.
func (s *revisionStore) committedRevisionRetry(ctx context.Context, record revision.RevisionRecord, body *stagedRevisionBody) (string, error) {
	id, previous, err := s.operationRecord(ctx, record.Workspace, record.Product, record.Document, record.Operation)
	if err != nil {
		return "", err
	}
	if previous.Parent != record.Parent || previous.Action != record.Action || previous.Actor != record.Actor || previous.BodyHash != record.BodyHash {
		return "", errRevisionConflict
	}
	if err := s.sameRevisionBody(ctx, previous, body); err != nil {
		return "", fmt.Errorf("verify existing revision body: %w", err)
	}
	return id, nil
}
