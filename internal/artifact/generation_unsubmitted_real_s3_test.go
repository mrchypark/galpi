package artifact

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
)

type unsubmittedRealS3Objects struct {
	*s3RevisionObjects
	failPending  bool
	loseProtect  bool
	loseRetire   bool
	failResolved bool
	bodyKey      string
}

func (o *unsubmittedRealS3Objects) RetireUnreferencedBody(ctx context.Context, key string) error {
	if err := o.s3RevisionObjects.RetireUnreferencedBody(ctx, key); err != nil {
		return err
	}
	if o.loseRetire {
		o.loseRetire = false
		return errors.New("injected retirement acknowledgement loss")
	}
	return nil
}

func (o *unsubmittedRealS3Objects) ProtectGenerationBody(ctx context.Context, key string) error {
	if err := o.s3RevisionObjects.ProtectGenerationBody(ctx, key); err != nil {
		return err
	}
	if o.loseProtect {
		o.loseProtect = false
		return errors.New("injected protection acknowledgement loss")
	}
	return nil
}

func (o *unsubmittedRealS3Objects) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	if strings.HasPrefix(key, "enroute/v2/") {
		o.bodyKey = key
	}
	if o.failPending && strings.HasPrefix(key, "pending/") {
		o.failPending = false
		return errors.New("injected pending journal failure")
	}
	if o.failResolved && strings.HasPrefix(key, "resolved/") && key != "resolved/"+bodyKeyFenceKey && key != "resolved/"+journalFenceKey {
		o.failResolved = false
		return errors.New("injected resolved journal failure")
	}
	return o.s3RevisionObjects.PutIfAbsent(ctx, key, data)
}

type unsubmittedRealS3MatureObservation struct{}

func (unsubmittedRealS3MatureObservation) Mature(context.Context, string, time.Duration) (bool, error) {
	return true, nil
}

type delayedProtectionRealS3 struct {
	*s3RevisionObjects
	started chan string
	release chan struct{}
	delayed bool
}

type protectedDelayedRealS3 struct {
	*s3RevisionObjects
	started chan string
	release chan struct{}
	delayed bool
}

func (o *protectedDelayedRealS3) ProtectGenerationBody(ctx context.Context, key string) error {
	if err := o.s3RevisionObjects.ProtectGenerationBody(ctx, key); err != nil {
		return err
	}
	if !o.delayed {
		o.delayed = true
		o.started <- key
		select {
		case <-o.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func TestGenerationExpiredProtectedRealS3RetriesAndCollects(t *testing.T) {
	endpoint, access, secret, ok := realS3TestSettings(t)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	bucket := realS3Bucket(t, ctx, endpoint, access, secret)
	cfg := realS3RecoveryConfig(t, filepath.Join(t.TempDir(), "rhiza"), bucket, "generation-expired-"+realS3Suffix(t), endpoint, access, secret)
	revisions, _, closeRuntime := artifactRecoveryRuntime(t, ctx, cfg)
	defer closeRuntime()
	base := revisions.objects.(*s3RevisionObjects)
	objects := &protectedDelayedRealS3{s3RevisionObjects: base, started: make(chan string, 1), release: make(chan struct{})}
	defer func() {
		select {
		case <-objects.release:
		default:
			close(objects.release)
		}
	}()
	revisions.objects = objects
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "expired", Operation: "expired", Action: "artifact.write", Actor: "tester"}
	type outcome struct {
		id  string
		err error
	}
	finished := make(chan outcome, 1)
	go func() { id, err := revisions.Append(ctx, record, []byte("expired body")); finished <- outcome{id, err} }()
	var oldKey string
	select {
	case oldKey = <-objects.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for i := 0; i < 3; i++ {
		if _, err := revisions.uploadGeneration.Advance(ctx, "expired-protected-"+string(rune('a'+i))); err != nil {
			t.Fatal(err)
		}
	}
	sweeper, err := newRuntimeGenerationSweeper(revisions, unsubmittedRealS3MatureObservation{})
	if err != nil {
		t.Fatal(err)
	}
	if result, err := sweeper.Sweep(ctx, "", 100); err != nil || result.Deleted != 0 {
		t.Fatalf("protected sweep=%+v err=%v", result, err)
	}
	close(objects.release)
	var done outcome
	select {
	case done = <-finished:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if done.err != nil || done.id == "" {
		t.Fatalf("expired append retry: %+v", done)
	}
	_, stored, body, err := revisions.Operation(ctx, record.Workspace, record.Product, record.Document, record.Operation)
	if err != nil || stored.BodyKey == oldKey || string(body) != "expired body" {
		t.Fatalf("retried key=%q body=%q err=%v", stored.BodyKey, body, err)
	}
	if result, err := sweeper.Sweep(ctx, "", 100); err != nil || result.Deleted != 1 {
		t.Fatalf("expired orphan sweep=%+v err=%v", result, err)
	}
	if _, err := base.Get(ctx, oldKey); !errors.Is(err, errRevisionObjectNotFound) {
		t.Fatalf("expired body remains: %v", err)
	}
}

func (o *delayedProtectionRealS3) ProtectGenerationBody(ctx context.Context, key string) error {
	if !o.delayed {
		o.delayed = true
		o.started <- key
		select {
		case <-o.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return o.s3RevisionObjects.ProtectGenerationBody(ctx, key)
}

func TestGenerationUnsubmittedRealS3DelayedWriterRetries(t *testing.T) {
	endpoint, access, secret, ok := realS3TestSettings(t)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	bucket := realS3Bucket(t, ctx, endpoint, access, secret)
	cfg := realS3RecoveryConfig(t, filepath.Join(t.TempDir(), "rhiza"), bucket, "generation-delayed-"+realS3Suffix(t), endpoint, access, secret)
	revisions, _, closeRuntime := artifactRecoveryRuntime(t, ctx, cfg)
	defer closeRuntime()
	base := revisions.objects.(*s3RevisionObjects)
	objects := &delayedProtectionRealS3{s3RevisionObjects: base, started: make(chan string, 1), release: make(chan struct{})}
	defer func() {
		select {
		case <-objects.release:
		default:
			close(objects.release)
		}
	}()
	revisions.objects = objects
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "delayed", Operation: "delayed", Action: "artifact.write", Actor: "tester"}
	type outcome struct {
		id  string
		err error
	}
	finished := make(chan outcome, 1)
	go func() { id, err := revisions.Append(ctx, record, []byte("delayed body")); finished <- outcome{id, err} }()
	var oldKey string
	select {
	case oldKey = <-objects.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for i := 0; i < 3; i++ {
		if _, err := revisions.uploadGeneration.Advance(ctx, "delayed-write-advance-"+string(rune('a'+i))); err != nil {
			t.Fatal(err)
		}
	}
	sweeper, err := newRuntimeGenerationSweeper(revisions, unsubmittedRealS3MatureObservation{})
	if err != nil {
		t.Fatal(err)
	}
	result, err := sweeper.Sweep(ctx, "", 100)
	if err != nil || result.Deleted != 1 {
		t.Fatalf("sweep delayed upload=%+v err=%v", result, err)
	}
	close(objects.release)
	var done outcome
	select {
	case done = <-finished:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if done.err != nil || done.id == "" {
		t.Fatalf("delayed append retry: %+v", done)
	}
	_, stored, body, err := revisions.Operation(ctx, record.Workspace, record.Product, record.Document, record.Operation)
	if err != nil || stored.BodyKey == oldKey || string(body) != "delayed body" {
		t.Fatalf("retried key=%q body=%q err=%v", stored.BodyKey, body, err)
	}
	if _, err := base.Get(ctx, oldKey); !errors.Is(err, errRevisionObjectNotFound) {
		t.Fatalf("old body remains: %v", err)
	}
}

// TestGenerationUnsubmittedRealS3RetiresAndCollects verifies that a body from
// an append which never submitted its Rhiza mutation cannot stay protected.
func TestGenerationUnsubmittedRealS3RetiresAndCollects(t *testing.T) {
	for _, mode := range []string{"pending", "protection-ack"} {
		t.Run(mode, func(t *testing.T) { testGenerationUnsubmittedRealS3(t, mode) })
	}
}

func testGenerationUnsubmittedRealS3(t *testing.T, mode string) {
	endpoint, access, secret, ok := realS3TestSettings(t)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	bucket := realS3Bucket(t, ctx, endpoint, access, secret)
	root := t.TempDir()
	cfg := realS3RecoveryConfig(t, filepath.Join(root, "live"), bucket, "generation-unsubmitted-"+realS3Suffix(t), endpoint, access, secret)
	revisions, _, closeRuntime := artifactRecoveryRuntime(t, ctx, cfg)
	closed := false
	t.Cleanup(func() {
		if !closed {
			closeRuntime()
		}
	})

	base, ok := revisions.objects.(*s3RevisionObjects)
	if !ok {
		t.Fatal("test did not use the production S3 adapter")
	}
	objects := &unsubmittedRealS3Objects{s3RevisionObjects: base, failPending: mode == "pending", loseProtect: mode == "protection-ack"}
	revisions.objects = objects
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "unsubmitted", Operation: "unsubmitted", Action: "artifact.write", Actor: "tester"}
	oldBody := []byte("unsubmitted protected body")
	if _, err := revisions.Append(ctx, record, oldBody); err == nil {
		t.Fatal("accepted append after pending journal failure")
	}
	if !strings.HasPrefix(objects.bodyKey, "enroute/v2/") {
		t.Fatalf("captured body key = %q", objects.bodyKey)
	}
	oldKey := objects.bodyKey
	protected, err := base.GenerationBodyProtected(ctx, oldKey)
	if err != nil || protected != (mode == "protection-ack") {
		t.Fatalf("body protection before recovery=%t err=%v", protected, err)
	}

	if err := revisions.Ready(ctx); err != nil {
		t.Fatalf("recover unsubmitted append: %v", err)
	}
	protected, err = base.GenerationBodyProtected(ctx, oldKey)
	if err != nil || protected {
		t.Fatalf("body protection after retirement=%t err=%v", protected, err)
	}
	marker, err := generationProtectionStore(base, "protected", oldKey)
	if err != nil {
		t.Fatal(err)
	}
	value, err := marker.Load(ctx)
	if err != nil || string(value.Body) != "collect:"+oldKey {
		t.Fatalf("retired marker=%q err=%v", value.Body, err)
	}

	for i := 0; i < 3; i++ {
		if _, err := revisions.uploadGeneration.Advance(ctx, "generation-unsubmitted-advance-"+string(rune('a'+i))); err != nil {
			t.Fatal(err)
		}
	}
	sweeper, err := newRuntimeGenerationSweeper(revisions, unsubmittedRealS3MatureObservation{})
	if err != nil {
		t.Fatal(err)
	}
	result, err := sweeper.Sweep(ctx, "", 100)
	if err != nil || result.Deleted != 1 {
		t.Fatalf("sweep=%+v err=%v", result, err)
	}
	if _, err := base.Get(ctx, oldKey); !errors.Is(err, errRevisionObjectNotFound) {
		t.Fatalf("unsubmitted body remains: %v", err)
	}

	newID, err := revisions.Append(ctx, record, []byte("retried committed body"))
	if err != nil {
		t.Fatalf("retry same operation: %v", err)
	}
	_, retried, _, err := revisions.Operation(ctx, record.Workspace, record.Product, record.Document, record.Operation)
	if err != nil {
		t.Fatal(err)
	}
	if retried.BodyKey == oldKey || !strings.HasPrefix(retried.BodyKey, "enroute/v2/") {
		t.Fatalf("retried body key = %q, old = %q", retried.BodyKey, oldKey)
	}

	closeRuntime()
	closed = true
	restoreCfg := cfg
	restoreCfg.DataDir = filepath.Join(root, "restored")
	restored, _, closeRestored := artifactRecoveryRuntime(t, ctx, restoreCfg)
	defer closeRestored()
	_, body, err := (artifactStore{index: restored}).read(ctx, record.Workspace, "c", record.Document, newID)
	if err != nil || string(body) != "retried committed body" {
		t.Fatalf("restored retry body=%q err=%v", body, err)
	}
}

func TestGenerationConflictRealS3RetiresAndRestores(t *testing.T) {
	for _, mode := range []string{"normal", "lost-retire-ack", "restart-before-resolution", "older-archive-unresolved", "older-archive-lost-ack"} {
		t.Run(mode, func(t *testing.T) { testGenerationConflictRealS3(t, mode) })
	}
}

func testGenerationConflictRealS3(t *testing.T, mode string) {
	endpoint, access, secret, ok := realS3TestSettings(t)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	bucket := realS3Bucket(t, ctx, endpoint, access, secret)
	root := t.TempDir()
	cfg := realS3RecoveryConfig(t, filepath.Join(root, "live"), bucket, "generation-conflict-"+realS3Suffix(t), endpoint, access, secret)
	revisions, _, closeRuntime := artifactRecoveryRuntime(t, ctx, cfg)
	base := revisions.objects.(*s3RevisionObjects)
	objects := &unsubmittedRealS3Objects{s3RevisionObjects: base}
	revisions.objects = objects
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "conflict", Operation: "first", Action: "artifact.write", Actor: "tester"}
	id, err := revisions.Append(ctx, record, []byte("committed"))
	if err != nil {
		closeRuntime()
		t.Fatal(err)
	}
	committedKey := objects.bodyKey
	oldArchive := cfg.ObjStorePrefix + "-older"
	if strings.HasPrefix(mode, "older-archive-") {
		closeRuntime()
		if _, err := copyGenerationSweeperArchivePrefix(ctx, base.client, bucket, cfg.ObjStorePrefix, oldArchive); err != nil {
			t.Fatalf("copy older archive: %v", err)
		}
		revisions, _, closeRuntime = artifactRecoveryRuntime(t, ctx, cfg)
		base = revisions.objects.(*s3RevisionObjects)
		objects = &unsubmittedRealS3Objects{s3RevisionObjects: base}
		revisions.objects = objects
	}
	record.Operation, record.Parent = "conflict", "stale-parent"
	objects.loseRetire = mode == "lost-retire-ack" || mode == "older-archive-lost-ack"
	objects.failResolved = mode == "restart-before-resolution" || mode == "older-archive-unresolved"
	if _, err := revisions.Append(ctx, record, []byte("conflict")); err == nil || (mode == "normal" && !errors.Is(err, errRevisionConflict)) {
		closeRuntime()
		t.Fatalf("conflict error=%v", err)
	}
	orphan := objects.bodyKey
	if mode == "restart-before-resolution" || strings.HasPrefix(mode, "older-archive-") {
		closeRuntime()
		cfg.DataDir = filepath.Join(root, "mid-restore")
		if strings.HasPrefix(mode, "older-archive-") {
			cfg.ObjStorePrefix = oldArchive
		}
		revisions, _, closeRuntime = artifactRecoveryRuntime(t, ctx, cfg)
		base = revisions.objects.(*s3RevisionObjects)
	} else if err := revisions.Ready(ctx); err != nil {
		closeRuntime()
		t.Fatalf("resolve conflict: %v", err)
	}
	if orphan == committedKey {
		closeRuntime()
		t.Fatal("conflict reused committed key")
	}
	if protected, err := base.GenerationBodyProtected(ctx, orphan); err != nil || protected {
		closeRuntime()
		t.Fatalf("conflict protected=%v err=%v", protected, err)
	}
	for i := 0; i < 3; i++ {
		if _, err := revisions.uploadGeneration.Advance(ctx, "conflict-advance-"+string(rune('a'+i))); err != nil {
			closeRuntime()
			t.Fatal(err)
		}
	}
	sweeper, err := newRuntimeGenerationSweeper(revisions, unsubmittedRealS3MatureObservation{})
	if err != nil {
		closeRuntime()
		t.Fatal(err)
	}
	if result, err := sweeper.Sweep(ctx, "", 100); err != nil || result.Deleted != 1 {
		closeRuntime()
		t.Fatalf("conflict sweep=%+v err=%v", result, err)
	}
	if _, err := base.Get(ctx, orphan); !errors.Is(err, errRevisionObjectNotFound) {
		closeRuntime()
		t.Fatalf("conflict body remains: %v", err)
	}
	closeRuntime()
	cfg.DataDir = filepath.Join(root, "restored")
	restored, _, closeRestored := artifactRecoveryRuntime(t, ctx, cfg)
	defer closeRestored()
	_, body, err := (artifactStore{index: restored}).read(ctx, "w", "c", "conflict", id)
	if err != nil || string(body) != "committed" {
		t.Fatalf("restored body=%q err=%v", body, err)
	}
}

func TestGenerationUncertainExecuteRealS3PreservesBody(t *testing.T) {
	for _, committed := range []bool{false, true} {
		name := "not-committed"
		if committed {
			name = "lost-success-ack"
		}
		t.Run(name, func(t *testing.T) {
			endpoint, access, secret, ok := realS3TestSettings(t)
			if !ok {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			bucket := realS3Bucket(t, ctx, endpoint, access, secret)
			root := t.TempDir()
			cfg := realS3RecoveryConfig(t, filepath.Join(root, "live"), bucket, "generation-uncertain-"+realS3Suffix(t), endpoint, access, secret)
			revisions, _, closeRuntime := artifactRecoveryRuntime(t, ctx, cfg)
			base := revisions.objects.(*s3RevisionObjects)
			objects := &unsubmittedRealS3Objects{s3RevisionObjects: base}
			revisions.objects = objects
			original := revisions.execute
			revisions.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
				if committed {
					if _, err := original(ctx, request); err != nil {
						return rhiza.ExecuteResponse{}, err
					}
				}
				return rhiza.ExecuteResponse{}, errors.New("injected unknown execution outcome")
			}
			record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "unknown", Operation: "unknown", Action: "artifact.write", Actor: "tester"}
			if _, err := revisions.Append(ctx, record, []byte("body")); err == nil {
				closeRuntime()
				t.Fatal("accepted unknown outcome")
			}
			oldKey := objects.bodyKey
			if err := revisions.Ready(ctx); err != nil {
				closeRuntime()
				t.Fatal(err)
			}
			if protected, err := base.GenerationBodyProtected(ctx, oldKey); err != nil || !protected {
				closeRuntime()
				t.Fatalf("uncertain protection=%v err=%v", protected, err)
			}
			for i := 0; i < 3; i++ {
				if _, err := revisions.uploadGeneration.Advance(ctx, "uncertain-advance-"+string(rune('a'+i))); err != nil {
					closeRuntime()
					t.Fatal(err)
				}
			}
			sweeper, err := newRuntimeGenerationSweeper(revisions, unsubmittedRealS3MatureObservation{})
			if err != nil {
				closeRuntime()
				t.Fatal(err)
			}
			if result, err := sweeper.Sweep(ctx, "", 100); err != nil || result.Deleted != 0 {
				closeRuntime()
				t.Fatalf("uncertain sweep=%+v err=%v", result, err)
			}
			if body, err := base.Get(ctx, oldKey); err != nil || string(body) != "body" {
				closeRuntime()
				t.Fatalf("uncertain body=%q err=%v", body, err)
			}
			closeRuntime()
			cfg.DataDir = filepath.Join(root, "restored")
			restored, _, closeRestored := artifactRecoveryRuntime(t, ctx, cfg)
			defer closeRestored()
			if body, err := restored.objects.Get(ctx, oldKey); err != nil || string(body) != "body" {
				t.Fatalf("restored uncertain body=%q err=%v", body, err)
			}
		})
	}
}

var _ revisionObjects = (*unsubmittedRealS3Objects)(nil)
var _ generationBodyProtector = (*unsubmittedRealS3Objects)(nil)
