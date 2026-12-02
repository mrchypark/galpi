package artifact

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
)

type bodyKeyFenceFault struct {
	revisionObjects
	failures int
	lostAck  bool
}

func (o *bodyKeyFenceFault) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	if key == "resolved/"+bodyKeyFenceKey {
		if o.failures > 0 {
			o.failures--
			return errors.New("injected body key fence write failure")
		}
		if o.lostAck {
			o.lostAck = false
			if err := o.revisionObjects.PutIfAbsent(ctx, key, data); err != nil {
				return err
			}
			return errors.New("injected body key fence lost acknowledgement")
		}
	}
	return o.revisionObjects.PutIfAbsent(ctx, key, data)
}

func TestBodyKeyFenceIsDeferredForLegacyData(t *testing.T) {
	ctx := context.Background()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	store := newRevisionTestStore(t, objects)
	keys, err := objects.List(ctx, "resolved")
	if err != nil || len(keys) != 0 {
		t.Fatalf("legacy startup wrote fences: keys=%v err=%v", keys, err)
	}
	if _, err := newRevisionStore(ctx, store.index, objects); err != nil {
		t.Fatalf("restart legacy data: %v", err)
	}
}

func TestBodyKeyFencePrecedesBodyWriteAndRecoversLostAck(t *testing.T) {
	ctx := context.Background()
	base := &revisionTestObjects{objects: map[string][]byte{}}
	fault := &bodyKeyFenceFault{revisionObjects: base, failures: 1}
	store := newRevisionTestStore(t, fault)
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "doc", Operation: "op", Action: "artifact.write", Actor: "alice"}
	if _, err := store.Append(ctx, record, []byte("body")); err == nil {
		t.Fatal("accepted append after body key fence failure")
	}
	base.mu.Lock()
	for key := range base.objects {
		if strings.HasPrefix(key, "body/") || strings.HasPrefix(key, "pending/") {
			base.mu.Unlock()
			t.Fatalf("write escaped failed fence: %q", key)
		}
	}
	base.mu.Unlock()

	fault.lostAck = true
	if _, err := store.Append(ctx, record, []byte("body")); err == nil {
		t.Fatal("accepted append after fence acknowledgement was lost")
	}
	restarted, err := newRevisionStore(ctx, store.index, base)
	if err != nil {
		t.Fatalf("restart after fence acknowledgement loss: %v", err)
	}
	if _, err := restarted.Append(ctx, record, []byte("body")); err != nil {
		t.Fatalf("append after persisted fence: %v", err)
	}
}

func TestBodyKeyFenceCorruptionFailsStartup(t *testing.T) {
	ctx := context.Background()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	index, err := openRhizaStore(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = index.Close() })
	if err := objects.PutIfAbsent(ctx, "resolved/"+bodyKeyFenceKey, []byte("corrupt")); err != nil {
		t.Fatal(err)
	}
	if _, err := newRevisionStore(ctx, index, objects); err == nil {
		t.Fatal("startup accepted corrupted body key fence")
	}
}

func TestRevisionBodyKeyValidation(t *testing.T) {
	hash := revisionHash([]byte("body"))
	key := "body/" + revisionHash([]byte("generation")) + "/" + hash
	if !validRevisionStoredKey(hash) || !validRevisionStoredKey(key) {
		t.Fatal("valid body key rejected")
	}
	for _, invalid := range []string{"body/" + hash, "body/" + hash + "/UPPER", "body//" + hash, "body/" + hash + "/" + hash + "/extra"} {
		if validRevisionStoredKey(invalid) {
			t.Fatalf("invalid body key accepted: %q", invalid)
		}
	}
	if _, err := revisionBodyObjectKey(revision.RevisionRecord{BodyHash: hash, BodyKey: "body/" + revisionHash([]byte("generation")) + "/" + revisionHash([]byte("other"))}); err == nil {
		t.Fatal("body key with another hash was accepted")
	}
}

func TestRevisionStoreReadsLegacyBodyKey(t *testing.T) {
	ctx := context.Background()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	store := newRevisionTestStore(t, objects)
	body := []byte("legacy body")
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "legacy", Operation: "legacy", Action: "artifact.write", Actor: "alice", BodyHash: revisionHash(body)}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	id := revisionHash(raw)
	if err := objects.PutIfAbsent(ctx, record.BodyHash, body); err != nil {
		t.Fatal(err)
	}
	_, err = store.index.db.Execute(ctx, revisionAppendRequest(record, raw, id))
	if err != nil {
		t.Fatalf("append legacy revision: %v", err)
	}
	_, got, err := store.Read(ctx, record.Workspace, record.Product, record.Document, id)
	if err != nil || string(got) != string(body) {
		t.Fatalf("read legacy revision: body=%q err=%v", got, err)
	}
}

func TestCrossNodeIdenticalRetryKeepsCommittedBodyKey(t *testing.T) {
	ctx := context.Background()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	first := newRevisionTestStore(t, objects)
	second, err := newRevisionStore(ctx, first.index, objects)
	if err != nil {
		t.Fatal(err)
	}
	firstStore := artifactStore{index: first}
	secondStore := artifactStore{index: second}
	body := []byte("same body")
	id, err := firstStore.append(ctx, "w", "c", "doc", "", "operation", "alice", body)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := secondStore.append(ctx, "w", "c", "doc", "", "operation", "alice", body)
	if err != nil || stored != id {
		t.Fatalf("cross-node retry: id=%q err=%v", stored, err)
	}
	record, got, err := secondStore.read(ctx, "w", "c", "doc", id)
	if err != nil || string(got) != string(body) || record.BodyKey == "" {
		t.Fatalf("read committed retry: record=%+v body=%q err=%v", record, got, err)
	}
}

func TestRecoveryRejectsBodyKeyHashMismatch(t *testing.T) {
	ctx := context.Background()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	index, err := openRhizaStore(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = index.Close() })
	body := []byte("body")
	record := revision.RevisionRecord{
		Workspace: "w", Product: "artifact:c", Document: "doc", Operation: "operation", Action: "artifact.write", Actor: "alice",
		BodyHash: revisionHash(body), BodyKey: "body/" + revisionHash([]byte("generation")) + "/" + revisionHash([]byte("other")),
	}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	id := revisionHash(raw)
	pending := pendingRevision{NodeID: index.nodeID, Record: record, Revision: id}
	pending.Request = revisionAppendRequest(record, raw, id)
	pendingData, err := json.Marshal(pending)
	if err != nil {
		t.Fatal(err)
	}
	if err := objects.PutIfAbsent(ctx, "pending/"+revisionHash([]byte(pending.Request.RequestID)), pendingData); err != nil {
		t.Fatal(err)
	}
	if _, err := newRevisionStore(ctx, index, objects); err == nil {
		t.Fatal("recovery accepted mismatched body key")
	}

	_, err = index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: rhizaRequestID("revision-test", id[:16]), SQL: revisionAppendSQL,
		Args: []any{record.Workspace, record.Product, record.Document, id, record.Parent, record.Operation, string(raw), record.Parent, record.Workspace, record.Product, record.Document}})
	if err != nil {
		t.Fatal(err)
	}
}
