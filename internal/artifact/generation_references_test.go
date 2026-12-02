package artifact

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
)

func TestCommittedGenerationReferenceKeepsHistoricalBody(t *testing.T) {
	ctx := context.Background()
	index, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	store, err := newRevisionStore(ctx, index, &revisionTestObjects{objects: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}

	record := lifecycleRevisionRecord("first")
	first, err := store.Append(ctx, record, []byte("first"))
	if err != nil {
		t.Fatal(err)
	}
	firstRecord, err := store.readRecord(ctx, record.Workspace, record.Product, record.Document, first)
	if err != nil {
		t.Fatal(err)
	}
	record.Parent = first
	record.Operation = "second"
	if _, err := store.Append(ctx, record, []byte("second")); err != nil {
		t.Fatal(err)
	}

	referenced, err := store.hasCommittedGenerationReference(ctx, firstRecord.BodyKey)
	if err != nil || !referenced {
		t.Fatalf("historical body reference = %t, %v", referenced, err)
	}
}

func TestCommittedGenerationReferenceDecodesJSONAndFailsClosed(t *testing.T) {
	ctx := context.Background()
	index, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	store, err := newRevisionStore(ctx, index, &revisionTestObjects{objects: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}

	key, err := newGeneratedRevisionBodyObjectKey(7, revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "d", Operation: "op", BodyHash: revisionHash([]byte("body"))})
	if err != nil {
		t.Fatal(err)
	}
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "d", Operation: "op", BodyHash: revisionHash([]byte("body")), BodyKey: key}
	// Whitespace and member order differ from the producer's canonical JSON.
	raw := []byte(`{ "body_key" : "` + key + `", "document":"d", "body_hash":"` + record.BodyHash + `", "product":"artifact:c", "workspace":"w", "operation":"op" }`)
	id := revisionHash(raw)
	if _, err := index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "generation-reference-json", SQL: `INSERT INTO operable_revision_history(workspace,product,document,revision,parent,operation,record) VALUES(?,?,?,?,?,?,?)`, Args: []any{"w", "artifact:c", "d", id, "", "op", string(raw)}}); err != nil {
		t.Fatal(err)
	}
	referenced, err := store.hasCommittedGenerationReference(ctx, key)
	if err != nil || !referenced {
		t.Fatalf("non-canonical JSON reference = %t, %v", referenced, err)
	}

	if _, err := index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "generation-reference-corrupt", SQL: `INSERT INTO operable_revision_history(workspace,product,document,revision,parent,operation,record) VALUES(?,?,?,?,?,?,?)`, Args: []any{"bad", "artifact:c", "d", revisionHash([]byte("bad")), "", "bad", "not-json"}}); err != nil {
		t.Fatal(err)
	}
	other, err := newGeneratedRevisionBodyObjectKey(7, revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "d", Operation: "other", BodyHash: revisionHash([]byte("other"))})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.hasCommittedGenerationReference(ctx, other); err == nil {
		t.Fatal("malformed history allowed deletion authority")
	}
}

func TestCommittedGenerationReferenceReadsPastOnePage(t *testing.T) {
	ctx := context.Background()
	index, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	store, err := newRevisionStore(ctx, index, &revisionTestObjects{objects: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < generationReferencePageSize; i++ {
		record := revision.RevisionRecord{Workspace: "a", Product: "artifact:c", Document: string(rune(0x1000 + i)), Operation: "filler", BodyHash: revisionHash([]byte("filler"))}
		raw, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "generation-reference-page-" + string(rune(0x2000+i)), SQL: `INSERT INTO operable_revision_history(workspace,product,document,revision,parent,operation,record) VALUES(?,?,?,?,?,?,?)`, Args: []any{record.Workspace, record.Product, record.Document, revisionHash(raw), "", record.Operation, string(raw)}}); err != nil {
			t.Fatal(err)
		}
	}
	key, err := newGeneratedRevisionBodyObjectKey(7, revision.RevisionRecord{Workspace: "z", Product: "artifact:c", Document: "d", Operation: "target", BodyHash: revisionHash([]byte("target"))})
	if err != nil {
		t.Fatal(err)
	}
	record := revision.RevisionRecord{Workspace: "z", Product: "artifact:c", Document: "d", Operation: "target", BodyHash: revisionStoredKeyHash(key), BodyKey: key}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "generation-reference-second-page", SQL: `INSERT INTO operable_revision_history(workspace,product,document,revision,parent,operation,record) VALUES(?,?,?,?,?,?,?)`, Args: []any{record.Workspace, record.Product, record.Document, revisionHash(raw), "", record.Operation, string(raw)}}); err != nil {
		t.Fatal(err)
	}
	referenced, err := store.hasCommittedGenerationReference(ctx, key)
	if err != nil || !referenced {
		t.Fatalf("second page reference = %t, %v", referenced, err)
	}
}

func TestCommittedGenerationReferencesFailsClosedForEveryRequestedKey(t *testing.T) {
	ctx := context.Background()
	index, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	store, err := newRevisionStore(ctx, index, &revisionTestObjects{objects: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}

	first, err := newGeneratedRevisionBodyObjectKey(7, revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "d", Operation: "first", BodyHash: revisionHash([]byte("first"))})
	if err != nil {
		t.Fatal(err)
	}
	second, err := newGeneratedRevisionBodyObjectKey(7, revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "d", Operation: "second", BodyHash: revisionHash([]byte("second"))})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "generation-references-corrupt", SQL: `INSERT INTO operable_revision_history(workspace,product,document,revision,parent,operation,record) VALUES(?,?,?,?,?,?,?)`, Args: []any{"bad", "artifact:c", "d", revisionHash([]byte("bad")), "", "bad", "not-json"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.committedGenerationReferences(ctx, []string{first, second}); err == nil {
		t.Fatal("corrupted history allowed batch deletion authority")
	}
}
