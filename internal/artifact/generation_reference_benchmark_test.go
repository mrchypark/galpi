package artifact

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
)

func BenchmarkGenerationReferenceAudit(b *testing.B) {
	ctx := context.Background()
	index, err := openRhizaStore(ctx, filepath.Join(b.TempDir(), "rhiza"))
	if err != nil {
		b.Fatal(err)
	}
	defer index.Close()
	store, err := newRevisionStore(ctx, index, &revisionTestObjects{objects: map[string][]byte{}})
	if err != nil {
		b.Fatal(err)
	}
	for offset := 0; offset < 1024; offset += 64 {
		statements := make([]rhiza.SQLStatement, 0, 64)
		for i := offset; i < offset+64; i++ {
			record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: fmt.Sprintf("doc-%04d", i), Operation: "write", BodyHash: revisionHash([]byte("body"))}
			raw, _ := json.Marshal(record)
			statements = append(statements, rhiza.SQLStatement{SQL: `INSERT INTO operable_revision_history(workspace,product,document,revision,parent,operation,record) VALUES(?,?,?,?,?,?,?)`, Args: []any{record.Workspace, record.Product, record.Document, revisionHash(raw), "", record.Operation, string(raw)}})
		}
		result, err := index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: fmt.Sprintf("benchmark-history-%d", offset), Statements: statements})
		if err != nil || result.Status != rhiza.MutationCommitted {
			b.Fatalf("seed: %s %v", result.Status, err)
		}
	}
	key, err := newGeneratedRevisionBodyObjectKey(0, revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "orphan", Operation: "orphan", BodyHash: revisionHash([]byte("orphan"))})
	if err != nil {
		b.Fatal(err)
	}
	for _, auditEveryLookup := range []bool{true, false} {
		name := "stable-epoch"
		if auditEveryLookup {
			name = "full-audit"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if auditEveryLookup {
					index.referenceAuditValid = false
				}
				references, err := store.committedGenerationReferences(ctx, []string{key})
				if err != nil || references[key] {
					b.Fatalf("orphan reference=%v err=%v", references, err)
				}
			}
		})
	}
}
