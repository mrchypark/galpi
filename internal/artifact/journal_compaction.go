package artifact

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/mrchypark/rhiza"
)

var journalFenceKey = revisionHash([]byte("galpi-journal-receipt-format-v1-downgrade-fence"))
var journalFenceData = []byte("galpi-journal-receipt-format-v1")
var bodyKeyFenceKey = revisionHash([]byte("galpi-revision-body-key-format-v1-downgrade-fence"))
var bodyKeyFenceData = []byte("galpi-revision-body-key-format-v1")
var releaseLedgerFenceKey = revisionHash([]byte("galpi-release-ledger-format-v1-downgrade-fence"))
var releaseLedgerFenceData = []byte("galpi-release-ledger-format-v1")

func isDowngradeFence(key string, data []byte) bool {
	return (key == journalFenceKey && bytes.Equal(data, journalFenceData)) ||
		(key == bodyKeyFenceKey && bytes.Equal(data, bodyKeyFenceData)) ||
		(key == releaseLedgerFenceKey && bytes.Equal(data, releaseLedgerFenceData))
}

// ensureBodyKeyFence writes a record that v0.1.1 does not recognize.
// It must finish before a generated body key can commit.
func ensureBodyKeyFence(ctx context.Context, index *rhizaStore, objects revisionObjects) error {
	index.journalFenceMu.Lock()
	defer index.journalFenceMu.Unlock()
	if index.bodyKeyFenceReady {
		return nil
	}
	if err := objects.PutIfAbsent(ctx, "resolved/"+bodyKeyFenceKey, bodyKeyFenceData); err != nil {
		return fmt.Errorf("write body key format fence: %w", err)
	}
	data, err := objects.Get(ctx, "resolved/"+bodyKeyFenceKey)
	if err != nil || !bytes.Equal(data, bodyKeyFenceData) {
		return errors.New("invalid body key format fence")
	}
	index.bodyKeyFenceReady = true
	return nil
}

// Old binaries require pending and resolved journal objects to remain paired.
// Refuse their startup after compacting so they cannot ignore receipt history.
func ensureJournalFence(ctx context.Context, index *rhizaStore, objects revisionObjects) error {
	index.journalFenceMu.Lock()
	defer index.journalFenceMu.Unlock()
	if index.journalFenceReady {
		return nil
	}
	if err := objects.PutIfAbsent(ctx, "resolved/"+journalFenceKey, journalFenceData); err != nil {
		return fmt.Errorf("write journal format fence: %w", err)
	}
	index.journalFenceReady = true
	return nil
}

// The compact receipt preserves request identity after remote journal objects
// are removed. Its Rhiza mutation uses the configured archive durability.
func ensureJournalReceipts(ctx context.Context, index *rhizaStore) error {
	if ok, err := index.hasSchemaObjects(ctx, "galpi_journal_receipt"); err == nil && ok {
		return nil
	}
	result, err := index.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: rhizaRequestID("journal-receipt-schema", "v1"),
		SQL:       `CREATE TABLE IF NOT EXISTS galpi_journal_receipt (id TEXT PRIMARY KEY, digest TEXT NOT NULL)`,
	})
	if err != nil {
		return fmt.Errorf("create journal receipt schema: %w", err)
	}
	if result.Status != rhiza.MutationCommitted {
		return fmt.Errorf("create journal receipt schema: status %q", result.Status)
	}
	return nil
}

func journalReceipt(ctx context.Context, index *rhizaStore, kind, key string) (string, bool, error) {
	rows, err := index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT digest FROM galpi_journal_receipt WHERE id=?`, Args: []any{kind + ":" + key}, Consistency: index.readConsistency()})
	if err != nil {
		return "", false, fmt.Errorf("read journal receipt: %w", err)
	}
	if len(rows.Rows) == 0 {
		return "", false, nil
	}
	if len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 {
		return "", false, errors.New("invalid journal receipt")
	}
	digest, ok := rows.Rows[0][0].(string)
	if !ok || len(digest) != 64 {
		return "", false, errors.New("invalid journal receipt digest")
	}
	return digest, true, nil
}

func recordJournalReceipt(ctx context.Context, index *rhizaStore, kind, key string, data []byte) error {
	digest := revisionHash(data)
	result, err := index.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: rhizaRequestID("journal-receipt", key[:16]),
		SQL:       `INSERT INTO galpi_journal_receipt(id,digest) VALUES(?,?) ON CONFLICT(id) DO NOTHING`,
		Args:      []any{kind + ":" + key, digest},
	})
	if err != nil {
		return fmt.Errorf("persist journal receipt: %w", err)
	}
	if result.Status != rhiza.MutationCommitted {
		return fmt.Errorf("persist journal receipt: status %q", result.Status)
	}
	stored, found, err := journalReceipt(ctx, index, kind, key)
	if err != nil {
		return err
	}
	if !found || stored != digest {
		return errors.New("journal receipt mismatch")
	}
	return nil
}

// deleteResolvedJournal deletes the pending object first. If either delete
// fails, the remaining objects are safe to retry after the durable receipt.
func deleteResolvedJournal(ctx context.Context, objects revisionObjects, pendingKind, resolvedKind, key string) {
	if err := objects.Delete(ctx, pendingKind+"/"+key); err != nil {
		log.Printf("journal cleanup deferred: %s pending", pendingKind)
		return
	}
	if err := objects.Delete(ctx, resolvedKind+"/"+key); err != nil {
		log.Printf("journal cleanup deferred: %s resolved", pendingKind)
	}
}

func compactResolvedJournal(ctx context.Context, index *rhizaStore, objects revisionObjects, pendingKind, resolvedKind, key string, data []byte) error {
	if err := recordJournalReceipt(ctx, index, pendingKind, key, data); err != nil {
		return err
	}
	if err := ensureJournalFence(ctx, index, objects); err != nil {
		return err
	}
	deleteResolvedJournal(ctx, objects, pendingKind, resolvedKind, key)
	return nil
}

// An older binary does not preserve ledger conflict outcomes. Fence it before
// accepting ledger writes; the marker must accompany every retained archive.
func ensureReleaseLedgerFence(ctx context.Context, index *rhizaStore, objects revisionObjects) error {
	index.journalFenceMu.Lock()
	defer index.journalFenceMu.Unlock()
	if index.releaseLedgerFenceReady {
		return nil
	}
	key := "resolved/" + releaseLedgerFenceKey
	if err := objects.PutIfAbsent(ctx, key, releaseLedgerFenceData); err != nil {
		return fmt.Errorf("write release ledger format fence: %w", err)
	}
	data, err := objects.Get(ctx, key)
	if err != nil || !bytes.Equal(data, releaseLedgerFenceData) {
		return errors.New("invalid release ledger format fence")
	}
	index.releaseLedgerFenceReady = true
	return nil
}
