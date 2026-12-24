package artifact

import (
	"context"
	"errors"
	"fmt"

	"github.com/mrchypark/rhiza"
)

// Every SQL change to history or its projection invalidates the audit. The
// projection is only a shortcut after a complete validation of the same epoch.
func ensureGenerationReferenceIndex(ctx context.Context, index *rhizaStore) error {
	if ok, err := index.hasSchemaObjects(ctx,
		"galpi_revision_reference_epoch",
		"galpi_revision_body_reference",
		"galpi_revision_body_reference_key",
		"galpi_revision_history_epoch_INSERT",
		"galpi_revision_history_epoch_UPDATE",
		"galpi_revision_history_epoch_DELETE",
		"galpi_revision_body_reference_epoch_INSERT",
		"galpi_revision_body_reference_epoch_UPDATE",
		"galpi_revision_body_reference_epoch_DELETE",
		"galpi_revision_reference_insert",
		"galpi_revision_reference_update",
		"galpi_revision_reference_delete",
	); err == nil && ok {
		if _, err := referenceEpoch(ctx, index); err == nil {
			if v, err := index.Get(ctx, "galpi-body-reference-index-v1"); err == nil && v == "complete" {
				return nil
			}
		}
	}
	body := `CASE WHEN json_valid(NEW.record) THEN COALESCE(NULLIF(json_extract(NEW.record,'$.body_key'),''),json_extract(NEW.record,'$.body_hash'),'') ELSE '' END`
	statements := []rhiza.SQLStatement{
		{SQL: `CREATE TABLE IF NOT EXISTS galpi_revision_reference_epoch (id INTEGER PRIMARY KEY CHECK(id=1), epoch INTEGER NOT NULL CHECK(epoch>=0))`},
		{SQL: `INSERT INTO galpi_revision_reference_epoch(id,epoch) VALUES(1,0) ON CONFLICT(id) DO NOTHING`},
		{SQL: `CREATE TABLE IF NOT EXISTS galpi_revision_body_reference (workspace TEXT NOT NULL, product TEXT NOT NULL, document TEXT NOT NULL, revision TEXT NOT NULL, body_key TEXT NOT NULL, PRIMARY KEY(workspace,product,document,revision))`},
		{SQL: `CREATE INDEX IF NOT EXISTS galpi_revision_body_reference_key ON galpi_revision_body_reference(body_key)`},
	}
	for _, table := range []string{"galpi_revision_history", "galpi_revision_body_reference"} {
		for _, event := range []string{"INSERT", "UPDATE", "DELETE"} {
			statements = append(statements, rhiza.SQLStatement{SQL: fmt.Sprintf(`CREATE TRIGGER IF NOT EXISTS %s_epoch_%s AFTER %s ON %s BEGIN UPDATE galpi_revision_reference_epoch SET epoch=epoch+1 WHERE id=1; END`, table, event, event, table)})
		}
	}
	statements = append(statements,
		rhiza.SQLStatement{SQL: `CREATE TRIGGER IF NOT EXISTS galpi_revision_reference_insert AFTER INSERT ON galpi_revision_history BEGIN INSERT INTO galpi_revision_body_reference(workspace,product,document,revision,body_key) VALUES(NEW.workspace,NEW.product,NEW.document,NEW.revision,` + body + `); END`},
		rhiza.SQLStatement{SQL: `CREATE TRIGGER IF NOT EXISTS galpi_revision_reference_update AFTER UPDATE ON galpi_revision_history BEGIN DELETE FROM galpi_revision_body_reference WHERE workspace=OLD.workspace AND product=OLD.product AND document=OLD.document AND revision=OLD.revision; INSERT INTO galpi_revision_body_reference(workspace,product,document,revision,body_key) VALUES(NEW.workspace,NEW.product,NEW.document,NEW.revision,` + body + `); END`},
		rhiza.SQLStatement{SQL: `CREATE TRIGGER IF NOT EXISTS galpi_revision_reference_delete AFTER DELETE ON galpi_revision_history BEGIN DELETE FROM galpi_revision_body_reference WHERE workspace=OLD.workspace AND product=OLD.product AND document=OLD.document AND revision=OLD.revision; END`},
		rhiza.SQLStatement{SQL: `INSERT INTO galpi_revision_body_reference(workspace,product,document,revision,body_key) SELECT workspace,product,document,revision,CASE WHEN json_valid(record) THEN COALESCE(NULLIF(json_extract(record,'$.body_key'),''),json_extract(record,'$.body_hash'),'') ELSE '' END FROM galpi_revision_history WHERE NOT EXISTS (SELECT 1 FROM galpi_core WHERE id='galpi-body-reference-index-v1') ON CONFLICT(workspace,product,document,revision) DO NOTHING`},
		rhiza.SQLStatement{SQL: `INSERT INTO galpi_core(id,value,updated_at) VALUES('galpi-body-reference-index-v1','complete','') ON CONFLICT(id) DO NOTHING`},
	)
	result, err := index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: rhizaRequestID("reference-index", "v1"), Statements: statements})
	if err != nil {
		return fmt.Errorf("initialize body reference index: %w", err)
	}
	if result.Status != rhiza.MutationCommitted {
		return fmt.Errorf("initialize body reference index: status %s: %s", result.Status, result.ErrorCode)
	}
	return nil
}

func referenceEpoch(ctx context.Context, index *rhizaStore) (int64, error) {
	rows, err := index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT epoch FROM galpi_revision_reference_epoch WHERE id=1`, Consistency: index.readConsistency()})
	if err != nil {
		return 0, err
	}
	if len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 {
		return 0, errors.New("invalid reference audit epoch")
	}
	epoch, ok := rows.Rows[0][0].(int64)
	if !ok || epoch < 0 {
		return 0, errors.New("invalid reference audit epoch")
	}
	return epoch, nil
}
