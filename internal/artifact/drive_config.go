package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"

	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/minio/minio-go/v7"
	"github.com/mrchypark/rhiza"
	"google.golang.org/api/drive/v3"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
)

const driveConfigEnv = "ARTIFACT_DRIVE_CONFIG"

type driveBodyConfig struct {
	FolderID string             `json:"folder_id"`
	Goauthy  driveGoauthyConfig `json:"goauthy"`
}

func readDriveBodyConfig(path string) (driveBodyConfig, error) {
	var cfg driveBodyConfig
	f, err := os.Open(path)
	if err != nil {
		return cfg, errors.New("open ARTIFACT_DRIVE_CONFIG failed")
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, (64<<10)+1))
	if err != nil || len(data) > 64<<10 {
		return cfg, errors.New("read ARTIFACT_DRIVE_CONFIG failed or exceeded 64 KiB")
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if d.Decode(&cfg) != nil || d.Decode(new(any)) != io.EOF || !validDriveID(cfg.FolderID) || cfg.FolderID == "root" {
		return driveBodyConfig{}, errors.New("invalid ARTIFACT_DRIVE_CONFIG")
	}
	return cfg, nil
}

func validDriveID(id string) bool {
	if len(id) < 1 || len(id) > 256 {
		return false
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z') && !(c >= 'A' && c <= 'Z') && !(c >= '0' && c <= '9') && c != '-' && c != '_' {
			return false
		}
	}
	return true
}

// Recovery records remain on the archive provider. Only payloads use Drive.
func configureRevisionBodyStore(ctx context.Context, index *rhizaStore, control revisionObjects, prefix string) (revisionObjects, error) {
	path := strings.TrimSpace(os.Getenv(driveConfigEnv))
	binding := []byte(`{"provider":"native"}`)
	var objects revisionObjects = control
	if path != "" {
		cfg, err := readDriveBodyConfig(path)
		if err != nil {
			return nil, err
		}
		client, err := newDriveGoauthyClient(cfg.Goauthy)
		if err != nil {
			return nil, err
		}
		service, err := drive.NewService(ctx, option.WithHTTPClient(client))
		if err != nil {
			return nil, errors.New("create Google Drive client failed")
		}
		objects, err = newDriveRevisionObjects(control, prefix, cfg.FolderID, cfg.Goauthy.AccountID, service)
		if err != nil {
			return nil, err
		}
		binding, _ = json.Marshal(struct {
			Provider string `json:"provider"`
			Folder   string `json:"folder_id"`
			Account  string `json:"account_id"`
		}{"drive", cfg.FolderID, cfg.Goauthy.AccountID})
	}
	store, err := revisionControlRecord(control, prefix+"/body-backend-v1")
	if err != nil {
		return nil, err
	}
	if path != "" {
		if _, err := store.Load(ctx); errors.Is(err, errSweepObservationNotFound) {
			if err := ensureEmptyDriveMetadata(ctx, index); err != nil {
				return nil, err
			}
		}
		if err := ensureDrivePrefixAvailable(ctx, control, prefix, store); err != nil {
			return nil, err
		}
	}
	if err := bindRevisionBodyBackend(ctx, store, binding); err != nil {
		return nil, err
	}
	return objects, nil
}

func ensureEmptyDriveMetadata(ctx context.Context, index *rhizaStore) error {
	if index == nil || index.db == nil {
		return errors.New("Drive requires a Rhiza metadata store")
	}
	tables, err := index.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT name FROM sqlite_master WHERE type='table' AND name IN ('operable_revision_head','operable_revision_history')`,
		Consistency: index.readConsistency(),
	})
	if err != nil {
		return err
	}
	for _, row := range tables.Rows {
		if len(row) != 1 {
			return errors.New("invalid revision schema metadata")
		}
		var sql string
		switch row[0] {
		case "operable_revision_head":
			sql = "SELECT 1 FROM operable_revision_head LIMIT 1"
		case "operable_revision_history":
			sql = "SELECT 1 FROM operable_revision_history LIMIT 1"
		default:
			return errors.New("unexpected revision schema metadata")
		}
		rows, err := index.db.Query(ctx, rhiza.QueryRequest{SQL: sql, Consistency: index.readConsistency()})
		if err != nil {
			return err
		}
		if len(rows.Rows) > 0 {
			return errors.New("a new Drive backend requires empty revision metadata; restore the original backend or use a separate deployment")
		}
	}
	return nil
}

// Older deployments have no backend marker. Never interpret their bodies as
// Drive mappings. A new Drive backend must start with an empty artifact prefix.
func ensureDrivePrefixAvailable(ctx context.Context, control revisionObjects, prefix string, binding *sweepObservationStore) error {
	_, err := binding.Load(ctx)
	if !errors.Is(err, errSweepObservationNotFound) {
		return err
	}
	empty, err := revisionControlPrefixEmpty(ctx, control, prefix+"/")
	if err != nil {
		return err
	}
	if !empty {
		return errors.New("Drive requires an empty, isolated artifact prefix when no body backend binding exists")
	}
	return nil
}

func revisionControlPrefixEmpty(ctx context.Context, control revisionObjects, prefix string) (bool, error) {
	switch o := control.(type) {
	case *gcsRevisionObjects:
		it := o.client.Bucket(o.bucket).Objects(ctx, &storage.Query{Prefix: prefix})
		it.PageInfo().MaxSize = 1
		_, err := it.Next()
		if err == iterator.Done {
			return true, nil
		}
		return false, err
	case *s3RevisionObjects:
		listCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		for object := range o.client.ListObjects(listCtx, o.bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true, MaxKeys: 1}) {
			return false, object.Err
		}
		return true, ctx.Err()
	case *azureRevisionObjects:
		one := int32(1)
		pager := o.client.NewListBlobsFlatPager(o.bucket, &azblob.ListBlobsFlatOptions{Prefix: &prefix, MaxResults: &one})
		for pager.More() {
			page, err := pager.NextPage(ctx)
			if err != nil {
				return false, err
			}
			if page.Segment == nil {
				return false, errors.New("invalid Azure prefix list response")
			}
			if len(page.Segment.BlobItems) > 0 {
				return false, nil
			}
		}
		return true, nil
	default:
		return false, errors.New("unsupported Drive control storage")
	}
}

func bindRevisionBodyBackend(ctx context.Context, store *sweepObservationStore, binding []byte) error {
	value, err := store.Load(ctx)
	if errors.Is(err, errSweepObservationNotFound) {
		value, err = store.CompareAndSwap(ctx, "", binding)
		if errors.Is(err, errSweepObservationConflict) {
			value, err = store.Load(ctx)
		}
	}
	if err != nil {
		return err
	}
	if !bytes.Equal(value.Body, binding) {
		return errors.New("artifact body backend differs from its durable binding; use the original account, folder, and provider or a fresh artifact prefix")
	}
	return nil
}

func revisionControlRecord(objects revisionObjects, name string) (*sweepObservationStore, error) {
	switch o := objects.(type) {
	case *s3RevisionObjects:
		return newS3SweepObservationStore(o.client, o.bucket, name)
	case *gcsRevisionObjects:
		return newGCSSweepObservationStore(o.client, o.bucket, name)
	case *azureRevisionObjects:
		return newAzureSweepObservationStore(o.client, o.bucket, name)
	default:
		return nil, errors.New("body mappings require S3, GCS, or Azure control storage")
	}
}
