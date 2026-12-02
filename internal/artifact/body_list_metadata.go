package artifact

import (
	"context"
	"errors"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/minio/minio-go/v7"
	"google.golang.org/api/iterator"
)

const revisionBodyMetadataPageMaximum = 1000

// revisionBodyMetadata is provider-supplied list metadata. LastModified is
// observational data only. It must not authorize a deletion.
type revisionBodyMetadata struct {
	Key          string
	LastModified time.Time
}

type revisionBodyMetadataLister interface {
	ListBodyMetadata(context.Context, string, int) ([]revisionBodyMetadata, string, error)
}

// revisionEnrouteBodyListPrefix is the physical prefix for the current
// generation-scoped body namespace.
func revisionEnrouteBodyListPrefix(prefix string) (string, error) {
	zeros := strings.Repeat("0", 64)
	name, err := revisionObjectKey(prefix, "enroute/v2/0/"+zeros+"/"+zeros+"/"+zeros)
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(name, "0/"+zeros+"/"+zeros+"/"+zeros), nil
}

func revisionListedEnrouteBodyKey(prefix, name string) (string, error) {
	rest, ok := strings.CutPrefix(name, prefix)
	key := "enroute/v2/" + rest
	if !ok || !validRevisionStoredKey(key) {
		return "", errors.New("invalid Enroute revision body object")
	}
	return key, nil
}

func checkRevisionBodyMetadataPage(prefix, cursor string, limit int) error {
	if limit < 1 || limit > revisionBodyMetadataPageMaximum {
		return errors.New("invalid revision body metadata limit")
	}
	if cursor == "" {
		return nil
	}
	_, err := revisionListedEnrouteBodyKey(prefix, cursor)
	return err
}

func appendRevisionBodyMetadata(out []revisionBodyMetadata, prefix, name string, modified time.Time) ([]revisionBodyMetadata, error) {
	key, err := revisionListedEnrouteBodyKey(prefix, name)
	if err != nil {
		return nil, err
	}
	if modified.IsZero() {
		return nil, errors.New("Enroute revision body has no last modified time")
	}
	return append(out, revisionBodyMetadata{Key: key, LastModified: modified}), nil
}

// ListBodyMetadata lists one bounded page of Enroute generation bodies. The
// cursor is a provider listing position. It cannot authorize deletion.
func (s *gcsRevisionObjects) ListBodyMetadata(ctx context.Context, cursor string, limit int) ([]revisionBodyMetadata, string, error) {
	prefix, err := revisionEnrouteBodyListPrefix(s.prefix)
	if err != nil {
		return nil, "", err
	}
	if err := checkRevisionBodyMetadataPage(prefix, cursor, limit); err != nil {
		return nil, "", err
	}
	it := s.client.Bucket(s.bucket).Objects(ctx, &storage.Query{Prefix: prefix, StartOffset: cursor})
	out := make([]revisionBodyMetadata, 0, limit)
	for len(out) < limit {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		obj, err := it.Next()
		if err == iterator.Done {
			return out, "", nil
		}
		if err != nil {
			return nil, "", err
		}
		if obj.Name == cursor {
			continue
		}
		out, err = appendRevisionBodyMetadata(out, prefix, obj.Name, obj.Updated)
		if err != nil {
			return nil, "", err
		}
	}
	return out, cursorForRevisionBodyMetadata(out, prefix), nil
}

func (s *s3RevisionObjects) ListBodyMetadata(ctx context.Context, cursor string, limit int) ([]revisionBodyMetadata, string, error) {
	prefix, err := revisionEnrouteBodyListPrefix(s.prefix)
	if err != nil {
		return nil, "", err
	}
	if err := checkRevisionBodyMetadataPage(prefix, cursor, limit); err != nil {
		return nil, "", err
	}
	listCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	out := make([]revisionBodyMetadata, 0, limit)
	for obj := range s.client.ListObjects(listCtx, s.bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true, StartAfter: cursor}) {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		if obj.Err != nil {
			return nil, "", obj.Err
		}
		out, err = appendRevisionBodyMetadata(out, prefix, obj.Key, obj.LastModified)
		if err != nil {
			return nil, "", err
		}
		if len(out) == limit {
			cancel()
			break
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if len(out) < limit {
		return out, "", nil
	}
	return out, cursorForRevisionBodyMetadata(out, prefix), nil
}

func (s *azureRevisionObjects) ListBodyMetadata(ctx context.Context, cursor string, limit int) ([]revisionBodyMetadata, string, error) {
	prefix, err := revisionEnrouteBodyListPrefix(s.prefix)
	if err != nil {
		return nil, "", err
	}
	if limit < 1 || limit > revisionBodyMetadataPageMaximum {
		return nil, "", errors.New("invalid revision body metadata limit")
	}
	pageSize := int32(limit)
	pager := s.client.NewListBlobsFlatPager(s.bucket, &azblob.ListBlobsFlatOptions{Prefix: &prefix, Marker: optionalRevisionBodyMetadataCursor(cursor), MaxResults: &pageSize})
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	page, err := pager.NextPage(ctx)
	if err != nil {
		return nil, "", err
	}
	if page.Segment == nil {
		return nil, "", errors.New("invalid Azure list response")
	}
	out := make([]revisionBodyMetadata, 0, len(page.Segment.BlobItems))
	for _, obj := range page.Segment.BlobItems {
		if obj == nil || obj.Name == nil || obj.Properties == nil || obj.Properties.LastModified == nil {
			return nil, "", errors.New("invalid Azure list item")
		}
		out, err = appendRevisionBodyMetadata(out, prefix, *obj.Name, *obj.Properties.LastModified)
		if err != nil {
			return nil, "", err
		}
	}
	if page.NextMarker == nil || *page.NextMarker == "" {
		return out, "", nil
	}
	return out, *page.NextMarker, nil
}

func cursorForRevisionBodyMetadata(out []revisionBodyMetadata, prefix string) string {
	if len(out) == 0 {
		return ""
	}
	return prefix + strings.TrimPrefix(out[len(out)-1].Key, "enroute/v2/")
}

func optionalRevisionBodyMetadataCursor(cursor string) *string {
	if cursor == "" {
		return nil
	}
	return &cursor
}
