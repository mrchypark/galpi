package artifact

import (
	"context"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
)

func TestRevisionStaleGenerationRetryReusesOperationWithFreshBodyKey(t *testing.T) {
	ctx := context.Background()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	store := newRevisionTestStore(t, objects)
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "doc", Operation: "write", Action: "artifact.write", Actor: "alice"}
	original := store.execute
	stale := true
	store.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		if stale {
			stale = false
			for i := int64(0); i <= revisionGenerationWindow; i++ {
				if _, err := store.uploadGeneration.Advance(ctx, "force-stale-generation-"+strconv.FormatInt(i, 10)); err != nil {
					t.Fatal(err)
				}
			}
		}
		return original(ctx, request)
	}
	id, err := store.Append(ctx, record, []byte("body"))
	if err != nil {
		t.Fatalf("transparent stale retry: %v", err)
	}
	first := revisionGenerationBodyKeys(t, objects)
	if len(first) != 2 || first[0] == first[1] {
		t.Fatalf("stale upload body keys = %v", first)
	}

	got, stored, _, err := store.Operation(ctx, record.Workspace, record.Product, record.Document, record.Operation)
	if err != nil || got != id || stored.BodyKey == "" {
		t.Fatalf("durable operation = id=%q record=%+v err=%v", got, stored, err)
	}
	if retry, err := store.Append(ctx, record, []byte("body")); err != nil || retry != id {
		t.Fatalf("operation retry = %q, %v", retry, err)
	}
}

func revisionGenerationBodyKeys(t *testing.T, objects *revisionTestObjects) []string {
	t.Helper()
	objects.mu.Lock()
	defer objects.mu.Unlock()
	keys := make([]string, 0, len(objects.objects))
	for key := range objects.objects {
		if strings.HasPrefix(key, "enroute/v1/") {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return keys
}
