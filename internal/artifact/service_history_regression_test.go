package artifact

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza"
)

func TestEmptyReleaseCanBeCreatedReadAndActivated(t *testing.T) {
	ctx := context.Background()
	db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	index, err := newRevisionStore(ctx, db, &revisionTestObjects{objects: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := artifactServiceHandler(ctx, index, db)
	if err != nil {
		t.Fatal(err)
	}
	base := "/api/v1/artifact/workspaces/w/collections/c"
	do := func(method, path, body string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, base+path, strings.NewReader(body))
		if body != "" {
			r.Header.Set("Content-Type", "application/json")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("%s %s: status=%d body=%s", method, path, w.Code, w.Body.String())
		}
		return w
	}
	for _, w := range []*httptest.ResponseRecorder{
		do(http.MethodPost, "/releases", `{"id":"empty","references":[]}`),
		do(http.MethodGet, "/releases/empty", ""),
	} {
		var release ArtifactReleaseView
		if err := json.Unmarshal(w.Body.Bytes(), &release); err != nil {
			t.Fatal(err)
		}
		if release.ID != "empty" || release.References == nil || len(release.References) != 0 {
			t.Fatalf("release=%+v", release)
		}
	}
	w := do(http.MethodPut, "/active", `{"release_id":"empty","expected_generation":0,"operation":"activate"}`)
	var a ArtifactReleaseActivation
	if err := json.Unmarshal(w.Body.Bytes(), &a); err != nil || a.ReleaseID != "empty" || a.Generation != 1 {
		t.Fatalf("activation=%+v err=%v", a, err)
	}
	w = do(http.MethodGet, "/active", "")
	var active struct {
		Release ArtifactReleaseView `json:"release"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &active); err != nil || active.Release.References == nil {
		t.Fatalf("active=%+v err=%v", active, err)
	}
}

func TestHistoryPagesRemainBoundedPastRhizaRowLimit(t *testing.T) {
	ctx := context.Background()
	db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	idx, err := newRevisionStore(ctx, db, &revisionTestObjects{objects: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := artifactServiceHandler(ctx, idx, db)
	if err != nil {
		t.Fatal(err)
	}
	result, err := db.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "history-pagination-regression", SQL: `WITH RECURSIVE nums(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM nums WHERE x<10001) INSERT INTO operable_artifact_release_history(workspace,collection,generation,release_id,operation) SELECT 'w','c',x,'r','op' FROM nums`})
	if err != nil || result.Status != rhiza.MutationCommitted {
		t.Fatalf("seed history status=%s err=%v", result.Status, err)
	}
	base := "/api/v1/artifact/workspaces/w/collections/c/history"
	for _, tc := range []struct {
		query  string
		first  int64
		next   string
		status int
	}{
		{"?limit=2", 1, "2", 200}, {"?limit=2&cursor=9999", 10000, "", 200}, {"?cursor=invalid", 0, "", 400},
	} {
		t.Run(fmt.Sprintf("%s", tc.query), func(t *testing.T) {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, base+tc.query, nil))
			if w.Code != tc.status {
				t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
			}
			if tc.status != 200 {
				return
			}
			var p ArtifactReleaseHistoryPage
			if err := json.Unmarshal(w.Body.Bytes(), &p); err != nil {
				t.Fatal(err)
			}
			if len(p.History) != 2 || p.History[0].Generation != tc.first || p.NextCursor != tc.next {
				t.Fatalf("page=%+v", p)
			}
		})
	}
}

func TestLegacyEmptyReleaseCanBeReadAndRetried(t *testing.T) {
	ctx := context.Background()
	db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	idx, err := newRevisionStore(ctx, db, objects)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := newArtifactReleaseStore(ctx, artifactStore{index: idx}, db); err != nil {
		t.Fatal(err)
	}
	pending, data := pendingReleaseForTest(t, "w", "c", artifactReleaseManifest{ID: "legacy-empty", References: nil})
	if res, err := db.db.Execute(ctx, pending.Request); err != nil || res.Status != rhiza.MutationCommitted {
		t.Fatalf("seed: %+v %v", res, err)
	}
	key := revisionHash([]byte(pending.Request.RequestID))
	for _, kind := range []string{artifactReleasePendingKind, artifactReleaseResolvedKind} {
		if err := objects.PutIfAbsent(ctx, kind+"/"+key, data); err != nil {
			t.Fatal(err)
		}
	}
	h, _, err := artifactServiceHandler(ctx, idx, db)
	if err != nil {
		t.Fatal(err)
	}
	base := "/api/v1/artifact/workspaces/w/collections/c/releases"
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodGet, "/legacy-empty", ""},
		{http.MethodPost, "", `{"id":"legacy-empty","references":[]}`},
	} {
		r := httptest.NewRequest(tc.method, base+tc.path, strings.NewReader(tc.body))
		if tc.body != "" {
			r.Header.Set("Content-Type", "application/json")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 200 {
			t.Fatalf("%s %s status=%d body=%s", tc.method, tc.path, w.Code, w.Body.String())
		}
		var release ArtifactReleaseView
		if err := json.Unmarshal(w.Body.Bytes(), &release); err != nil || release.References == nil || len(release.References) != 0 {
			t.Fatalf("release=%+v err=%v", release, err)
		}
	}
}
