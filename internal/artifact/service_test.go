package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestArtifactServiceHandlerEndToEnd(t *testing.T) {
	ctx := context.Background()

	rhiza, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rhiza.Close() })
	index, err := newRevisionStore(ctx, rhiza, &revisionTestObjects{objects: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	handler, _, err := artifactServiceHandler(ctx, index, rhiza)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	request := func(method, path string, body any, want int, out any) {
		t.Helper()
		if upload, ok := body.(revisionTestUpload); ok {
			req := newSmallRevisionRequest(t, method, server.URL+path, upload.Metadata, upload.Body)
			resp, err := server.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != want {
				t.Fatalf("%s %s: status=%d want=%d", method, path, resp.StatusCode, want)
			}
			if out != nil && json.NewDecoder(resp.Body).Decode(out) != nil {
				t.Fatal("invalid write result")
			}
			return
		}
		var data []byte
		if body != nil {
			data, err = json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
		}
		req, err := http.NewRequest(method, server.URL+path, bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("%s %s: status=%d want=%d", method, path, resp.StatusCode, want)
		}
		if streamed, ok := out.(*revisionWireResponse); ok {
			*streamed = readRevisionMultipart(t, resp.Header.Get("Content-Type"), resp.Body)
			return
		}
		if out != nil && json.NewDecoder(resp.Body).Decode(out) != nil {
			t.Fatalf("%s %s: invalid JSON response", method, path)
		}
	}
	base := "/api/v1/artifact/workspaces/alpha/collections/pages"

	var first, second struct {
		Revision string `json:"revision"`
	}
	request(http.MethodPut, base+"/artifacts/home", revisionTestUpload{Metadata: ArtifactWrite{Operation: "write-one:committed", Action: "knowledge:write", Actor: "operable.user+1"}, Body: []byte("one")}, http.StatusOK, &first)
	request(http.MethodPut, base+"/artifacts/home", revisionTestUpload{Metadata: ArtifactWrite{Parent: first.Revision, Operation: "write-two"}, Body: []byte("two")}, http.StatusOK, &second)
	if len(first.Revision) != 64 || len(second.Revision) != 64 || first.Revision == second.Revision {
		t.Fatalf("revisions=%q,%q", first.Revision, second.Revision)
	}
	request(http.MethodPut, base+"/artifacts/notes", revisionTestUpload{Metadata: ArtifactWrite{Operation: "write-notes"}, Body: []byte("notes")}, http.StatusOK, nil)
	var artifactPage ArtifactListPage
	request(http.MethodGet, base+"/artifacts?limit=1", nil, http.StatusOK, &artifactPage)
	if strings.Join(artifactPage.Artifacts, ",") != "home" || artifactPage.NextCursor == "" || strings.Contains(artifactPage.NextCursor, "home") {
		t.Fatalf("artifact page=%+v", artifactPage)
	}
	var artifactPage2 ArtifactListPage
	request(http.MethodGet, base+"/artifacts?limit=1&cursor="+artifactPage.NextCursor, nil, http.StatusOK, &artifactPage2)
	if strings.Join(artifactPage2.Artifacts, ",") != "notes" || artifactPage2.NextCursor != "" {
		t.Fatalf("artifact page two=%+v", artifactPage2)
	}
	var read revisionWireResponse
	request(http.MethodGet, fmt.Sprintf("%s/artifacts/home/revisions/%s", base, first.Revision), nil, http.StatusOK, &read)
	if read.Revision != first.Revision || string(read.Body) != "one" {
		t.Fatalf("first revision=%+v", read)
	}
	if read.Record.Operation != "write-one:committed" || read.Record.Action != "knowledge:write" || read.Record.Actor != "operable.user+1" {
		t.Fatalf("first record=%+v", read.Record)
	}
	var secondRead revisionWireResponse
	request(http.MethodGet, fmt.Sprintf("%s/artifacts/home/revisions/%s", base, second.Revision), nil, http.StatusOK, &secondRead)
	if secondRead.Record.Action != "artifact.write" || secondRead.Record.Actor != "anonymous" {
		t.Fatalf("default record=%+v", secondRead.Record)
	}
	var byOperation revisionWireResponse
	request(http.MethodGet, base+"/artifacts/home?operation=write-one%3Acommitted", nil, http.StatusOK, &byOperation)
	if byOperation.Revision != first.Revision || string(byOperation.Body) != "one" || byOperation.Record != read.Record {
		t.Fatalf("operation lookup=%+v", byOperation)
	}
	var versions struct {
		Versions []artifactVersion `json:"versions"`
	}
	request(http.MethodGet, base+"/artifacts/home/versions?limit=2", nil, http.StatusOK, &versions)
	if len(versions.Versions) != 2 || versions.Versions[0].ID != second.Revision || versions.Versions[1].ID != first.Revision {
		t.Fatalf("versions=%+v", versions.Versions)
	}

	create := func(id, revision string) {
		request(http.MethodPost, base+"/releases", ArtifactReleaseView{ID: id, References: []ArtifactReleaseReference{{Name: "home", Revision: revision}}}, http.StatusOK, &ArtifactReleaseView{})
	}
	create("r1", first.Revision)
	create("r2", second.Revision)
	longID := strings.Repeat("s", 40)
	create(longID, second.Revision)
	create("z-last", second.Revision)
	var releasePage ArtifactReleaseListPage
	request(http.MethodGet, base+"/releases?limit=3", nil, http.StatusOK, &releasePage)
	if strings.Join(releasePage.Releases, ",") != "r1,r2,"+longID || releasePage.NextCursor == "" || strings.Contains(releasePage.NextCursor, longID) {
		t.Fatalf("release page=%+v", releasePage)
	}
	var releasePage2 ArtifactReleaseListPage
	request(http.MethodGet, base+"/releases?limit=3&cursor="+releasePage.NextCursor, nil, http.StatusOK, &releasePage2)
	if strings.Join(releasePage2.Releases, ",") != "z-last" || releasePage2.NextCursor != "" {
		t.Fatalf("release page two=%+v", releasePage2)
	}
	request(http.MethodGet, base+"/releases?cursor="+artifactPage.NextCursor, nil, http.StatusBadRequest, nil)
	other := "/api/v1/artifact/workspaces/alpha/collections/other"
	request(http.MethodGet, other+"/releases?cursor="+releasePage.NextCursor, nil, http.StatusBadRequest, nil)
	tampered := []byte(releasePage.NextCursor)
	if tampered[0] == 'A' {
		tampered[0] = 'B'
	} else {
		tampered[0] = 'A'
	}
	request(http.MethodGet, base+"/releases?cursor="+string(tampered), nil, http.StatusBadRequest, nil)
	activate := func(id string, generation int64, operation string, want int, out *ArtifactReleaseActivation) {
		var result any
		if out != nil {
			result = out
		}
		request(http.MethodPut, base+"/active", map[string]any{"release_id": id, "expected_generation": generation, "operation": operation}, want, result)
	}
	var a1, a2, rollback ArtifactReleaseActivation
	activate("r1", 0, "activate-r1", http.StatusOK, &a1)
	activate("r2", a1.Generation, "activate-r2", http.StatusOK, &a2)
	activate("r1", a2.Generation, "rollback-r1", http.StatusOK, &rollback)
	activate("r2", a1.Generation, "stale-activation", http.StatusConflict, nil)
	if a1.Generation != 1 || a2.Generation != 2 || rollback.Generation != 3 {
		t.Fatalf("activations=%+v,%+v,%+v", a1, a2, rollback)
	}
	var active struct {
		ArtifactReleaseActivation
		Release ArtifactReleaseView `json:"release"`
	}
	request(http.MethodGet, base+"/active", nil, http.StatusOK, &active)
	if active.ReleaseID != "r1" || active.Generation != 3 || len(active.Release.References) != 1 || active.Release.References[0].Revision != first.Revision {
		t.Fatalf("active=%+v", active)
	}
}
