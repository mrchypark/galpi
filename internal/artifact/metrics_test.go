package artifact

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type deadlineRecorder struct {
	*httptest.ResponseRecorder
	readDeadline time.Time
}

func (w *deadlineRecorder) SetReadDeadline(deadline time.Time) error {
	w.readDeadline = deadline
	return nil
}

func TestArtifactMetricsPreserveReadDeadlineControl(t *testing.T) {
	deadline := time.Now().Add(time.Hour)
	w := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	h := (&artifactMetrics{}).track(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if err := http.NewResponseController(w).SetReadDeadline(deadline); err != nil {
			t.Fatal(err)
		}
	}))
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", nil))
	if !w.readDeadline.Equal(deadline) {
		t.Fatalf("read deadline = %v, want %v", w.readDeadline, deadline)
	}
}

func TestArtifactMetricsCountRequestFailures(t *testing.T) {
	m := &artifactMetrics{startup: 2 * time.Second}
	h := m.track(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/fail" {
			http.Error(w, "failed", http.StatusBadGateway)
		}
	}))
	for _, path := range []string{"/ok", "/fail"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}
	w := httptest.NewRecorder()
	m.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, value := range []string{"galpi_http_requests_total 2\n", "galpi_http_server_errors_total 1\n", "galpi_startup_duration_seconds 2\n"} {
		if !strings.Contains(w.Body.String(), value) {
			t.Fatalf("missing %q in %s", value, w.Body.String())
		}
	}
}

func TestArtifactMetricsReportReceiptCount(t *testing.T) {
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
	store := artifactStore{index: idx}
	if _, err := store.append(ctx, "w", "c", "doc", "", "op", "alice", []byte("body")); err != nil {
		t.Fatal(err)
	}
	m := &artifactMetrics{store: db}
	w := httptest.NewRecorder()
	m.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, value := range []string{"galpi_metadata_stats_up 1\n", "galpi_journal_receipts 1\n", "galpi_outbox_pending 0\n"} {
		if !strings.Contains(w.Body.String(), value) {
			t.Fatalf("missing %q in %s", value, w.Body.String())
		}
	}
}
