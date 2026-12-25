package artifact

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mrchypark/rhiza"
)

type artifactMetrics struct {
	requests        atomic.Uint64
	clientErrors    atomic.Uint64
	serverErrors    atomic.Uint64
	durationNanos   atomic.Uint64
	startup         time.Duration
	store           *rhizaStore
	metadataMu      sync.Mutex
	metadataAt      time.Time
	metadataSuccess time.Time
	metadataOK      bool
	metadataHave    bool
	metadataWatchOn bool
	metadataDirty   atomic.Bool
	metadataWatch   sync.Once
	receipts        int64
	pending         int64
}

type artifactMetricResponse struct {
	http.ResponseWriter
	status int
}

func (w *artifactMetricResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *artifactMetricResponse) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *artifactMetricResponse) Write(data []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(data)
}

func (m *artifactMetrics) track(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		out := &artifactMetricResponse{ResponseWriter: w}
		next.ServeHTTP(out, r)
		m.requests.Add(1)
		m.durationNanos.Add(uint64(time.Since(start)))
		if out.status >= 500 {
			m.serverErrors.Add(1)
		} else if out.status >= 400 {
			m.clientErrors.Add(1)
		}
	})
}

func (m *artifactMetrics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "# TYPE galpi_http_requests_total counter\ngalpi_http_requests_total %d\n# TYPE galpi_http_client_errors_total counter\ngalpi_http_client_errors_total %d\n# TYPE galpi_http_server_errors_total counter\ngalpi_http_server_errors_total %d\n# TYPE galpi_http_request_duration_seconds_sum counter\ngalpi_http_request_duration_seconds_sum %g\n# TYPE galpi_startup_duration_seconds gauge\ngalpi_startup_duration_seconds %g\n", m.requests.Load(), m.clientErrors.Load(), m.serverErrors.Load(), float64(m.durationNanos.Load())/float64(time.Second), m.startup.Seconds())
	receipts, pending, up, age := m.metadataStats(r.Context())
	fmt.Fprintf(w, "# TYPE galpi_metadata_stats_up gauge\ngalpi_metadata_stats_up %d\n", up)
	if age >= 0 {
		fmt.Fprintf(w, "# TYPE galpi_metadata_stats_age_seconds gauge\ngalpi_metadata_stats_age_seconds %g\n", age)
	}
	if age >= 0 {
		fmt.Fprintf(w, "# TYPE galpi_journal_receipts gauge\ngalpi_journal_receipts %d\n# TYPE galpi_outbox_pending gauge\ngalpi_outbox_pending %d\n", receipts, pending)
	}
	if m.store != nil {
		if stats, ok := m.store.ObjectStoreStats(); ok {
			fmt.Fprintf(w,
				"# TYPE galpi_rhiza_objstore_uploads_total counter\ngalpi_rhiza_objstore_uploads_total %d\n"+
					"# TYPE galpi_rhiza_objstore_gets_total counter\ngalpi_rhiza_objstore_gets_total %d\n"+
					"# TYPE galpi_rhiza_objstore_failures_total counter\ngalpi_rhiza_objstore_failures_total %d\n"+
					"# TYPE galpi_rhiza_objstore_bytes_uploaded_total counter\ngalpi_rhiza_objstore_bytes_uploaded_total %d\n"+
					"# TYPE galpi_rhiza_objstore_bytes_downloaded_total counter\ngalpi_rhiza_objstore_bytes_downloaded_total %d\n"+
					"# TYPE galpi_rhiza_objstore_http_5xx_total counter\ngalpi_rhiza_objstore_http_5xx_total %d\n",
				stats.Uploads, stats.Gets, stats.Failures, stats.BytesUploaded, stats.BytesDownloaded, stats.HTTP5xx,
			)
		}
		if barriers, ok := m.store.SQLRetentionBarriers(); ok {
			pendingVal := 0
			if barriers.QuorumCheckPending {
				pendingVal = 1
			}
			fmt.Fprintf(w,
				"# TYPE galpi_rhiza_retention_barrier_slot gauge\ngalpi_rhiza_retention_barrier_slot %d\n"+
					"# TYPE galpi_rhiza_retention_barrier_attempts_total counter\ngalpi_rhiza_retention_barrier_attempts_total %d\n"+
					"# TYPE galpi_rhiza_retention_barrier_completed_total counter\ngalpi_rhiza_retention_barrier_completed_total %d\n"+
					"# TYPE galpi_rhiza_retention_barrier_errors_total counter\ngalpi_rhiza_retention_barrier_errors_total %d\n"+
					"# TYPE galpi_rhiza_retention_quorum_pending gauge\ngalpi_rhiza_retention_quorum_pending %d\n",
				barriers.LastTargetSlot, barriers.Attempts, barriers.Completed, barriers.Errors, pendingVal,
			)
		}
		if drops, ok := m.store.EphemeralDrops(); ok {
			fmt.Fprintf(w, "# TYPE galpi_rhiza_ephemeral_drops_total counter\ngalpi_rhiza_ephemeral_drops_total %d\n", drops)
		}
	}
}

const artifactMetadataStatsInterval = 30 * time.Second

func (m *artifactMetrics) ensureMetadataWatch() {
	if m.store == nil || m.store.db == nil {
		return
	}
	m.metadataWatch.Do(func() {
		ch, _, err := m.store.WatchTables("galpi_journal_receipt", "galpi_outbox")
		if err != nil {
			return
		}
		m.metadataWatchOn = true
		go func() {
			for range ch {
				m.metadataDirty.Store(true)
			}
			// Channel closed (store closed): force refresh so metadata_stats_up reflects unavailability.
			m.metadataDirty.Store(true)
		}()
	})
}

func (m *artifactMetrics) metadataStats(requestCtx context.Context) (int64, int64, int, float64) {
	m.metadataMu.Lock()
	defer m.metadataMu.Unlock()
	m.ensureMetadataWatch()
	if !m.metadataDirty.Load() && !m.metadataAt.IsZero() && time.Since(m.metadataAt) < artifactMetadataStatsInterval {
		return m.metadataResult()
	}
	m.metadataDirty.Store(false)
	m.metadataAt = time.Now()
	m.metadataOK = false
	if m.store != nil && m.store.db != nil {
		ctx, cancel := context.WithTimeout(requestCtx, 2*time.Second)
		rows, err := m.store.db.Query(ctx, rhiza.QueryRequest{
			SQL:         "SELECT (SELECT COUNT(*) FROM galpi_journal_receipt), (SELECT COUNT(*) FROM galpi_outbox WHERE status='pending')",
			Consistency: rhiza.ConsistencyLocal,
		})
		cancel()
		if err == nil && len(rows.Rows) == 1 && len(rows.Rows[0]) == 2 {
			receipts, ok1 := rows.Rows[0][0].(int64)
			pending, ok2 := rows.Rows[0][1].(int64)
			if ok1 && ok2 {
				m.receipts, m.pending, m.metadataOK, m.metadataHave, m.metadataSuccess = receipts, pending, true, true, time.Now()
			}
		}
	}
	return m.metadataResult()
}

func (m *artifactMetrics) metadataResult() (int64, int64, int, float64) {
	age := -1.0
	if m.metadataHave {
		age = time.Since(m.metadataSuccess).Seconds()
	}
	if m.metadataOK {
		return m.receipts, m.pending, 1, age
	}
	return m.receipts, m.pending, 0, age
}
