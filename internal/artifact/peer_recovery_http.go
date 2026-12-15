package artifact

import (
	"net/http"
	"strings"
)

// This endpoint shares the service's trusted-network boundary. The operator
// must fence the retired writer and its in-flight requests before invoking it.
func peerRecoveryHTTPHandler(index *revisionStore) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if r.URL.RawPath != "" || r.URL.EscapedPath() != r.URL.Path {
			http.Error(w, "ambiguous request target", http.StatusBadRequest)
			return
		}
		tail, ok := strings.CutPrefix(r.URL.Path, "/api/v1/maintenance/peers/")
		peer, okSuffix := strings.CutSuffix(tail, "/recover")
		if !ok || !okSuffix || peer == "" || len(peer) > 256 || strings.ContainsAny(peer, "/\\ \t\r\n") {
			http.NotFound(w, r)
			return
		}
		if !artifactHTTPJSONRequest(w, r) || !artifactHTTPNoQuery(w, r) {
			return
		}
		var in struct {
			WriterFenced bool `json:"writer_fenced"`
		}
		if !artifactHTTPDecode(w, r, 2048, &in) {
			return
		}
		if !in.WriterFenced {
			http.Error(w, "confirm that the retired writer and in-flight requests are fenced", http.StatusBadRequest)
			return
		}
		if index == nil || index.index == nil || index.index.local {
			http.Error(w, "peer recovery requires cluster mode", http.StatusConflict)
			return
		}
		if index.index.managed {
			http.Error(w, "peer recovery is managed by the Rhiza operator", http.StatusConflict)
			return
		}
		if !index.index.reconfiguration {
			http.Error(w, "peer recovery requires Rhiza reconfiguration support", http.StatusConflict)
			return
		}
		if err := index.RecoverPeerNode(r.Context(), peer); err != nil {
			http.Error(w, "peer recovery could not be confirmed", http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
}
