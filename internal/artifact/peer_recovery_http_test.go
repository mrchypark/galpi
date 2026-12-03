package artifact

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPeerRecoveryRequiresExplicitFencingAndClusterMode(t *testing.T) {
	index := newRevisionTestStore(t, &revisionTestObjects{objects: map[string][]byte{}})
	handler := peerRecoveryHTTPHandler(index)
	for _, test := range []struct {
		body   string
		status int
	}{
		{`{}`, http.StatusBadRequest},
		{`{"writer_fenced":false}`, http.StatusBadRequest},
		{`{"writer_fenced":true,"unknown":true}`, http.StatusBadRequest},
		{`{"writer_fenced":true}`, http.StatusConflict},
	} {
		request := httptest.NewRequest(http.MethodPost, "/api/v1/maintenance/peers/retired/recover", strings.NewReader(test.body))
		request.Header.Set("Content-Type", "application/json")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != test.status {
			t.Fatalf("body=%s status=%d want=%d", test.body, response.Code, test.status)
		}
	}
}

func TestPeerRecoveryRefusesDisabledMembershipInspection(t *testing.T) {
	index := &revisionStore{nodeID: "self", index: &rhizaStore{local: false}}
	// Refuse before touching the database when native membership inspection is
	// unavailable. A configured voter list is not a retirement proof.
	if err := index.RecoverPeerNode(context.Background(), "retired"); err == nil || !strings.Contains(err.Error(), "reconfiguration") {
		t.Fatalf("disabled membership recovery: %v", err)
	}
	request := httptest.NewRequest(http.MethodPost, "/api/v1/maintenance/peers/retired/recover", strings.NewReader(`{"writer_fenced":true}`))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	peerRecoveryHTTPHandler(index).ServeHTTP(response, request)
	if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), "reconfiguration") {
		t.Fatalf("response=%d %s", response.Code, response.Body.String())
	}
}
