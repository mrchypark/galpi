package artifact

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestDriveBodyConfigValidation(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		ok   bool
	}{
		{"valid", `{"folder_id":"drive-folder_1","goauthy":{}}`, true},
		{"missing-folder", `{"goauthy":{}}`, false},
		{"root-alias", `{"folder_id":"root","goauthy":{}}`, false},
		{"path-folder", `{"folder_id":"../folder","goauthy":{}}`, false},
		{"unknown", `{"folder_id":"folder","endpoint":"https://elsewhere"}`, false},
		{"unknown-auth", `{"folder_id":"folder","goauthy":{"access_token":"secret"}}`, false},
		{"trailing", `{"folder_id":"folder"} {}`, false},
		{"too-large", strings.Repeat(" ", (64<<10)+1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "drive.json")
			if err := os.WriteFile(path, []byte(tc.body), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := readDriveBodyConfig(path)
			if (err == nil) != tc.ok {
				t.Fatalf("valid=%t err=%v", tc.ok, err)
			}
		})
	}
}

func TestDriveBackendBindingRejectsConfigurationChanges(t *testing.T) {
	ctx := context.Background()
	backend := &providerObservationBackend{now: time.Unix(1, 0)}
	store := &sweepObservationStore{backend: backend}
	first := []byte(`{"provider":"drive","folder_id":"folder","account_id":"account"}`)
	if err := bindRevisionBodyBackend(ctx, store, first); err != nil {
		t.Fatal(err)
	}
	if err := bindRevisionBodyBackend(ctx, store, bytes.Clone(first)); err != nil {
		t.Fatal(err)
	}
	for _, changed := range []string{
		`{"provider":"native"}`,
		`{"provider":"drive","folder_id":"elsewhere","account_id":"account"}`,
		`{"provider":"drive","folder_id":"folder","account_id":"other"}`,
	} {
		if err := bindRevisionBodyBackend(ctx, store, []byte(changed)); err == nil {
			t.Fatal("changed backend was accepted")
		}
	}
	got, err := store.Load(ctx)
	if err != nil || !bytes.Equal(got.Body, first) {
		t.Fatalf("binding changed: %v", err)
	}
}

func TestDriveMetadataGuardRejectsExistingRevisions(t *testing.T) {
	ctx := context.Background()
	index, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "metadata"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = index.Close() })
	if err := ensureEmptyDriveMetadata(ctx, index); err != nil {
		t.Fatalf("fresh schema rejected: %v", err)
	}
	objects := &revisionTestObjects{objects: make(map[string][]byte)}
	revisions, err := newRevisionStore(ctx, index, objects)
	if err != nil {
		t.Fatal(err)
	}
	if err := ensureEmptyDriveMetadata(ctx, index); err != nil {
		t.Fatalf("empty revision schema rejected: %v", err)
	}
	if _, err := (artifactStore{index: revisions}).append(ctx, "w", "pages", "home", "", "write-home", "tester", []byte("existing native body")); err != nil {
		t.Fatal(err)
	}
	if err := ensureEmptyDriveMetadata(ctx, index); err == nil {
		t.Fatal("new Drive backend accepted existing revision metadata")
	}
}

func TestDriveBackendBindingConcurrentProvidersHaveOneWinner(t *testing.T) {
	ctx := context.Background()
	store := &sweepObservationStore{backend: &providerObservationBackend{now: time.Unix(1, 0)}}
	bindings := [][]byte{[]byte(`{"provider":"native"}`), []byte(`{"provider":"drive","folder_id":"folder","account_id":"account"}`)}
	const nodes = 6
	start := make(chan struct{})
	results := make(chan struct {
		provider int
		err      error
	}, nodes)
	var group sync.WaitGroup
	for node := range nodes {
		group.Add(1)
		go func(provider int) {
			defer group.Done()
			<-start
			results <- struct {
				provider int
				err      error
			}{provider, bindRevisionBodyBackend(ctx, store, bindings[provider])}
		}(node % len(bindings))
	}
	close(start)
	group.Wait()
	close(results)
	winner, err := store.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for result := range results {
		expected := bytes.Equal(winner.Body, bindings[result.provider])
		if (result.err == nil) != expected {
			t.Fatalf("provider=%d accepted=%t expected=%t err=%v", result.provider, result.err == nil, expected, result.err)
		}
	}
}
