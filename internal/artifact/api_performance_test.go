package artifact

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/mrchypark/rhiza"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
)

const apiPerfRounds = 3
const apiPerfIterations = 5

var apiPerfSizes = []int{1 << 20, 3 << 20}
var apiPerfProviders = []string{"S3", "GCS", "AZURE"}
var apiPerfDurabilities = []string{"async", "before-ack"}
var apiPerfOperations = []string{
	"revision_write", "revision_update", "revision_retry", "revision_read", "operation_lookup",
	"head", "versions", "artifact_list",
	"blob_write", "blob_retry", "blob_read", "blob_range",
	"collection_upsert", "collection_get", "collection_list",
	"collection_blob_write", "collection_blob_read", "artifact_blob_ref_write",
	"release_create", "release_read", "release_activate", "rollback", "active", "history", "release_list",
	"metrics", "readyz",
}

type apiPerfObservation struct {
	Operation        string `json:"operation"`
	Node             int    `json:"node"`
	BytesTransferred int64  `json:"bytes_transferred"`
	Status           int    `json:"status"`
	ElapsedNS        int64  `json:"elapsed_ns"`
}

type apiPerfSample struct {
	apiPerfObservation
	Provider   string `json:"provider"`
	Durability string `json:"durability"`
	Round      int    `json:"round"`
	Iteration  int    `json:"iteration"`
	SizeBytes  int    `json:"size_bytes"`
}

// This test is opt-in: the Docker harness supplies isolated emulators and saves
// raw evidence before deleting its disposable network, containers, and volumes.
func TestArtifactAPIPerformance(t *testing.T) {
	if os.Getenv("ARTIFACT_TEST_API_PERFORMANCE") != "1" {
		t.Skip("requires the isolated API performance harness")
	}
	if os.Getenv("ARTIFACT_TEST_CLOUD_CONTRACT") != "1" {
		t.Fatal("isolated cloud contract mode is required")
	}
	endpoints := make(map[string]*url.URL)
	for _, provider := range apiPerfProviders {
		raw := os.Getenv("ARTIFACT_TEST_" + provider + "_ENDPOINT")
		endpoint, err := url.Parse(raw)
		if err != nil || endpoint.Scheme != "http" || endpoint.User != nil || endpoint.Path != "" || endpoint.RawPath != "" || endpoint.RawQuery != "" || endpoint.ForceQuery || endpoint.Fragment != "" || endpoint.Port() == "" || net.ParseIP(endpoint.Hostname()) == nil || !net.ParseIP(endpoint.Hostname()).IsLoopback() {
			t.Fatalf("%s endpoint must be explicit loopback HTTP with port", provider)
		}
		endpoints[provider] = endpoint
	}
	output := os.Getenv("ARTIFACT_TEST_API_PERF_OUTPUT")
	if !filepath.IsAbs(output) || filepath.Clean(output) == string(filepath.Separator) {
		t.Fatal("an absolute private performance output directory is required")
	}
	if err := os.Mkdir(output, 0o700); err != nil {
		t.Fatal(err)
	}
	source := os.Getenv("ARTIFACT_TEST_SOURCE_SHA")
	if (len(source) != 40 && len(source) != 64) || strings.Trim(source, "0123456789abcdef") != "" {
		t.Fatal("source commit is required")
	}
	metadata := map[string]any{
		"schema_version": 1, "profile": "full", "source_commit": source,
		"rhiza_mode": "cluster", "nodes": 3, "providers": apiPerfProviders, "durabilities": apiPerfDurabilities,
		"sizes_bytes": apiPerfSizes, "rounds": apiPerfRounds, "iterations": apiPerfIterations, "warmup_iterations": 1,
		"concurrency": 1, "blob_cache_bytes": 0, "operations": apiPerfOperations,
		"go_version": runtime.Version(), "goos": runtime.GOOS, "goarch": runtime.GOARCH, "cpu_count": runtime.NumCPU(), "gomaxprocs": runtime.GOMAXPROCS(0), "gogc": os.Getenv("GOGC"),
		"request_timeout_seconds": 30, "temp_directory": os.TempDir(), "network": "neutral fourth runner container; one proxy process forwards three loopback listeners to the isolated provider containers", "http": "plaintext loopback with keepalive; complete response validation included",
	}
	cpu, _ := os.ReadFile("/proc/cpuinfo")
	for _, line := range strings.Split(string(cpu), "\n") {
		if strings.HasPrefix(line, "model name") || strings.HasPrefix(line, "Hardware") {
			if _, v, ok := strings.Cut(line, ":"); ok {
				metadata["cpu_model"] = strings.TrimSpace(v)
				break
			}
		}
	}
	data, err := json.MarshalIndent(metadata, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(output, "metadata.json"), append(data, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(filepath.Join(output, "samples.jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := file.Close(); err != nil {
			t.Error(err)
		}
	}()
	encoder := json.NewEncoder(file)
	count := 0
	t.Setenv("ARTIFACT_REVISION_MAX_BYTES", "3145728")
	t.Setenv("ARTIFACT_BLOB_MAX_BYTES", "268435456")
	t.Setenv("ARTIFACT_BLOB_CACHE_BYTES", "0")
	t.Setenv("ARTIFACT_REVISION_UPLOAD_CONCURRENCY", "1")
	t.Setenv("ARTIFACT_REVISION_UPLOAD_TIMEOUT", "30m")
	for round := 0; round < apiPerfRounds; round++ {
		// Rotate both provider order and durability order to limit order bias.
		for modeIndex := 0; modeIndex < len(apiPerfDurabilities); modeIndex++ {
			mode := apiPerfDurabilities[(modeIndex+round)%len(apiPerfDurabilities)]
			for providerIndex := 0; providerIndex < len(apiPerfProviders); providerIndex++ {
				provider := apiPerfProviders[(providerIndex+round)%len(apiPerfProviders)]
				name := fmt.Sprintf("round-%d/%s/%s", round, mode, provider)
				if !t.Run(name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
					t.Cleanup(cancel)
					bucket := fmt.Sprintf("galpi-api-perf-%d", time.Now().UnixNano())
					fields := artifactRecoveryCloudConfig(t, ctx, provider, endpoints[provider], bucket)
					raw, err := json.Marshal(fields)
					if err != nil {
						t.Fatal(err)
					}
					var cfg rhiza.Config
					if err := json.Unmarshal(raw, &cfg); err != nil {
						t.Fatal(err)
					}
					cfg.ObjStorePrefix = "api-performance-archive"
					cfg.ObjStoreDurability = rhiza.ObjectStoreDurability(mode)
					t.Cleanup(func() { apiPerfCleanupBucket(t, provider, endpoints[provider], cfg) })
					urls := apiPerfCluster(t, ctx, cfg, fmt.Sprintf("api-perf-%s-%d-%d", strings.ToLower(provider), round, modeIndex))
					workload := newAPIPerformanceWorkload(t, ctx, urls)
					for sizeIndex, size := range apiPerfSizes {
						workload.Run(fmt.Sprintf("warm-%d", sizeIndex), size, 128+sizeIndex, (round+sizeIndex)%3, nil)
						for iteration := 0; iteration < apiPerfIterations; iteration++ {
							emitted := 0
							workload.Run(fmt.Sprintf("sample-%d-%d", sizeIndex, iteration), size, iteration, (round+iteration+sizeIndex)%3, func(observation apiPerfObservation) {
								if emitted >= len(apiPerfOperations) || observation.Operation != apiPerfOperations[emitted] || observation.ElapsedNS <= 0 {
									t.Fatalf("invalid performance observation: %+v", observation)
								}
								sample := apiPerfSample{apiPerfObservation: observation, Provider: provider, Durability: mode, Round: round, Iteration: iteration, SizeBytes: size}
								if err := encoder.Encode(sample); err != nil {
									t.Fatal(err)
								}
								emitted++
								count++
							})
							if emitted != len(apiPerfOperations) {
								t.Fatalf("incomplete case: %d observations", emitted)
							}
						}
					}
				}) {
					t.Fatalf("API performance group %s failed; comparison is incomplete", name)
				}
			}
		}
	}
	expected := len(apiPerfProviders) * len(apiPerfDurabilities) * apiPerfRounds * len(apiPerfSizes) * apiPerfIterations * len(apiPerfOperations)
	if count != expected {
		t.Fatalf("samples=%d want=%d", count, expected)
	}
	t.Logf("recorded %d complete HTTP samples", count)
}

func apiPerfCluster(t *testing.T, ctx context.Context, base rhiza.Config, clusterID string) []string {
	t.Helper()
	const contentPrefix = "api-performance-content"
	members := make([]rhiza.Member, 3)
	configs := make([]rhiza.Config, 3)
	for i := range configs {
		cfg := base
		cfg.ClusterID = clusterID
		cfg.NodeID = fmt.Sprintf("api-node-%d", i+1)
		cfg.DataDir = filepath.Join(t.TempDir(), "rhiza")
		cfg.PeerAddr = artifactHAFreeUDPAddr(t)
		cfg.PeerToken = fmt.Sprintf("isolated-api-performance-peer-%d", i+1)
		cfg.AdminToken = "isolated-api-performance-admin"
		configs[i] = cfg
		members[i] = rhiza.Member{ID: rhiza.NodeID(cfg.NodeID), PeerURL: "quic://" + cfg.PeerAddr, PublicKey: rhiza.PeerPublicKey(clusterID, cfg.NodeID, cfg.PeerToken)}
	}
	stores := make([]*rhizaStore, 3)
	servers := make([]*httptest.Server, 3)
	var bodyClosers []io.Closer
	var blobs []io.Closer
	// Cleanup runs before the group removes its provider bucket or temporary data.
	t.Cleanup(func() {
		for _, server := range servers {
			if server != nil {
				server.Close()
			}
		}
		for _, blob := range blobs {
			if err := blob.Close(); err != nil {
				t.Error(err)
			}
		}
		var wg sync.WaitGroup
		for _, store := range stores {
			if store != nil {
				wg.Add(1)
				go func(s *rhizaStore) {
					defer wg.Done()
					if err := s.Close(); err != nil {
						t.Error(err)
					}
				}(store)
			}
		}
		wg.Wait()
		for _, closer := range bodyClosers {
			if err := closer.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	errorsByNode := make([]error, 3)
	var wg sync.WaitGroup
	for i := range configs {
		configs[i].Members = members
		if err := validateArtifactRuntimeConfig(configs[i], contentPrefix); err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func(i int) { defer wg.Done(); stores[i], errorsByNode[i] = openRhizaConfigured(ctx, configs[i]) }(i)
	}
	wg.Wait()
	for i, err := range errorsByNode {
		if err != nil {
			t.Fatalf("open HA node %d: %v", i+1, err)
		}
	}
	waitForArtifactHAQuorum(t, ctx, stores...)
	urls := make([]string, 3)
	for i := range configs {
		index, closer, err := newSharedRevisionStore(ctx, stores[i], configs[i], contentPrefix)
		if err != nil {
			t.Fatal(err)
		}
		if closer != nil {
			bodyClosers = append(bodyClosers, closer)
		}
		blob, err := newBlobHTTPHandler(index.objects)
		if err != nil {
			t.Fatal(err)
		}
		blobs = append(blobs, blob)
		var verifyBlob func(context.Context, string, string) (int64, error)
		if statter, ok := blob.(interface {
			statBlob(context.Context, string, string) (int64, error)
		}); ok {
			verifyBlob = statter.statBlob
		}
		handler, releases, err := artifactServiceHandlerWithBlobs(ctx, index, stores[i], blob, verifyBlob)
		if err != nil {
			t.Fatal(err)
		}
		mux := http.NewServeMux()
		mux.Handle("/api/v1/blobs/", blob)
		mux.Handle("/api/v1/maintenance/peers/", peerRecoveryHTTPHandler(index))
		mux.Handle("/", handler)
		server := httptest.NewUnstartedServer(artifactRuntimeHandler(mux, stores[i], index, releases))
		server.Config.ReadHeaderTimeout = 5 * time.Second
		server.Config.ReadTimeout = 30 * time.Second
		server.Config.IdleTimeout = 60 * time.Second
		server.Start()
		servers[i] = server
		urls[i] = server.URL
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/readyz", nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := server.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		_, readErr := io.Copy(io.Discard, response.Body)
		closeErr := response.Body.Close()
		if response.StatusCode != http.StatusOK || readErr != nil || closeErr != nil {
			t.Fatalf("node %d not ready: %d %v %v", i+1, response.StatusCode, readErr, closeErr)
		}
	}
	return urls
}

func apiPerfCleanupBucket(t *testing.T, provider string, endpoint *url.URL, cfg rhiza.Config) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	switch provider {
	case "S3":
		client, err := minio.New(endpoint.Host, &minio.Options{Creds: credentials.NewStaticV4("test", "test", ""), Region: "us-east-1"})
		if err != nil {
			t.Error(err)
			return
		}
		artifactHACleanupBucket(t, client, cfg.ObjStoreBucket)
	case "GCS":
		client, err := storage.NewClient(ctx, option.WithoutAuthentication())
		if err != nil {
			t.Error(err)
			return
		}
		defer client.Close()
		bucket := client.Bucket(cfg.ObjStoreBucket)
		objects := bucket.Objects(ctx, nil)
		for {
			object, err := objects.Next()
			if err == iterator.Done {
				break
			}
			if err != nil {
				t.Error(err)
				return
			}
			if err := bucket.Object(object.Name).Delete(ctx); err != nil {
				t.Error(err)
				return
			}
		}
		if err := bucket.Delete(ctx); err != nil {
			t.Error(err)
		}
	case "AZURE":
		client, err := azblob.NewClientFromConnectionString(cfg.ObjStoreAzureConnectionString, nil)
		if err != nil {
			t.Error(err)
			return
		}
		pager := client.NewListBlobsFlatPager(cfg.ObjStoreBucket, nil)
		for pager.More() {
			page, err := pager.NextPage(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			if page.Segment == nil {
				t.Error("missing Azure list segment")
				return
			}
			for _, object := range page.Segment.BlobItems {
				if object.Name == nil {
					t.Error("missing Azure blob name")
					return
				}
				if _, err := client.DeleteBlob(ctx, cfg.ObjStoreBucket, *object.Name, nil); err != nil {
					t.Error(err)
					return
				}
			}
		}
		if _, err := client.DeleteContainer(ctx, cfg.ObjStoreBucket, nil); err != nil {
			t.Error(err)
		}
	}
}
