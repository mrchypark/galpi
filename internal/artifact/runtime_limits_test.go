package artifact

import (
	"testing"
	"time"
)

func TestRevisionUploadRuntimeLimitsFromEnv(t *testing.T) {
	t.Setenv("ARTIFACT_REVISION_UPLOAD_TIMEOUT", "2m")
	t.Setenv("ARTIFACT_REVISION_UPLOAD_CONCURRENCY", "2")
	got, err := revisionUploadRuntimeLimitsFromEnv()
	if err != nil || got.Timeout != 2*time.Minute || got.Concurrency != 2 {
		t.Fatalf("limits=%+v err=%v", got, err)
	}
}

func TestRevisionUploadRuntimeLimitsRejectInvalidValues(t *testing.T) {
	for _, test := range []struct{ name, key, value string }{{"timeout", "ARTIFACT_REVISION_UPLOAD_TIMEOUT", "31m"}, {"short timeout", "ARTIFACT_REVISION_UPLOAD_TIMEOUT", "1ns"}, {"concurrency", "ARTIFACT_REVISION_UPLOAD_CONCURRENCY", "129"}, {"noninteger", "ARTIFACT_REVISION_UPLOAD_CONCURRENCY", "many"}} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv(test.key, test.value)
			if _, err := revisionUploadRuntimeLimitsFromEnv(); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}
