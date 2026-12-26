package artifact

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultRevisionUploadTimeout     = 30 * time.Minute
	defaultRevisionUploadConcurrency = 32
	minRevisionUploadTimeout         = time.Second
	maxRevisionUploadTimeout         = 30 * time.Minute
	maxRevisionUploadConcurrency     = 128
)

type revisionUploadRuntimeLimits struct {
	Timeout     time.Duration
	Concurrency int
}

func revisionUploadRuntimeLimitsFromEnv() (revisionUploadRuntimeLimits, error) {
	limits := revisionUploadRuntimeLimits{Timeout: defaultRevisionUploadTimeout, Concurrency: defaultRevisionUploadConcurrency}
	if value, ok := os.LookupEnv("ARTIFACT_REVISION_UPLOAD_TIMEOUT"); ok {
		parsed, err := time.ParseDuration(strings.TrimSpace(value))
		if err != nil || parsed < minRevisionUploadTimeout || parsed > maxRevisionUploadTimeout {
			return revisionUploadRuntimeLimits{}, fmt.Errorf("ARTIFACT_REVISION_UPLOAD_TIMEOUT must be a duration from %s to %s", minRevisionUploadTimeout, maxRevisionUploadTimeout)
		}
		limits.Timeout = parsed
	}
	if value, ok := os.LookupEnv("ARTIFACT_REVISION_UPLOAD_CONCURRENCY"); ok {
		parsed, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil || parsed < 1 || parsed > maxRevisionUploadConcurrency {
			return revisionUploadRuntimeLimits{}, fmt.Errorf("ARTIFACT_REVISION_UPLOAD_CONCURRENCY must be an integer from 1 to %d", maxRevisionUploadConcurrency)
		}
		limits.Concurrency = parsed
	}
	return limits, nil
}
