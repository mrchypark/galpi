package artifact

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

const maxConfiguredBodyBytes int64 = 1 << 30

// maxConfiguredBlobBytes follows the S3 multipart object ceiling. Revision
// bodies and verified blob reads keep the smaller 1 GiB hard maximum.
const maxConfiguredBlobBytes int64 = 5 << 40

func artifactRevisionBodyLimit() (int64, error) {
	return artifactBodyLimit("ARTIFACT_REVISION_MAX_BYTES", revisionObjectLimit)
}

func artifactBlobBodyLimit() (int64, error) {
	return artifactBodyLimitUpTo("ARTIFACT_BLOB_MAX_BYTES", rawObjectLimit, maxConfiguredBlobBytes)
}

func artifactBodyLimit(name string, defaultValue int64) (int64, error) {
	return artifactBodyLimitUpTo(name, defaultValue, maxConfiguredBodyBytes)
}

func artifactBodyLimitUpTo(name string, defaultValue, maximum int64) (int64, error) {
	value, present := os.LookupEnv(name)
	if !present {
		return defaultValue, nil
	}
	value = strings.TrimSpace(value)
	limit, err := strconv.ParseInt(value, 10, 64)
	if err != nil || limit < 1 || limit > maximum {
		return 0, fmt.Errorf("%s must be an integer from 1 to %d bytes", name, maximum)
	}
	return limit, nil
}
