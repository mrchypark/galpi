package artifact

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

const maxConfiguredBodyBytes int64 = 1 << 30

func artifactRevisionBodyLimit() (int64, error) {
	return artifactBodyLimit("ARTIFACT_REVISION_MAX_BYTES", revisionObjectLimit)
}

func artifactBlobBodyLimit() (int64, error) {
	return artifactBodyLimit("ARTIFACT_BLOB_MAX_BYTES", rawObjectLimit)
}

func artifactBodyLimit(name string, defaultValue int64) (int64, error) {
	value, present := os.LookupEnv(name)
	if !present {
		return defaultValue, nil
	}
	value = strings.TrimSpace(value)
	limit, err := strconv.ParseInt(value, 10, 64)
	if err != nil || limit < 1 || limit > maxConfiguredBodyBytes {
		return 0, fmt.Errorf("%s must be an integer from 1 to %d bytes", name, maxConfiguredBodyBytes)
	}
	return limit, nil
}
