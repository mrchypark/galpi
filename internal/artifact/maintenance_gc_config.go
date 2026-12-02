package artifact

import (
	"errors"
	"strconv"
	"strings"
	"time"
)

// MaintenanceGCConfig configures the live generation collector.
type MaintenanceGCConfig struct {
	Limit    int
	Interval time.Duration
}

// An empty interval keeps automatic collection disabled during upgrades.
func maintenanceGCConfig(intervalValue, limitValue string) (MaintenanceGCConfig, bool, error) {
	intervalValue = strings.TrimSpace(intervalValue)
	if intervalValue == "" {
		return MaintenanceGCConfig{}, false, nil
	}
	interval, err := time.ParseDuration(intervalValue)
	if err != nil || interval <= 0 {
		return MaintenanceGCConfig{}, false, errors.New("ARTIFACT_GC_INTERVAL must be a positive duration")
	}
	limit := 100
	if strings.TrimSpace(limitValue) != "" {
		limit, err = strconv.Atoi(strings.TrimSpace(limitValue))
		if err != nil || limit < 1 || limit > revisionBodyMetadataPageMaximum {
			return MaintenanceGCConfig{}, false, errors.New("ARTIFACT_GC_LIMIT must be between 1 and 1000")
		}
	}
	return MaintenanceGCConfig{Limit: limit, Interval: interval}, true, nil
}
