package artifact

import (
	"testing"
	"time"
)

func TestMaintenanceGCConfig(t *testing.T) {
	if _, enabled, err := maintenanceGCConfig("", ""); err != nil || enabled {
		t.Fatalf("default config: enabled=%v err=%v", enabled, err)
	}
	config, enabled, err := maintenanceGCConfig("2h", "17")
	if err != nil || !enabled || config.Interval != 2*time.Hour || config.Limit != 17 {
		t.Fatalf("configured GC: %+v enabled=%v err=%v", config, enabled, err)
	}
	for _, test := range []struct{ interval, limit string }{
		{"-1s", ""}, {"invalid", ""}, {"1h", "0"},
	} {
		if _, _, err := maintenanceGCConfig(test.interval, test.limit); err == nil {
			t.Fatalf("accepted invalid GC config: %+v", test)
		}
	}
}
