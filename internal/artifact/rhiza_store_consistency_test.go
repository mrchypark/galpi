package artifact

import (
	"testing"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestRhizaStoreReadConsistency(t *testing.T) {
	for _, test := range []struct {
		name  string
		local bool
		want  string
	}{
		{name: "local", local: true, want: rhiza.ConsistencyLocal},
		{name: "non-local", want: rhiza.ConsistencyLinearizable},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := &rhizaStore{local: test.local}
			if got := store.readConsistency(); got != test.want {
				t.Fatalf("read consistency = %q, want %q", got, test.want)
			}
		})
	}
}

func TestRhizaUsableResolutionDependsOnDurabilityMode(t *testing.T) {
	result := rhiza.ResolveExecuteResult{
		State:      network.ResolveExecuteRetained,
		Durability: network.ResolveExecuteDurabilityNotConfigured,
		Receipt:    &rhiza.MutationReceipt{Status: rhiza.MutationCommitted},
	}
	if !(&rhizaStore{durability: rhiza.ObjectStoreDurabilityAsync}).usableResolution(result) {
		t.Fatal("async mode rejected a retained commit without an archive barrier")
	}
	if (&rhizaStore{durability: rhiza.ObjectStoreDurabilityBeforeAck}).usableResolution(result) {
		t.Fatal("before-ack mode accepted a commit without its archive barrier")
	}
	result.Durability = network.ResolveExecuteDurabilityUnknown
	if (&rhizaStore{durability: rhiza.ObjectStoreDurabilityAsync}).usableResolution(result) {
		t.Fatal("async mode accepted unknown durability")
	}
}
