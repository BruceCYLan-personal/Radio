package config

import (
	"path/filepath"
	"testing"

	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/topology"
)

func TestLoadSampleConfigAndApply(t *testing.T) {
	samplePath := filepath.Join("..", "..", "configs", "sample.json")
	cfg, err := Load(samplePath)
	if err != nil {
		t.Fatalf("Load(%s): %v", samplePath, err)
	}
	if cfg.FloorTimeoutMs != 2000 {
		t.Fatalf("expected floorTimeoutMs=2000, got %d", cfg.FloorTimeoutMs)
	}

	store := topology.NewStore()
	if err := cfg.ApplyToStore(store); err != nil {
		t.Fatalf("ApplyToStore: %v", err)
	}

	snap := store.Snapshot()
	if len(snap.Endpoints) != 3 {
		t.Fatalf("expected 3 endpoints, got %d", len(snap.Endpoints))
	}
	if len(snap.Groups) != 2 {
		t.Fatalf("expected 2 static groups, got %d", len(snap.Groups))
	}
	if len(snap.Patches) != 1 {
		t.Fatalf("expected 1 patch, got %d", len(snap.Patches))
	}
	if _, ok := store.LookupByNumber("001"); !ok {
		t.Fatalf("expected number '001' in shared namespace")
	}
}
