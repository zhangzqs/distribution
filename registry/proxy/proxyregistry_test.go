package proxy

import (
	"strings"
	"testing"

	"github.com/distribution/distribution/v3"
	"github.com/distribution/distribution/v3/configuration"
	"github.com/distribution/distribution/v3/registry/storage"
	"github.com/distribution/distribution/v3/registry/storage/driver/inmemory"
)

func TestProxyExpiryRequiresLocalStorage(t *testing.T) {
	ctx := t.Context()
	d := inmemory.New()
	local, err := storage.NewRegistry(ctx, d, storage.EnableDelete)
	if err != nil {
		t.Fatal(err)
	}
	wrapped := struct{ distribution.Namespace }{local}
	cfg := configuration.Proxy{RemoteURL: "https://upstream.example.org"}
	if _, err := NewRegistryPullThroughCache(ctx, wrapped, d, cfg, nil); err == nil || !strings.Contains(err.Error(), "proxy.WithCache") {
		t.Fatalf("expected missing WithCache error, got %v", err)
	}
}

func TestProxyingRegistryCloseWithoutScheduler(t *testing.T) {
	pr := &proxyingRegistry{
		scheduler: nil,
	}

	// verify that `Close()` does not panic when the scheduler is nil
	err := pr.Close()
	if err != nil {
		t.Fatalf("Close() returned unexpected error: %v", err)
	}
}
