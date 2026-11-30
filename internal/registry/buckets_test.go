package registry

import (
	"context"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/testnats"
)

func openRegistryNATS(t *testing.T) (*testnats.Server, *natsx.Conn) {
	t.Helper()
	server := testnats.Start(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := natsx.OpenRole(ctx, natsx.Config{
		URL: server.URL(), User: testnats.User, Password: testnats.Password,
		Stream: "AEGIS", KVBucket: "aegis", RecordsBucket: "aegis_records", Replicas: 1,
	}, natsx.RoleHost)
	requireNoError(t, err)
	t.Cleanup(conn.Close)
	return server, conn
}

func TestREG1RegistryAndCatalogBuckets(t *testing.T) {
	t.Run("Buckets ensured", func(t *testing.T) {
		server, conn := openRegistryNATS(t)
		for _, test := range []struct {
			stream  string
			maxAge  time.Duration
			history int
		}{
			{stream: "KV_aegis_registry", maxAge: 120 * time.Second, history: 1},
			{stream: "KV_aegis_catalog", maxAge: 0, history: 5},
		} {
			var response struct {
				Config struct {
					Storage  string        `json:"storage"`
					MaxAge   time.Duration `json:"max_age"`
					History  int           `json:"max_msgs_per_subject"`
					Replicas int           `json:"num_replicas"`
				} `json:"config"`
			}
			// OpenRole must create both stores before RegisterEffector runs.
			requireNoError(t, server.JS("STREAM.INFO."+test.stream, nil, &response))
			if response.Config.Storage != "file" || response.Config.MaxAge != test.maxAge || response.Config.History != test.history || response.Config.Replicas != 1 {
				t.Fatalf("%s settings = %+v", test.stream, response.Config)
			}
		}
		registryStore, catalogStore, err := StoresFromNATS(conn)
		requireNoError(t, err)
		if registryStore == nil || catalogStore == nil {
			t.Fatal("registry or catalog store is absent")
		}
		agent, err := NewAgentFromNATS(conn, testConfig(nil))
		requireNoError(t, err)
		manifest := testManifest("youtrack", "eff-a", "1.0.0")
		requireNoError(t, agent.RegisterEffector(context.Background(), manifest))
		_, err = registryStore.Get(context.Background(), "eff.youtrack.eff-a")
		requireNoError(t, err)
		_, err = catalogStore.Get(context.Background(), "manifest.youtrack")
		requireNoError(t, err)
		requireNoError(t, agent.Close(context.Background()))
	})
}
