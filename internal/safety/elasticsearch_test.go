package safety

import (
	"context"
	"fmt"
	api "github.com/thallesdaniell/elasticsearch-queue-autoscaler/api/v1alpha1"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestSafety(t *testing.T) {
	for _, tc := range []struct {
		name, health, fs, shards string
		bad                      bool
	}{
		{"healthy", `{"status":"green","number_of_nodes":1}`, `{"_nodes":{"failed":0},"nodes":{"a":{"roles":["data_hot"],"fs":{"data":[{"total_in_bytes":100,"available_in_bytes":50}]}}}}`, `[{"node":"a","state":"STARTED"}]`, false},
		{"red", `{"status":"red","number_of_nodes":1}`, `{}`, `[]`, true},
		{"relocating", `{"status":"green","number_of_nodes":1,"relocating_shards":1}`, `{}`, `[]`, true},
		{"full disk", `{"status":"green","number_of_nodes":1}`, `{"nodes":{"a":{"roles":["data"],"fs":{"data":[{"total_in_bytes":100,"available_in_bytes":1}]}}}}`, `[]`, true},
		{"missing stats", `{"status":"green","number_of_nodes":1}`, `{}`, `[]`, true},
		{"too many shards", `{"status":"green","number_of_nodes":1}`, `{"nodes":{"a":{"roles":["data"],"fs":{"data":[{"total_in_bytes":100,"available_in_bytes":50}]}}}}`, `[{"node":"a","state":"STARTED"},{"node":"a","state":"STARTED"}]`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "ApiKey test-key" {
					t.Error("missing auth")
				}
				switch r.URL.Path {
				case "/_cluster/health":
					fmt.Fprint(w, tc.health)
				case "/_nodes/stats/fs":
					fmt.Fprint(w, tc.fs)
				default:
					fmt.Fprint(w, tc.shards)
				}
			}))
			defer srv.Close()
			p := filepath.Join(t.TempDir(), "key")
			_ = os.WriteFile(p, []byte("test-key"), 0600)
			c := &Elasticsearch{Client: srv.Client(), APIKeyFile: p}
			e := c.Check(context.Background(), srv.URL, api.Safety{RequiredHealth: "green", MaxDiskUsedPercent: 90, MaxShardsPerNode: 1}, 1)
			if (e != nil) != tc.bad {
				t.Fatal(e)
			}
		})
	}
}

func TestState(t *testing.T) {
	stats := `{"_nodes":{"failed":0},"nodes":{
"x1":{"name":"es-es-data-1","attributes":{"zone":"b"},"fs":{"total":{"total_in_bytes":100,"available_in_bytes":40}},"jvm":{"mem":{"heap_used_in_bytes":3,"heap_max_in_bytes":10}},"os":{"cpu":{"percent":12}}},
"x0":{"name":"es-es-data-0","attributes":{"zone":"a"},"fs":{"total":{"total_in_bytes":100,"available_in_bytes":70}},"jvm":{"mem":{"heap_used_in_bytes":8,"heap_max_in_bytes":10,"pools":{"young":{"used_in_bytes":6},"old":{"used_in_bytes":2}}}},"os":{"cpu":{"percent":5}},"indices":{"store":{"size_in_bytes":25}}},
"x2":{"name":"es-es-data-hot-0","attributes":{"zone":"a"},"fs":{"total":{"total_in_bytes":100,"available_in_bytes":0}},"jvm":{"mem":{"heap_used_in_bytes":9,"heap_max_in_bytes":10}},"os":{"cpu":{"percent":99}}},
"m":{"name":"es-es-masters-0","attributes":{},"fs":{"total":{"total_in_bytes":1,"available_in_bytes":1}},"jvm":{"mem":{"heap_used_in_bytes":1,"heap_max_in_bytes":1}},"os":{"cpu":{"percent":1}}}}}`
	shards := `[
{"index":"contacts","shard":"0","prirep":"p","state":"STARTED","node":"es-es-data-0","store":"700"},
{"index":"contacts","shard":"0","prirep":"r","state":"STARTED","node":"es-es-data-1","store":"650"},
{"index":"percolates","shard":"0","prirep":"p","state":"RELOCATING","node":"es-es-data-1 -> 10.0.0.9 abc es-es-data-0","store":"90"},
{"index":"percolates","shard":"0","prirep":"r","state":"STARTED","node":"es-es-data-0","store":"90"},
{"index":"percolates","shard":"0","prirep":"r","state":"UNASSIGNED","node":null,"store":null},
{"index":"logs","shard":"0","prirep":"p","state":"STARTED","node":"es-es-data-hot-0","store":"5"},
{"index":"logs","shard":"0","prirep":"r","state":"STARTED","node":"es-es-data-hot-0","store":"5"},
{"index":"logs","shard":"0","prirep":"r","state":"STARTED","node":"es-es-data-hot-0","store":"5"},
{"index":"logs","shard":"0","prirep":"r","state":"STARTED","node":"es-es-data-hot-0","store":"5"}]`
	ilm := `{"indices":{"contacts":{"managed":true,"action":"forcemerge","step":"forcemerge"},"percolates":{"managed":true,"action":"complete","step":"complete"},"logs":{"managed":true,"action":"shrink","step":"shrink"}}}`
	for _, tc := range []struct {
		name, settings string
		zone           string
		awareness      bool
	}{
		{"no awareness", `{"persistent":{},"transient":{}}`, "", false},
		{"awareness", `{"persistent":{"cluster.routing.allocation.awareness.attributes":"zone"},"transient":{}}`, "zone=a", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/_cluster/health":
					fmt.Fprint(w, `{"status":"yellow","relocating_shards":1,"unassigned_shards":1}`)
				case "/_cluster/settings":
					fmt.Fprint(w, tc.settings)
				case "/_nodes/stats/fs,jvm,os,indices":
					fmt.Fprint(w, stats)
				case "/_cat/shards":
					fmt.Fprint(w, shards)
				case "/_all/_ilm/explain":
					fmt.Fprint(w, ilm)
				default:
					t.Errorf("unexpected path %s", r.URL.Path)
					w.WriteHeader(404)
				}
			}))
			defer srv.Close()
			p := filepath.Join(t.TempDir(), "key")
			_ = os.WriteFile(p, []byte("test-key"), 0600)
			c := &Elasticsearch{Client: srv.Client(), APIKeyFile: p}
			s, e := c.State(context.Background(), srv.URL, "es-es-data-")
			if e != nil {
				t.Fatal(e)
			}
			if s.Health != "yellow" || s.RelocatingShards != 1 || s.UnassignedShards != 1 || s.ObservedAt.IsZero() || s.AwarenessEnabled != tc.awareness {
				t.Fatalf("health: %+v", s)
			}
			if len(s.Nodes) != 2 || s.Nodes[0].Name != "es-es-data-0" || s.Nodes[1].Name != "es-es-data-1" {
				t.Fatalf("nodes must be this NodeSet only, by ordinal: %+v", s.Nodes)
			}
			n := s.Nodes[0]
			if n.DiskUsedBytes != 30 || n.DiskTotalBytes != 100 || n.HeapUsedBytes != 2 || n.StoreBytes != 25 || n.CPUPercent != 5 || n.Shards != 2 || n.LargestShardBytes != 700 || n.Zone != tc.zone {
				t.Fatalf("node 0: %+v", n)
			}
			if s.Nodes[1].HeapUsedBytes != 3 {
				t.Fatalf("without pools the heap falls back to total: %+v", s.Nodes[1])
			}
			if s.Nodes[1].Shards != 2 || s.Nodes[1].LargestShardBytes != 650 {
				t.Fatalf("relocating shard must count on its source: %+v", s.Nodes[1])
			}
			// percolates has 3 copies (one unassigned); logs has 4 but lives on another NodeSet.
			if s.MaxIndexReplicas != 2 {
				t.Fatalf("MaxIndexReplicas=%d", s.MaxIndexReplicas)
			}
			if s.ILMMovingIndices != 1 {
				t.Fatalf("ILMMovingIndices=%d, want only contacts", s.ILMMovingIndices)
			}
		})
	}
}

func TestStateFailsClosed(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/_cluster/health":
			fmt.Fprint(w, `{"status":"green"}`)
		case "/_cluster/settings":
			fmt.Fprint(w, `{}`)
		case "/_nodes/stats/fs,jvm,os,indices":
			fmt.Fprint(w, `{"_nodes":{"failed":0},"nodes":{}}`)
		case "/_cat/shards":
			fmt.Fprint(w, `[]`)
		default: // _ilm/explain without view_index_metadata
			w.WriteHeader(403)
		}
	}))
	defer srv.Close()
	p := filepath.Join(t.TempDir(), "key")
	_ = os.WriteFile(p, []byte("test-key"), 0600)
	c := &Elasticsearch{Client: srv.Client(), APIKeyFile: p}
	if _, e := c.State(context.Background(), srv.URL, "es-es-data-"); e == nil {
		t.Fatal("missing ILM permission must fail")
	}
}
