// Package safety verifies Elasticsearch directly through its read-only APIs.
package safety

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	api "github.com/thallesdaniell/elasticsearch-queue-autoscaler/api/v1alpha1"
	"github.com/thallesdaniell/elasticsearch-queue-autoscaler/internal/engine"
	"io"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

type Checker interface {
	Check(context.Context, string, api.Safety, int64) error
	// State collects what the ADR 0006 gates evaluate for the data nodes whose
	// names start with prefix (ECK names them <cluster>-es-<nodeSet>-<ordinal>).
	State(ctx context.Context, endpoint, prefix string) (*engine.ClusterState, error)
}
type Elasticsearch struct {
	Client     *http.Client
	APIKeyFile string
}

func New(caFile, keyFile string) (*Elasticsearch, error) {
	ca, e := os.ReadFile(caFile)
	if e != nil {
		return nil, e
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("invalid CA")
	}
	return &Elasticsearch{Client: &http.Client{Timeout: 15 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, APIKeyFile: keyFile}, nil
}
func (c *Elasticsearch) get(ctx context.Context, endpoint, path string, out any) error {
	key, e := os.ReadFile(c.APIKeyFile)
	if e != nil {
		return e
	}
	req, e := http.NewRequestWithContext(ctx, "GET", endpoint+path, nil)
	if e != nil {
		return e
	}
	req.Header.Set("Authorization", "ApiKey "+strings.TrimSpace(string(key)))
	res, e := c.Client.Do(req)
	if e != nil {
		return e
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		// The path names the API, so a 403 points at the missing privilege.
		return fmt.Errorf("Elasticsearch HTTP %d on %s", res.StatusCode, strings.SplitN(path, "?", 2)[0])
	}
	return json.NewDecoder(io.LimitReader(res.Body, 16<<20)).Decode(out)
}
func (c *Elasticsearch) Check(ctx context.Context, endpoint string, s api.Safety, expected int64) error {
	var h struct {
		Status       string `json:"status"`
		TimedOut     bool   `json:"timed_out"`
		Nodes        int64  `json:"number_of_nodes"`
		Relocating   int    `json:"relocating_shards"`
		Initializing int    `json:"initializing_shards"`
		Unassigned   int    `json:"unassigned_shards"`
	}
	if e := c.get(ctx, endpoint, "/_cluster/health", &h); e != nil {
		return e
	}
	if h.TimedOut || (h.Status != "green" && !(s.RequiredHealth == "yellow" && h.Status == "yellow")) || h.Nodes != expected || h.Relocating != 0 || h.Initializing != 0 {
		return fmt.Errorf("cluster not stable: health=%s nodes=%d relocating=%d initializing=%d", h.Status, h.Nodes, h.Relocating, h.Initializing)
	}
	var n struct {
		Summary struct {
			Failed int `json:"failed"`
		} `json:"_nodes"`
		Nodes map[string]struct {
			Roles []string `json:"roles"`
			FS    struct {
				Data []struct {
					Total     int64 `json:"total_in_bytes"`
					Available int64 `json:"available_in_bytes"`
				} `json:"data"`
			} `json:"fs"`
		} `json:"nodes"`
	}
	// Disk is evaluated per filesystem, rather than an average that can hide a full disk.
	if e := c.get(ctx, endpoint, "/_nodes/stats/fs", &n); e != nil {
		return e
	}
	if n.Summary.Failed != 0 || len(n.Nodes) != int(expected) {
		return fmt.Errorf("incomplete node statistics")
	}
	dataNodes := 0
	for _, node := range n.Nodes {
		if len(node.Roles) == 0 {
			return fmt.Errorf("missing node roles")
		}
		data := false
		for _, role := range node.Roles {
			if role == "data" || strings.HasPrefix(role, "data_") {
				data = true
			}
		}
		if !data {
			continue
		}
		dataNodes++
		if len(node.FS.Data) == 0 {
			return fmt.Errorf("missing data node filesystem")
		}
		for _, fs := range node.FS.Data {
			if fs.Total <= 0 || fs.Available < 0 || fs.Available > fs.Total || 100*(1-float64(fs.Available)/float64(fs.Total)) > float64(s.MaxDiskUsedPercent) {
				return fmt.Errorf("disk safety threshold exceeded")
			}
		}
	}
	if dataNodes == 0 {
		return fmt.Errorf("no data node statistics")
	}
	var shards []struct {
		Node  string `json:"node"`
		State string `json:"state"`
	}
	if e := c.get(ctx, endpoint, "/_cat/shards?format=json&h=node,state", &shards); e != nil {
		return e
	}
	counts := map[string]int{}
	for _, sh := range shards {
		if sh.State == "RELOCATING" || sh.State == "INITIALIZING" {
			return fmt.Errorf("shards moving")
		}
		if sh.Node != "" {
			counts[sh.Node]++
			if counts[sh.Node] > int(s.MaxShardsPerNode) {
				return fmt.Errorf("shard safety threshold exceeded")
			}
		}
	}
	return nil
}

// ilmMovingActions write or move shard data; a drain must not overlap them.
var ilmMovingActions = map[string]bool{"allocate": true, "migrate": true, "shrink": true, "forcemerge": true, "searchable_snapshot": true, "downsample": true}

const awarenessSetting = "cluster.routing.allocation.awareness.attributes"

func (c *Elasticsearch) State(ctx context.Context, endpoint, prefix string) (*engine.ClusterState, error) {
	if prefix == "" {
		return nil, fmt.Errorf("empty node prefix")
	}
	s := &engine.ClusterState{}
	var h struct {
		Status       string `json:"status"`
		TimedOut     bool   `json:"timed_out"`
		Relocating   int    `json:"relocating_shards"`
		Initializing int    `json:"initializing_shards"`
		Unassigned   int    `json:"unassigned_shards"`
	}
	if e := c.get(ctx, endpoint, "/_cluster/health", &h); e != nil {
		return nil, e
	}
	if h.TimedOut {
		return nil, fmt.Errorf("cluster health timed out")
	}
	s.Health, s.RelocatingShards, s.InitializingShards, s.UnassignedShards = h.Status, h.Relocating, h.Initializing, h.Unassigned

	var settings struct {
		Persistent map[string]any `json:"persistent"`
		Transient  map[string]any `json:"transient"`
	}
	if e := c.get(ctx, endpoint, "/_cluster/settings?flat_settings=true", &settings); e != nil {
		return nil, e
	}
	var attributes []string
	for _, layer := range []map[string]any{settings.Persistent, settings.Transient} {
		if v, ok := layer[awarenessSetting].(string); ok {
			attributes = nil
			for _, a := range strings.Split(v, ",") {
				if a = strings.TrimSpace(a); a != "" {
					attributes = append(attributes, a)
				}
			}
		}
	}
	s.AwarenessEnabled = len(attributes) > 0

	var stats struct {
		Summary struct {
			Failed int `json:"failed"`
		} `json:"_nodes"`
		Nodes map[string]struct {
			Name       string            `json:"name"`
			Attributes map[string]string `json:"attributes"`
			FS         struct {
				Total struct {
					Total     int64 `json:"total_in_bytes"`
					Available int64 `json:"available_in_bytes"`
				} `json:"total"`
			} `json:"fs"`
			JVM struct {
				Mem struct {
					Used  int64 `json:"heap_used_in_bytes"`
					Max   int64 `json:"heap_max_in_bytes"`
					Pools map[string]struct {
						Used int64 `json:"used_in_bytes"`
					} `json:"pools"`
				} `json:"mem"`
			} `json:"jvm"`
			Indices struct {
				Store struct {
					Size int64 `json:"size_in_bytes"`
				} `json:"store"`
			} `json:"indices"`
			OS struct {
				CPU struct {
					Percent float64 `json:"percent"`
				} `json:"cpu"`
			} `json:"os"`
		} `json:"nodes"`
	}
	if e := c.get(ctx, endpoint, "/_nodes/stats/fs,jvm,os,indices?filter_path=_nodes,nodes.*.name,nodes.*.attributes,nodes.*.fs.total,nodes.*.jvm.mem,nodes.*.os.cpu.percent,nodes.*.indices.store.size_in_bytes", &stats); e != nil {
		return nil, e
	}
	if stats.Summary.Failed != 0 {
		return nil, fmt.Errorf("incomplete node statistics")
	}
	type ordered struct {
		ordinal int
		node    engine.NodeStats
	}
	var nodes []ordered
	index := map[string]int{}
	for _, n := range stats.Nodes {
		if !strings.HasPrefix(n.Name, prefix) {
			continue
		}
		ordinal, e := strconv.Atoi(strings.TrimPrefix(n.Name, prefix))
		if e != nil || ordinal < 0 {
			continue // another NodeSet whose name extends this prefix
		}
		var zone []string
		for _, a := range attributes {
			v := n.Attributes[a]
			if v == "" {
				zone = nil
				break
			}
			zone = append(zone, a+"="+v)
		}
		// Old generation approximates live heap; total heap includes young-gen garbage
		// (34-83% swings in the lab at idle). Without the pool, fall back to total heap.
		heap := n.JVM.Mem.Used
		if old, ok := n.JVM.Mem.Pools["old"]; ok {
			heap = old.Used
		}
		// CPU is the current os.cpu.percent sample; the hysteresis window keeps demand low, not CPU.
		nodes = append(nodes, ordered{ordinal, engine.NodeStats{
			Name: n.Name, Zone: strings.Join(zone, ","),
			DiskTotalBytes: n.FS.Total.Total, DiskUsedBytes: n.FS.Total.Total - n.FS.Total.Available,
			StoreBytes:    n.Indices.Store.Size,
			HeapUsedBytes: heap, HeapMaxBytes: n.JVM.Mem.Max, CPUPercent: n.OS.CPU.Percent,
		}})
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ordinal < nodes[j].ordinal })
	for i, n := range nodes {
		if _, dup := index[n.node.Name]; dup {
			return nil, fmt.Errorf("duplicate node name %s", n.node.Name)
		}
		index[n.node.Name] = i
		s.Nodes = append(s.Nodes, n.node)
	}

	var shards []struct {
		Index string  `json:"index"`
		Shard string  `json:"shard"`
		Node  *string `json:"node"`
		Store *string `json:"store"`
	}
	if e := c.get(ctx, endpoint, "/_cat/shards?format=json&bytes=b&h=index,shard,prirep,state,node,store", &shards); e != nil {
		return nil, e
	}
	copies := map[string]int{}
	touched := map[string]bool{}
	for _, sh := range shards {
		copies[sh.Index+"/"+sh.Shard]++
		if sh.Node == nil || *sh.Node == "" {
			continue
		}
		// A relocating shard is reported as "source -> ip id target"; it counts on the source.
		name := strings.Fields(*sh.Node)[0]
		i, ok := index[name]
		if !ok {
			continue
		}
		touched[sh.Index] = true
		s.Nodes[i].Shards++
		if sh.Store != nil {
			if b, e := strconv.ParseInt(*sh.Store, 10, 64); e == nil && b > s.Nodes[i].LargestShardBytes {
				s.Nodes[i].LargestShardBytes = b
			}
		}
	}
	for key, n := range copies {
		if touched[key[:strings.LastIndex(key, "/")]] && n-1 > s.MaxIndexReplicas {
			s.MaxIndexReplicas = n - 1
		}
	}

	var ilm struct {
		Indices map[string]struct {
			Managed bool   `json:"managed"`
			Action  string `json:"action"`
			Step    string `json:"step"`
		} `json:"indices"`
	}
	if e := c.get(ctx, endpoint, "/_all/_ilm/explain?only_managed=true", &ilm); e != nil {
		return nil, e
	}
	for name, i := range ilm.Indices {
		if touched[name] && i.Managed && ilmMovingActions[i.Action] && i.Step != "complete" {
			s.ILMMovingIndices++
		}
	}
	s.ObservedAt = time.Now()
	return s, nil
}
