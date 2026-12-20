package engine

import (
	"math"
	"time"

	api "github.com/thallesdaniell/elasticsearch-queue-autoscaler/api/v1alpha1"
)

// Scale-down phases persisted in status.scaleDown.phase (ADR 0006).
const (
	PhaseDraining = "Draining"
	PhaseRemoved  = "Removed"
	PhaseAborted  = "Aborted"
)

// Reasons are a fixed set so they can be used as metric labels and status values.
const (
	ReasonReady           = "Ready"
	ReasonDisabled        = "Disabled"
	ReasonInProgress      = "InProgress"
	ReasonDemandNotLow    = "DemandNotLow"
	ReasonAtMinimum       = "AtMinimum"
	ReasonHysteresis      = "Hysteresis"
	ReasonCooldown        = "Cooldown"
	ReasonMetricsMissing  = "MetricsMissing"
	ReasonMetricsStale    = "MetricsStale"
	ReasonHealth          = "Health"
	ReasonShardsMoving    = "ShardsMoving"
	ReasonILM             = "ILM"
	ReasonReplicas        = "Replicas"
	ReasonAwareness       = "Awareness"
	ReasonDisk            = "Disk"
	ReasonHeap            = "Heap"
	ReasonCPU             = "CPU"
	ReasonShards          = "Shards"
	ReasonMigrating       = "Migrating"
	ReasonCompleted       = "Completed"
	ReasonDemandIncreased = "DemandIncreased"
	ReasonDrainTimeout    = "DrainTimeout"
	ReasonCancelled       = "Cancelled"
	ReasonExternalChange  = "ExternalChange"
)

// NodeStats describes one data node of the target NodeSet.
type NodeStats struct {
	Name string
	// Zone is the allocation awareness attribute value; required when awareness is enabled.
	Zone string
	// DiskUsedBytes is the filesystem usage; it can include data other than shards.
	DiskUsedBytes, DiskTotalBytes int64
	// StoreBytes is the shard data on the node: what a drain actually moves.
	StoreBytes int64
	// HeapUsedBytes is the old-generation pool: total heap swings with young-gen garbage.
	HeapUsedBytes, HeapMaxBytes int64
	// CPUPercent is the node average over the hysteresis window, not an instant sample.
	CPUPercent float64
	Shards     int
	// LargestShardBytes is the biggest shard copy on the node. Routing by tenant
	// makes shard sizes uneven, so an even split of DiskUsedBytes is optimistic.
	LargestShardBytes int64
}

// ClusterState is the observed Elasticsearch state used by the scale-down gates.
type ClusterState struct {
	ObservedAt                                             time.Time
	Health                                                 string
	RelocatingShards, InitializingShards, UnassignedShards int
	// Nodes are the NodeSet data nodes ordered by StatefulSet ordinal. ECK removes the last one.
	Nodes []NodeStats
	// MaxIndexReplicas is the highest number_of_replicas among indices allocated to the NodeSet.
	MaxIndexReplicas int
	AwarenessEnabled bool
	// ILMMovingIndices counts tier indices whose ILM step writes or moves data (from _ilm/explain).
	ILMMovingIndices int
}

// Projection is the worst node after the removed node's load is spread evenly
// over the remaining nodes.
type Projection struct {
	DiskPercent, HeapPercent, CPUPercent float64
	ShardsPerNode                        int
}

type DownInput struct {
	Now time.Time
	// Current is the NodeSet count; Demand comes from Demand().
	Current, Demand  int32
	MinReplicas      int32
	MaxShardsPerNode int32
	MaxStaleness     time.Duration
	Policy           *api.ScaleDown
	LowDemandSince   *time.Time
	Last             *api.ScaleDownStatus
	State            *ClusterState
}

type DownDecision struct {
	Start   bool
	Desired int32
	Reason  string
	// LowDemandSince is the hysteresis clock to persist; nil clears it.
	LowDemandSince *time.Time
	Projection     *Projection
}

// Demand is the replica count the signals ask for, without the never-shrink floor of Desired.
func Demand(requested, floor int32, c api.Scaling) int32 {
	d := c.MinReplicas
	if requested > d {
		d = requested
	}
	if floor > d {
		d = floor
	}
	if d > c.MaxReplicas {
		d = c.MaxReplicas
	}
	return d
}

// PlanScaleDown decides whether to start removing one node. It has no side effects;
// Start=true means the caller may write count=Current-1 by CAS.
func PlanScaleDown(in DownInput) DownDecision {
	d := DownDecision{Desired: in.Current, LowDemandSince: in.LowDemandSince}
	block := func(r string) DownDecision { d.Reason = r; return d }
	p := in.Policy
	if p == nil || !p.Enabled {
		d.LowDemandSince = nil
		return block(ReasonDisabled)
	}
	if in.Last != nil && in.Last.Phase == PhaseDraining {
		return block(ReasonInProgress)
	}
	if in.Demand >= in.Current {
		d.LowDemandSince = nil
		return block(ReasonDemandNotLow)
	}
	if in.Current <= in.MinReplicas || in.Current < 2 {
		d.LowDemandSince = nil
		return block(ReasonAtMinimum)
	}
	if d.LowDemandSince == nil {
		now := in.Now
		d.LowDemandSince = &now
	}
	if in.Now.Sub(*d.LowDemandSince) < seconds(p.StabilizationSeconds) {
		return block(ReasonHysteresis)
	}
	if in.Last != nil && in.Last.FinishedAt != nil && in.Now.Sub(in.Last.FinishedAt.Time) < seconds(p.CooldownSeconds) {
		return block(ReasonCooldown)
	}
	s := in.State
	if s == nil {
		return block(ReasonMetricsMissing)
	}
	if stale(in.Now, s.ObservedAt, in.MaxStaleness) {
		return block(ReasonMetricsStale)
	}
	if !validNodes(s, int(in.Current)) {
		return block(ReasonMetricsMissing)
	}
	if s.Health != "green" {
		return block(ReasonHealth)
	}
	if s.RelocatingShards != 0 || s.InitializingShards != 0 || s.UnassignedShards != 0 {
		return block(ReasonShardsMoving)
	}
	if s.ILMMovingIndices != 0 {
		return block(ReasonILM)
	}
	remaining := s.Nodes[:len(s.Nodes)-1]
	if s.MaxIndexReplicas < 0 || len(remaining) < s.MaxIndexReplicas+1 {
		return block(ReasonReplicas)
	}
	if s.AwarenessEnabled && !keepsZones(s.Nodes) {
		return block(ReasonAwareness)
	}
	pr := project(s.Nodes)
	d.Projection = &pr
	switch {
	case pr.DiskPercent >= float64(p.MaxProjectedDiskPercent):
		return block(ReasonDisk)
	case pr.HeapPercent >= float64(p.MaxProjectedHeapPercent):
		return block(ReasonHeap)
	case pr.CPUPercent >= float64(p.MaxProjectedCPUPercent):
		return block(ReasonCPU)
	case pr.ShardsPerNode >= int(in.MaxShardsPerNode):
		return block(ReasonShards)
	}
	d.Start, d.Desired, d.Reason = true, in.Current-1, ReasonReady
	return d
}

type DrainInput struct {
	Now    time.Time
	Status api.ScaleDownStatus
	// Count is the NodeSet count currently in the Elasticsearch spec.
	Count int32
	// Cancel is set when the policy no longer allows scale down or the mode is not Auto.
	Cancel       bool
	Demand       int32
	Policy       api.ScaleDown
	MaxStaleness time.Duration
	// Pods counts non-terminating Pods of the NodeSet.
	Pods  int32
	State *ClusterState
}

type DrainDecision struct {
	Phase, Reason string
}

// ProgressDrain evaluates an in-flight removal. It only observes ECK's migration.
// The lab showed that restoring count=FromReplicas makes ECK cancel the node
// shutdown without recreating the Pod, so an abort restores count, unless
// someone else already changed it (ExternalChange).
func ProgressDrain(in DrainInput) DrainDecision {
	target := in.Status.FromReplicas - 1
	if in.Count != target {
		return DrainDecision{PhaseAborted, ReasonExternalChange}
	}
	if in.Cancel {
		return DrainDecision{PhaseAborted, ReasonCancelled}
	}
	if in.Demand > target {
		return DrainDecision{PhaseAborted, ReasonDemandIncreased}
	}
	timeout := in.Policy.DrainTimeoutSeconds
	if in.Status.DrainTimeoutSeconds > 0 {
		timeout = in.Status.DrainTimeoutSeconds
	}
	if in.Now.Sub(in.Status.StartedAt.Time) > seconds(timeout) {
		return DrainDecision{PhaseAborted, ReasonDrainTimeout}
	}
	s := in.State
	if s == nil {
		return DrainDecision{PhaseDraining, ReasonMetricsMissing}
	}
	if stale(in.Now, s.ObservedAt, in.MaxStaleness) {
		return DrainDecision{PhaseDraining, ReasonMetricsStale}
	}
	if s.Health != "green" {
		return DrainDecision{PhaseAborted, ReasonHealth}
	}
	if in.Pods == target && len(s.Nodes) == int(target) && s.RelocatingShards == 0 && s.InitializingShards == 0 && s.UnassignedShards == 0 {
		return DrainDecision{PhaseRemoved, ReasonCompleted}
	}
	return DrainDecision{PhaseDraining, ReasonMigrating}
}

// DrainTimeout is the effective drain timeout for a node holding nodeBytes:
// the policy floor, extended to nodeBytes/DrainBytesPerSecond when longer.
func DrainTimeout(p api.ScaleDown, nodeBytes int64) int32 {
	t := int64(p.DrainTimeoutSeconds)
	if p.DrainBytesPerSecond > 0 && nodeBytes > 0 {
		if b := (nodeBytes + p.DrainBytesPerSecond - 1) / p.DrainBytesPerSecond; b > t {
			t = b
		}
	}
	if t > math.MaxInt32 {
		t = math.MaxInt32
	}
	return int32(t)
}

// Allowed reports whether the spec opts in to scale down on both switches.
func Allowed(s api.ElasticsearchQueueAutoscalerSpec) bool {
	return s.ScaleDown != nil && s.ScaleDown.Enabled && !s.Safety.BlockScaleDown
}

func seconds(v int32) time.Duration { return time.Duration(v) * time.Second }

func stale(now, observed time.Time, max time.Duration) bool {
	return observed.IsZero() || observed.After(now) || now.Sub(observed) > max
}

func validNodes(s *ClusterState, want int) bool {
	if len(s.Nodes) != want {
		return false
	}
	for _, n := range s.Nodes {
		if n.DiskTotalBytes <= 0 || n.DiskUsedBytes < 0 || n.DiskUsedBytes > n.DiskTotalBytes ||
			n.HeapMaxBytes <= 0 || n.HeapUsedBytes < 0 || n.HeapUsedBytes > n.HeapMaxBytes ||
			n.CPUPercent < 0 || math.IsNaN(n.CPUPercent) || n.Shards < 0 || n.StoreBytes < 0 || n.StoreBytes > n.DiskTotalBytes || n.LargestShardBytes < 0 || n.LargestShardBytes > n.DiskTotalBytes || (s.AwarenessEnabled && n.Zone == "") {
			return false
		}
	}
	return true
}

// keepsZones reports whether removing the last node leaves every zone with a node.
func keepsZones(nodes []NodeStats) bool {
	gone := nodes[len(nodes)-1].Zone
	for _, n := range nodes[:len(nodes)-1] {
		if n.Zone == gone {
			return true
		}
	}
	return false
}

func project(nodes []NodeStats) Projection {
	v, rest := nodes[len(nodes)-1], nodes[:len(nodes)-1]
	k := float64(len(rest))
	shareShards := (v.Shards + len(rest) - 1) / len(rest)
	var p Projection
	for _, n := range rest {
		// A remaining node can receive up to an even share plus one whole shard.
		incoming := math.Min(float64(v.StoreBytes), float64(v.StoreBytes)/k+float64(v.LargestShardBytes))
		p.DiskPercent = math.Max(p.DiskPercent, 100*(float64(n.DiskUsedBytes)+incoming)/float64(n.DiskTotalBytes))
		p.HeapPercent = math.Max(p.HeapPercent, 100*(float64(n.HeapUsedBytes)+float64(v.HeapUsedBytes)/k)/float64(n.HeapMaxBytes))
		p.CPUPercent = math.Max(p.CPUPercent, n.CPUPercent+v.CPUPercent/k)
		if s := n.Shards + shareShards; s > p.ShardsPerNode {
			p.ShardsPerNode = s
		}
	}
	return p
}
