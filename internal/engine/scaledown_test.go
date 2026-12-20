package engine

import (
	"testing"
	"time"

	api "github.com/thallesdaniell/elasticsearch-queue-autoscaler/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var t0 = time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)

const gib = int64(1) << 30

func policy() *api.ScaleDown {
	return &api.ScaleDown{Enabled: true, StabilizationSeconds: 1800, CooldownSeconds: 1800, DrainTimeoutSeconds: 7200, MaxProjectedDiskPercent: 70, MaxProjectedHeapPercent: 75, MaxProjectedCPUPercent: 80}
}

// healthy returns n identical nodes at 30% disk, 40% heap, 20% CPU and 10 shards.
func healthy(n int) *ClusterState {
	s := &ClusterState{ObservedAt: t0, Health: "green", MaxIndexReplicas: 1}
	for i := 0; i < n; i++ {
		s.Nodes = append(s.Nodes, NodeStats{Name: "data-" + string(rune('0'+i)), DiskUsedBytes: 30 * gib, StoreBytes: 30 * gib, DiskTotalBytes: 100 * gib, HeapUsedBytes: 4 * gib, HeapMaxBytes: 10 * gib, CPUPercent: 20, Shards: 10})
	}
	return s
}

func ready(n int32) DownInput {
	since := t0.Add(-31 * time.Minute)
	return DownInput{Now: t0, Current: n, Demand: n - 2, MinReplicas: 1, MaxShardsPerNode: 1000, MaxStaleness: time.Minute, Policy: policy(), LowDemandSince: &since, State: healthy(int(n))}
}

func TestPlanScaleDownReady(t *testing.T) {
	got := PlanScaleDown(ready(4))
	if !got.Start || got.Desired != 3 || got.Reason != ReasonReady {
		t.Fatalf("got %+v", got)
	}
	// 3 remaining nodes absorb 30GiB, 4GiB heap, 20% CPU and 10 shards.
	p := got.Projection
	if p == nil || p.DiskPercent != 40 || p.ShardsPerNode != 14 {
		t.Fatalf("projection %+v", p)
	}
}

func TestPlanScaleDownGates(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*DownInput)
		reason string
	}{
		{"disabled by default", func(in *DownInput) { in.Policy = nil }, ReasonDisabled},
		{"explicitly disabled", func(in *DownInput) { in.Policy.Enabled = false }, ReasonDisabled},
		{"drain in progress", func(in *DownInput) { in.Last = &api.ScaleDownStatus{Phase: PhaseDraining} }, ReasonInProgress},
		{"demand equal to count", func(in *DownInput) { in.Demand = in.Current }, ReasonDemandNotLow},
		{"at minimum", func(in *DownInput) { in.MinReplicas = in.Current }, ReasonAtMinimum},
		{"hysteresis", func(in *DownInput) { s := t0.Add(-29 * time.Minute); in.LowDemandSince = &s }, ReasonHysteresis},
		{"hysteresis starts now", func(in *DownInput) { in.LowDemandSince = nil }, ReasonHysteresis},
		{"cooldown after removal", func(in *DownInput) {
			f := metav1.NewTime(t0.Add(-10 * time.Minute))
			in.Last = &api.ScaleDownStatus{Phase: PhaseRemoved, FinishedAt: &f}
		}, ReasonCooldown},
		{"cooldown after abort", func(in *DownInput) {
			f := metav1.NewTime(t0.Add(-10 * time.Minute))
			in.Last = &api.ScaleDownStatus{Phase: PhaseAborted, FinishedAt: &f}
		}, ReasonCooldown},
		{"metrics missing", func(in *DownInput) { in.State = nil }, ReasonMetricsMissing},
		{"metrics stale", func(in *DownInput) { in.State.ObservedAt = t0.Add(-2 * time.Minute) }, ReasonMetricsStale},
		{"metrics from the future", func(in *DownInput) { in.State.ObservedAt = t0.Add(2 * time.Minute) }, ReasonMetricsStale},
		{"node count mismatch", func(in *DownInput) { in.State.Nodes = in.State.Nodes[:3] }, ReasonMetricsMissing},
		{"zero disk total", func(in *DownInput) { in.State.Nodes[0].DiskTotalBytes = 0 }, ReasonMetricsMissing},
		{"zero heap max", func(in *DownInput) { in.State.Nodes[1].HeapMaxBytes = 0 }, ReasonMetricsMissing},
		{"negative cpu", func(in *DownInput) { in.State.Nodes[2].CPUPercent = -1 }, ReasonMetricsMissing},
		{"yellow", func(in *DownInput) { in.State.Health = "yellow" }, ReasonHealth},
		{"relocating", func(in *DownInput) { in.State.RelocatingShards = 1 }, ReasonShardsMoving},
		{"initializing", func(in *DownInput) { in.State.InitializingShards = 1 }, ReasonShardsMoving},
		{"unassigned", func(in *DownInput) { in.State.UnassignedShards = 1 }, ReasonShardsMoving},
		{"ilm moving data", func(in *DownInput) { in.State.ILMMovingIndices = 1 }, ReasonILM},
		{"replicas need every node", func(in *DownInput) { in.State.MaxIndexReplicas = 3 }, ReasonReplicas},
		{"awareness zone lost", func(in *DownInput) {
			in.State.AwarenessEnabled = true
			for i, z := range []string{"a", "a", "b", "c"} {
				in.State.Nodes[i].Zone = z
			}
		}, ReasonAwareness},
		{"awareness zone unknown", func(in *DownInput) { in.State.AwarenessEnabled = true }, ReasonMetricsMissing},
		{"projected disk", func(in *DownInput) {
			for i := range in.State.Nodes {
				in.State.Nodes[i].DiskUsedBytes, in.State.Nodes[i].StoreBytes = 53*gib, 53*gib // 53 + 53/3 = 70.67%
			}
		}, ReasonDisk},
		{"projected heap", func(in *DownInput) {
			for i := range in.State.Nodes {
				in.State.Nodes[i].HeapUsedBytes = 5625 * gib / 1000 // 56.25% * 4/3 = 75%
			}
		}, ReasonHeap},
		{"projected cpu", func(in *DownInput) {
			for i := range in.State.Nodes {
				in.State.Nodes[i].CPUPercent = 60 // 60 * 4/3 = 80%
			}
		}, ReasonCPU},
		{"projected shards", func(in *DownInput) { in.MaxShardsPerNode = 14 }, ReasonShards},
		{"stricter policy", func(in *DownInput) { in.Policy.MaxProjectedDiskPercent = 40 }, ReasonDisk},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := ready(4)
			tc.mutate(&in)
			got := PlanScaleDown(in)
			if got.Start || got.Desired != in.Current || got.Reason != tc.reason {
				t.Fatalf("got %+v want reason %s", got, tc.reason)
			}
		})
	}
}

func TestPlanScaleDownHysteresisClock(t *testing.T) {
	in := ready(4)
	in.LowDemandSince = nil
	if got := PlanScaleDown(in); got.LowDemandSince == nil || !got.LowDemandSince.Equal(t0) {
		t.Fatalf("clock not started: %+v", got.LowDemandSince)
	}
	in = ready(4)
	in.Demand = 4
	if got := PlanScaleDown(in); got.LowDemandSince != nil {
		t.Fatal("demand at count must reset the clock")
	}
	in = ready(4)
	since := *in.LowDemandSince
	in.State = nil
	if got := PlanScaleDown(in); got.LowDemandSince == nil || !got.LowDemandSince.Equal(since) {
		t.Fatal("a blocked gate must not reset the clock")
	}
}

func TestPlanScaleDownAwarenessKeepsZones(t *testing.T) {
	in := ready(4)
	in.State.AwarenessEnabled = true
	for i, z := range []string{"a", "b", "a", "b"} {
		in.State.Nodes[i].Zone = z
	}
	if got := PlanScaleDown(in); !got.Start {
		t.Fatalf("got %+v", got)
	}
}

func TestPlanScaleDownRemovesHighestOrdinal(t *testing.T) {
	in := ready(4)
	for i := range in.State.Nodes {
		in.State.Nodes[i].DiskUsedBytes, in.State.Nodes[i].StoreBytes = 45*gib, 45*gib // 45 + 45/3 = 60%
	}
	if got := PlanScaleDown(in); !got.Start {
		t.Fatalf("got %+v", got)
	}
	// Only the last node is removed by ECK, so its load is what moves: 45 + 90/3 = 75%.
	in.State.Nodes[3].DiskUsedBytes, in.State.Nodes[3].StoreBytes = 90*gib, 90*gib
	if got := PlanScaleDown(in); got.Reason != ReasonDisk {
		t.Fatalf("got %+v", got)
	}
}

func drain() DrainInput {
	return DrainInput{Now: t0, Status: api.ScaleDownStatus{Phase: PhaseDraining, FromReplicas: 4, StartedAt: metav1.NewTime(t0.Add(-10 * time.Minute))}, Count: 3, Demand: 3, Policy: *policy(), MaxStaleness: time.Minute, Pods: 4, State: func() *ClusterState { s := healthy(4); s.RelocatingShards = 3; return s }()}
}

func TestProgressDrain(t *testing.T) {
	for _, tc := range []struct {
		name          string
		mutate        func(*DrainInput)
		phase, reason string
	}{
		{"migrating", func(*DrainInput) {}, PhaseDraining, ReasonMigrating},
		{"removed", func(in *DrainInput) { in.Pods = 3; in.State = healthy(3) }, PhaseRemoved, ReasonCompleted},
		{"pod gone, shards still moving", func(in *DrainInput) { in.Pods = 3; in.State = healthy(3); in.State.InitializingShards = 1 }, PhaseDraining, ReasonMigrating},
		{"pod still present", func(in *DrainInput) { in.State = healthy(4) }, PhaseDraining, ReasonMigrating},
		{"demand rose", func(in *DrainInput) { in.Demand = 4 }, PhaseAborted, ReasonDemandIncreased},
		{"yellow", func(in *DrainInput) { in.State.Health = "yellow" }, PhaseAborted, ReasonHealth},
		{"red", func(in *DrainInput) { in.State.Health = "red" }, PhaseAborted, ReasonHealth},
		{"timeout", func(in *DrainInput) { in.Status.StartedAt = metav1.NewTime(t0.Add(-121 * time.Minute)) }, PhaseAborted, ReasonDrainTimeout},
		{"metrics missing keeps waiting", func(in *DrainInput) { in.State = nil }, PhaseDraining, ReasonMetricsMissing},
		{"metrics stale keeps waiting", func(in *DrainInput) { in.State.ObservedAt = t0.Add(-time.Hour) }, PhaseDraining, ReasonMetricsStale},
		{"count restored by someone else", func(in *DrainInput) { in.Count = 4 }, PhaseAborted, ReasonExternalChange},
		{"count lowered by someone else", func(in *DrainInput) { in.Count = 2 }, PhaseAborted, ReasonExternalChange},
		{"cancelled", func(in *DrainInput) { in.Cancel = true }, PhaseAborted, ReasonCancelled},
		{"timeout fixed at decrement", func(in *DrainInput) {
			in.Status.DrainTimeoutSeconds = 4 * 3600
			in.Status.StartedAt = metav1.NewTime(t0.Add(-3 * time.Hour))
		}, PhaseDraining, ReasonMigrating},
		{"timeout wins over missing metrics", func(in *DrainInput) {
			in.State = nil
			in.Status.StartedAt = metav1.NewTime(t0.Add(-3 * time.Hour))
		}, PhaseAborted, ReasonDrainTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := drain()
			tc.mutate(&in)
			got := ProgressDrain(in)
			if got.Phase != tc.phase || got.Reason != tc.reason {
				t.Fatalf("got %+v want %s/%s", got, tc.phase, tc.reason)
			}
		})
	}
}

// FuzzScaleDownContract replaces FuzzNoScaleDown: a decision removes at most one
// node, never goes below minReplicas, and never starts unless every gate holds.
func FuzzScaleDownContract(f *testing.F) {
	f.Add(int32(4), int32(2), int32(1), int64(30), int64(4), 20.0, 10, 1, uint8(0), int64(31))
	f.Add(int32(2), int32(1), int32(1), int64(69), int64(7), 79.0, 999, 0, uint8(1), int64(1))
	f.Fuzz(func(t *testing.T, current, demand, minReplicas int32, diskGiB, heapGiB int64, cpu float64, shards, replicas int, flags uint8, lowMinutes int64) {
		if current < 1 || current > 64 || minReplicas < 1 || demand < 0 || diskGiB < 0 || diskGiB > 100 || heapGiB < 0 || heapGiB > 10 || shards < 0 || shards > 5000 || replicas < 0 || lowMinutes < 0 || lowMinutes > 600 || cpu != cpu {
			return
		}
		in := ready(current)
		in.Demand, in.MinReplicas = demand, minReplicas
		since := t0.Add(-time.Duration(lowMinutes) * time.Minute)
		in.LowDemandSince = &since
		in.State.MaxIndexReplicas = replicas
		in.State.ILMMovingIndices = int(flags & 1)
		if flags&2 != 0 {
			in.State.Health = "yellow"
		}
		for i := range in.State.Nodes {
			in.State.Nodes[i].DiskUsedBytes, in.State.Nodes[i].StoreBytes = diskGiB*gib, diskGiB*gib
			in.State.Nodes[i].HeapUsedBytes = heapGiB * gib
			in.State.Nodes[i].CPUPercent = cpu
			in.State.Nodes[i].Shards = shards
		}
		got := PlanScaleDown(in)
		if !got.Start {
			if got.Desired != current {
				t.Fatalf("blocked decision changed count: %+v", got)
			}
			return
		}
		p := got.Projection
		switch {
		case got.Desired != current-1:
			t.Fatalf("more than one node: %d -> %d", current, got.Desired)
		case got.Desired < minReplicas:
			t.Fatalf("below minimum: %d < %d", got.Desired, minReplicas)
		case demand >= current, lowMinutes < 30, flags&3 != 0:
			t.Fatalf("started with a failing precondition: %+v", in)
		case int(got.Desired) < replicas+1:
			t.Fatalf("replicas do not fit: %d nodes for %d replicas", got.Desired, replicas)
		case p == nil || p.DiskPercent >= 70 || p.HeapPercent >= 75 || p.CPUPercent >= 80 || p.ShardsPerNode >= 1000:
			t.Fatalf("projection over limits: %+v", p)
		}
	})
}

// FuzzDesiredNeverShrinks keeps the scale-up path contract that FuzzNoScaleDown
// covered: Desired only grows, by at most maxStep. Removal goes through PlanScaleDown.
func FuzzDesiredNeverShrinks(f *testing.F) {
	f.Add(int32(4), int32(999), int32(3))
	f.Fuzz(func(t *testing.T, current int32, requested int32, floor int32) {
		if current < 0 || current > 10000 || requested < 0 || floor < 0 {
			return
		}
		c := api.Scaling{MinReplicas: 1, MaxReplicas: 20, MaxStep: 2}
		got := Desired(current, requested, floor, c)
		if got < current || int64(got) > int64(current)+2 {
			t.Fatalf("unsafe %d -> %d", current, got)
		}
	})
}

func TestDrainTimeout(t *testing.T) {
	p := *policy()
	p.DrainTimeoutSeconds, p.DrainBytesPerSecond = 600, 10<<20
	for _, tc := range []struct {
		bytes int64
		want  int32
	}{{0, 600}, {1 << 30, 600}, {10 << 30, 1024}, {10<<30 + 1, 1025}} {
		if got := DrainTimeout(p, tc.bytes); got != tc.want {
			t.Fatalf("DrainTimeout(%d)=%d want %d", tc.bytes, got, tc.want)
		}
	}
	p.DrainBytesPerSecond = 0
	if got := DrainTimeout(p, 1<<40); got != 600 {
		t.Fatalf("no throughput must keep the floor, got %d", got)
	}
}

func TestPlanScaleDownMovesStoreNotFilesystem(t *testing.T) {
	in := ready(4)
	// The victim filesystem is shared with other data (emptyDir in the lab): only its shards move.
	in.State.Nodes[3].DiskUsedBytes, in.State.Nodes[3].StoreBytes = 95*gib, 3*gib
	if got := PlanScaleDown(in); !got.Start || got.Projection.DiskPercent > 31.01 {
		t.Fatalf("got %+v %+v", got, got.Projection)
	}
}

func TestPlanScaleDownLargestShard(t *testing.T) {
	in := ready(4)
	for i := range in.State.Nodes {
		in.State.Nodes[i].DiskUsedBytes, in.State.Nodes[i].StoreBytes = 45*gib, 45*gib
	}
	in.State.Nodes[3].DiskUsedBytes, in.State.Nodes[3].StoreBytes = 30*gib, 30*gib
	// Even split: 45 + 10 = 55%. One 20 GiB shard can land whole: 45 + 10 + 20 = 75%.
	if got := PlanScaleDown(in); !got.Start {
		t.Fatalf("got %+v", got)
	}
	in.State.Nodes[3].LargestShardBytes = 20 * gib
	if got := PlanScaleDown(in); got.Reason != ReasonDisk {
		t.Fatalf("got %+v", got)
	}
}

func TestAllowed(t *testing.T) {
	s := api.ElasticsearchQueueAutoscalerSpec{ScaleDown: &api.ScaleDown{Enabled: true}}
	if !Allowed(s) {
		t.Fatal("enabled policy with blockScaleDown=false must be allowed")
	}
	s.Safety.BlockScaleDown = true
	if Allowed(s) {
		t.Fatal("blockScaleDown=true must win")
	}
	s.Safety.BlockScaleDown, s.ScaleDown.Enabled = false, false
	if Allowed(s) || Allowed(api.ElasticsearchQueueAutoscalerSpec{}) {
		t.Fatal("disabled or missing policy must not be allowed")
	}
}

func TestDemand(t *testing.T) {
	c := api.Scaling{MinReplicas: 2, MaxReplicas: 10, MaxStep: 3}
	for _, tc := range []struct{ requested, floor, want int32 }{{0, 0, 2}, {4, 0, 4}, {1, 5, 5}, {50, 0, 10}} {
		if got := Demand(tc.requested, tc.floor, c); got != tc.want {
			t.Fatalf("Demand(%d,%d)=%d want %d", tc.requested, tc.floor, got, tc.want)
		}
	}
}

func TestValidateScaleDown(t *testing.T) {
	base := api.ElasticsearchQueueAutoscalerSpec{RequestedReplicas: 1, Scaling: api.Scaling{MinReplicas: 1, MaxReplicas: 10, MaxStep: 1, PollSeconds: 30, CooldownSeconds: 60}, Safety: api.Safety{BlockScaleDown: true, RequiredHealth: "green", MaxDiskUsedPercent: 90, MaxShardsPerNode: 1000}}
	if e := Validate(base); e != nil {
		t.Fatal(e)
	}
	for _, tc := range []struct {
		name   string
		mutate func(*api.ScaleDown)
		ok     bool
	}{
		{"declared and disabled", func(*api.ScaleDown) {}, true},
		{"enabled while blocked", func(d *api.ScaleDown) { d.Enabled = true }, false},
		{"short hysteresis", func(d *api.ScaleDown) { d.StabilizationSeconds = 1799 }, false},
		{"disk above ADR", func(d *api.ScaleDown) { d.MaxProjectedDiskPercent = 71 }, false},
		{"heap above ADR", func(d *api.ScaleDown) { d.MaxProjectedHeapPercent = 76 }, false},
		{"cpu above ADR", func(d *api.ScaleDown) { d.MaxProjectedCPUPercent = 81 }, false},
		{"stricter limits", func(d *api.ScaleDown) { d.MaxProjectedDiskPercent = 50 }, true},
		{"short drain timeout", func(d *api.ScaleDown) { d.DrainTimeoutSeconds = 599 }, false},
		{"slow drain throughput", func(d *api.ScaleDown) { d.DrainBytesPerSecond = 1 << 19 }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := base
			p := policy()
			p.Enabled = false
			tc.mutate(p)
			s.ScaleDown = p
			if e := Validate(s); (e == nil) != tc.ok {
				t.Fatalf("Validate=%v want ok=%v", e, tc.ok)
			}
		})
	}
}

func TestValidateDoubleOptIn(t *testing.T) {
	base := api.ElasticsearchQueueAutoscalerSpec{RequestedReplicas: 1, Scaling: api.Scaling{MinReplicas: 1, MaxReplicas: 10, MaxStep: 1, PollSeconds: 30, CooldownSeconds: 60}, Safety: api.Safety{RequiredHealth: "green", MaxDiskUsedPercent: 90, MaxShardsPerNode: 1000}}
	if Validate(base) == nil {
		t.Fatal("blockScaleDown=false without policy accepted")
	}
	p := policy()
	p.Enabled = false
	base.ScaleDown = p
	if Validate(base) == nil {
		t.Fatal("blockScaleDown=false with disabled policy accepted")
	}
	p.Enabled = true
	if e := Validate(base); e != nil {
		t.Fatal(e)
	}
}
