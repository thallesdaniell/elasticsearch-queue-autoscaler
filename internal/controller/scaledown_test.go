package controller

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	api "github.com/thallesdaniell/elasticsearch-queue-autoscaler/api/v1alpha1"
	"github.com/thallesdaniell/elasticsearch-queue-autoscaler/internal/engine"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const gib = int64(1) << 30

// lab is a three-node NodeSet with low demand and scale down enabled.
type lab struct {
	t     *testing.T
	r     *Reconciler
	a     *api.ElasticsearchQueueAutoscaler
	es    *unstructured.Unstructured
	now   time.Time
	nodes int
	tweak func(*engine.ClusterState)
}

func newLab(t *testing.T) *lab {
	r, a, es := fixture(t)
	l := &lab{t: t, r: r, a: a, es: es, now: r.Now(), nodes: 3}
	ctx := context.Background()
	a.Spec.RequestedReplicas = 1
	a.Spec.Safety.BlockScaleDown = false
	a.Spec.ScaleDown = &api.ScaleDown{Enabled: true, StabilizationSeconds: 1800, CooldownSeconds: 1800, DrainTimeoutSeconds: 600, DrainBytesPerSecond: 10 << 20, MaxProjectedDiskPercent: 70, MaxProjectedHeapPercent: 75, MaxProjectedCPUPercent: 80}
	l.must(r.Update(ctx, a))
	sets, _, _ := unstructured.NestedSlice(es.Object, "spec", "nodeSets")
	sets[1].(map[string]any)["count"] = int64(3)
	_ = unstructured.SetNestedSlice(es.Object, sets, "spec", "nodeSets")
	l.must(r.Update(ctx, es))
	l.must(r.Create(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "data-2", Namespace: "test", Labels: map[string]string{"elasticsearch.k8s.elastic.co/cluster-name": "es", "elasticsearch.k8s.elastic.co/statefulset-name": "es-es-data"}}, Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}}))
	r.Now = func() time.Time { return l.now }
	r.Safety = safe{state: func() *engine.ClusterState {
		s := &engine.ClusterState{Health: "green", MaxIndexReplicas: 1}
		for i := 0; i < l.nodes; i++ {
			s.Nodes = append(s.Nodes, engine.NodeStats{Name: "es-es-data-" + string(rune('0'+i)), DiskUsedBytes: 20 * gib, StoreBytes: 20 * gib, DiskTotalBytes: 100 * gib, HeapUsedBytes: 2 * gib, HeapMaxBytes: 10 * gib, CPUPercent: 10, Shards: 6, LargestShardBytes: gib})
		}
		if l.tweak != nil {
			l.tweak(s)
		}
		return s
	}}
	return l
}

func (l *lab) must(e error) {
	l.t.Helper()
	if e != nil {
		l.t.Fatal(e)
	}
}

func (l *lab) reconcile() {
	l.t.Helper()
	_, e := l.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(l.a)})
	l.must(e)
	l.must(l.r.Get(context.Background(), client.ObjectKeyFromObject(l.a), l.a))
	l.must(l.r.Get(context.Background(), client.ObjectKeyFromObject(l.es), l.es))
}

func (l *lab) count() int32 {
	l.t.Helper()
	_, c, _, e := Target(l.es, "data")
	l.must(e)
	return c
}

func (l *lab) reason() string { return l.a.Status.Conditions[0].Reason }

func (l *lab) update(mutate func(*api.ElasticsearchQueueAutoscaler)) {
	l.t.Helper()
	mutate(l.a)
	l.a.Generation++
	l.must(l.r.Update(context.Background(), l.a))
}

// start drives the lab through the hysteresis window into Draining.
func (l *lab) start() {
	l.t.Helper()
	l.reconcile()
	if l.count() != 3 || l.a.Status.LowDemandSince == nil || l.a.Status.LastDecision != "NoChange: scale down: Hysteresis" {
		l.t.Fatalf("expected hysteresis, got %q count=%d", l.a.Status.LastDecision, l.count())
	}
	l.now = l.now.Add(31 * time.Minute)
	l.reconcile()
	sd := l.a.Status.ScaleDown
	if l.count() != 2 || l.reason() != "ScaleDownStarted" || sd == nil || sd.Phase != engine.PhaseDraining || sd.FromReplicas != 3 || sd.NodeBytes != 20*gib {
		l.t.Fatalf("expected drain start, got %+v count=%d", l.a.Status, l.count())
	}
	// 20 GiB at 10 MiB/s = 2048 s, longer than the 600 s floor.
	if sd.DrainTimeoutSeconds != 2048 || l.a.Status.LowDemandSince != nil {
		l.t.Fatalf("drain timeout %d", sd.DrainTimeoutSeconds)
	}
	if l.es.GetAnnotations()[PendingAnnotation] != "2" || l.es.GetAnnotations()[PendingNodeSetAnnotation] != "data" {
		l.t.Fatalf("missing operation marker: %v", l.es.GetAnnotations())
	}
}

func TestScaleDownDrainsAndCompletes(t *testing.T) {
	l := newLab(t)
	l.start()
	l.tweak = func(s *engine.ClusterState) { s.RelocatingShards = 4 }
	l.now = l.now.Add(time.Minute)
	l.reconcile()
	if l.reason() != "ScaleDownDraining" || l.a.Status.ScaleDown.Reason != engine.ReasonMigrating || l.count() != 2 {
		t.Fatalf("got %+v", l.a.Status)
	}
	// ECK finished: Pod gone, node left the cluster, no shard moving.
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "data-2", Namespace: "test"}}
	l.must(l.r.Delete(context.Background(), pod))
	l.nodes, l.tweak = 2, nil
	l.now = l.now.Add(time.Minute)
	l.reconcile()
	sd := l.a.Status.ScaleDown
	if l.reason() != "ScaleDownCompleted" || sd.Phase != engine.PhaseRemoved || sd.FinishedAt == nil || l.count() != 2 {
		t.Fatalf("got %+v", l.a.Status)
	}
	// The hysteresis clock restarts after a removal, then two nodes cannot hold 1 replica + primary.
	for _, want := range []string{engine.ReasonHysteresis, engine.ReasonReplicas} {
		l.reconcile()
		if l.count() != 2 || l.a.Status.LastDecision != "NoChange: scale down: "+want {
			t.Fatalf("got %q count=%d want %s", l.a.Status.LastDecision, l.count(), want)
		}
		l.now = l.now.Add(31 * time.Minute)
	}
}

func TestScaleDownAborts(t *testing.T) {
	for _, tc := range []struct {
		name      string
		act       func(*lab)
		reason    string
		wantCount int32
	}{
		{"demand rose", func(l *lab) { l.update(func(a *api.ElasticsearchQueueAutoscaler) { a.Spec.RequestedReplicas = 3 }) }, engine.ReasonDemandIncreased, 3},
		{"health degraded", func(l *lab) { l.tweak = func(s *engine.ClusterState) { s.Health = "yellow" } }, engine.ReasonHealth, 3},
		{"timeout", func(l *lab) { l.now = l.now.Add(2049 * time.Second) }, engine.ReasonDrainTimeout, 3},
		{"audit cancels", func(l *lab) { l.update(func(a *api.ElasticsearchQueueAutoscaler) { a.Spec.Mode = "Audit" }) }, engine.ReasonCancelled, 3},
		{"policy disabled", func(l *lab) {
			l.update(func(a *api.ElasticsearchQueueAutoscaler) {
				a.Spec.ScaleDown.Enabled = false
				a.Spec.Safety.BlockScaleDown = true
			})
		}, engine.ReasonCancelled, 3},
		{"someone restored count", func(l *lab) {
			sets, _, _ := unstructured.NestedSlice(l.es.Object, "spec", "nodeSets")
			sets[1].(map[string]any)["count"] = int64(3)
			_ = unstructured.SetNestedSlice(l.es.Object, sets, "spec", "nodeSets")
			l.must(l.r.Update(context.Background(), l.es))
		}, engine.ReasonExternalChange, 3},
		{"someone lowered count further", func(l *lab) {
			sets, _, _ := unstructured.NestedSlice(l.es.Object, "spec", "nodeSets")
			sets[1].(map[string]any)["count"] = int64(1)
			_ = unstructured.SetNestedSlice(l.es.Object, sets, "spec", "nodeSets")
			l.must(l.r.Update(context.Background(), l.es))
		}, engine.ReasonExternalChange, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := newLab(t)
			l.start()
			tc.act(l)
			l.reconcile()
			sd := l.a.Status.ScaleDown
			if l.reason() != "ScaleDownAborted" || sd.Phase != engine.PhaseAborted || sd.Reason != tc.reason || sd.FinishedAt == nil {
				t.Fatalf("got %+v", l.a.Status)
			}
			if l.count() != tc.wantCount {
				t.Fatalf("count=%d want %d", l.count(), tc.wantCount)
			}
		})
	}
}

func TestScaleDownMetricsMissingKeepsWaiting(t *testing.T) {
	l := newLab(t)
	l.start()
	l.r.Safety = safe{}
	l.reconcile()
	if l.reason() != "ScaleDownDraining" || l.a.Status.ScaleDown.Reason != engine.ReasonMetricsMissing || l.count() != 2 {
		t.Fatalf("got %+v", l.a.Status)
	}
}

func TestScaleDownBlockedOrObserved(t *testing.T) {
	for _, tc := range []struct {
		name     string
		setup    func(*lab)
		decision string
	}{
		{"audit only reports", func(l *lab) { l.update(func(a *api.ElasticsearchQueueAutoscaler) { a.Spec.Mode = "Audit" }) }, "Audit"},
		{"dry run does not persist", func(l *lab) { l.update(func(a *api.ElasticsearchQueueAutoscaler) { a.Spec.Mode = "DryRun" }) }, "DryRun"},
		{"replicas do not fit", func(l *lab) { l.tweak = func(s *engine.ClusterState) { s.MaxIndexReplicas = 2 } }, "NoChange"},
		{"largest shard overflows disk", func(l *lab) {
			l.tweak = func(s *engine.ClusterState) {
				for i := range s.Nodes {
					s.Nodes[i].DiskUsedBytes, s.Nodes[i].StoreBytes = 45*gib, 45*gib
				}
				s.Nodes[2].LargestShardBytes = 20 * gib
			}
		}, "NoChange"},
		{"metrics missing", func(l *lab) { l.r.Safety = safe{} }, "NoChange"},
		{"other writer cooldown", func(l *lab) {
			m := l.es.GetAnnotations()
			m[CooldownUntilAnnotation] = l.now.Add(time.Hour).Format(time.RFC3339Nano)
			l.es.SetAnnotations(m)
			l.must(l.r.Update(context.Background(), l.es))
		}, "Cooldown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := newLab(t)
			tc.setup(l)
			l.reconcile()
			l.now = l.now.Add(31 * time.Minute)
			l.reconcile()
			if l.count() != 3 || l.reason() != tc.decision || (l.a.Status.ScaleDown != nil && l.a.Status.ScaleDown.Phase == engine.PhaseDraining) {
				t.Fatalf("count=%d decision=%q status=%+v", l.count(), l.a.Status.LastDecision, l.a.Status.ScaleDown)
			}
		})
	}
}

func TestScaleDownRestartResumesFromStatus(t *testing.T) {
	l := newLab(t)
	l.start()
	// A new process: nothing in memory, only status and the cluster.
	l.r = &Reconciler{Client: l.r.Client, Reader: l.r.Reader, Safety: l.r.Safety, Now: l.r.Now}
	l.reconcile()
	if l.reason() != "ScaleDownDraining" || l.count() != 2 {
		t.Fatalf("restart did not resume the drain: %+v count=%d", l.a.Status, l.count())
	}
}

func TestStepPatches(t *testing.T) {
	_, _, es := fixture(t)
	es.SetResourceVersion("7")
	for _, tc := range []struct {
		name     string
		patch    func() ([]byte, error)
		from, to int32
	}{
		{"scale down", func() ([]byte, error) { return ScaleDownPatch(es, 1, 3) }, 3, 2},
		{"restore", func() ([]byte, error) { return RestorePatch(es, 1, 3) }, 2, 3},
	} {
		p, e := tc.patch()
		if e != nil {
			t.Fatal(e)
		}
		var ops []map[string]any
		if e = json.Unmarshal(p, &ops); e != nil {
			t.Fatal(e)
		}
		if ops[0]["value"] != "7" || ops[2]["value"] != float64(tc.from) || ops[3]["value"] != float64(tc.to) || ops[3]["path"] != "/spec/nodeSets/1/count" {
			t.Fatalf("%s: %s", tc.name, p)
		}
	}
	if _, e := ScaleDownPatch(es, 1, 1); e == nil {
		t.Fatal("removed the last node")
	}
	if _, e := RestorePatch(es, 1, 1); e == nil {
		t.Fatal("accepted invalid fromReplicas")
	}
}
