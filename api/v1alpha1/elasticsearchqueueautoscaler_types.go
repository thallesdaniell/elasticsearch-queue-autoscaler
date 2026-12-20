package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

type TargetRef struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +kubebuilder:validation:MinLength=1
	NodeSet string `json:"nodeSet"`
}
type Schedule struct {
	Name     string `json:"name"`
	TimeZone string `json:"timeZone"`
	// Days use Sunday=0 through Saturday=6; day refers to the window start.
	// +kubebuilder:validation:MinItems=1
	Days []int `json:"days"`
	// +kubebuilder:validation:Pattern=`^([01][0-9]|2[0-3]):[0-5][0-9]$`
	Start string `json:"start"`
	// +kubebuilder:validation:Pattern=`^([01][0-9]|2[0-3]):[0-5][0-9]$`
	End string `json:"end"`
	// +kubebuilder:validation:Minimum=1
	Replicas int32 `json:"replicas"`
}
type Sources struct {
	// +kubebuilder:validation:MaxItems=64
	Schedules []Schedule `json:"schedules,omitempty"`
}

// +kubebuilder:validation:XValidation:rule="self.maxReplicas >= self.minReplicas",message="maxReplicas must be >= minReplicas"
type Scaling struct {
	// +kubebuilder:validation:Minimum=1
	MinReplicas int32 `json:"minReplicas"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10000
	MaxReplicas int32 `json:"maxReplicas"`
	// +kubebuilder:validation:Minimum=1
	MaxStep int32 `json:"maxStep"`
	// +kubebuilder:validation:Minimum=15
	PollSeconds int32 `json:"pollSeconds"`
	// +kubebuilder:validation:Minimum=0
	StabilizationSeconds int32 `json:"stabilizationSeconds"`
	// +kubebuilder:validation:Minimum=60
	CooldownSeconds int32 `json:"cooldownSeconds"`
	// Convergence timeout reports a stall. It NEVER rolls count back.
	// +kubebuilder:default=2700
	// +kubebuilder:validation:Minimum=60
	ConvergenceTimeoutSeconds int32 `json:"convergenceTimeoutSeconds,omitempty"`
}
type Safety struct {
	// Require each selected NodeSet Pod to run on a different Kubernetes node.
	RequireDistinctNodes bool `json:"requireDistinctNodes,omitempty"`
	// +kubebuilder:validation:Enum=green;yellow
	RequiredHealth string `json:"requiredHealth"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	MaxDiskUsedPercent int32 `json:"maxDiskUsedPercent"`
	// +kubebuilder:validation:Minimum=1
	MaxShardsPerNode int32 `json:"maxShardsPerNode"`
	// BlockScaleDown=true forbids any count decrease. Set it to false only
	// together with an enabled scaleDown policy (ADR 0006).
	BlockScaleDown bool `json:"blockScaleDown"`
}

// ScaleDown is the opt-in policy for removing one data node at a time (ADR 0006).
// Thresholds apply to the state projected after removing one node. They can
// only be made stricter than the ADR limits.
type ScaleDown struct {
	// Enabled cannot be true while safety.blockScaleDown is true.
	Enabled bool `json:"enabled,omitempty"`
	// Demand must stay below count for this long before a removal starts.
	// +kubebuilder:default=1800
	// +kubebuilder:validation:Minimum=1800
	StabilizationSeconds int32 `json:"stabilizationSeconds,omitempty"`
	// Cooldown after a completed or aborted removal, separate from scale-up cooldown.
	// +kubebuilder:default=1800
	// +kubebuilder:validation:Minimum=600
	CooldownSeconds int32 `json:"cooldownSeconds,omitempty"`
	// A drain still in progress after this long is aborted. The effective
	// timeout is extended to the bytes on the removed node divided by
	// drainBytesPerSecond when that is longer.
	// +kubebuilder:default=7200
	// +kubebuilder:validation:Minimum=600
	DrainTimeoutSeconds int32 `json:"drainTimeoutSeconds,omitempty"`
	// Conservative relocation throughput measured in this environment, in bytes
	// per second. The lab measured ~13-17 MiB/s; do not reuse that value.
	// +kubebuilder:default=10485760
	// +kubebuilder:validation:Minimum=1048576
	DrainBytesPerSecond int64 `json:"drainBytesPerSecond,omitempty"`
	// +kubebuilder:default=70
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=70
	MaxProjectedDiskPercent int32 `json:"maxProjectedDiskPercent,omitempty"`
	// +kubebuilder:default=75
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=75
	MaxProjectedHeapPercent int32 `json:"maxProjectedHeapPercent,omitempty"`
	// +kubebuilder:default=80
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=80
	MaxProjectedCPUPercent int32 `json:"maxProjectedCPUPercent,omitempty"`
}

// +kubebuilder:validation:XValidation:rule="self.targetRef == oldSelf.targetRef",message="targetRef is immutable; create another autoscaler"
// +kubebuilder:validation:XValidation:rule="!has(self.scaleDown) || !has(self.scaleDown.enabled) || !self.scaleDown.enabled || !self.safety.blockScaleDown",message="scaleDown.enabled requires safety.blockScaleDown=false"
// +kubebuilder:validation:XValidation:rule="self.safety.blockScaleDown || (has(self.scaleDown) && has(self.scaleDown.enabled) && self.scaleDown.enabled)",message="safety.blockScaleDown=false requires scaleDown.enabled=true"
type ElasticsearchQueueAutoscalerSpec struct {
	TargetRef TargetRef `json:"targetRef"`
	Sources   Sources   `json:"sources,omitempty"`
	// KEDA/HPA owns requestedReplicas through /scale. The operator never writes it.
	// +kubebuilder:default=KEDA
	// +kubebuilder:validation:Enum=KEDA
	Provider string `json:"provider,omitempty"`
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=10000
	RequestedReplicas int32   `json:"requestedReplicas"`
	Scaling           Scaling `json:"scaling"`
	Safety            Safety  `json:"safety"`
	// ScaleDown is off unless declared and enabled for this NodeSet.
	ScaleDown *ScaleDown `json:"scaleDown,omitempty"`
	// +kubebuilder:default=Audit
	// +kubebuilder:validation:Enum=Audit;DryRun;Auto
	Mode string `json:"mode,omitempty"`
}
type ScaleDownStatus struct {
	// +kubebuilder:validation:Enum=Draining;Removed;Aborted
	Phase string `json:"phase"`
	// Reason is one of a fixed set of values, never free-form error text.
	Reason string `json:"reason,omitempty"`
	// FromReplicas is the count before the decrement; the target is FromReplicas-1.
	FromReplicas int32       `json:"fromReplicas"`
	StartedAt    metav1.Time `json:"startedAt"`
	// NodeBytes is the disk used by the removed node when the decrement was written.
	NodeBytes int64 `json:"nodeBytes,omitempty"`
	// DrainTimeoutSeconds is the effective timeout fixed when the decrement was written.
	DrainTimeoutSeconds int32 `json:"drainTimeoutSeconds,omitempty"`
	// FinishedAt is set for Removed and Aborted and starts the scale-down cooldown.
	FinishedAt *metav1.Time `json:"finishedAt,omitempty"`
}
type ElasticsearchQueueAutoscalerStatus struct {
	ObservedGeneration  int64        `json:"observedGeneration,omitempty"`
	CurrentReplicas     int32        `json:"currentReplicas,omitempty"`
	DesiredReplicas     int32        `json:"desiredReplicas,omitempty"`
	LastDecision        string       `json:"lastDecision,omitempty"`
	LastScaleTime       *metav1.Time `json:"lastScaleTime,omitempty"`
	PendingSince        *metav1.Time `json:"pendingSince,omitempty"`
	CandidateSince      *metav1.Time `json:"candidateSince,omitempty"`
	CandidateReplicas   int32        `json:"candidateReplicas,omitempty"`
	CandidatePolicyHash string       `json:"candidatePolicyHash,omitempty"`
	// LowDemandSince starts the scale-down hysteresis; any demand >= count clears it.
	LowDemandSince *metav1.Time `json:"lowDemandSince,omitempty"`
	// ScaleDown records the single in-flight or last removal so a restart resumes it.
	ScaleDown *ScaleDownStatus `json:"scaleDown,omitempty"`
	// Replicas counts non-terminating Pods in the selected NodeSet, not ECK spec.count.
	Replicas      int32  `json:"replicas"`
	ReadyReplicas int32  `json:"readyReplicas"`
	Selector      string `json:"selector"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:subresource:scale:specpath=.spec.requestedReplicas,statuspath=.status.replicas,selectorpath=.status.selector
// +kubebuilder:printcolumn:name="Current",type=integer,JSONPath=`.status.currentReplicas`
// +kubebuilder:printcolumn:name="Desired",type=integer,JSONPath=`.status.desiredReplicas`
// +kubebuilder:printcolumn:name="Mode",type=string,JSONPath=`.spec.mode`
type ElasticsearchQueueAutoscaler struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              ElasticsearchQueueAutoscalerSpec   `json:"spec"`
	Status            ElasticsearchQueueAutoscalerStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type ElasticsearchQueueAutoscalerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ElasticsearchQueueAutoscaler `json:"items"`
}

func init() {
	SchemeBuilder.Register(&ElasticsearchQueueAutoscaler{}, &ElasticsearchQueueAutoscalerList{})
}
