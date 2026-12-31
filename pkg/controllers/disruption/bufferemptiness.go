/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package disruption

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/awslabs/operatorpkg/option"
	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	disruptionevents "sigs.k8s.io/karpenter/pkg/controllers/disruption/events"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	pscheduling "sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/events"
	nodeutils "sigs.k8s.io/karpenter/pkg/utils/node"
	"sigs.k8s.io/karpenter/pkg/utils/pod"
)

var BufferEmptinessTimeoutDuration = 1 * time.Minute

// BufferEmptiness deletes empty nodes that host CapacityBuffer virtual pods when the buffer fits on the other nodes, or
// replaces one with a cheaper node that holds the buffer. Emptiness skips these nodes because removing one needs a
// scheduling simulation, so this runs after Drift and evaluates one node at a time like single-node consolidation. It
// uses the Empty reason, so the Empty budget applies and it runs in WhenEmpty NodePools too.
type BufferEmptiness struct {
	SingleNodeConsolidation
	// possibleCandidates are the nodes skipCandidates last found could be candidates
	possibleCandidates sets.Set[string]
}

var _ candidateSkipper = (*BufferEmptiness)(nil)

func NewBufferEmptiness(c consolidation, opts ...option.Function[MethodOptions]) *BufferEmptiness {
	o := option.Resolve(append([]option.Function[MethodOptions]{WithValidator(NewBufferEmptinessValidator(c))}, opts...)...)
	return &BufferEmptiness{SingleNodeConsolidation: SingleNodeConsolidation{consolidation: c, PreviouslyUnseenNodePools: sets.New[string](), validator: o.validator}, possibleCandidates: sets.New[string]()}
}

// ShouldDisrupt is a predicate used to filter candidates
func (b *BufferEmptiness) ShouldDisrupt(_ context.Context, c *Candidate) bool {
	if c.OwnedByStaticNodePool() || c.NodePool.Spec.Disruption.ConsolidateAfter.Duration == nil {
		return false
	}
	return c.IsEmpty() && b.cluster.HasBufferPods(c.ProviderID()) && c.NodeClaim.StatusConditions().Get(v1.ConditionTypeConsolidatable).IsTrue()
}

// skipCandidates returns true when no node that hosts buffer pods could be a candidate, or nothing changed since the
// last pass found nothing to delete. Building candidates walks every node, so this checks only the nodes that host
// buffer pods: whether they are consolidatable, and whether any of their pods would need to reschedule.
func (b *BufferEmptiness) skipCandidates(ctx context.Context) bool {
	var nodeNames []string
	for n := range b.cluster.Nodes() {
		if n.Node != nil && n.NodeClaim != nil && b.cluster.HasBufferPods(n.ProviderID()) && n.NodeClaim.StatusConditions().Get(v1.ConditionTypeConsolidatable).IsTrue() {
			nodeNames = append(nodeNames, n.Node.Name)
		}
	}
	possible := sets.New(lo.Filter(nodeNames, func(name string, _ int) bool {
		pods, err := nodeutils.GetPods(ctx, b.kubeClient, name)
		return err != nil || !lo.SomeBy(pods, pod.IsReschedulable)
	})...)
	// Becoming consolidatable doesn't mark the cluster unconsolidated, so a new possible candidate is checked anyway
	if !b.possibleCandidates.IsSuperset(possible) {
		b.lastConsolidationState = time.Time{}
	}
	b.possibleCandidates = possible
	return len(possible) == 0 || b.IsConsolidated()
}

// SetNodePoolTotals does nothing, so Balanced NodePools don't score these commands. No workload pods are disrupted, and
// Emptiness doesn't score its deletions either.
func (b *BufferEmptiness) SetNodePoolTotals(map[string]NodePoolTotals) {}

// ComputeCommands generates a disruption command given candidates
func (b *BufferEmptiness) ComputeCommands(ctx context.Context, disruptionBudgetMapping map[string]int, candidates ...*Candidate) ([]Command, error) {
	// Each removal is compared with where buffer pods fit while every node is in place
	baseline, err := SimulateScheduling(ctx, b.kubeClient, b.cluster, b.provisioner, b.clock, b.recorder, []pscheduling.Options{pscheduling.IsConsolidationSimulation}, SimulationOptions{})
	if err != nil {
		log.FromContext(ctx).Error(err, "simulating buffer pod placement")
		return []Command{}, nil
	}
	placed := bufferPodsPlaced(baseline)
	// A replacement is only used when the pass finds no node it can delete, since a deletion saves more and launches
	// nothing. A node left after a deletion can still be replaced on a later pass.
	var replacement *Command
	deleting := false
	compute := func(ctx context.Context, candidates ...*Candidate) (Command, error) {
		cmd, err := b.computeBufferCommand(ctx, placed, replacement == nil, candidates...)
		deleting = deleting || cmd.Decision() == DeleteDecision
		if err == nil && cmd.Decision() == ReplaceDecision {
			replacement = &cmd
			return Command{}, nil
		}
		return cmd, err
	}
	cmds, err := b.computeCommands(ctx, disruptionBudgetMapping, b.ConsolidationType(), BufferEmptinessTimeoutDuration, compute, candidates...)
	if err != nil || len(cmds) > 0 || deleting || replacement == nil {
		return cmds, err
	}
	// The pass marked the cluster consolidated before the replacement was validated, so a rejected one is retried
	replacement.EmitCandidateEvents(b.recorder)
	if _, err = b.validator.Validate(ctx, *replacement, commandValidationDelay); err != nil {
		b.lastConsolidationState = time.Time{}
		if IsValidationError(err) {
			replacement.EmitRejectedEvents(b.recorder, getValidationFailureReason(err))
			return []Command{}, nil
		}
		return []Command{}, fmt.Errorf("validating consolidation, %w", err)
	}
	return []Command{*replacement}, nil
}

// computeBufferCommand returns a command that deletes the candidate if its buffer pods fit on the other nodes, or, if
// replace is set, replaces it with a cheaper node that holds the ones that don't. One simulation answers both.
func (b *BufferEmptiness) computeBufferCommand(ctx context.Context, baseline map[string]int, replace bool, candidates ...*Candidate) (Command, error) {
	results, err := SimulateScheduling(ctx, b.kubeClient, b.cluster, b.provisioner, b.clock, b.recorder, []pscheduling.Options{pscheduling.IsConsolidationSimulation}, SimulationOptions{}, candidates...)
	if err != nil {
		// if a candidate node is now deleting, just retry
		if errors.Is(err, errCandidateDeleting) {
			return Command{}, nil
		}
		return Command{}, err
	}
	existing := bufferPodsPlaced(results)
	if bufferPodsKept(baseline, existing) {
		return Command{
			Candidates:          candidates,
			PoolDisruptionCosts: computePoolDisruptionCosts(candidates),
		}, nil
	}
	// Once the pass has a replacement, later candidates are only checked for deletion
	if !replace {
		return Command{}, nil
	}
	if replacement, ok := bufferReplacement(baseline, existing, results); ok {
		// Single-node consolidation builds the replacement, cheaper than the candidate, from a simulation with only the
		// replacement as a new node. Other new nodes are for pods that need them either way, though the scheduler may
		// pack those pods onto the replacement too. Its events are dropped, so the one below explains why a buffer node
		// is kept.
		quiet := b.consolidation
		quiet.recorder = nopRecorder{}
		cmd, err := quiet.consolidationFromResults(ctx, withNewNodeClaim(results, replacement), candidates...)
		if err != nil || cmd.Decision() == ReplaceDecision {
			return cmd, err
		}
	}
	for _, c := range candidates {
		b.recorder.Publish(disruptionevents.Unconsolidatable(c.Node, c.NodeClaim, fmt.Sprintf("Node %q has buffer pods that don't fit on other nodes or a cheaper node", c.Node.Name))...)
	}
	return Command{}, nil
}

// bufferReplacement returns the new NodeClaim in the results that holds the virtual pods of buffers that lost their
// place on existing nodes, if exactly one does and every buffer keeps its baseline count with it
func bufferReplacement(baseline, existing map[string]int, results pscheduling.Results) (*pscheduling.NodeClaim, bool) {
	holders := lo.Filter(results.NewNodeClaims, func(n *pscheduling.NodeClaim, _ int) bool {
		return lo.SomeBy(n.Pods, func(p *corev1.Pod) bool {
			key := provisioning.BufferKeyOf(p)
			return key != "" && existing[key] < baseline[key]
		})
	})
	if len(holders) != 1 || !bufferPodsKept(baseline, bufferPodsPlaced(results, holders[0])) {
		return nil, false
	}
	return holders[0], true
}

// withNewNodeClaim returns a copy of the results with only the given new NodeClaim
func withNewNodeClaim(results pscheduling.Results, nodeClaim *pscheduling.NodeClaim) pscheduling.Results {
	results.NewNodeClaims = []*pscheduling.NodeClaim{nodeClaim}
	return results
}

// nopRecorder drops events
type nopRecorder struct{}

func (nopRecorder) Publish(...events.Event) {}

// bufferPodsPlaced counts each buffer's virtual pods on initialized existing nodes and the given new NodeClaims.
// Counting with every node in place gives a baseline that ignores pods that aren't virtual, and buffers that can't be
// placed today.
func bufferPodsPlaced(results pscheduling.Results, nodeClaims ...*pscheduling.NodeClaim) map[string]int {
	pods := lo.FlatMap(nodeClaims, func(n *pscheduling.NodeClaim, _ int) []*corev1.Pod { return n.Pods })
	for _, n := range results.ExistingNodes {
		if n.Initialized() {
			pods = append(pods, n.Pods...)
		}
	}
	return lo.CountValues(lo.FilterMap(pods, func(p *corev1.Pod, _ int) (string, bool) {
		key := provisioning.BufferKeyOf(p)
		return key, key != ""
	}))
}

// bufferPodsKept returns true if every buffer has at least as many virtual pods placed as in the baseline. Buffers are
// counted separately because a replacement adds room: another buffer's pods could take it while the candidate's own
// buffer loses its place.
func bufferPodsKept(baseline, placed map[string]int) bool {
	return lo.EveryBy(lo.Entries(baseline), func(e lo.Entry[string, int]) bool { return placed[e.Key] >= e.Value })
}

// validateBufferCommand checks the command again against a fresh baseline: a deletion still needs the buffer pods to
// fit on the other nodes, and a replacement still needs one new node that holds the rest, with the instance types
// single-node consolidation's check expects
func (c *consolidation) validateBufferCommand(ctx context.Context, cmd Command, candidates []*Candidate) error {
	baseline, err := SimulateScheduling(ctx, c.kubeClient, c.cluster, c.provisioner, c.clock, c.recorder, []pscheduling.Options{pscheduling.IsConsolidationSimulation}, SimulationOptions{})
	if err != nil {
		return fmt.Errorf("simulating scheduling, %w", err)
	}
	results, err := SimulateScheduling(ctx, c.kubeClient, c.cluster, c.provisioner, c.clock, c.recorder, []pscheduling.Options{pscheduling.IsConsolidationSimulation}, SimulationOptions{}, candidates...)
	if err != nil {
		return fmt.Errorf("simulating scheduling, %w", err)
	}
	if len(cmd.Replacements) == 0 {
		if !bufferPodsKept(bufferPodsPlaced(baseline), bufferPodsPlaced(results)) {
			return NewSchedulingValidationError(errors.New("buffer pods no longer fit on other nodes"))
		}
		return nil
	}
	replacement, ok := bufferReplacement(bufferPodsPlaced(baseline), bufferPodsPlaced(results), results)
	if !ok || !results.AllNonPendingPodsScheduled() || !instanceTypesAreSubset(cmd.Replacements[0].InstanceTypeOptions, replacement.InstanceTypeOptions) {
		return NewSchedulingValidationError(errors.New("buffer pods no longer fit on the replacement"))
	}
	return nil
}

func (b *BufferEmptiness) Reason() v1.DisruptionReason {
	return v1.DisruptionReasonEmpty
}

func (b *BufferEmptiness) ConsolidationType() string {
	return BufferEmptyConsolidationType.Name
}
