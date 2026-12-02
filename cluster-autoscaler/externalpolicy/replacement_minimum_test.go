package externalpolicy

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	api "k8s.io/autoscaler/cluster-autoscaler/externalpolicy/protos"
)

func TestReplacementMinimumDoesNotRepackAwayLostCapacity(t *testing.T) {
	for _, scenario := range []struct {
		name                             string
		incoming, minimum, maximum, want int
		covered                          bool
	}{
		{"spare room still replaces one", 0, 1, 4, 1, true},
		{"incoming replacement counts once", 1, 1, 4, 0, true},
		{"two losses share one incoming", 1, 2, 4, 1, true},
		{"maximum still binds", 0, 2, 1, 1, false},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			source, spare := plannerNode("source"), plannerNode("spare")
			planner, _ := plannerFixture(t, []*corev1.Node{source, spare}, []*corev1.Pod{plannerPod("work", source.Name)})
			publishGroups(t, planner, map[string]*corev1.Node{"preferred": plannerNode("template")}, map[string]int{"preferred": scenario.incoming}, nil)
			request := replacementRequest(source)
			request.AllowedNodeGroupIds = []string{"preferred"}
			request.Budgets = []*api.ExpansionBudget{{NodeGroupIds: request.AllowedNodeGroupIds, MaximumAdditionalNodes: int32(scenario.maximum), MinimumAdditionalNodes: int32(scenario.minimum)}}
			result, err := planner.PlanReplacement(context.Background(), request)
			if err != nil {
				t.Fatal(err)
			}
			count := 0
			for _, addition := range result.Additions {
				count += int(addition.Count)
			}
			if !result.MinimumsApplied || result.Covered != scenario.covered || count != scenario.want || result.UncoveredPods != 0 {
				t.Fatalf("replacement minimum was not honored independently of spare room: %+v", result)
			}
		})
	}
}

func TestReplacementMinimumKeepsSharedBudgetsSeparate(t *testing.T) {
	source, spare := plannerNode("source"), plannerNode("spare")
	planner, _ := plannerFixture(t, []*corev1.Node{source, spare}, []*corev1.Pod{plannerPod("work", source.Name)})
	publishGroups(t, planner, map[string]*corev1.Node{"preferred": plannerNode("first"), "fallback": plannerNode("second")}, map[string]int{"preferred": 1}, nil)
	request := replacementRequest(source)
	request.Budgets = []*api.ExpansionBudget{
		{NodeGroupIds: []string{"preferred"}, MaximumAdditionalNodes: 2, MinimumAdditionalNodes: 1},
		{NodeGroupIds: []string{"fallback"}, MaximumAdditionalNodes: 2, MinimumAdditionalNodes: 1},
	}
	result, err := planner.PlanReplacement(context.Background(), request)
	if err != nil || !result.Covered || len(result.Additions) != 1 || result.Additions[0].NodeGroupId != "fallback" || result.Additions[0].Count != 1 {
		t.Fatalf("incoming capacity crossed a shared-budget boundary: %+v %v", result, err)
	}
}

func TestReplacementMinimumCannotCreditUnsafeIncoming(t *testing.T) {
	source, spare := plannerNode("source"), plannerNode("spare")
	planner, _ := plannerFixture(t, []*corev1.Node{source, spare}, []*corev1.Pod{plannerPod("work", source.Name)})
	publishGroups(t, planner, map[string]*corev1.Node{"preferred": plannerNode("first"), "fallback": plannerNode("second")}, map[string]int{"preferred": 1}, nil)
	planner.view.groups["preferred"].safe = false
	request := replacementRequest(source)
	request.Budgets = []*api.ExpansionBudget{{NodeGroupIds: request.AllowedNodeGroupIds, MaximumAdditionalNodes: 2, MinimumAdditionalNodes: 1}}
	result, err := planner.PlanReplacement(context.Background(), request)
	if err != nil || !result.Covered || len(result.Additions) != 1 || result.Additions[0].NodeGroupId != "fallback" {
		t.Fatalf("unsafe incoming capacity suppressed replacement: %+v %v", result, err)
	}
}
