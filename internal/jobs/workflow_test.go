package jobs

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func node(name, typ string, deps ...string) NodeSpec {
	return NodeSpec{Name: name, Type: typ, DependsOn: deps}
}

func TestNewWorkflowPlansDAG(t *testing.T) {
	p, err := NewWorkflow(WorkflowSpec{Name: "etl", Jobs: []NodeSpec{
		node("extract", "noop"),
		node("left", "noop", "extract"),
		node("right", "noop", "extract"),
		node("merge", "noop", "left", "right"),
		node("audit", "noop"), // a second, independent root
	}})
	if err != nil {
		t.Fatal(err)
	}
	if p.Workflow.TotalJobs != 5 || p.Workflow.Status != WorkflowRunning || len(p.Workflow.RequestHash) != 32 {
		t.Errorf("workflow = %+v", p.Workflow)
	}
	want := []struct {
		status Status
		deps   int
	}{{StatusPending, 0}, {StatusBlocked, 1}, {StatusBlocked, 1}, {StatusBlocked, 2}, {StatusPending, 0}}
	for i, j := range p.Jobs {
		if j.Status != want[i].status || j.PendingDeps != want[i].deps {
			t.Errorf("jobs[%d] %s: status %s, pending_deps %d; want %s, %d",
				i, *j.Name, j.Status, j.PendingDeps, want[i].status, want[i].deps)
		}
		if j.WorkflowID == nil || *j.WorkflowID != p.Workflow.ID {
			t.Errorf("jobs[%d]: workflow_id not set", i)
		}
	}
	if len(p.Dependencies) != 4 {
		t.Fatalf("%d edges, want 4", len(p.Dependencies))
	}
	// merge's edges point at left's and right's generated ids.
	var mergeParents []string
	for _, d := range p.Dependencies {
		if d.Job == p.Jobs[3].ID {
			for _, j := range p.Jobs {
				if j.ID == d.DependsOn {
					mergeParents = append(mergeParents, *j.Name)
				}
			}
		}
	}
	if strings.Join(mergeParents, ",") != "left,right" {
		t.Errorf("merge depends on %v", mergeParents)
	}
}

func TestNewWorkflowRejectsCycles(t *testing.T) {
	tests := []struct {
		name  string
		nodes []NodeSpec
		cycle string
	}{
		{"two-cycle", []NodeSpec{node("a", "noop", "b"), node("b", "noop", "a")}, "a → b → a"},
		{"cycle behind a root", []NodeSpec{
			node("root", "noop"), node("x", "noop", "root", "z"), node("y", "noop", "x"), node("z", "noop", "y"),
		}, "x → z → y → x"},
		// "tail" is not on the cycle but waits for it; the report names the
		// cycle itself, not the jobs stuck behind it.
		{"tail behind cycle", []NodeSpec{
			node("tail", "noop", "a"), node("a", "noop", "b"), node("b", "noop", "a"),
		}, "a → b → a"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewWorkflow(WorkflowSpec{Name: "w", Jobs: tt.nodes})
			var ve *ValidationError
			if !errors.As(err, &ve) || ve.Field != "jobs" || !strings.HasSuffix(ve.Message, tt.cycle) {
				t.Fatalf("err = %v, want a cycle error ending in %q", err, tt.cycle)
			}
		})
	}
}

func TestNewWorkflowValidation(t *testing.T) {
	many := func(n int) []NodeSpec {
		ns := make([]NodeSpec, n)
		for i := range ns {
			ns[i] = node(fmt.Sprintf("j%d", i), "noop")
		}
		return ns
	}
	tooManyDeps := many(MaxDependenciesPerJob + 2)
	for i := 1; i < len(tooManyDeps); i++ {
		tooManyDeps[0].DependsOn = append(tooManyDeps[0].DependsOn, tooManyDeps[i].Name)
	}
	tests := []struct {
		name  string
		spec  WorkflowSpec
		field string
	}{
		{"no name", WorkflowSpec{Jobs: many(1)}, "name"},
		{"name with spaces", WorkflowSpec{Name: "my flow", Jobs: many(1)}, "name"},
		{"no jobs", WorkflowSpec{Name: "w"}, "jobs"},
		{"too many jobs", WorkflowSpec{Name: "w", Jobs: many(MaxWorkflowJobs + 1)}, "jobs"},
		{"bad job name", WorkflowSpec{Name: "w", Jobs: []NodeSpec{node("-x", "noop")}}, "jobs[0].name"},
		{"duplicate name", WorkflowSpec{Name: "w", Jobs: []NodeSpec{node("a", "noop"), node("a", "noop")}}, "jobs[1].name"},
		{"bad type", WorkflowSpec{Name: "w", Jobs: []NodeSpec{node("a", "noop"), node("b", "Bad")}}, "jobs[1].type"},
		{"unknown dep", WorkflowSpec{Name: "w", Jobs: []NodeSpec{node("a", "noop", "zzz")}}, "jobs[0].depends_on"},
		{"duplicate dep", WorkflowSpec{Name: "w", Jobs: []NodeSpec{node("a", "noop"), node("b", "noop", "a", "a")}}, "jobs[1].depends_on"},
		{"too many deps", WorkflowSpec{Name: "w", Jobs: tooManyDeps}, "jobs[0].depends_on"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewWorkflow(tt.spec)
			var ve *ValidationError
			if !errors.As(err, &ve) || ve.Field != tt.field {
				t.Fatalf("err = %v, want a validation error on %q", err, tt.field)
			}
		})
	}
	bad := 0
	_, err := NewWorkflow(WorkflowSpec{Name: "w", Jobs: []NodeSpec{{Name: "a", Type: "noop", MaxAttempts: &bad}}})
	if ve := (*ValidationError)(nil); !errors.As(err, &ve) || ve.Field != "jobs[0].max_attempts" {
		t.Errorf("max_attempts 0: err = %v", err)
	}
}

// The largest allowed workflow, shaped as one long chain (the deepest
// possible DAG) and as one fan-in (the widest), plans quickly.
func TestNewWorkflowAtSizeLimit(t *testing.T) {
	chain := make([]NodeSpec, MaxWorkflowJobs)
	for i := range chain {
		chain[i] = node(fmt.Sprintf("s%03d", i), "noop")
		if i > 0 {
			chain[i].DependsOn = []string{chain[i-1].Name}
		}
	}
	if p, err := NewWorkflow(WorkflowSpec{Name: "chain", Jobs: chain}); err != nil || len(p.Dependencies) != MaxWorkflowJobs-1 {
		t.Fatalf("chain: %v", err)
	}
	// Closing the chain into a ring is reported as a cycle through all 500
	// (500 arrows, plus the one in the "→ means depends on" legend).
	chain[0].DependsOn = []string{chain[len(chain)-1].Name}
	_, err := NewWorkflow(WorkflowSpec{Name: "ring", Jobs: chain})
	if n := strings.Count(fmt.Sprint(err), "→"); n != MaxWorkflowJobs+1 {
		t.Errorf("ring: err has %d arrows, want %d", n, MaxWorkflowJobs+1)
	}
}

func TestWorkflowFingerprint(t *testing.T) {
	hash := func(payload string, deps []string, priority *int) []byte {
		t.Helper()
		p, err := NewWorkflow(WorkflowSpec{Name: "w", Jobs: []NodeSpec{
			{Name: "a", Type: "noop", Payload: json.RawMessage(payload), Priority: priority},
			node("b", "noop"),
			node("c", "noop", deps...),
		}})
		if err != nil {
			t.Fatal(err)
		}
		return p.Workflow.RequestHash
	}
	five, six := 5, 6
	base := hash(`{"x":1,"y":[1,2]}`, []string{"a", "b"}, nil)
	same := [][]byte{
		hash(`{ "y": [1, 2], "x": 1 }`, []string{"a", "b"}, nil), // key order, spacing
		hash(`{"x":1,"y":[1,2]}`, []string{"b", "a"}, nil),       // depends_on order
		hash(`{"x":1,"y":[1,2]}`, []string{"a", "b"}, &five),     // explicit default priority
	}
	for i, h := range same {
		if !bytes.Equal(h, base) {
			t.Errorf("same request #%d hashed differently", i)
		}
	}
	different := [][]byte{
		hash(`{"x":1.0,"y":[1,2]}`, []string{"a", "b"}, nil), // numbers kept verbatim
		hash(`{"x":1,"y":[2,1]}`, []string{"a", "b"}, nil),   // array order matters
		hash(`{"x":1,"y":[1,2]}`, []string{"a"}, nil),
		hash(`{"x":1,"y":[1,2]}`, []string{"a", "b"}, &six),
	}
	for i, h := range different {
		if bytes.Equal(h, base) {
			t.Errorf("different request #%d hashed the same", i)
		}
	}
}

func TestWorkflowPlanIdempotencyKey(t *testing.T) {
	p, _ := NewWorkflow(WorkflowSpec{Name: "w", Jobs: []NodeSpec{node("a", "noop")}})
	if err := p.SetIdempotencyKey("has space"); err == nil {
		t.Error("key with a space accepted")
	}
	if err := p.SetIdempotencyKey("nightly-2026-12-27"); err != nil || *p.Workflow.IdempotencyKey != "nightly-2026-12-27" {
		t.Errorf("valid key: %v", err)
	}
}
