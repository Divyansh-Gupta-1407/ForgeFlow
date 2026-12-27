package jobs

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

// A workflow is a DAG of jobs submitted together: each job may depend on
// others in the same workflow and runs only after all of them succeeded.
// Independent jobs (no path between them) run in parallel.
//
// Failure policy: when a job is dead-lettered, every job downstream of it is
// skipped (it can never run), and the workflow is failed. Independent
// branches keep running: their work is still valid and is kept for when the
// failed job is fixed and replayed, which un-skips its descendants and
// resumes the workflow where it stopped.

// ErrWorkflowNotFound is returned by stores when a workflow id does not exist.
var ErrWorkflowNotFound = errors.New("workflow not found")

// WorkflowStatus is a workflow's state.
type WorkflowStatus string

const (
	WorkflowRunning   WorkflowStatus = "running"
	WorkflowSucceeded WorkflowStatus = "succeeded" // every job succeeded
	WorkflowFailed    WorkflowStatus = "failed"    // a job is dead-lettered; replay it to resume
)

var WorkflowStatuses = []WorkflowStatus{WorkflowRunning, WorkflowSucceeded, WorkflowFailed}

func (s WorkflowStatus) Valid() bool {
	return slices.Contains(WorkflowStatuses, s)
}

// Workflow is a submitted DAG of jobs.
type Workflow struct {
	ID             uuid.UUID      `json:"id"`
	Name           string         `json:"name"`
	Status         WorkflowStatus `json:"status"`
	TotalJobs      int            `json:"total_jobs"`
	SucceededJobs  int            `json:"succeeded_jobs"`
	IdempotencyKey *string        `json:"idempotency_key,omitempty"`
	CreatedAt      time.Time      `json:"created_at"`
	UpdatedAt      time.Time      `json:"updated_at"`
	FinishedAt     *time.Time     `json:"finished_at,omitempty"`

	// RequestHash fingerprints the submission (see WorkflowPlan) so a
	// resubmission under the same Idempotency-Key can be recognised.
	RequestHash []byte `json:"-"`
}

// WorkflowJob is a job as seen inside its workflow: with its dependencies
// by name.
type WorkflowJob struct {
	Job
	DependsOn []string `json:"depends_on"`
}

// Dependency is one edge of the DAG: Job waits for DependsOn.
type Dependency struct {
	Job       uuid.UUID
	DependsOn uuid.UUID
}

// WorkflowSpec is a workflow submission, as clients send it.
type WorkflowSpec struct {
	Name string     `json:"name"`
	Jobs []NodeSpec `json:"jobs"`
}

// NodeSpec is one job of a workflow submission. Name identifies it within
// the workflow; DependsOn lists the names of the jobs it waits for.
type NodeSpec struct {
	Name        string          `json:"name"`
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	Priority    *int            `json:"priority"`
	MaxAttempts *int            `json:"max_attempts"`
	DependsOn   []string        `json:"depends_on"`
}

// Workflow size limits. A workflow is created in one transaction and read
// back whole by GET /workflows/{id}; these keep both bounded. Bigger
// pipelines should be split into workflows that submit each other.
const (
	MaxWorkflowJobs       = 500
	MaxDependenciesPerJob = 50
)

// Workflow and job names: start with a letter or digit, then letters,
// digits and . _ : - ("extract", "load.users", "shard-07").
var namePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,99}$`)

// WorkflowPlan is a validated workflow, ready to store: the workflow row,
// its jobs in submission order (roots pending, the rest blocked) and its
// dependency edges.
type WorkflowPlan struct {
	Workflow     Workflow
	Jobs         []Job
	Dependencies []Dependency
}

// NewWorkflow validates a submission and plans it. Every problem is
// reported with the path of the offending field ("jobs[2].depends_on"),
// and a cycle is reported as the cycle itself, so a client can fix its
// DAG without guessing.
func NewWorkflow(spec WorkflowSpec) (WorkflowPlan, error) {
	if !namePattern.MatchString(spec.Name) {
		return WorkflowPlan{}, &ValidationError{"name", nameRule}
	}
	if len(spec.Jobs) == 0 || len(spec.Jobs) > MaxWorkflowJobs {
		return WorkflowPlan{}, &ValidationError{"jobs", fmt.Sprintf("must contain 1-%d jobs", MaxWorkflowJobs)}
	}

	index := make(map[string]int, len(spec.Jobs))
	for i, n := range spec.Jobs {
		if !namePattern.MatchString(n.Name) {
			return WorkflowPlan{}, &ValidationError{fmt.Sprintf("jobs[%d].name", i), nameRule}
		}
		if prev, dup := index[n.Name]; dup {
			return WorkflowPlan{}, &ValidationError{fmt.Sprintf("jobs[%d].name", i),
				fmt.Sprintf("duplicate name %q (also jobs[%d])", n.Name, prev)}
		}
		index[n.Name] = i
	}

	wfID, err := uuid.NewV7()
	if err != nil {
		return WorkflowPlan{}, fmt.Errorf("generate workflow id: %w", err)
	}
	plan := WorkflowPlan{Jobs: make([]Job, len(spec.Jobs))}
	parents := make([][]int, len(spec.Jobs))
	for i, n := range spec.Jobs {
		priority := DefaultPriority
		if n.Priority != nil {
			priority = *n.Priority
		}
		j, err := New(n.Type, n.Payload, priority)
		if err == nil && n.MaxAttempts != nil {
			err = j.SetMaxAttempts(*n.MaxAttempts)
		}
		if err != nil {
			return WorkflowPlan{}, prefixField(fmt.Sprintf("jobs[%d].", i), err)
		}

		field := fmt.Sprintf("jobs[%d].depends_on", i)
		if len(n.DependsOn) > MaxDependenciesPerJob {
			return WorkflowPlan{}, &ValidationError{field, fmt.Sprintf("must list at most %d jobs", MaxDependenciesPerJob)}
		}
		for _, dep := range n.DependsOn {
			p, ok := index[dep]
			switch {
			case !ok:
				return WorkflowPlan{}, &ValidationError{field, fmt.Sprintf("unknown job %q", dep)}
			case p == i:
				return WorkflowPlan{}, &ValidationError{field, "a job cannot depend on itself"}
			case slices.Contains(parents[i], p):
				return WorkflowPlan{}, &ValidationError{field, fmt.Sprintf("%q is listed twice", dep)}
			}
			parents[i] = append(parents[i], p)
		}

		name := n.Name
		j.WorkflowID, j.Name = &wfID, &name
		if len(parents[i]) > 0 {
			j.Status, j.PendingDeps = StatusBlocked, len(parents[i])
		}
		plan.Jobs[i] = j
	}

	if cycle := findCycle(parents); cycle != nil {
		names := make([]string, len(cycle))
		for k, i := range cycle {
			names[k] = spec.Jobs[i].Name
		}
		return WorkflowPlan{}, &ValidationError{"jobs",
			"dependency cycle (→ means depends on): " + strings.Join(names, " → ")}
	}

	for i, ps := range parents {
		for _, p := range ps {
			plan.Dependencies = append(plan.Dependencies, Dependency{Job: plan.Jobs[i].ID, DependsOn: plan.Jobs[p].ID})
		}
	}
	hash, err := fingerprint(spec.Name, plan.Jobs, spec.Jobs)
	if err != nil {
		return WorkflowPlan{}, err
	}
	plan.Workflow = Workflow{ID: wfID, Name: spec.Name, Status: WorkflowRunning,
		TotalJobs: len(plan.Jobs), RequestHash: hash}
	return plan, nil
}

const nameRule = "must be 1-100 chars of A-Z, a-z, 0-9, '.', '_', ':', '-' and start with a letter or digit"

// SetIdempotencyKey attaches a client-chosen deduplication key; the rules
// are those of Job.SetIdempotencyKey.
func (p *WorkflowPlan) SetIdempotencyKey(key string) error {
	var probe Job
	if err := probe.SetIdempotencyKey(key); err != nil {
		return err
	}
	p.Workflow.IdempotencyKey = probe.IdempotencyKey
	return nil
}

func prefixField(prefix string, err error) error {
	if ve, ok := err.(*ValidationError); ok {
		return &ValidationError{prefix + ve.Field, ve.Message}
	}
	return err
}

// findCycle returns one dependency cycle as node indexes, first node
// repeated at the end ([a b c a]: a depends on b, b on c, c on a), or nil
// if the graph is a DAG. parents[i] lists the nodes i depends on.
//
// Kahn's algorithm: repeatedly remove nodes whose dependencies have all been
// removed. In a DAG that removes everything (it is a topological sort, in
// O(nodes + edges)). Whatever is left lies on or behind a cycle, and every
// left-over node still has a left-over parent, so walking parents from any
// of them must revisit a node: that loop is the cycle reported.
func findCycle(parents [][]int) []int {
	n := len(parents)
	children := make([][]int, n)
	waiting := make([]int, n)
	var ready []int
	for i, ps := range parents {
		waiting[i] = len(ps)
		for _, p := range ps {
			children[p] = append(children[p], i)
		}
		if len(ps) == 0 {
			ready = append(ready, i)
		}
	}
	removed := make([]bool, n)
	left := n
	for len(ready) > 0 {
		i := ready[0]
		ready = ready[1:]
		removed[i] = true
		left--
		for _, c := range children[i] {
			if waiting[c]--; waiting[c] == 0 {
				ready = append(ready, c)
			}
		}
	}
	if left == 0 {
		return nil
	}

	start := slices.Index(removed, false) // lowest index: deterministic message
	pos := map[int]int{}
	var path []int
	for cur := start; ; {
		if at, seen := pos[cur]; seen {
			return append(path[at:], cur)
		}
		pos[cur] = len(path)
		path = append(path, cur)
		for _, p := range parents[cur] {
			if !removed[p] {
				cur = p
				break
			}
		}
	}
}

// fingerprint hashes what the workflow will actually be: names, types,
// payloads, resolved priority and retry budget, dependencies. Payloads are
// canonicalised (keys sorted, whitespace dropped, numbers kept verbatim)
// and depends_on sorted, so formatting differences between two sends of
// the same request do not count as a different request.
func fingerprint(name string, js []Job, nodes []NodeSpec) ([]byte, error) {
	type canonicalJob struct {
		Name        string          `json:"name"`
		Type        string          `json:"type"`
		Payload     json.RawMessage `json:"payload"`
		Priority    int             `json:"priority"`
		MaxAttempts int             `json:"max_attempts"`
		DependsOn   []string        `json:"depends_on"`
	}
	c := struct {
		Name string         `json:"name"`
		Jobs []canonicalJob `json:"jobs"`
	}{Name: name, Jobs: make([]canonicalJob, len(js))}
	for i, j := range js {
		dec := json.NewDecoder(bytes.NewReader(j.Payload))
		dec.UseNumber()
		var v any
		if err := dec.Decode(&v); err != nil {
			return nil, fmt.Errorf("canonicalise payload: %w", err)
		}
		payload, err := json.Marshal(v) // maps marshal with sorted keys
		if err != nil {
			return nil, fmt.Errorf("canonicalise payload: %w", err)
		}
		deps := slices.Sorted(slices.Values(nodes[i].DependsOn))
		c.Jobs[i] = canonicalJob{*j.Name, j.Type, payload, j.Priority, j.MaxAttempts, deps}
	}
	b, err := json.Marshal(c)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(b)
	return sum[:], nil
}

// WorkflowFilter selects a page of workflows, newest first.
type WorkflowFilter struct {
	Status WorkflowStatus // empty = any
	Before uuid.UUID      // keyset cursor; uuid.Nil = from newest
	Limit  int
}
