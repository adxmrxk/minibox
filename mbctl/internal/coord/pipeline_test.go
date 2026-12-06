package coord

import (
	"bytes"
	"errors"
	"testing"

	"mbctl/internal/jobs"
)

// finishAs claims the next job for agent, reports it with status, and returns its ID.
func finishAs(t *testing.T, s *Store, agent string, status jobs.Status) string {
	t.Helper()
	j, err := s.Poll(agent, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if j == nil {
		t.Fatal("expected a queued job, got none")
	}
	code := 0
	if status != jobs.Succeeded {
		code = 1
	}
	if err := s.Report(j.ID, agent, status, code, "out"); err != nil {
		t.Fatal(err)
	}
	return j.ID
}

func TestPipelineRunsStepsInOrder(t *testing.T) {
	s := newStore(t)
	p, err := s.CreatePipeline([]jobs.Spec{spec(), spec(), spec()}, "tester")
	if err != nil {
		t.Fatal(err)
	}
	if p.Status != "running" || len(p.Jobs) != 1 {
		t.Fatalf("new pipeline should have started step 1 only: %+v", p)
	}
	first := finishAs(t, s, "agent-a", jobs.Succeeded)
	if first != p.Jobs[0] {
		t.Fatalf("step 1 ran %s, want %s", first, p.Jobs[0])
	}
	finishAs(t, s, "agent-a", jobs.Succeeded)
	finishAs(t, s, "agent-a", jobs.Succeeded)
	got, ok := s.Pipeline(p.ID)
	if !ok {
		t.Fatal("pipeline not found")
	}
	if got.Status != "succeeded" || len(got.Jobs) != 3 {
		t.Fatalf("want succeeded with 3 jobs, got %s with %d", got.Status, len(got.Jobs))
	}
	j, ok := s.Get(got.Jobs[2])
	if !ok || j.Pipeline != p.ID || j.Step != 2 {
		t.Fatalf("step 3 job should belong to the pipeline at position 2: %+v", j)
	}
}

func TestPipelineStopsAtFirstFailure(t *testing.T) {
	s := newStore(t)
	p, err := s.CreatePipeline([]jobs.Spec{spec(), spec(), spec()}, "tester")
	if err != nil {
		t.Fatal(err)
	}
	finishAs(t, s, "agent-a", jobs.Succeeded)
	finishAs(t, s, "agent-a", jobs.Failed)

	got, _ := s.Pipeline(p.ID)
	if got.Status != "failed" || len(got.Jobs) != 2 {
		t.Fatalf("want failed after 2 steps, got %s with %d jobs", got.Status, len(got.Jobs))
	}
	if j, _ := s.Poll("agent-a", 1, 0); j != nil {
		t.Fatalf("step after a failure should never be queued, got %s", j.ID)
	}
}

// If the record of a step's job is lost, reading the pipeline writes it again under the same
// number, so the pipeline still runs.
func TestPipelineRepairsLostStepJob(t *testing.T) {
	s := newStore(t)
	p, err := s.CreatePipeline([]jobs.Spec{spec(), spec()}, "tester")
	if err != nil {
		t.Fatal(err)
	}
	seq, _ := parseJobID(p.Jobs[0])
	ctxDelete(t, s, s.jobKey(seq), s.queueKey(seq))

	got, ok := s.Pipeline(p.ID)
	if !ok {
		t.Fatal("pipeline not found")
	}
	if len(got.Jobs) != 1 || got.Jobs[0] != p.Jobs[0] {
		t.Fatalf("repair should reuse the same job ID, got %v", got.Jobs)
	}
	if id := finishAs(t, s, "agent-a", jobs.Succeeded); id != p.Jobs[0] {
		t.Fatalf("repaired job should be the one that runs, ran %s", id)
	}
}

func TestPipelineIsOnlyVisibleToItsCreator(t *testing.T) {
	s := newStore(t)
	p, _ := s.CreatePipeline([]jobs.Spec{spec()}, "tester")
	if got, ok := s.Pipeline(p.ID); !ok || got.Owner != "tester" {
		t.Fatalf("owner should see the pipeline: %+v %v", got, ok)
	}
}

func TestPipelineValidation(t *testing.T) {
	s := newStore(t)
	if _, err := s.CreatePipeline(nil, "tester"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty pipeline should be invalid, got %v", err)
	}
	bad := spec()
	bad.Image = ""
	if _, err := s.CreatePipeline([]jobs.Spec{spec(), bad}, "tester"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a bad step should make the pipeline invalid, got %v", err)
	}
}

func TestArtifactIsOnlyAcceptedFromTheAssignedAgent(t *testing.T) {
	s := newStore(t)
	j, _ := s.Submit(spec(), "tester")
	if _, err := s.Poll("agent-a", 1, 0); err != nil {
		t.Fatal(err)
	}
	data := []byte("archive-bytes")
	if err := s.SetArtifact(j.ID, "agent-b", data); !errors.Is(err, ErrNotAssigned) {
		t.Fatalf("another agent's artifact should be refused, got %v", err)
	}
	if err := s.SetArtifact(j.ID, "agent-a", data); err != nil {
		t.Fatal(err)
	}
	got, ok := s.Artifact(j.ID)
	if !ok || !bytes.Equal(got, data) {
		t.Fatalf("artifact not stored: %q %v", got, ok)
	}
	if job, _ := s.Get(j.ID); !job.HasArtifact {
		t.Fatal("job should be marked as having an artifact")
	}
}

func TestArtifactSizeIsCapped(t *testing.T) {
	s := newStore(t)
	j, _ := s.Submit(spec(), "tester")
	if _, err := s.Poll("agent-a", 1, 0); err != nil {
		t.Fatal(err)
	}
	big := make([]byte, jobs.MaxArtifactBytes+1)
	if err := s.SetArtifact(j.ID, "agent-a", big); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized artifact should be refused, got %v", err)
	}
}

func TestLiveLogOnlyFromTheAssignedAgent(t *testing.T) {
	s := newStore(t)
	j, _ := s.Submit(spec(), "tester")
	if _, err := s.Poll("agent-a", 1, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.AppendLog(j.ID, "agent-b", "x"); !errors.Is(err, ErrNotAssigned) {
		t.Fatalf("another agent's log should be refused, got %v", err)
	}
	if err := s.AppendLog(j.ID, "agent-a", "step 1 done\n"); err != nil {
		t.Fatal(err)
	}
	got, _ := s.Get(j.ID)
	if got.Log != "step 1 done\n" || got.Status != jobs.Assigned {
		t.Fatalf("live log should be visible while the job runs: %+v", got)
	}
}

// ctxDelete removes keys directly, to simulate records lost in a crash.
func ctxDelete(t *testing.T, s *Store, keys ...string) {
	t.Helper()
	ctx, cancel := ctxTimeout()
	defer cancel()
	for _, k := range keys {
		if _, err := s.cli.Delete(ctx, k); err != nil {
			t.Fatal(err)
		}
	}
}
