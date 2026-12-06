// Package jobs holds the job types shared by the coordinator (mbd) and the agents (mbagent).
package jobs

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// Status is where a job is in its life.
type Status string

const (
	Queued    Status = "queued"
	Assigned  Status = "assigned"
	Succeeded Status = "succeeded"
	Failed    Status = "failed"
	TimedOut  Status = "timed_out"
)

// Finished reports whether a status is terminal.
func (s Status) Finished() bool {
	return s == Succeeded || s == Failed || s == TimedOut
}

// Spec describes what to run. It maps onto the flags of `minibox run`.
type Spec struct {
	Image       string            `json:"image"`
	Cmd         []string          `json:"cmd"`
	MemMB       int               `json:"mem_mb,omitempty"`
	CPUs        float64           `json:"cpus,omitempty"`
	Pids        int               `json:"pids,omitempty"`
	TimeoutSecs int               `json:"timeout_secs,omitempty"`
	Net         string            `json:"net,omitempty"`
	Env         map[string]string `json:"env,omitempty"`
	Workdir     string            `json:"workdir,omitempty"`
	// Cache names a folder the agent keeps between jobs of the same owner. It is mounted at
	// /cache inside the job, so dependencies downloaded by one run are there for the next.
	Cache string `json:"cache,omitempty"`
	// Artifacts asks the agent to collect whatever the job writes to /out. The result is a
	// gzipped tar, fetched with GET /v1/jobs/{id}/artifact. It is capped at MaxArtifactBytes.
	Artifacts bool `json:"artifacts,omitempty"`
}

// MaxArtifactBytes caps the compressed size of one job's artifact. Artifacts are kept as files on
// the coordinator, not in etcd, so the cap is set for build outputs and reports.
const MaxArtifactBytes = 64 << 20

// imageName matches the names minibox accepts. The runner checks the same rule, so a bad name
// is refused at submit time and never reaches an agent.
var imageName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// cacheName is safe to use as a folder name on the agent.
var cacheName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

// MaxPipelineSteps caps how many steps one pipeline may have.
const MaxPipelineSteps = 20

// Validate rejects specs that would not run safely or at all.
func (s Spec) Validate() error {
	if strings.TrimSpace(s.Image) == "" {
		// Without an image the job would share the host filesystem.
		return errors.New("image is required")
	}
	if !imageName.MatchString(s.Image) {
		return errors.New("image name may only use letters, digits, '.', '_' and '-'")
	}
	if len(s.Cmd) == 0 {
		return errors.New("cmd is required")
	}
	switch s.Net {
	case "", "isolated", "bridge", "host":
	default:
		return errors.New("net must be isolated, bridge or host")
	}
	if s.MemMB < 0 || s.Pids < 0 || s.TimeoutSecs < 0 || s.CPUs < 0 {
		return errors.New("limits cannot be negative")
	}
	if s.Workdir != "" && !strings.HasPrefix(s.Workdir, "/") {
		return errors.New("workdir must be an absolute path")
	}
	if s.Cache != "" && !cacheName.MatchString(s.Cache) {
		return errors.New("cache name may only use letters, digits, '.', '_' and '-' (up to 64 characters)")
	}
	return nil
}

// Job is one unit of work and its result.
type Job struct {
	ID        string    `json:"id"`
	Owner     string    `json:"owner"`
	Spec      Spec      `json:"spec"`
	Status    Status    `json:"status"`
	Agent     string    `json:"agent,omitempty"`
	ExitCode  *int      `json:"exit_code,omitempty"`
	Log       string    `json:"log,omitempty"`
	Submitted time.Time `json:"submitted"`
	Updated   time.Time `json:"updated"`
	// Pipeline is the ID of the pipeline this job is a step of, and Step is its position.
	Pipeline    string `json:"pipeline,omitempty"`
	Step        int    `json:"step,omitempty"`
	HasArtifact bool   `json:"has_artifact,omitempty"`
}

// Pipeline runs its steps one after another. A step starts only when the one before it
// succeeded. The first failure ends the pipeline, and the steps after it never run.
type Pipeline struct {
	ID        string    `json:"id"`
	Owner     string    `json:"owner"`
	Steps     []Spec    `json:"steps"`
	Jobs      []string  `json:"jobs"`   // job ID of each step that has started, in order
	Status    string    `json:"status"` // "running", "succeeded" or "failed"
	Submitted time.Time `json:"submitted"`
	Updated   time.Time `json:"updated"`
}

// ValidatePipeline checks every step and the step count.
func ValidatePipeline(steps []Spec) error {
	if len(steps) == 0 {
		return errors.New("a pipeline needs at least one step")
	}
	if len(steps) > MaxPipelineSteps {
		return fmt.Errorf("a pipeline may have at most %d steps", MaxPipelineSteps)
	}
	for i, s := range steps {
		if err := s.Validate(); err != nil {
			return fmt.Errorf("step %d: %w", i+1, err)
		}
	}
	return nil
}
