// Package coord keeps the job queue and agent registry for the coordinator.
//
// State lives in etcd. Layout under the store's prefix (default /mbd):
//
//	seq                 counter that gives every job a number
//	jobs/<seq>          the job (JSON), in any state
//	queue/<seq>         present while a job is queued
//	assigned/<seq>      present while a job is assigned; the value is the agent's name
//	agents/<name>       present while the agent is alive; attached to a lease that
//	                    expires if the agent stops polling
//
// Claims and reports are transactions with compare-and-swap checks, so two agents can
// never be handed the same job, and a job held by a dead agent is requeued when its
// agent's lease expires.
package coord

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"mbctl/internal/jobs"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// DefaultLeaseTTL is how long an agent can go without polling before it counts as gone.
const DefaultLeaseTTL = 45 * time.Second

// requeueEvery is how often orphaned jobs are checked for, see requeueOrphans.
const requeueEvery = 2 * time.Second

// Counters for the /metrics endpoint, so the write load of a run can be measured.
var (
	ctrPolls      atomic.Int64 // PollWait calls
	ctrKeepAlive  atomic.Int64 // lease keep-alive requests
	ctrUpdateTxn  atomic.Int64 // job update transactions sent (claim, report, requeue)
	ctrUpdateFail atomic.Int64 // job update transactions that lost a race
)

// MaxLogBytes caps the output kept for one job. The newest bytes are kept. etcd refuses
// values much larger than this, so an oversized log must not block a job's result.
const MaxLogBytes = 64 << 10

// ListLimit caps how many jobs a single list request returns.
const ListLimit = 200

const opTimeout = 5 * time.Second

var (
	// ErrInvalid marks a request the caller got wrong, such as a job without an image.
	ErrInvalid = errors.New("invalid request")
	// ErrNotAssigned means a report came from an agent that does not hold the job.
	ErrNotAssigned = errors.New("job is not assigned to this agent")

	errSkip = errors.New("skip")
)

// Store is the coordinator's state.
type Store struct {
	cli    *clientv3.Client
	prefix string

	// ArtifactDir is the folder on the coordinator's disk where job artifacts are kept, one file
	// per job. Artifacts are not stored in etcd, which is not meant for large values. Every
	// coordinator instance that serves artifacts must see the same folder.
	ArtifactDir string

	// Now is the clock used for timestamps. LeaseTTL is how long an agent can go silent.
	Now      func() time.Time
	LeaseTTL time.Duration

	// Job numbers are handed out in blocks, so the shared counter is only written once per block.
	idMu     sync.Mutex
	nextID   int64
	blockEnd int64

	// Long-poll wakeups, see PollWait.
	wmu       sync.Mutex
	waiters   []chan struct{}
	watchMu   sync.Mutex
	watching  bool
	done      chan struct{}
	closeOnce sync.Once

	// requeueAt is when orphans were last checked. The check is rate-limited (see requeueOrphans).
	// claimMu makes claims one at a time within this coordinator. Without it, every waiting agent
	// reads the same queue head and all but one of their transactions fail, each one still a
	// write to etcd.
	claimMu   sync.Mutex
	requeueMu sync.Mutex
	requeueAt time.Time

	mu     sync.Mutex
	leases map[string]clientv3.LeaseID
	// renewedAt is when each agent's lease was last kept alive, so polls do not renew it every time.
	renewedAt map[string]time.Time
	// written remembers the slot and running counts last stored for each agent, so an idle
	// agent's poll only renews its lease and does not write to etcd.
	written map[string][2]int
}

type agentInfo struct {
	Slots    int   `json:"slots"`
	Running  int   `json:"running"`
	LastSeen int64 `json:"last_seen"`
}

// Open connects to etcd without TLS. prefix namespaces the keys, so several stores can share one cluster.
func Open(endpoints []string, prefix string) (*Store, error) {
	return OpenTLS(endpoints, prefix, nil)
}

// OpenTLS connects to etcd. Pass a tls.Config to trust the cluster's certificate authority.
// A nil config means plain HTTP.
func OpenTLS(endpoints []string, prefix string, tlsCfg *tls.Config) (*Store, error) {
	if len(endpoints) == 0 {
		return nil, errors.New("at least one etcd endpoint is required")
	}
	if !strings.HasPrefix(prefix, "/") {
		return nil, errors.New("prefix must start with /")
	}
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: opTimeout,
		TLS:         tlsCfg,
	})
	if err != nil {
		return nil, fmt.Errorf("connect to etcd: %w", err)
	}
	s := &Store{
		blockEnd:  -1,
		cli:       cli,
		prefix:    strings.TrimSuffix(prefix, "/"),
		Now:       time.Now,
		LeaseTTL:  DefaultLeaseTTL,
		leases:    map[string]clientv3.LeaseID{},
		renewedAt: map[string]time.Time{},
		done:      make(chan struct{}),
		written:   map[string][2]int{},
	}
	if err := s.backfillOwnerIndex(); err != nil {
		cli.Close()
		return nil, fmt.Errorf("index existing jobs by owner: %w", err)
	}
	return s, nil
}

// Close releases the connection.
func (s *Store) Close() error {
	s.closeOnce.Do(func() { close(s.done) })
	return s.cli.Close()
}

func (s *Store) seqKey() string            { return s.prefix + "/seq" }
func (s *Store) jobsPrefix() string        { return s.prefix + "/jobs/" }
func (s *Store) queuePrefix() string       { return s.prefix + "/queue/" }
func (s *Store) assignedPrefix() string    { return s.prefix + "/assigned/" }
func (s *Store) agentsPrefix() string      { return s.prefix + "/agents/" }
func (s *Store) jobKey(seq int64) string   { return fmt.Sprintf("%s%020d", s.jobsPrefix(), seq) }
func (s *Store) queueKey(seq int64) string { return fmt.Sprintf("%s%020d", s.queuePrefix(), seq) }
func (s *Store) assignedKey(seq int64) string {
	return fmt.Sprintf("%s%020d", s.assignedPrefix(), seq)
}
func (s *Store) agentKey(name string) string { return s.agentsPrefix() + name }
func (s *Store) artifactPath(seq int64) string {
	return filepath.Join(s.ArtifactDir, fmt.Sprintf("%020d.tgz", seq))
}
func (s *Store) pipelineKey(seq int64) string {
	return fmt.Sprintf("%s/pipelines/%020d", s.prefix, seq)
}

// RepairPipelines moves every running pipeline on as far as it can go. It recovers pipelines
// whose step finished while the coordinator was failing to write the next step. mbd calls it
// on a timer, so a pipeline is repaired even when nobody reads it.
func (s *Store) RepairPipelines(ctx context.Context) error {
	prefix := fmt.Sprintf("%s/pipelines/", s.prefix)
	resp, err := s.cli.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithKeysOnly())
	if err != nil {
		return err
	}
	for _, kv := range resp.Kvs {
		seq, err := strconv.ParseInt(strings.TrimPrefix(string(kv.Key), prefix), 10, 64)
		if err != nil {
			continue
		}
		if _, err := s.advancePipeline(seq); err != nil {
			return err
		}
	}
	return nil
}
func (s *Store) ownerPrefix(owner string) string {
	return s.prefix + "/owners/" + owner + "/"
}
func (s *Store) ownerKey(owner string, seq int64) string {
	return fmt.Sprintf("%s%020d", s.ownerPrefix(owner), seq)
}

func jobID(seq int64) string { return "job-" + strconv.FormatInt(seq, 10) }

func parseJobID(id string) (int64, error) {
	if !strings.HasPrefix(id, "job-") {
		return 0, fmt.Errorf("bad job id %q", id)
	}
	n, err := strconv.ParseInt(strings.TrimPrefix(id, "job-"), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("bad job id %q", id)
	}
	return n, nil
}

func seqFromKey(key string) (int64, error) {
	i := strings.LastIndex(key, "/")
	return strconv.ParseInt(key[i+1:], 10, 64)
}

func ctxTimeout() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), opTimeout)
}

// Submit validates a spec and queues it for owner.
func (s *Store) Submit(spec jobs.Spec, owner string) (jobs.Job, error) {
	if err := spec.Validate(); err != nil {
		return jobs.Job{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if strings.TrimSpace(owner) == "" {
		return jobs.Job{}, fmt.Errorf("%w: owner is required", ErrInvalid)
	}
	next, err := s.nextSeq()
	if err != nil {
		return jobs.Job{}, err
	}
	return s.writeJob(next, spec, owner, "", 0)
}

// writeJob stores a new queued job under the given number. The number must be unused.
func (s *Store) writeJob(seq int64, spec jobs.Spec, owner, pipeline string, step int) (jobs.Job, error) {
	now := s.Now()
	job := jobs.Job{
		ID:        jobID(seq),
		Owner:     owner,
		Spec:      spec,
		Status:    jobs.Queued,
		Submitted: now,
		Updated:   now,
		Pipeline:  pipeline,
		Step:      step,
	}
	raw, err := json.Marshal(job)
	if err != nil {
		return jobs.Job{}, err
	}
	// The number is ours alone, so this write needs no compare: one transaction stores the job,
	// queues it, and indexes it under its owner.
	ctx, cancel := ctxTimeout()
	defer cancel()
	if _, err := s.cli.Txn(ctx).Then(
		clientv3.OpPut(s.jobKey(seq), string(raw)),
		clientv3.OpPut(s.queueKey(seq), ""),
		clientv3.OpPut(s.ownerKey(owner, seq), ""),
	).Commit(); err != nil {
		return jobs.Job{}, err
	}
	return job, nil
}

// AppendLog replaces the output kept for a running job. Only the agent the job is assigned to
// may do this, so a stale or wrong agent can't overwrite another agent's output.
func (s *Store) AppendLog(id, name, log string) error {
	seq, err := parseJobID(id)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	log = keepTail(log, MaxLogBytes)
	_, err = s.updateJob(seq, func(j *jobs.Job) error {
		if j.Status != jobs.Assigned || j.Agent != name {
			return ErrNotAssigned
		}
		j.Log = log
		return nil
	}, func() ([]clientv3.Cmp, []clientv3.Op) { return nil, nil })
	if errors.Is(err, errSkip) {
		return ErrNotAssigned
	}
	return err
}

// SetArtifact stores the output archive of a job the agent is running. It is written before
// the job is reported, so the artifact is there once the job shows as finished.
func (s *Store) SetArtifact(id, name string, data []byte) error {
	seq, err := parseJobID(id)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if len(data) > jobs.MaxArtifactBytes {
		return fmt.Errorf("%w: artifact is larger than %d bytes", ErrInvalid, jobs.MaxArtifactBytes)
	}
	if s.ArtifactDir == "" {
		return errors.New("artifact storage is not configured")
	}
	cur, ok := s.Get(id)
	if !ok {
		return fmt.Errorf("%w: no such job", ErrInvalid)
	}
	if cur.Status != jobs.Assigned || cur.Agent != name {
		return ErrNotAssigned
	}
	if err := writeFileAtomic(s.artifactPath(seq), data); err != nil {
		return fmt.Errorf("store artifact: %w", err)
	}
	_, err = s.updateJob(seq, func(j *jobs.Job) error {
		if j.Status != jobs.Assigned || j.Agent != name {
			return ErrNotAssigned
		}
		j.HasArtifact = true
		return nil
	}, func() ([]clientv3.Cmp, []clientv3.Op) { return nil, nil })
	if errors.Is(err, errSkip) {
		return ErrNotAssigned
	}
	return err
}

// Artifact returns the output archive of a job, if it has one.
func (s *Store) Artifact(id string) ([]byte, bool) {
	seq, err := parseJobID(id)
	if err != nil {
		return nil, false
	}
	if s.ArtifactDir == "" {
		return nil, false
	}
	data, err := os.ReadFile(s.artifactPath(seq))
	if err != nil {
		return nil, false
	}
	return data, true
}

// writeFileAtomic writes to a temporary file and renames it, so a reader never sees a partial artifact.
func writeFileAtomic(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// CreatePipeline stores a pipeline and starts its first step.
func (s *Store) CreatePipeline(steps []jobs.Spec, owner string) (jobs.Pipeline, error) {
	if strings.TrimSpace(owner) == "" {
		return jobs.Pipeline{}, fmt.Errorf("%w: owner is required", ErrInvalid)
	}
	if err := jobs.ValidatePipeline(steps); err != nil {
		return jobs.Pipeline{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	next, err := s.nextSeq()
	if err != nil {
		return jobs.Pipeline{}, err
	}
	now := s.Now()
	p := jobs.Pipeline{
		ID:        pipelineID(next),
		Owner:     owner,
		Steps:     steps,
		Jobs:      []string{},
		Status:    "running",
		Submitted: now,
		Updated:   now,
	}
	if err := s.putPipeline(next, p, nil); err != nil {
		return jobs.Pipeline{}, err
	}
	if _, err := s.advancePipeline(next); err != nil {
		return jobs.Pipeline{}, err
	}
	out, ok := s.Pipeline(p.ID)
	if !ok {
		return jobs.Pipeline{}, errors.New("pipeline vanished after it was created")
	}
	return out, nil
}

// Pipeline returns a pipeline and moves it forward if its last step has finished. Calling it
// again after a crash therefore repairs a pipeline whose next step was never started.
func (s *Store) Pipeline(id string) (jobs.Pipeline, bool) {
	seq, err := parseIDWithPrefix(id, "pipe-")
	if err != nil {
		return jobs.Pipeline{}, false
	}
	p, _, ok, err := s.getPipeline(seq)
	if err != nil || !ok {
		return jobs.Pipeline{}, false
	}
	if p.Status == "running" {
		if p2, err := s.advancePipeline(seq); err == nil {
			p = p2
		}
	}
	return p, true
}

func (s *Store) getPipeline(seq int64) (jobs.Pipeline, int64, bool, error) {
	ctx, cancel := ctxTimeout()
	defer cancel()
	resp, err := s.cli.Get(ctx, s.pipelineKey(seq))
	if err != nil {
		return jobs.Pipeline{}, 0, false, err
	}
	if len(resp.Kvs) == 0 {
		return jobs.Pipeline{}, 0, false, nil
	}
	var p jobs.Pipeline
	if err := json.Unmarshal(resp.Kvs[0].Value, &p); err != nil {
		return jobs.Pipeline{}, 0, false, fmt.Errorf("corrupt pipeline %s: %w", pipelineID(seq), err)
	}
	return p, resp.Kvs[0].ModRevision, true, nil
}

// putPipeline writes a pipeline. With rev set, the write only happens if the pipeline has not
// changed since it was read, so two callers can't both start the same step.
func (s *Store) putPipeline(seq int64, p jobs.Pipeline, rev *int64) error {
	raw, err := json.Marshal(p)
	if err != nil {
		return err
	}
	ctx, cancel := ctxTimeout()
	defer cancel()
	if rev == nil {
		_, err = s.cli.Put(ctx, s.pipelineKey(seq), string(raw))
		return err
	}
	txn, err := s.cli.Txn(ctx).If(
		clientv3.Compare(clientv3.ModRevision(s.pipelineKey(seq)), "=", *rev),
	).Then(clientv3.OpPut(s.pipelineKey(seq), string(raw))).Commit()
	if err != nil {
		return err
	}
	if !txn.Succeeded {
		return errPipelineChanged
	}
	return nil
}

var errPipelineChanged = errors.New("pipeline changed under us")

// advancePipeline starts the next step, or ends the pipeline, based on its last job. It is
// safe to call at any time and more than once: nothing happens unless the last step is done.
func (s *Store) advancePipeline(seq int64) (jobs.Pipeline, error) {
	for attempt := 0; attempt < 20; attempt++ {
		p, rev, ok, err := s.getPipeline(seq)
		if err != nil {
			return jobs.Pipeline{}, err
		}
		if !ok {
			return jobs.Pipeline{}, fmt.Errorf("%w: no such pipeline", ErrInvalid)
		}
		if p.Status != "running" {
			return p, nil
		}

		// step is the index of the step to start next. jobSeq is the number its job gets.
		var step int
		var jobSeq int64
		n := len(p.Jobs)
		if n == 0 {
			step = 0
			if jobSeq, err = s.nextSeq(); err != nil {
				return jobs.Pipeline{}, err
			}
		} else {
			lastSeq, err := parseJobID(p.Jobs[n-1])
			if err != nil {
				return jobs.Pipeline{}, err
			}
			last, found, err := s.lookupJob(lastSeq)
			if err != nil {
				return jobs.Pipeline{}, err
			}
			if found {
				if !last.Status.Finished() {
					return p, nil
				}
				if last.Status != jobs.Succeeded {
					return s.finishPipeline(seq, p, rev, "failed")
				}
				if n == len(p.Steps) {
					return s.finishPipeline(seq, p, rev, "succeeded")
				}
				step = n
				if jobSeq, err = s.nextSeq(); err != nil {
					return jobs.Pipeline{}, err
				}
			} else {
				// The job record was lost after the pipeline recorded it, which can only happen
				// after a crash. Write it again under the same number.
				step = n - 1
				jobSeq = lastSeq
			}
		}

		if jobSeq != 0 && (n == 0 || step == n) {
			p.Jobs = append(p.Jobs, jobID(jobSeq))
		}
		p.Updated = s.Now()
		if err := s.putPipeline(seq, p, &rev); err != nil {
			if errors.Is(err, errPipelineChanged) {
				continue
			}
			return jobs.Pipeline{}, err
		}
		if _, err := s.writeJob(jobSeq, p.Steps[step], p.Owner, pipelineID(seq), step); err != nil {
			return jobs.Pipeline{}, err
		}
		return p, nil
	}
	return jobs.Pipeline{}, fmt.Errorf("pipeline %s: too much contention", pipelineID(seq))
}

// finishPipeline marks a pipeline as ended, unless someone else already changed it.
func (s *Store) finishPipeline(seq int64, p jobs.Pipeline, rev int64, status string) (jobs.Pipeline, error) {
	p.Status = status
	p.Updated = s.Now()
	if err := s.putPipeline(seq, p, &rev); err != nil {
		if errors.Is(err, errPipelineChanged) {
			// Another caller moved the pipeline. Read it again and let the caller decide.
			return s.advancePipeline(seq)
		}
		return jobs.Pipeline{}, err
	}
	return p, nil
}

// lookupJob reads one job and tells "not found" apart from "could not read".
func (s *Store) lookupJob(seq int64) (jobs.Job, bool, error) {
	ctx, cancel := ctxTimeout()
	defer cancel()
	resp, err := s.cli.Get(ctx, s.jobKey(seq))
	if err != nil {
		return jobs.Job{}, false, err
	}
	if len(resp.Kvs) == 0 {
		return jobs.Job{}, false, nil
	}
	var j jobs.Job
	if err := json.Unmarshal(resp.Kvs[0].Value, &j); err != nil {
		return jobs.Job{}, false, fmt.Errorf("corrupt job %s: %w", jobID(seq), err)
	}
	return j, true, nil
}

func pipelineID(seq int64) string { return "pipe-" + strconv.FormatInt(seq, 10) }

// parseIDWithPrefix reads the number from an ID such as "pipe-7".
func parseIDWithPrefix(id, prefix string) (int64, error) {
	if !strings.HasPrefix(id, prefix) {
		return 0, fmt.Errorf("%w: bad id %q", ErrInvalid, id)
	}
	n, err := strconv.ParseInt(strings.TrimPrefix(id, prefix), 10, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%w: bad id %q", ErrInvalid, id)
	}
	return n, nil
}

// idBlockSize is how many job numbers a coordinator reserves at a time.
const idBlockSize = 100

// nextSeq returns this coordinator's next job number, reserving a new block from the shared
// counter when the current one is used up. Blocks never overlap across coordinators.
func (s *Store) nextSeq() (int64, error) {
	s.idMu.Lock()
	defer s.idMu.Unlock()
	if s.nextID > s.blockEnd {
		if err := s.reserveBlock(); err != nil {
			return 0, err
		}
	}
	seq := s.nextID
	s.nextID++
	return seq, nil
}

// reserveBlock moves the shared counter forward by one block and keeps that block for this
// coordinator. Caller holds idMu.
func (s *Store) reserveBlock() error {
	for attempt := 0; attempt < 50; attempt++ {
		ctx, cancel := ctxTimeout()
		resp, err := s.cli.Get(ctx, s.seqKey())
		cancel()
		if err != nil {
			return err
		}
		var cur, rev int64
		if len(resp.Kvs) == 1 {
			cur, err = strconv.ParseInt(string(resp.Kvs[0].Value), 10, 64)
			if err != nil {
				return fmt.Errorf("corrupt sequence counter: %w", err)
			}
			rev = resp.Kvs[0].ModRevision
		}
		end := cur + idBlockSize
		ctx, cancel = ctxTimeout()
		txn, err := s.cli.Txn(ctx).
			If(clientv3.Compare(clientv3.ModRevision(s.seqKey()), "=", rev)).
			Then(clientv3.OpPut(s.seqKey(), strconv.FormatInt(end, 10))).
			Commit()
		cancel()
		if err != nil {
			return err
		}
		if txn.Succeeded {
			s.nextID = cur + 1
			s.blockEnd = end
			return nil
		}
	}
	return errors.New("could not reserve job numbers: too much contention")
}

// Poll is called by an agent on every loop. It refreshes the agent's lease, requeues jobs
// whose agents have gone silent, and claims the oldest queued job if the agent has a free slot.
func (s *Store) Poll(name string, slots, running int) (*jobs.Job, error) {
	if strings.TrimSpace(name) == "" {
		return nil, fmt.Errorf("%w: agent name is required", ErrInvalid)
	}
	if err := s.refreshAgent(name, slots, running); err != nil {
		return nil, err
	}
	if err := s.requeueOrphans(); err != nil {
		return nil, err
	}
	if running >= slots {
		return nil, nil
	}
	return s.claimOldest(name)
}

// PollWait is Poll with long polling. If no job can be handed out, the agent waits up to wait
// for one. Waiting agents are woken one at a time: each new queue entry wakes a single waiter,
// which claims the job. The rest stay asleep instead of all racing for the same job.
func (s *Store) PollWait(name string, slots, running int, wait time.Duration) (*jobs.Job, error) {
	ctrPolls.Add(1)
	deadline := time.Now().Add(wait)
	for {
		if running >= slots {
			// Nothing can be claimed, but the agent is still alive. Renew its lease, or a busy
			// agent running a long job would look dead and its job would be requeued.
			if err := s.refreshAgent(name, slots, running); err != nil {
				return nil, err
			}
			// Nothing can be claimed, so just hold the agent for a while.
			left := time.Until(deadline)
			if left > 0 {
				time.Sleep(min(left, 2*time.Second))
			}
			return nil, nil
		}
		if err := s.ensureWatch(); err != nil {
			return nil, err
		}
		// Join the waiters before looking for work, so a job queued in between still wakes us.
		ch := s.enlist()
		job, err := s.Poll(name, slots, running)
		if err != nil || job != nil {
			s.delist(ch)
			if job != nil {
				// More jobs may be queued. Pass the wakeup on to another waiter.
				s.wakeOne()
			}
			return job, err
		}
		left := time.Until(deadline)
		if left <= 0 {
			s.delist(ch)
			return nil, nil
		}
		// Wake at least every quarter of the lease TTL. Waiting alone does not renew the agent's
		// lease, so an idle waiter would otherwise look dead and its jobs could be requeued.
		tick := time.NewTimer(min(left, s.LeaseTTL/4))
		select {
		case <-ch:
		case <-tick.C:
		}
		tick.Stop()
		s.delist(ch)
	}
}

// ensureWatch starts the single etcd watch that turns queue changes into wakeups. It starts
// from the revision read here, so no queue change is missed between the read and the watch.
func (s *Store) ensureWatch() error {
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	if s.watching {
		return nil
	}
	ctx, cancel := ctxTimeout()
	resp, err := s.cli.Get(ctx, s.queuePrefix(), clientv3.WithPrefix(), clientv3.WithCountOnly())
	cancel()
	if err != nil {
		return err
	}
	s.watching = true
	go s.watchQueue(resp.Header.Revision + 1)
	return nil
}

// watchQueue wakes one waiter for every queue entry it sees. If the watch breaks, it wakes all
// waiters, so none sleeps through a change it could not see, and then starts the watch again.
func (s *Store) watchQueue(from int64) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-s.done
		cancel()
	}()
	for {
		events := s.cli.Watch(clientv3.WithRequireLeader(ctx), s.queuePrefix(),
			clientv3.WithPrefix(), clientv3.WithRev(from))
		for resp := range events {
			if resp.Err() != nil || resp.Canceled {
				break
			}
			for _, ev := range resp.Events {
				if ev.Type == clientv3.EventTypePut {
					s.wakeOne()
				}
			}
			from = resp.Header.Revision + 1
		}
		if ctx.Err() != nil {
			return
		}
		s.wakeAll()
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (s *Store) enlist() chan struct{} {
	ch := make(chan struct{}, 1)
	s.wmu.Lock()
	s.waiters = append(s.waiters, ch)
	s.wmu.Unlock()
	return ch
}

// delist removes a waiter. If it had been woken but is leaving without using the wakeup, the
// wakeup goes to another waiter, so a queued job is never left with every waiter asleep.
func (s *Store) delist(ch chan struct{}) {
	s.wmu.Lock()
	for i, w := range s.waiters {
		if w == ch {
			s.waiters = append(s.waiters[:i], s.waiters[i+1:]...)
			break
		}
	}
	s.wmu.Unlock()
	select {
	case <-ch:
		s.wakeOne()
	default:
	}
}

func (s *Store) wakeOne() {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	if len(s.waiters) == 0 {
		return
	}
	ch := s.waiters[0]
	s.waiters = s.waiters[1:]
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (s *Store) wakeAll() {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	for _, ch := range s.waiters {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	s.waiters = nil
}

// refreshAgent writes the agent's record under its lease, creating the lease on first use
// or after it has expired.
func (s *Store) refreshAgent(name string, slots, running int) error {
	s.mu.Lock()
	id, known := s.leases[name]
	last, wrote := s.written[name]
	renewed := s.renewedAt[name]
	s.mu.Unlock()

	// Only a change in slots needs a write. The running count changes with every job, and
	// writing it on each poll made the write load grow with the number of agents.
	unchanged := wrote && last[0] == slots
	// A lease kept alive within the last third of its TTL is still safe, so an unchanged agent
	// does not need another round trip just to renew it.
	if known && unchanged && time.Since(renewed) < s.LeaseTTL/3 {
		return nil
	}

	ctx, cancel := ctxTimeout()
	defer cancel()
	if known {
		ctrKeepAlive.Add(1)
		if _, err := s.cli.KeepAliveOnce(ctx, id); err != nil {
			known = false
		} else {
			s.mu.Lock()
			s.renewedAt[name] = time.Now()
			s.mu.Unlock()
			if unchanged {
				// Nothing changed and the lease is renewed, so there is nothing to write.
				return nil
			}
		}
	}
	if !known {
		ttl := int64(s.LeaseTTL / time.Second)
		if ttl < 1 {
			ttl = 1
		}
		grant, err := s.cli.Grant(ctx, ttl)
		if err != nil {
			return err
		}
		id = grant.ID
		s.mu.Lock()
		s.leases[name] = id
		s.mu.Unlock()
	}

	raw, err := json.Marshal(agentInfo{Slots: slots, Running: running, LastSeen: s.Now().UnixNano()})
	if err != nil {
		return err
	}
	if _, err := s.cli.Put(ctx, s.agentKey(name), string(raw), clientv3.WithLease(id)); err != nil {
		return err
	}
	s.mu.Lock()
	s.written[name] = [2]int{slots, running}
	s.renewedAt[name] = time.Now()
	s.mu.Unlock()
	return nil
}

// requeueOrphans moves jobs back to the queue when the agent holding them no longer has a
// live lease.
func (s *Store) requeueOrphans() error {
	// Every poll used to read all assigned jobs and all agents. With many idle agents woken by
	// each new job, that cost grew with agents times in-flight jobs. Recovery does not need to be
	// instant, so it runs at most once per requeueEvery.
	s.requeueMu.Lock()
	if time.Since(s.requeueAt) < requeueEvery {
		s.requeueMu.Unlock()
		return nil
	}
	s.requeueAt = time.Now()
	s.requeueMu.Unlock()

	ctx, cancel := ctxTimeout()
	resp, err := s.cli.Get(ctx, s.assignedPrefix(), clientv3.WithPrefix())
	if err != nil || len(resp.Kvs) == 0 {
		cancel()
		return err
	}
	// Read every live agent in one request, rather than one request per assigned job.
	alive := map[string]bool{}
	agents, err := s.cli.Get(ctx, s.agentsPrefix(), clientv3.WithPrefix(), clientv3.WithKeysOnly())
	cancel()
	if err != nil {
		return err
	}
	for _, kv := range agents.Kvs {
		alive[strings.TrimPrefix(string(kv.Key), s.agentsPrefix())] = true
	}
	for _, kv := range resp.Kvs {
		agent := string(kv.Value)
		if alive[agent] {
			continue
		}
		seq, err := seqFromKey(string(kv.Key))
		if err != nil {
			return err
		}
		_, err = s.updateJob(seq, func(j *jobs.Job) error {
			if j.Status != jobs.Assigned || j.Agent != agent {
				return errSkip
			}
			j.Status = jobs.Queued
			j.Agent = ""
			return nil
		}, func() ([]clientv3.Cmp, []clientv3.Op) {
			return []clientv3.Cmp{clientv3.Compare(clientv3.ModRevision(s.assignedKey(seq)), "=", kv.ModRevision)},
				[]clientv3.Op{clientv3.OpDelete(s.assignedKey(seq)), clientv3.OpPut(s.queueKey(seq), "")}
		})
		if err != nil && !errors.Is(err, errSkip) {
			return err
		}
	}
	return nil
}

// claimOldest hands the oldest queued job to an agent. It tries a few candidates in case
// another agent takes one first.
func (s *Store) claimOldest(name string) (*jobs.Job, error) {
	s.claimMu.Lock()
	defer s.claimMu.Unlock()
	for attempt := 0; attempt < 20; attempt++ {
		ctx, cancel := ctxTimeout()
		resp, err := s.cli.Get(ctx, s.queuePrefix(), clientv3.WithPrefix(), clientv3.WithLimit(1))
		cancel()
		if err != nil {
			return nil, err
		}
		if len(resp.Kvs) == 0 {
			return nil, nil
		}
		kv := resp.Kvs[0]
		seq, err := seqFromKey(string(kv.Key))
		if err != nil {
			return nil, err
		}
		job, err := s.updateJob(seq, func(j *jobs.Job) error {
			if j.Status != jobs.Queued {
				return errSkip
			}
			j.Status = jobs.Assigned
			j.Agent = name
			return nil
		}, func() ([]clientv3.Cmp, []clientv3.Op) {
			return []clientv3.Cmp{clientv3.Compare(clientv3.ModRevision(s.queueKey(seq)), "=", kv.ModRevision)},
				[]clientv3.Op{clientv3.OpDelete(s.queueKey(seq)), clientv3.OpPut(s.assignedKey(seq), name)}
		})
		if errors.Is(err, errSkip) {
			continue
		}
		if err != nil {
			return nil, err
		}
		return &job, nil
	}
	return nil, nil
}

// Report records the result of a job. Only the agent the job is assigned to may report it.
func (s *Store) Report(id, name string, status jobs.Status, exitCode int, log string) error {
	if !status.Finished() {
		return fmt.Errorf("status %q is not a final status", status)
	}
	seq, err := parseJobID(id)
	if err != nil {
		return err
	}
	log = keepTail(log, MaxLogBytes)
	job, err := s.updateJob(seq, func(j *jobs.Job) error {
		if j.Status != jobs.Assigned || j.Agent != name {
			return ErrNotAssigned
		}
		ec := exitCode
		j.Status = status
		j.ExitCode = &ec
		j.Log = log
		return nil
	}, func() ([]clientv3.Cmp, []clientv3.Op) {
		return []clientv3.Cmp{clientv3.Compare(clientv3.Value(s.assignedKey(seq)), "=", name)},
			[]clientv3.Op{clientv3.OpDelete(s.assignedKey(seq))}
	})
	if errors.Is(err, errSkip) {
		return ErrNotAssigned
	}
	if err == nil && job.Pipeline != "" {
		// The step is done, so the pipeline may start its next step. A failure here is not
		// the agent's problem and the report has already been recorded, so it is ignored.
		// Reading the pipeline again (GET /v1/pipelines/{id}) repairs it.
		_, _ = s.advancePipeline(pipelineSeq(job.Pipeline))
	}
	return err
}

// pipelineSeq returns the number of a pipeline ID. The ID was written by this package, so a
// parse failure cannot happen for a stored job.
func pipelineSeq(id string) int64 {
	n, _ := parseIDWithPrefix(id, "pipe-")
	return n
}

// updateJob reads a job, applies mutate, and writes it back in one transaction. The write
// only happens if the job has not changed since it was read, and if the extra conditions
// hold. It returns the updated job.
func (s *Store) updateJob(
	seq int64,
	mutate func(*jobs.Job) error,
	extra func() ([]clientv3.Cmp, []clientv3.Op),
) (jobs.Job, error) {
	for attempt := 0; attempt < 50; attempt++ {
		ctx, cancel := ctxTimeout()
		resp, err := s.cli.Get(ctx, s.jobKey(seq))
		cancel()
		if err != nil {
			return jobs.Job{}, err
		}
		if len(resp.Kvs) == 0 {
			return jobs.Job{}, fmt.Errorf("no such job %s", jobID(seq))
		}
		kv := resp.Kvs[0]
		var j jobs.Job
		if err := json.Unmarshal(kv.Value, &j); err != nil {
			return jobs.Job{}, fmt.Errorf("corrupt job %s: %w", jobID(seq), err)
		}
		if err := mutate(&j); err != nil {
			return jobs.Job{}, err
		}
		j.Updated = s.Now()
		raw, err := json.Marshal(j)
		if err != nil {
			return jobs.Job{}, err
		}

		cmps, ops := extra()
		cmps = append(cmps, clientv3.Compare(clientv3.ModRevision(s.jobKey(seq)), "=", kv.ModRevision))
		ops = append(ops, clientv3.OpPut(s.jobKey(seq), string(raw)))

		ctx, cancel = ctxTimeout()
		ctrUpdateTxn.Add(1)
		txn, err := s.cli.Txn(ctx).If(cmps...).Then(ops...).Commit()
		cancel()
		if err != nil {
			return jobs.Job{}, err
		}
		if txn.Succeeded {
			return j, nil
		}
		ctrUpdateFail.Add(1)
		// Something changed under us. Read again and retry.
	}
	return jobs.Job{}, fmt.Errorf("job %s: too much contention", jobID(seq))
}

// keepTail returns the last max bytes of s, starting on a UTF-8 character boundary.
func keepTail(s string, max int) string {
	if len(s) <= max {
		return s
	}
	s = s[len(s)-max:]
	for len(s) > 0 && !utf8.RuneStart(s[0]) {
		s = s[1:]
	}
	return s
}

// Get returns one job.
func (s *Store) Get(id string) (jobs.Job, bool) {
	seq, err := parseJobID(id)
	if err != nil {
		return jobs.Job{}, false
	}
	ctx, cancel := ctxTimeout()
	defer cancel()
	resp, err := s.cli.Get(ctx, s.jobKey(seq))
	if err != nil || len(resp.Kvs) == 0 {
		return jobs.Job{}, false
	}
	var j jobs.Job
	if err := json.Unmarshal(resp.Kvs[0].Value, &j); err != nil {
		return jobs.Job{}, false
	}
	return j, true
}

// List returns owner's most recent jobs, newest first, up to ListLimit. It reads the owner's
// index, so other users' jobs never push one of your jobs out of the list.
func (s *Store) List(owner string) ([]jobs.Job, error) {
	ctx, cancel := ctxTimeout()
	defer cancel()
	idx, err := s.cli.Get(ctx, s.ownerPrefix(owner),
		clientv3.WithPrefix(),
		clientv3.WithSort(clientv3.SortByKey, clientv3.SortDescend),
		clientv3.WithLimit(ListLimit),
		clientv3.WithKeysOnly())
	if err != nil {
		return nil, err
	}
	out := make([]jobs.Job, 0, len(idx.Kvs))
	// Fetch the jobs in batches. etcd caps the number of operations in one transaction.
	const batch = 100
	for start := 0; start < len(idx.Kvs); start += batch {
		end := min(start+batch, len(idx.Kvs))
		ops := make([]clientv3.Op, 0, end-start)
		for _, kv := range idx.Kvs[start:end] {
			seq, err := seqFromKey(string(kv.Key))
			if err != nil {
				return nil, err
			}
			ops = append(ops, clientv3.OpGet(s.jobKey(seq)))
		}
		txn, err := s.cli.Txn(ctx).Then(ops...).Commit()
		if err != nil {
			return nil, err
		}
		for _, r := range txn.Responses {
			for _, kv := range r.GetResponseRange().Kvs {
				var j jobs.Job
				if err := json.Unmarshal(kv.Value, &j); err != nil {
					return nil, fmt.Errorf("corrupt job at %s: %w", kv.Key, err)
				}
				out = append(out, j)
			}
		}
	}
	return out, nil
}

// backfillOwnerIndex adds owner index entries for jobs submitted before the index existed.
// It runs once: a marker key records that it has finished.
func (s *Store) backfillOwnerIndex() error {
	ctx, cancel := ctxTimeout()
	defer cancel()
	marker := s.prefix + "/owners-indexed"
	done, err := s.cli.Get(ctx, marker, clientv3.WithCountOnly())
	if err != nil || done.Count > 0 {
		return err
	}
	resp, err := s.cli.Get(ctx, s.jobsPrefix(), clientv3.WithPrefix())
	if err != nil {
		return err
	}
	for _, kv := range resp.Kvs {
		var j jobs.Job
		if err := json.Unmarshal(kv.Value, &j); err != nil || j.Owner == "" {
			continue
		}
		seq, err := seqFromKey(string(kv.Key))
		if err != nil {
			continue
		}
		if _, err := s.cli.Put(ctx, s.ownerKey(j.Owner, seq), ""); err != nil {
			return err
		}
	}
	_, err = s.cli.Put(ctx, marker, "1")
	return err
}

// Metrics renders the state in Prometheus text format. Counting jobs reads every job record,
// so scrape it at a sensible interval.
func (s *Store) Metrics() (string, error) {
	ctx, cancel := ctxTimeout()
	jobResp, err := s.cli.Get(ctx, s.jobsPrefix(), clientv3.WithPrefix())
	agentResp, err2 := s.cli.Get(ctx, s.agentsPrefix(), clientv3.WithPrefix())
	cancel()
	if err != nil {
		return "", err
	}
	if err2 != nil {
		return "", err2
	}

	counts := map[jobs.Status]int{}
	for _, kv := range jobResp.Kvs {
		var j jobs.Job
		if err := json.Unmarshal(kv.Value, &j); err != nil {
			continue
		}
		counts[j.Status]++
	}
	var online, slots int
	busy := counts[jobs.Assigned] // a job is assigned exactly while it holds a slot
	for _, kv := range agentResp.Kvs {
		var a agentInfo
		if err := json.Unmarshal(kv.Value, &a); err != nil {
			continue
		}
		online++
		slots += a.Slots
	}

	var b strings.Builder
	b.WriteString("# HELP minibox_jobs Number of jobs by status.\n# TYPE minibox_jobs gauge\n")
	for _, st := range []jobs.Status{jobs.Queued, jobs.Assigned, jobs.Succeeded, jobs.Failed, jobs.TimedOut} {
		fmt.Fprintf(&b, "minibox_jobs{status=%q} %d\n", string(st), counts[st])
	}
	b.WriteString("# HELP minibox_agents_online Agents with a live lease.\n# TYPE minibox_agents_online gauge\n")
	fmt.Fprintf(&b, "minibox_agents_online %d\n", online)
	b.WriteString("# HELP minibox_agent_slots Total job slots on online agents.\n# TYPE minibox_agent_slots gauge\n")
	fmt.Fprintf(&b, "minibox_agent_slots %d\n", slots)
	b.WriteString("# HELP minibox_agent_slots_busy Slots currently running a job.\n# TYPE minibox_agent_slots_busy gauge\n")
	fmt.Fprintf(&b, "minibox_agent_slots_busy %d\n", busy)
	fmt.Fprintf(&b, "minibox_debug_polls_total %d\nminibox_debug_keepalives_total %d\nminibox_debug_update_txns_total %d\nminibox_debug_update_txns_lost_total %d\n",
		ctrPolls.Load(), ctrKeepAlive.Load(), ctrUpdateTxn.Load(), ctrUpdateFail.Load())
	return b.String(), nil
}
