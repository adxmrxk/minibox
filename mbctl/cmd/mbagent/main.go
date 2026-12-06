// mbagent runs on a host. It polls the coordinator (mbd) for jobs, runs each one
// with the minibox binary, and reports the result back.
//
//	mbagent --server http://coordinator:8787 --token SECRET --slots 4
//
// Run it as root, because minibox needs root.
package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mbctl/internal/jobs"
)

const maxLogBytes = 64 << 10

// exitTimedOut is the code minibox uses when --timeout kills a job.
const exitTimedOut = 124

func main() {
	server := flag.String("server", "http://127.0.0.1:8787", "coordinator URL")
	token := flag.String("token", os.Getenv("MBD_TOKEN"), "shared secret (or set MBD_TOKEN)")
	name := flag.String("name", hostname(), "name this agent reports as")
	slots := flag.Int("slots", 2, "how many jobs can run at once")
	minibox := flag.String("minibox", "minibox", "path to the minibox binary")
	cacheDir := flag.String("cache-dir", "/var/lib/minibox/cache", "where named job caches are kept, one folder per owner")
	idle := flag.Duration("interval", 2*time.Second, "how often to poll when there is nothing to do")
	caFile := flag.String("ca", "", "PEM file with the CA or certificate that signed the coordinator's TLS cert")
	flag.Parse()

	if *token == "" {
		log.Fatal("mbagent: a token is required (--token or MBD_TOKEN)")
	}
	if *slots < 1 {
		log.Fatal("mbagent: --slots must be at least 1")
	}
	httpClient, err := newHTTPClient(*caFile)
	if err != nil {
		log.Fatalf("mbagent: %v", err)
	}

	c := &client{base: strings.TrimRight(*server, "/"), token: *token, http: httpClient}
	var running atomic.Int32
	log.Printf("mbagent %s: %d slots, coordinator %s", *name, *slots, c.base)

	for {
		job, err := c.poll(*name, *slots, int(running.Load()))
		if err != nil {
			log.Printf("poll: %v", err)
			time.Sleep(*idle)
			continue
		}
		if job == nil {
			// The coordinator already held this poll open, so poll again straight away.
			continue
		}
		running.Add(1)
		log.Printf("running %s: %s", job.ID, strings.Join(job.Spec.Cmd, " "))
		go func(j *jobs.Job) {
			defer running.Add(-1)
			runJob(c, *name, *minibox, *cacheDir, j)
		}(job)
	}
}

// newHTTPClient returns a client that trusts the system roots, plus the CA in caFile if given.
func newHTTPClient(caFile string) (*http.Client, error) {
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("read CA file: %w", err)
		}
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("CA file has no valid PEM certificates")
		}
		tlsCfg.RootCAs = pool
	}
	return &http.Client{
		// Longer than the coordinator's poll hold (20s), so an idle poll is not cut off.
		Timeout:   35 * time.Second,
		Transport: &http.Transport{TLSClientConfig: tlsCfg},
	}, nil
}

// logInterval is how often a running job's output is sent to the coordinator.
const logInterval = 2 * time.Second

func runJob(c *client, name, minibox, cacheRoot string, j *jobs.Job) {
	out := &tailBuffer{max: maxLogBytes}

	var volumes []string // HOST:GUEST pairs for -v
	if j.Spec.Cache != "" {
		dir := filepath.Join(cacheRoot, j.Owner, j.Spec.Cache)
		if err := prepareVolume(dir); err != nil {
			failJob(c, name, j, out, fmt.Errorf("create cache folder: %w", err))
			return
		}
		volumes = append(volumes, dir+":/cache")
	}
	outDir := ""
	if j.Spec.Artifacts {
		dir, err := os.MkdirTemp("", "mb-out-")
		if err != nil {
			failJob(c, name, j, out, fmt.Errorf("create output folder: %w", err))
			return
		}
		outDir = dir
		defer os.RemoveAll(outDir)
		if err := prepareVolume(outDir); err != nil {
			failJob(c, name, j, out, fmt.Errorf("prepare output folder: %w", err))
			return
		}
		volumes = append(volumes, outDir+":/out")
	}

	cmd := exec.Command(minibox, buildArgs(j.Spec, volumes)...)
	cmd.Stdout = out
	cmd.Stderr = out

	// Send the output so far while the job runs, so `mbctl follow` can show it live.
	stop := make(chan struct{})
	var sender sync.WaitGroup
	sender.Add(1)
	go func() {
		defer sender.Done()
		t := time.NewTicker(logInterval)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				// A missed update is harmless: the next one, or the final report, has the output.
				_ = c.sendLog(j.ID, name, out.String())
			}
		}
	}()

	code := 0
	if err := cmd.Run(); err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			code = ee.ExitCode()
		} else {
			code = -1
			out.Write([]byte(fmt.Sprintf("mbagent: could not start minibox: %v\n", err)))
		}
	}
	close(stop)
	sender.Wait()

	if outDir != "" {
		uploadArtifact(c, j.ID, outDir, out)
	}

	status := jobs.Failed
	switch code {
	case 0:
		status = jobs.Succeeded
	case exitTimedOut:
		status = jobs.TimedOut
	}
	if err := reportWithRetry(c, j.ID, name, status, code, out.String()); err != nil {
		log.Printf("report %s: %v", j.ID, err)
		return
	}
	log.Printf("finished %s: %s (exit %d)", j.ID, status, code)
}

// jobUID is the host user a job's root runs as (minibox maps root inside a job to uid 100000).
// A writable volume has to be owned by it, or the job's writes do not reach the host folder.
const jobUID = 100000

// prepareVolume creates a folder that a job will write to and hands it to the job's user.
func prepareVolume(dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if err := os.Chown(dir, jobUID, jobUID); err != nil {
		return err
	}
	return os.Chmod(dir, 0o755)
}

// failJob reports a job that could not start, with the reason in its log.
func failJob(c *client, name string, j *jobs.Job, out *tailBuffer, cause error) {
	out.Write([]byte(fmt.Sprintf("mbagent: %v\n", cause)))
	if err := reportWithRetry(c, j.ID, name, jobs.Failed, -1, out.String()); err != nil {
		log.Printf("report %s: %v", j.ID, err)
	}
	log.Printf("finished %s: failed (%v)", j.ID, cause)
}

// uploadArtifact packs the job's output folder and sends it. A folder that is empty or too
// big is not sent, and the reason goes into the job's log instead.
func uploadArtifact(c *client, id, dir string, out *tailBuffer) {
	data, ok, err := collectArtifact(dir)
	switch {
	case err != nil:
		out.Write([]byte(fmt.Sprintf("mbagent: could not collect /out: %v\n", err)))
		return
	case data == nil:
		out.Write([]byte(fmt.Sprintf("mbagent: /out is larger than %d bytes compressed, not kept\n", jobs.MaxArtifactBytes)))
		return
	case !ok:
		return // nothing was written to /out
	}
	// Retry server errors and dropped connections, as results are retried. A 4xx is final.
	var err2 error
	delay := 200 * time.Millisecond
	for i := 0; i < 5; i++ {
		_, err2 = c.upload(id, data)
		if err2 == nil {
			return
		}
		var he *httpError
		if errors.As(err2, &he) && he.code < 500 {
			break
		}
		time.Sleep(delay)
		delay *= 2
	}
	out.Write([]byte(fmt.Sprintf("mbagent: could not upload artifact: %v\n", err2)))
}

// collectArtifact packs dir into a gzipped tar. It returns the archive, and ok=false when
// nothing was archived. The archive is nil when it grew past the size limit. Symlinks and
// other special files are skipped, so a job cannot make the agent read files outside its
// output folder.
func collectArtifact(dir string) ([]byte, bool, error) {
	var buf bytes.Buffer
	lw := &limitWriter{w: &buf, max: jobs.MaxArtifactBytes}
	gz := gzip.NewWriter(lw)
	tw := tar.NewWriter(gz)
	entries := 0
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil || rel == "." {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		switch {
		case d.IsDir():
			hdr, err := tar.FileInfoHeader(info, "")
			if err != nil {
				return err
			}
			hdr.Name = filepath.ToSlash(rel) + "/"
			if err := tw.WriteHeader(hdr); err != nil {
				return err
			}
		case info.Mode().IsRegular():
			hdr, err := tar.FileInfoHeader(info, "")
			if err != nil {
				return err
			}
			hdr.Name = filepath.ToSlash(rel)
			if err := tw.WriteHeader(hdr); err != nil {
				return err
			}
			f, err := os.Open(path)
			if err != nil {
				return err
			}
			defer f.Close()
			if _, err := io.Copy(tw, f); err != nil {
				return err
			}
		default:
			return nil // symlinks, devices, sockets: not archived
		}
		entries++
		return nil
	})
	// The size limit surfaces as a write error somewhere in the chain, so check it first.
	if err == nil {
		err = tw.Close()
	}
	if err == nil {
		err = gz.Close()
	}
	if lw.exceeded {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return buf.Bytes(), entries > 0, nil
}

// limitWriter stops accepting data once max bytes have been written, and records that it did.
type limitWriter struct {
	w        io.Writer
	max      int
	n        int
	exceeded bool
}

func (l *limitWriter) Write(p []byte) (int, error) {
	if l.n+len(p) > l.max {
		l.exceeded = true
		return 0, errors.New("archive is too large")
	}
	l.n += len(p)
	return l.w.Write(p)
}

// reportWithRetry sends a job's result, retrying with backoff while the coordinator is
// unreachable or failing with a 5xx. A job that is never reported stays assigned forever, so
// losing a result is worse than a short wait. A 4xx is final: retrying it cannot succeed.
func reportWithRetry(c *client, id, name string, status jobs.Status, code int, log string) error {
	const attempts = 8
	delay := 200 * time.Millisecond
	var err error
	for i := 0; i < attempts; i++ {
		err = c.report(id, name, status, code, log)
		if err == nil {
			return nil
		}
		var he *httpError
		if errors.As(err, &he) && he.code < 500 {
			return err
		}
		time.Sleep(delay)
		if delay < 5*time.Second {
			delay *= 2
		}
	}
	return fmt.Errorf("gave up after %d attempts: %w", attempts, err)
}

// httpError is a non-2xx answer from the coordinator.
type httpError struct {
	code int
	msg  string
}

func (e *httpError) Error() string { return e.msg }

// buildArgs turns a job spec into `minibox run` arguments. volumes are HOST:GUEST pairs the
// agent adds for the job's cache and output folders.
func buildArgs(s jobs.Spec, volumes []string) []string {
	args := []string{"run", "--image", s.Image}
	for _, v := range volumes {
		args = append(args, "-v", v)
	}
	if s.Net != "" {
		args = append(args, "--net", s.Net)
	}
	if s.MemMB > 0 {
		args = append(args, "--mem", strconv.Itoa(s.MemMB))
	}
	if s.CPUs > 0 {
		args = append(args, "--cpus", strconv.FormatFloat(s.CPUs, 'f', -1, 64))
	}
	if s.Pids > 0 {
		args = append(args, "--pids", strconv.Itoa(s.Pids))
	}
	if s.TimeoutSecs > 0 {
		args = append(args, "--timeout", strconv.Itoa(s.TimeoutSecs))
	}
	if s.Workdir != "" {
		args = append(args, "-w", s.Workdir)
	}
	keys := make([]string, 0, len(s.Env))
	for k := range s.Env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		args = append(args, "-e", k+"="+s.Env[k])
	}
	args = append(args, "--")
	return append(args, s.Cmd...)
}

// tailBuffer keeps the last max bytes written to it, so a chatty job can't fill memory. It is
// written by the job's output pipes and read by the live-log sender, so it is locked.
type tailBuffer struct {
	mu  sync.Mutex
	buf []byte
	max int
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if len(t.buf) > t.max {
		t.buf = t.buf[len(t.buf)-t.max:]
	}
	return len(p), nil
}

func (t *tailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(t.buf)
}

// client talks to the coordinator.
type client struct {
	base  string
	token string
	http  *http.Client
}

func (c *client) do(method, path string, body any, out any) (int, error) {
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, c.base+path, rdr)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 && resp.StatusCode != http.StatusNoContent {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return resp.StatusCode, &httpError{
			code: resp.StatusCode,
			msg:  fmt.Sprintf("%s %s: %s: %s", method, path, resp.Status, strings.TrimSpace(string(msg))),
		}
	}
	if out != nil && resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			return resp.StatusCode, err
		}
	}
	return resp.StatusCode, nil
}

// poll returns the job assigned to this agent, or nil if there is none.
func (c *client) poll(name string, slots, running int) (*jobs.Job, error) {
	var job jobs.Job
	code, err := c.do(http.MethodPost, "/v1/agents/poll",
		map[string]any{"name": name, "slots": slots, "running": running}, &job)
	if err != nil {
		return nil, err
	}
	if code == http.StatusNoContent {
		return nil, nil
	}
	return &job, nil
}

// sendLog replaces a running job's output on the coordinator.
func (c *client) sendLog(id, name, log string) error {
	_, err := c.do(http.MethodPost, "/v1/jobs/"+id+"/log", map[string]any{
		"agent": name,
		"log":   log,
	}, nil)
	return err
}

// upload sends a job's output archive, which is raw gzip data, not JSON.
func (c *client) upload(id string, data []byte) (int, error) {
	req, err := http.NewRequest(http.MethodPost, c.base+"/v1/jobs/"+id+"/artifact", bytes.NewReader(data))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/gzip")
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return resp.StatusCode, &httpError{
			code: resp.StatusCode,
			msg:  fmt.Sprintf("upload artifact: %s: %s", resp.Status, strings.TrimSpace(string(msg))),
		}
	}
	return resp.StatusCode, nil
}

func (c *client) report(id, name string, status jobs.Status, code int, log string) error {
	_, err := c.do(http.MethodPost, "/v1/jobs/"+id+"/report", map[string]any{
		"agent":     name,
		"status":    string(status),
		"exit_code": code,
		"log":       log,
	}, nil)
	return err
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "agent"
	}
	return h
}
