// mbhook receives GitHub webhooks and runs the tests for each pull request and push as a
// minibox job. It reports the result back to the commit as a status check.
//
//	mbhook --config mbhook.json            (MB_WEBHOOK_SECRET and MB_TOKEN must be set)
//
// Set MB_GITHUB_TOKEN to post statuses to GitHub. Without it, results are only logged.
//
// The config names the repositories to test and what to run in each. A repository that is
// not in the config is ignored, so anyone who can open a pull request cannot make the
// coordinator run code for other repositories. The commands in the config run on the
// pull request's code inside a minibox box. The box is isolated, but it has network access
// when the net setting is "bridge", which is needed for git to clone.
package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"

	"mbctl/internal/api"
	"mbctl/internal/jobs"
)

// repoConfig says how to test one repository.
type repoConfig struct {
	Image       string   `json:"image"`
	Net         string   `json:"net,omitempty"`
	MemMB       int      `json:"mem_mb,omitempty"`
	TimeoutSecs int      `json:"timeout_secs,omitempty"`
	Commands    []string `json:"commands"`
}

// config is the whole mbhook.json file.
type config struct {
	Listen      string `json:"listen"`
	Coordinator string `json:"coordinator"`
	CA          string `json:"ca,omitempty"`
	// TLSCert and TLSKey, when set, make the webhook listener serve HTTPS. GitHub sends the
	// signed payloads, so HTTPS keeps the signature and the payload private on the wire.
	TLSCert   string                `json:"tls_cert,omitempty"`
	TLSKey    string                `json:"tls_key,omitempty"`
	GitHubAPI string                `json:"github_api,omitempty"`
	Repos     map[string]repoConfig `json:"repos"`
}

// fullName is "owner/name". It goes into a shell command, so it is checked strictly.
var fullName = regexp.MustCompile(`^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$`)
var sha1Hex = regexp.MustCompile(`^[0-9a-f]{40}$`)

func loadConfig(path string) (config, error) {
	var cfg config
	raw, err := os.ReadFile(path)
	if err != nil {
		return cfg, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return cfg, fmt.Errorf("%s: %w", path, err)
	}
	if cfg.Listen == "" {
		cfg.Listen = ":9000"
	}
	if cfg.Coordinator == "" {
		return cfg, errors.New("config needs a coordinator URL")
	}
	if cfg.GitHubAPI == "" {
		cfg.GitHubAPI = "https://api.github.com"
	}
	if len(cfg.Repos) == 0 {
		return cfg, errors.New("config lists no repos")
	}
	for name, r := range cfg.Repos {
		if !fullName.MatchString(name) {
			return cfg, fmt.Errorf("repo %q is not in owner/name form", name)
		}
		if r.Image == "" || len(r.Commands) == 0 {
			return cfg, fmt.Errorf("repo %q needs an image and at least one command", name)
		}
	}
	return cfg, nil
}

// target is one commit to test.
type target struct {
	Repo string
	SHA  string
	PR   int // pull request number, or 0 for a push
}

// validSignature checks GitHub's X-Hub-Signature-256 header against the body.
func validSignature(secret, body []byte, header string) bool {
	if !strings.HasPrefix(header, "sha256=") {
		return false
	}
	got, err := hex.DecodeString(strings.TrimPrefix(header, "sha256="))
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, secret)
	mac.Write(body)
	return hmac.Equal(mac.Sum(nil), got)
}

type pullEvent struct {
	Action      string `json:"action"`
	Number      int    `json:"number"`
	PullRequest struct {
		Head struct {
			SHA string `json:"sha"`
		} `json:"head"`
	} `json:"pull_request"`
	Repository struct {
		FullName string `json:"full_name"`
	} `json:"repository"`
}

type pushEvent struct {
	Ref     string `json:"ref"`
	After   string `json:"after"`
	Deleted bool   `json:"deleted"`
	Repo    struct {
		FullName string `json:"full_name"`
	} `json:"repository"`
}

// parseEvent turns a webhook into the commit to test. ok is false for events that should be
// ignored, such as a pull request being closed.
func parseEvent(event string, body []byte) (t target, ok bool, err error) {
	switch event {
	case "pull_request":
		var e pullEvent
		if err := json.Unmarshal(body, &e); err != nil {
			return target{}, false, err
		}
		switch e.Action {
		case "opened", "reopened", "synchronize":
		default:
			return target{}, false, nil
		}
		return target{Repo: e.Repository.FullName, SHA: e.PullRequest.Head.SHA, PR: e.Number}, true, nil
	case "push":
		var e pushEvent
		if err := json.Unmarshal(body, &e); err != nil {
			return target{}, false, err
		}
		if e.Deleted || !strings.HasPrefix(e.Ref, "refs/heads/") {
			return target{}, false, nil
		}
		return target{Repo: e.Repo.FullName, SHA: e.After}, true, nil
	}
	return target{}, false, nil
}

// buildSpec is the job that tests one commit: clone the repository, check out the commit, and
// run the configured commands. Each command must succeed for the job to succeed.
func buildSpec(t target, rc repoConfig) jobs.Spec {
	steps := []string{
		// Alpine-based images often lack git. Install it if it is missing. Other images must
		// ship git themselves.
		"command -v git >/dev/null 2>&1 || apk add --no-cache -q git",
		"git clone -q https://github.com/" + t.Repo + ".git /tmp/repo",
		"cd /tmp/repo",
	}
	if t.PR > 0 {
		// Pull request commits are not on any branch, so fetch the PR's ref first.
		steps = append(steps, fmt.Sprintf("git fetch -q origin refs/pull/%d/head", t.PR))
	}
	steps = append(steps, "git checkout -q "+t.SHA)
	steps = append(steps, rc.Commands...)

	net := rc.Net
	if net == "" {
		net = "bridge"
	}
	timeout := rc.TimeoutSecs
	if timeout == 0 {
		timeout = 900
	}
	return jobs.Spec{
		Image:       rc.Image,
		Cmd:         []string{"sh", "-c", strings.Join(steps, " && ")},
		Net:         net,
		MemMB:       rc.MemMB,
		TimeoutSecs: timeout,
		Env:         map[string]string{"GIT_TERMINAL_PROMPT": "0"},
		Workdir:     "/tmp",
	}
}

// github posts commit statuses.
type github struct {
	base  string
	token string
	http  *http.Client
}

// setStatus posts a status to a commit. Without a token it only logs, so the hook can be run
// before GitHub access is set up.
func (g *github) setStatus(repo, sha, state, desc string) error {
	if len(desc) > 140 {
		desc = desc[:140]
	}
	if g.token == "" {
		log.Printf("status %s %s: %s %s (no MB_GITHUB_TOKEN, not posted)", repo, sha[:8], state, desc)
		return nil
	}
	raw, _ := json.Marshal(map[string]string{
		"state":       state,
		"context":     "minibox",
		"description": desc,
	})
	req, err := http.NewRequest(http.MethodPost, g.base+"/repos/"+repo+"/statuses/"+sha, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+g.token)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	req.Header.Set("Content-Type", "application/json")
	resp, err := g.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("github status: %s: %s", resp.Status, strings.TrimSpace(string(msg)))
	}
	return nil
}

// maxRun is how long the hook waits for one job before it gives up and reports a failure.
const maxRun = 2 * time.Hour

type server struct {
	cfg       config
	secret    []byte
	coord     *api.Client
	gh        *github
	slots     chan struct{}
	pollEvery time.Duration
}

func newServer(cfg config, secret []byte, coord *api.Client, gh *github) *server {
	return &server{
		cfg:       cfg,
		secret:    secret,
		coord:     coord,
		gh:        gh,
		slots:     make(chan struct{}, 4), // at most four tests queued from here at once
		pollEvery: 3 * time.Second,
	}
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != "/webhook" {
		http.NotFound(w, r)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
		return
	}
	if !validSignature(s.secret, body, r.Header.Get("X-Hub-Signature-256")) {
		http.Error(w, "bad signature", http.StatusUnauthorized)
		return
	}
	t, ok, err := parseEvent(r.Header.Get("X-GitHub-Event"), body)
	if err != nil {
		http.Error(w, "bad payload", http.StatusBadRequest)
		return
	}
	if !ok {
		fmt.Fprintln(w, "ignored")
		return
	}
	rc, configured := s.cfg.Repos[t.Repo]
	if !configured {
		fmt.Fprintln(w, "repo not configured")
		return
	}
	if !sha1Hex.MatchString(t.SHA) {
		http.Error(w, "bad commit id", http.StatusBadRequest)
		return
	}
	select {
	case s.slots <- struct{}{}:
	default:
		// GitHub redelivers webhooks that get a 5xx, so asking it to retry is safe.
		http.Error(w, "busy, try again", http.StatusServiceUnavailable)
		return
	}
	go func() {
		defer func() { <-s.slots }()
		s.run(t, rc)
	}()
	w.WriteHeader(http.StatusAccepted)
	fmt.Fprintln(w, "queued")
}

// run submits the job for one commit, then reports its result to GitHub.
func (s *server) run(t target, rc repoConfig) {
	s.report(t, "pending", "queued on minibox")
	job, err := s.coord.Submit(buildSpec(t, rc))
	if err != nil {
		s.report(t, "error", "could not queue job: "+err.Error())
		return
	}
	s.report(t, "pending", "running as "+job.ID)

	deadline := time.Now().Add(maxRun)
	for time.Now().Before(deadline) {
		time.Sleep(s.pollEvery)
		cur, err := s.coord.Job(job.ID)
		if err != nil {
			continue // a blip talking to the coordinator; try again until the deadline
		}
		if !cur.Status.Finished() {
			continue
		}
		if cur.Status == jobs.Succeeded {
			s.report(t, "success", job.ID+" passed")
		} else {
			s.report(t, "failure", fmt.Sprintf("%s %s", job.ID, cur.Status))
		}
		return
	}
	s.report(t, "failure", job.ID+" did not finish in time")
}

func (s *server) report(t target, state, desc string) {
	log.Printf("%s %s: %s (%s)", t.Repo, t.SHA[:8], state, desc)
	if err := s.gh.setStatus(t.Repo, t.SHA, state, desc); err != nil {
		log.Printf("could not post status for %s: %v", t.SHA[:8], err)
	}
}

func main() {
	cfgPath := flag.String("config", "mbhook.json", "path to the config file")
	flag.Parse()

	cfg, err := loadConfig(*cfgPath)
	if err != nil {
		log.Fatalf("mbhook: %v", err)
	}
	secret := os.Getenv("MB_WEBHOOK_SECRET")
	if secret == "" {
		log.Fatal("mbhook: MB_WEBHOOK_SECRET must be set to the secret you gave GitHub")
	}
	token := os.Getenv("MB_TOKEN")
	if token == "" {
		log.Fatal("mbhook: MB_TOKEN must be a coordinator user token")
	}
	coord, err := api.New(cfg.Coordinator, token, cfg.CA)
	if err != nil {
		log.Fatalf("mbhook: %v", err)
	}
	gh := &github{
		base:  strings.TrimRight(cfg.GitHubAPI, "/"),
		token: os.Getenv("MB_GITHUB_TOKEN"),
		http:  &http.Client{Timeout: 30 * time.Second},
	}
	srv := newServer(cfg, []byte(secret), coord, gh)
	log.Printf("mbhook listening on %s (tls=%t) for %d repo(s); coordinator %s", cfg.Listen, cfg.TLSCert != "", len(cfg.Repos), cfg.Coordinator)
	if cfg.TLSCert != "" {
		if cfg.TLSKey == "" {
			log.Fatal("mbhook: tls_cert is set but tls_key is not")
		}
		log.Fatal(http.ListenAndServeTLS(cfg.Listen, cfg.TLSCert, cfg.TLSKey, srv))
	}
	log.Fatal(http.ListenAndServe(cfg.Listen, srv))
}
