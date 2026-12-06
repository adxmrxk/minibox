package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"mbctl/internal/api"
)

const testSecret = "shh"
const testSHA = "0123456789abcdef0123456789abcdef01234567"

func sign(body []byte) string {
	mac := hmac.New(sha256.New, []byte(testSecret))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func TestSignatureMustMatch(t *testing.T) {
	body := []byte(`{"x":1}`)
	if !validSignature([]byte(testSecret), body, sign(body)) {
		t.Fatal("correct signature was refused")
	}
	if validSignature([]byte(testSecret), []byte(`{"x":2}`), sign(body)) {
		t.Fatal("signature for a different body was accepted")
	}
	if validSignature([]byte("other"), body, sign(body)) {
		t.Fatal("signature with the wrong secret was accepted")
	}
	if validSignature([]byte(testSecret), body, "") || validSignature([]byte(testSecret), body, "sha256=zz") {
		t.Fatal("missing or malformed signature was accepted")
	}
}

func TestParseEventChoosesWhatToTest(t *testing.T) {
	prOpen := []byte(`{"action":"opened","number":7,"pull_request":{"head":{"sha":"` + testSHA + `"}},"repository":{"full_name":"acme/app"}}`)
	got, ok, err := parseEvent("pull_request", prOpen)
	if err != nil || !ok || got.PR != 7 || got.SHA != testSHA || got.Repo != "acme/app" {
		t.Fatalf("opened PR not parsed: %+v %v %v", got, ok, err)
	}

	prClosed := []byte(`{"action":"closed","number":7,"pull_request":{"head":{"sha":"` + testSHA + `"}},"repository":{"full_name":"acme/app"}}`)
	if _, ok, _ := parseEvent("pull_request", prClosed); ok {
		t.Fatal("a closed pull request should not be tested")
	}

	push := []byte(`{"ref":"refs/heads/main","after":"` + testSHA + `","deleted":false,"repository":{"full_name":"acme/app"}}`)
	got, ok, _ = parseEvent("push", push)
	if !ok || got.PR != 0 || got.SHA != testSHA {
		t.Fatalf("branch push not parsed: %+v %v", got, ok)
	}

	tag := []byte(`{"ref":"refs/tags/v1","after":"` + testSHA + `","deleted":false,"repository":{"full_name":"acme/app"}}`)
	if _, ok, _ := parseEvent("push", tag); ok {
		t.Fatal("a tag push should not be tested")
	}

	deleted := []byte(`{"ref":"refs/heads/gone","after":"0000000000000000000000000000000000000000","deleted":true,"repository":{"full_name":"acme/app"}}`)
	if _, ok, _ := parseEvent("push", deleted); ok {
		t.Fatal("a deleted branch should not be tested")
	}

	if _, ok, _ := parseEvent("issues", []byte(`{}`)); ok {
		t.Fatal("unrelated events should be ignored")
	}
}

func TestBuildSpecFetchesThePullRequestCommit(t *testing.T) {
	spec := buildSpec(target{Repo: "acme/app", SHA: testSHA, PR: 7}, repoConfig{
		Image:    "ci",
		Commands: []string{"make test"},
	})
	script := spec.Cmd[2]
	for _, want := range []string{
		"git clone -q https://github.com/acme/app.git /tmp/repo",
		"git fetch -q origin refs/pull/7/head",
		"git checkout -q " + testSHA,
		"make test",
	} {
		if !strings.Contains(script, want) {
			t.Fatalf("script is missing %q:\n%s", want, script)
		}
	}
	if spec.Net != "bridge" || spec.TimeoutSecs != 900 || spec.Env["GIT_TERMINAL_PROMPT"] != "0" {
		t.Fatalf("defaults wrong: %+v", spec)
	}
	if spec.Validate() != nil {
		t.Fatalf("the spec should be valid: %v", spec.Validate())
	}
}

// fakeCoordinator accepts one job and reports it as succeeded. It records what was submitted.
func fakeCoordinator(t *testing.T) (*httptest.Server, *[]string) {
	t.Helper()
	var mu sync.Mutex
	var submitted []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/jobs":
			body, _ := io.ReadAll(r.Body)
			submitted = append(submitted, string(body))
			w.WriteHeader(http.StatusCreated)
			fmt.Fprint(w, `{"id":"job-1","owner":"hook","spec":{"image":"ci","cmd":["x"]},"status":"queued"}`)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/jobs/job-1":
			fmt.Fprint(w, `{"id":"job-1","owner":"hook","spec":{"image":"ci","cmd":["x"]},"status":"succeeded"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &submitted
}

// fakeGitHub records the statuses posted to it.
func fakeGitHub(t *testing.T) (*httptest.Server, *[]string) {
	t.Helper()
	var mu sync.Mutex
	var states []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method != http.MethodPost || !strings.HasPrefix(r.URL.Path, "/repos/acme/app/statuses/") {
			http.NotFound(w, r)
			return
		}
		var body struct {
			State string `json:"state"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		states = append(states, body.State)
		w.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(srv.Close)
	return srv, &states
}

func testConfig() config {
	return config{
		Coordinator: "http://unused",
		Repos: map[string]repoConfig{
			"acme/app": {Image: "ci", Commands: []string{"make test"}},
		},
	}
}

func post(t *testing.T, h http.Handler, event string, body []byte, sig string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(string(body)))
	req.Header.Set("X-GitHub-Event", event)
	req.Header.Set("X-Hub-Signature-256", sig)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestWebhookRunsTheJobAndReportsSuccess(t *testing.T) {
	coordSrv, submitted := fakeCoordinator(t)
	ghSrv, states := fakeGitHub(t)
	coord, err := api.New(coordSrv.URL, "user-token", "")
	if err != nil {
		t.Fatal(err)
	}
	gh := &github{base: ghSrv.URL, token: "gh-token", http: ghSrv.Client()}
	s := newServer(testConfig(), []byte(testSecret), coord, gh)
	s.pollEvery = 10 * time.Millisecond

	body := []byte(`{"ref":"refs/heads/main","after":"` + testSHA + `","deleted":false,"repository":{"full_name":"acme/app"}}`)
	rec := post(t, s, "push", body, sign(body))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("want 202, got %d: %s", rec.Code, rec.Body.String())
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(*states) >= 3 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if strings.Join(*states, ",") != "pending,pending,success" {
		t.Fatalf("statuses posted: %v", *states)
	}
	if len(*submitted) != 1 || !strings.Contains((*submitted)[0], "git checkout -q "+testSHA) {
		t.Fatalf("job not submitted as expected: %v", *submitted)
	}
}

func TestWebhookRefusesBadSignature(t *testing.T) {
	coord, _ := api.New("http://unused", "t", "")
	s := newServer(testConfig(), []byte(testSecret), coord, &github{})
	body := []byte(`{"ref":"refs/heads/main","after":"` + testSHA + `","repository":{"full_name":"acme/app"}}`)
	if rec := post(t, s, "push", body, "sha256=00"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("want 401, got %d", rec.Code)
	}
}

func TestWebhookIgnoresRepositoriesNotInConfig(t *testing.T) {
	coordSrv, submitted := fakeCoordinator(t)
	coord, _ := api.New(coordSrv.URL, "t", "")
	s := newServer(testConfig(), []byte(testSecret), coord, &github{})
	body := []byte(`{"ref":"refs/heads/main","after":"` + testSHA + `","repository":{"full_name":"someone/else"}}`)
	rec := post(t, s, "push", body, sign(body))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "not configured") {
		t.Fatalf("unknown repo should be ignored, got %d %q", rec.Code, rec.Body.String())
	}
	if len(*submitted) != 0 {
		t.Fatal("a job was submitted for a repository that is not configured")
	}
}

func TestLoadConfigRejectsBadRepoNames(t *testing.T) {
	cfg := testConfig()
	cfg.Repos = map[string]repoConfig{"acme/app; rm -rf /": {Image: "ci", Commands: []string{"x"}}}
	dir := t.TempDir()
	raw, _ := json.Marshal(cfg)
	path := dir + "/mbhook.json"
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfig(path); err == nil {
		t.Fatal("a repo name with shell characters must be refused")
	}
}
