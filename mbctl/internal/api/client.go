// Package api is a small client for the coordinator's HTTP API. mbctl and mbhook use it.
package api

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"mbctl/internal/jobs"
)

// Client talks to one coordinator as one user.
type Client struct {
	Base  string
	Token string
	HTTP  *http.Client
}

// New returns a client for the coordinator at base. caFile, if set, is a PEM file that
// signed the coordinator's certificate. Without it, the system roots are used.
func New(base, token, caFile string) (*Client, error) {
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
	return &Client{
		Base:  strings.TrimRight(base, "/"),
		Token: token,
		HTTP: &http.Client{
			Timeout:   60 * time.Second,
			Transport: &http.Transport{TLSClientConfig: tlsCfg},
		},
	}, nil
}

// do sends one request and decodes a JSON answer into out, if out is not nil. Errors carry
// the coordinator's message.
func (c *Client) do(method, path string, body any, out any) error {
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, c.Base+path, rdr)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return ErrorFrom(method, path, resp)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

// ErrorFrom turns a non-2xx response into an error with the coordinator's message.
func ErrorFrom(method, path string, resp *http.Response) error {
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	var e struct {
		Error string `json:"error"`
	}
	msg := strings.TrimSpace(string(raw))
	if json.Unmarshal(raw, &e) == nil && e.Error != "" {
		msg = e.Error
	}
	return fmt.Errorf("%s %s: %s: %s", method, path, resp.Status, msg)
}

// Submit queues one job and returns it.
func (c *Client) Submit(spec jobs.Spec) (jobs.Job, error) {
	var j jobs.Job
	err := c.do(http.MethodPost, "/v1/jobs", spec, &j)
	return j, err
}

// Job returns one of your jobs, including its log so far.
func (c *Client) Job(id string) (jobs.Job, error) {
	var j jobs.Job
	err := c.do(http.MethodGet, "/v1/jobs/"+id, nil, &j)
	return j, err
}

// Jobs lists your recent jobs, newest first.
func (c *Client) Jobs() ([]jobs.Job, error) {
	var list []jobs.Job
	err := c.do(http.MethodGet, "/v1/jobs", nil, &list)
	return list, err
}

// Artifact downloads the output archive of one of your jobs.
func (c *Client) Artifact(id string) ([]byte, error) {
	req, err := http.NewRequest(http.MethodGet, c.Base+"/v1/jobs/"+id+"/artifact", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return nil, ErrorFrom("GET", "/v1/jobs/"+id+"/artifact", resp)
	}
	return io.ReadAll(io.LimitReader(resp.Body, jobs.MaxArtifactBytes+1))
}

// CreatePipeline starts a pipeline and returns it.
func (c *Client) CreatePipeline(steps []jobs.Spec) (jobs.Pipeline, error) {
	var p jobs.Pipeline
	err := c.do(http.MethodPost, "/v1/pipelines", map[string]any{"steps": steps}, &p)
	return p, err
}

// Pipeline returns one of your pipelines.
func (c *Client) Pipeline(id string) (jobs.Pipeline, error) {
	var p jobs.Pipeline
	err := c.do(http.MethodGet, "/v1/pipelines/"+id, nil, &p)
	return p, err
}
