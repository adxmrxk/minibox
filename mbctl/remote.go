// Commands that talk to a coordinator. They need a server and a token, from flags or from
// the environment:
//
//	MB_SERVER=https://coordinator:8787  MB_CA=mbd.crt  MB_TOKEN=...
//
//	mbctl submit  [flags] -- CMD...   queue a job; --wait follows it to the end
//	mbctl jobs                        list your recent jobs
//	mbctl show    ID                  status, exit code, and log of one job
//	mbctl follow  ID                  print the log as it grows, until the job finishes
//	mbctl artifact ID [-o FILE]       download a job's /out folder (tar.gz)
//	mbctl pipeline run FILE.json      start a pipeline from a JSON file
//	mbctl pipeline show ID            status of a pipeline and each of its steps
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"mbctl/internal/api"
	"mbctl/internal/jobs"
)

// remoteCommands are the subcommands that need a coordinator.
var remoteCommands = map[string]bool{
	"submit": true, "jobs": true, "show": true, "follow": true, "artifact": true, "pipeline": true,
}

// remoteUsage is printed for bad remote commands.
const remoteUsage = `usage:
  mbctl submit [--image I] [--mem MB] [--cpus N] [--pids N] [--timeout S] [--net N]
               [-w DIR] [--cache NAME] [--artifacts] [-e K=V]... [--wait] -- CMD...
  mbctl jobs
  mbctl show ID
  mbctl follow ID
  mbctl artifact ID [-o FILE]
  mbctl pipeline run FILE.json
  mbctl pipeline show ID

connection (flags or environment): --server URL --ca FILE --token TOKEN
                                   MB_SERVER, MB_CA, MB_TOKEN`

// connect pulls --server, --ca and --token out of args and returns a client. The rest of the
// arguments are returned for the command itself.
func connect(args []string) (*api.Client, []string, error) {
	server := os.Getenv("MB_SERVER")
	ca := os.Getenv("MB_CA")
	token := os.Getenv("MB_TOKEN")
	var rest []string
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--server", "--ca", "--token":
			if i+1 >= len(args) {
				return nil, nil, fmt.Errorf("%s needs a value", args[i])
			}
			switch args[i] {
			case "--server":
				server = args[i+1]
			case "--ca":
				ca = args[i+1]
			case "--token":
				token = args[i+1]
			}
			i++
		default:
			rest = append(rest, args[i])
		}
	}
	if server == "" {
		return nil, nil, errors.New("no coordinator: set MB_SERVER or pass --server")
	}
	if token == "" {
		return nil, nil, errors.New("no token: set MB_TOKEN or pass --token")
	}
	c, err := api.New(server, token, ca)
	if err != nil {
		return nil, nil, err
	}
	return c, rest, nil
}

// runRemote dispatches a remote subcommand. The returned error is printed by main.
func runRemote(cmd string, args []string) error {
	c, rest, err := connect(args)
	if err != nil {
		return err
	}
	switch cmd {
	case "submit":
		return submit(c, rest)
	case "jobs":
		return listJobs(c)
	case "show":
		if len(rest) != 1 {
			return errors.New("usage: mbctl show ID")
		}
		return showJob(c, rest[0])
	case "follow":
		if len(rest) != 1 {
			return errors.New("usage: mbctl follow ID")
		}
		j, err := follow(c, rest[0])
		if err != nil {
			return err
		}
		return exitFor(j)
	case "artifact":
		return artifact(c, rest)
	case "pipeline":
		return pipelineCmd(c, rest)
	}
	return fmt.Errorf("unknown command %q", cmd)
}

// exitFor makes a finished job that did not succeed show up as a failed command.
func exitFor(j jobs.Job) error {
	if j.Status == jobs.Succeeded {
		return nil
	}
	return fmt.Errorf("%s ended as %s", j.ID, j.Status)
}

func submit(c *api.Client, args []string) error {
	spec := jobs.Spec{}
	wait := false
	var cmd []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			cmd = args[i+1:]
			break
		}
		if a == "--wait" {
			wait = true
			continue
		}
		if a == "--artifacts" {
			spec.Artifacts = true
			continue
		}
		if i+1 >= len(args) {
			return fmt.Errorf("%s needs a value\n%s", a, remoteUsage)
		}
		v := args[i+1]
		i++
		var err error
		switch a {
		case "--image":
			spec.Image = v
		case "--mem":
			spec.MemMB, err = strconv.Atoi(v)
		case "--cpus":
			spec.CPUs, err = strconv.ParseFloat(v, 64)
		case "--pids":
			spec.Pids, err = strconv.Atoi(v)
		case "--timeout":
			spec.TimeoutSecs, err = strconv.Atoi(v)
		case "--net":
			spec.Net = v
		case "-w", "--workdir":
			spec.Workdir = v
		case "--cache":
			spec.Cache = v
		case "-e":
			k, val, ok := strings.Cut(v, "=")
			if !ok || k == "" {
				return fmt.Errorf("-e wants KEY=VALUE, got %q", v)
			}
			if spec.Env == nil {
				spec.Env = map[string]string{}
			}
			spec.Env[k] = val
		default:
			return fmt.Errorf("unknown flag %s\n%s", a, remoteUsage)
		}
		if err != nil {
			return fmt.Errorf("%s: %v", a, err)
		}
	}
	spec.Cmd = cmd
	j, err := c.Submit(spec)
	if err != nil {
		return err
	}
	fmt.Println(j.ID)
	if !wait {
		return nil
	}
	done, err := follow(c, j.ID)
	if err != nil {
		return err
	}
	return exitFor(done)
}

func listJobs(c *api.Client) error {
	list, err := c.Jobs()
	if err != nil {
		return err
	}
	if len(list) == 0 {
		fmt.Println("no jobs yet")
		return nil
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "ID\tSTATUS\tAGENT\tEXIT\tPIPELINE\tCOMMAND")
	for _, j := range list {
		exit := "-"
		if j.ExitCode != nil {
			exit = strconv.Itoa(*j.ExitCode)
		}
		pipe := "-"
		if j.Pipeline != "" {
			pipe = fmt.Sprintf("%s step %d", j.Pipeline, j.Step+1)
		}
		agent := j.Agent
		if agent == "" {
			agent = "-"
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n", j.ID, j.Status, agent, exit, pipe, strings.Join(j.Spec.Cmd, " "))
	}
	return w.Flush()
}

func showJob(c *api.Client, id string) error {
	j, err := c.Job(id)
	if err != nil {
		return err
	}
	exit := "-"
	if j.ExitCode != nil {
		exit = strconv.Itoa(*j.ExitCode)
	}
	fmt.Printf("id:       %s\n", j.ID)
	fmt.Printf("status:   %s\n", j.Status)
	fmt.Printf("exit:     %s\n", exit)
	fmt.Printf("agent:    %s\n", dash(j.Agent))
	fmt.Printf("image:    %s\n", j.Spec.Image)
	fmt.Printf("command:  %s\n", strings.Join(j.Spec.Cmd, " "))
	if j.Pipeline != "" {
		fmt.Printf("pipeline: %s (step %d)\n", j.Pipeline, j.Step+1)
	}
	if j.HasArtifact {
		fmt.Printf("artifact: yes (mbctl artifact %s)\n", j.ID)
	}
	fmt.Println("log:")
	fmt.Print(j.Log)
	if j.Log != "" && !strings.HasSuffix(j.Log, "\n") {
		fmt.Println()
	}
	return nil
}

// dash shows "-" for an empty field.
func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// follow prints a job's log as it grows and returns the job once it has finished.
func follow(c *api.Client, id string) (jobs.Job, error) {
	printed := ""
	for {
		j, err := c.Job(id)
		if err != nil {
			return jobs.Job{}, err
		}
		switch {
		case strings.HasPrefix(j.Log, printed):
			fmt.Print(j.Log[len(printed):])
		default:
			// The log was cut to its last bytes, so print it whole rather than guess.
			fmt.Print(j.Log)
		}
		printed = j.Log
		if j.Status.Finished() {
			exit := "-"
			if j.ExitCode != nil {
				exit = strconv.Itoa(*j.ExitCode)
			}
			fmt.Fprintf(os.Stderr, "%s %s (exit %s)\n", j.ID, j.Status, exit)
			return j, nil
		}
		time.Sleep(2 * time.Second)
	}
}

func artifact(c *api.Client, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: mbctl artifact ID [-o FILE]")
	}
	id := args[0]
	out := id + ".tar.gz"
	for i := 1; i < len(args); i++ {
		if args[i] == "-o" && i+1 < len(args) {
			out = args[i+1]
			i++
			continue
		}
		return errors.New("usage: mbctl artifact ID [-o FILE]")
	}
	data, err := c.Artifact(id)
	if err != nil {
		return err
	}
	if err := os.WriteFile(out, data, 0o644); err != nil {
		return err
	}
	fmt.Printf("wrote %d bytes to %s\n", len(data), out)
	return nil
}

func pipelineCmd(c *api.Client, args []string) error {
	if len(args) < 2 {
		return errors.New("usage: mbctl pipeline run FILE.json | mbctl pipeline show ID")
	}
	switch args[0] {
	case "run":
		steps, err := readSteps(args[1])
		if err != nil {
			return err
		}
		p, err := c.CreatePipeline(steps)
		if err != nil {
			return err
		}
		fmt.Println(p.ID)
		return nil
	case "show":
		p, err := c.Pipeline(args[1])
		if err != nil {
			return err
		}
		fmt.Printf("pipeline %s: %s\n", p.ID, p.Status)
		for i := range p.Steps {
			status := "not started"
			if i < len(p.Jobs) {
				if j, err := c.Job(p.Jobs[i]); err == nil {
					status = fmt.Sprintf("%s (%s)", j.Status, j.ID)
				} else {
					status = p.Jobs[i]
				}
			}
			fmt.Printf("  step %d: %s  [%s]\n", i+1, strings.Join(p.Steps[i].Cmd, " "), status)
		}
		return nil
	}
	return errors.New("usage: mbctl pipeline run FILE.json | mbctl pipeline show ID")
}

// readSteps reads a pipeline file. It accepts {"steps": [...]} or a bare array of steps.
func readSteps(path string) ([]jobs.Spec, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var wrapped struct {
		Steps []jobs.Spec `json:"steps"`
	}
	if err := json.Unmarshal(raw, &wrapped); err == nil && wrapped.Steps != nil {
		return wrapped.Steps, nil
	}
	var bare []jobs.Spec
	if err := json.Unmarshal(raw, &bare); err != nil {
		return nil, fmt.Errorf("%s: want {\"steps\": [...]} or a list of steps: %w", path, err)
	}
	return bare, nil
}
