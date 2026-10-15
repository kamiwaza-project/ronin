// Command gotemplate-harness renders test cases with Go's text/template, the
// reference implementation for rsmad-gotemplate (docs/spec/06-client.md §7).
//
// It reads a JSON array of cases on stdin and writes a JSON object mapping
// each case name to its output and error text. `cargo xtask gotemplate-golden`
// drives it and stores the result as fixtures/gotemplate/golden.json.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"text/template"
)

type testCase struct {
	Name       string          `json:"name"`
	Template   string          `json:"template"`
	Data       json.RawMessage `json:"data"`
	Fixture    string          `json:"fixture"`
	MissingKey string          `json:"missingkey"`
	Delims     []string        `json:"delims"`
	Funcs      bool            `json:"funcs"`
}

type result struct {
	Output string  `json:"output"`
	Error  *string `json:"error"`
}

// Task and Job are struct fixtures: they show how Go formats structs, ints
// and nested values, which JSON data alone cannot express.
type Task struct {
	Name   string
	Driver string
	CPU    int
	Memory uint64
	Env    map[string]string
}

type Job struct {
	ID       string
	Priority int
	Weight   float64
	Stop     bool
	Tasks    []Task
	Meta     map[string]string
	Parent   *Job
	Tags     []string
}

func fixture(name string) (any, error) {
	switch name {
	case "job":
		return Job{
			ID:       "web",
			Priority: 50,
			Weight:   1.5,
			Tasks: []Task{
				{Name: "server", Driver: "docker", CPU: 500, Memory: 256, Env: map[string]string{"PORT": "8080", "MODE": "prod"}},
				{Name: "sidecar", Driver: "exec", CPU: 100, Memory: 64},
			},
			Meta: map[string]string{"team": "core", "env": "prod"},
			Tags: []string{"a", "b"},
		}, nil
	case "task":
		return Task{Name: "server", Driver: "docker", CPU: 500, Memory: 256}, nil
	case "ints":
		return map[string]any{"I8": int8(-8), "U8": uint8(8), "I64": int64(-64), "U64": uint64(1 << 63), "F32": float32(1.25)}, nil
	}
	return nil, fmt.Errorf("unknown fixture %q", name)
}

// normalize converts json.Number like serde_json does: integers stay
// integers (int64, or uint64 when large), everything else becomes float64.
func normalize(v any) any {
	switch t := v.(type) {
	case json.Number:
		if i, err := t.Int64(); err == nil {
			return i
		}
		var u uint64
		if _, err := fmt.Sscan(t.String(), &u); err == nil && !strings.ContainsAny(t.String(), ".eE-") {
			return u
		}
		f, _ := t.Float64()
		return f
	case map[string]any:
		for k, e := range t {
			t[k] = normalize(e)
		}
		return t
	case []any:
		for i, e := range t {
			t[i] = normalize(e)
		}
		return t
	}
	return v
}

// funcs are the custom functions available when a case sets "funcs": true.
// The Rust side registers equivalents.
var funcs = template.FuncMap{
	"upper": strings.ToUpper,
	"join": func(items []any, sep string) string {
		parts := make([]string, len(items))
		for i, item := range items {
			parts[i] = fmt.Sprint(item)
		}
		return strings.Join(parts, sep)
	},
	"add":  func(a, b int) int { return a + b },
	"fail": func() (string, error) { return "", fmt.Errorf("custom failure") },
}

func run(c testCase) result {
	var data any
	if c.Fixture != "" {
		d, err := fixture(c.Fixture)
		if err != nil {
			msg := err.Error()
			return result{Error: &msg}
		}
		data = d
	} else if len(c.Data) > 0 {
		dec := json.NewDecoder(bytes.NewReader(c.Data))
		dec.UseNumber()
		if err := dec.Decode(&data); err != nil {
			msg := "bad data: " + err.Error()
			return result{Error: &msg}
		}
		data = normalize(data)
	}
	t := template.New(c.Name)
	if len(c.Delims) == 2 {
		t = t.Delims(c.Delims[0], c.Delims[1])
	}
	if c.MissingKey != "" {
		t = t.Option("missingkey=" + c.MissingKey)
	}
	if c.Funcs {
		t = t.Funcs(funcs)
	}
	t, err := t.Parse(c.Template)
	if err != nil {
		msg := err.Error()
		return result{Error: &msg}
	}
	var out bytes.Buffer
	if err := t.Execute(&out, data); err != nil {
		msg := err.Error()
		return result{Output: out.String(), Error: &msg}
	}
	return result{Output: out.String()}
}

func main() {
	var cases []testCase
	if err := json.NewDecoder(os.Stdin).Decode(&cases); err != nil {
		fmt.Fprintln(os.Stderr, "reading cases:", err)
		os.Exit(2)
	}
	// encoding/json writes map keys in sorted order.
	results := make(map[string]result, len(cases))
	for _, c := range cases {
		if _, dup := results[c.Name]; dup {
			fmt.Fprintln(os.Stderr, "duplicate case name:", c.Name)
			os.Exit(2)
		}
		results[c.Name] = run(c)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	if err := enc.Encode(results); err != nil {
		fmt.Fprintln(os.Stderr, "writing results:", err)
		os.Exit(2)
	}
}
