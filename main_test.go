package main

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

const zeroSHA = "0000000000000000000000000000000000000000"

var testWindow = window{
	since: time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC),
	until: time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC),
}

type node struct {
	login, date string
	parents     []string
}

type fakeGitHub struct {
	graph       map[string]node
	branches    map[string]string
	activity    []map[string]any
	pulls       []map[string]any
	pullCommits map[string][]string
	failDiffFor string
	pageSize    int
}

func (f *fakeGitHub) reach(sha string) []string {
	seen := []string{sha}
	for i := 0; i < len(seen); i++ {
		for _, parent := range f.graph[seen[i]].parents {
			if !slices.Contains(seen, parent) {
				seen = append(seen, parent)
			}
		}
	}
	return seen
}

func (f *fakeGitHub) view(sha string) map[string]any {
	n := f.graph[sha]
	who := map[string]any{"name": n.login, "email": n.login + "@example.com", "date": n.date}
	parents := []map[string]any{}
	for _, parent := range n.parents {
		parents = append(parents, map[string]any{"sha": parent})
	}
	return map[string]any{
		"sha": sha, "html_url": "https://example.com/" + sha, "parents": parents,
		"author": map[string]any{"login": n.login}, "committer": nil,
		"commit": map[string]any{"author": who, "committer": who, "message": sha},
	}
}

func (f *fakeGitHub) views(shas []string) []map[string]any {
	views := []map[string]any{}
	for _, sha := range shas {
		views = append(views, f.view(sha))
	}
	return views
}

func (f *fakeGitHub) start(t *testing.T) *client {
	send := func(w http.ResponseWriter, status int, body any) {
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(body)
	}
	mux := http.NewServeMux()
	handle := func(pattern string, body func(*http.Request) any) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) { send(w, 200, body(r)) })
	}
	handle("GET /meta", func(*http.Request) any { return map[string]any{} })
	handle("GET /users/{user}", func(r *http.Request) any { return map[string]any{"login": r.PathValue("user")} })
	handle("GET /repos/o/r", func(*http.Request) any { return map[string]any{"default_branch": "main"} })
	handle("GET /repos/o/r/branches", func(*http.Request) any {
		branches := []map[string]any{}
		for _, name := range slices.Sorted(maps.Keys(f.branches)) {
			branches = append(branches, map[string]any{"name": name, "commit": map[string]any{"sha": f.branches[name]}})
		}
		return branches
	})
	mux.HandleFunc("GET /repos/o/r/activity", func(w http.ResponseWriter, r *http.Request) {
		events := slices.Clone(f.activity)
		slices.Reverse(events)
		if f.pageSize > 0 && len(events) > f.pageSize {
			if r.URL.Query().Get("after") == "" {
				w.Header().Set("Link", fmt.Sprintf(`<http://%s/repos/o/r/activity?after=x>; rel="next"`, r.Host))
				events = events[:f.pageSize]
			} else {
				events = events[f.pageSize:]
			}
		}
		send(w, 200, events)
	})
	handle("GET /repos/o/r/commits", func(r *http.Request) any {
		query := r.URL.Query()
		shas := slices.DeleteFunc(f.reach(query.Get("sha")), func(sha string) bool {
			date := f.graph[sha].date
			return query.Has("since") && (date < query.Get("since") || date > query.Get("until"))
		})
		return f.views(shas)
	})
	handle("GET /repos/o/r/pulls/{number}/commits", func(r *http.Request) any {
		return f.views(f.pullCommits[r.PathValue("number")])
	})
	mux.HandleFunc("GET /repos/o/r/compare/{basehead}", func(w http.ResponseWriter, r *http.Request) {
		base, head, _ := strings.Cut(r.PathValue("basehead"), "...")
		inBase, ahead := f.reach(base), f.reach(head)
		related := slices.ContainsFunc(ahead, func(sha string) bool { return slices.Contains(inBase, sha) })
		if !related {
			send(w, 404, map[string]any{"message": "No common ancestor"})
			return
		}
		status := "diverged"
		if base == head {
			status = "identical"
		} else if slices.Contains(ahead, base) {
			status = "ahead"
		}
		ahead = slices.DeleteFunc(ahead, func(sha string) bool { return slices.Contains(inBase, sha) })
		send(w, 200, map[string]any{"status": status, "total_commits": len(ahead), "commits": f.views(ahead)})
	})
	mux.HandleFunc("GET /repos/o/r/commits/{sha}", func(w http.ResponseWriter, r *http.Request) {
		sha := r.PathValue("sha")
		if r.Header.Get("Accept") != acceptDiff {
			send(w, 200, f.view(sha))
		} else if sha == f.failDiffFor {
			send(w, 406, map[string]any{"message": "diff too large"})
		} else {
			fmt.Fprintf(w, "diff %s\xff", sha)
		}
	})
	handle("POST /graphql", func(r *http.Request) any {
		query, _ := io.ReadAll(r.Body)
		list := map[string]any{"pageInfo": map[string]any{"hasNextPage": false}, "nodes": []any{}}
		key := "refs"
		if strings.Contains(string(query), "pullRequests") {
			key, list["nodes"] = "pullRequests", f.pulls
		}
		return map[string]any{"data": map[string]any{"repository": map[string]any{key: list}}}
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return newClient(server.URL, "test-token", io.Discard)
}

func event(kind, branch, before, after, timestamp, login string) map[string]any {
	return map[string]any{
		"activity_type": kind, "ref": "refs/heads/" + branch, "before": before, "after": after,
		"timestamp": timestamp, "actor": map[string]any{"login": login},
	}
}

func collect(t *testing.T, f *fakeGitHub) (map[string]commitRecord, []issue) {
	t.Helper()
	commits, issues := collectRepo(f.start(t), "o", "r", []string{"mallory"}, testWindow)
	bySHA := map[string]commitRecord{}
	for _, commit := range commits {
		bySHA[commit.SHA] = commit
	}
	return bySHA, issues
}

func expectSHAs(t *testing.T, commits map[string]commitRecord, want ...string) {
	t.Helper()
	if got := slices.Sorted(maps.Keys(commits)); !slices.Equal(got, want) {
		t.Fatalf("commits = %v, want %v", got, want)
	}
}

func expect[T any](t *testing.T, what string, got, want T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s = %v, want %v", what, got, want)
	}
}

var root = node{login: "alice", date: "2026-01-01T00:00:00Z"}

func TestFindsBackdatedCommitOnDeletedBranchThroughPusher(t *testing.T) {
	commits, issues := collect(t, &fakeGitHub{
		graph:    map[string]node{"root": root, "evil": {"alice", "2020-01-01T00:00:00Z", []string{"root"}}},
		branches: map[string]string{"main": "root"},
		activity: []map[string]any{
			event("branch_creation", "x", zeroSHA, "evil", "2026-12-20T00:00:00Z", "mallory"),
			event("branch_deletion", "x", "evil", zeroSHA, "2026-12-20T01:00:00Z", "mallory"),
		},
		pageSize: 1,
	})
	expectSHAs(t, commits, "evil")
	expect(t, "matched_on", commits["evil"].MatchedOn, []string{"pusher"})
	expect(t, "location", commits["evil"].Location, "not on any branch; unreferenced")
	expect(t, "dates_outside_window", commits["evil"].DatesOutsideWindow, true)
	expect(t, "issues", len(issues), 0)
}

func TestKeepsOriginalPusherWhenSomeoneElseMerges(t *testing.T) {
	commits, _ := collect(t, &fakeGitHub{
		graph: map[string]node{
			"root":  root,
			"evil":  {"alice", "2026-12-19T00:00:00Z", []string{"root"}},
			"merge": {"bob", "2026-12-21T00:00:00Z", []string{"root", "evil"}},
		},
		branches: map[string]string{"main": "merge"},
		activity: []map[string]any{
			event("branch_creation", "x", zeroSHA, "evil", "2026-12-20T00:00:00Z", "mallory"),
			event("pr_merge", "main", "root", "merge", "2026-12-21T00:00:00Z", "bob"),
		},
	})
	expectSHAs(t, commits, "evil")
	expect(t, "pushed_by", text(commits["evil"].PushedBy), "mallory")
	expect(t, "location", commits["evil"].Location, "branch: main")
}

func TestDoesNotBlameUserForSyncingWithDefaultBranch(t *testing.T) {
	commits, _ := collect(t, &fakeGitHub{
		graph: map[string]node{
			"root":  root,
			"older": {"alice", "2026-12-01T00:00:00Z", []string{"root"}},
			"sync":  {"mallory", "2026-12-20T00:00:00Z", []string{"root", "older"}},
		},
		branches: map[string]string{"main": "older", "feature": "sync"},
		activity: []map[string]any{event("push", "feature", "root", "sync", "2026-12-20T00:00:00Z", "mallory")},
	})
	expectSHAs(t, commits, "sync")
	expect(t, "location", commits["sync"].Location, "branch: feature")
}

func TestFindsForcePushedAwayAndUnrelatedCommits(t *testing.T) {
	commits, _ := collect(t, &fakeGitHub{
		graph: map[string]node{
			"root":   root,
			"gone":   {"mallory", "2026-12-20T00:00:00Z", []string{"root"}},
			"orphan": {"alice", "2020-01-01T00:00:00Z", nil},
		},
		branches: map[string]string{"main": "root", "x": "orphan"},
		activity: []map[string]any{
			event("branch_creation", "x", zeroSHA, "gone", "2026-12-20T00:00:00Z", "mallory"),
			event("force_push", "x", "gone", "orphan", "2026-12-20T02:00:00Z", "mallory"),
		},
	})
	expectSHAs(t, commits, "gone", "orphan")
	expect(t, "location", commits["gone"].Location, "not on any branch; unreferenced")
	expect(t, "location", commits["orphan"].Location, "branch: x")
}

func TestFindsSpoofedCommitsInForkPullRequest(t *testing.T) {
	commits, _ := collect(t, &fakeGitHub{
		graph:    map[string]node{"root": root, "evil": {"alice", "2020-01-01T00:00:00Z", []string{"root"}}},
		branches: map[string]string{"main": "root"},
		pulls: []map[string]any{{
			"number": 7, "updatedAt": "2026-12-20T00:00:00Z", "headRefOid": "evil", "isCrossRepository": true,
			"author": map[string]any{"login": "mallory"},
		}},
		pullCommits: map[string][]string{"7": {"evil"}},
	})
	expectSHAs(t, commits, "evil")
	expect(t, "matched_on", commits["evil"].MatchedOn, []string{"pull request author"})
	expect(t, "pull_requests", commits["evil"].PullRequests, []int{7})
	expect(t, "location", commits["evil"].Location, "not on any branch; pull request ref only")
}

func TestExportSavesEvidenceAndReportsMissingDiff(t *testing.T) {
	c := (&fakeGitHub{
		graph: map[string]node{
			"root":  root,
			"small": {"mallory", "2026-12-19T00:00:00Z", []string{"root"}},
			"big":   {"mallory", "2026-12-20T00:00:00Z", []string{"small"}},
		},
		branches:    map[string]string{"main": "big"},
		failDiffFor: "big",
	}).start(t)
	out := filepath.Join(t.TempDir(), "nested", "export")
	opts := options{users: []string{"mallory"}, repos: []target{{"o", "r"}}, window: testWindow, out: out}
	var stdout strings.Builder
	complete, err := export(c, opts, &stdout, io.Discard)
	if err != nil || complete {
		t.Fatalf("export = %v, %v; want incomplete without error", complete, err)
	}
	if !strings.Contains(stdout.String(), "diff of big: HTTP 406: diff too large") {
		t.Errorf("missing diff not reported:\n%s", stdout.String())
	}

	data, err := os.ReadFile(filepath.Join(out, "commits.json"))
	if err != nil {
		t.Fatal(err)
	}
	var saved report
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	expect(t, "commit count", len(saved.Commits), 2)
	expect(t, "small diff_file", text(saved.Commits[0].DiffFile), "diffs/o/r/small.diff")
	expect(t, "big diff_file", saved.Commits[1].DiffFile, nil)
	// Diffs may not be valid UTF-8 and must be saved byte for byte.
	diff, err := os.ReadFile(filepath.Join(out, "diffs", "o", "r", "small.diff"))
	expect(t, "diff", string(diff), "diff small\xff")
	expect(t, "diff error", err, nil)

	if _, err := export(c, opts, io.Discard, io.Discard); err == nil {
		t.Error("export overwrote an existing directory")
	}
}

func TestRetriesServerErrorsAndRateLimits(t *testing.T) {
	calls := 0
	replies := []func(http.ResponseWriter){
		func(w http.ResponseWriter) { w.WriteHeader(502) },
		func(w http.ResponseWriter) { w.Header().Set("Retry-After", "1"); w.WriteHeader(403) },
		func(w http.ResponseWriter) { io.WriteString(w, `{"login":"octocat"}`) },
		func(w http.ResponseWriter) { w.WriteHeader(403) },
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		replies[calls](w)
		calls++
	}))
	defer server.Close()
	c := newClient(server.URL, "test-token", io.Discard)
	c.retryDelay = time.Millisecond
	var user account
	expect(t, "error", c.get("/users/octocat", nil, &user), nil)
	expect(t, "login", text(user.Login), "octocat")
	if err := c.get("/users/octocat", nil, &user); !hasStatus(err, 403) || calls != 4 {
		t.Errorf("permission error = %v after %d calls, want a 403 without retries", err, calls)
	}
}

func TestDetectsGraphQLRateLimitOnlyFromErrors(t *testing.T) {
	limited := func(body string) bool {
		return graphQLRateLimited(&response{status: 200, body: []byte(body)})
	}
	expect(t, "error type", limited(`{"errors":[{"type":"RATE_LIMITED","message":"m"}]}`), true)
	expect(t, "tag name", limited(`{"data":{"name":"RATE_LIMITED"}}`), false)
}

func TestAsksGHForCredentialsOnlyForSelectedHost(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses a shell script as gh")
	}
	dir := t.TempDir()
	argsFile := filepath.Join(dir, "args")
	script := "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$TEST_ARGS_FILE\"\nexit 1\n"
	if err := os.WriteFile(filepath.Join(dir, "gh"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GH_PATH", "")
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("TEST_ARGS_FILE", argsFile)
	t.Setenv("GH_HOST", "enterprise.example.com")
	for want, extra := range map[string][]string{
		"enterprise.example.com": nil,
		"example.ghe.com":        {"--hostname", "api.example.ghe.com"},
	} {
		var stderr strings.Builder
		code := run(append([]string{"--users", "octocat", "--repos", "owner/repo"}, extra...), io.Discard, &stderr)
		expect(t, "exit code", code, 1)
		if !strings.Contains(stderr.String(), "gh auth login --hostname "+want) {
			t.Errorf("stderr = %q", stderr.String())
		}
		args, _ := os.ReadFile(argsFile)
		expect(t, "gh arguments", string(args), "auth\ntoken\n--hostname\n"+want+"\n")
	}
}

func TestParseOptions(t *testing.T) {
	t.Setenv("GH_HOST", "")
	now := time.Date(2026, 12, 29, 4, 34, 21, 849_000_000, time.UTC)
	list := filepath.Join(t.TempDir(), "users.txt")
	if err := os.WriteFile(list, []byte("\uFEFF@octocat\r\n# note\r\ndev@example.com # work\r\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	opts, err := parseOptions([]string{"--users", list, "--repos=a/b,c/d,a/b"}, now)
	if err != nil {
		t.Fatal(err)
	}
	expect(t, "users", opts.users, []string{"octocat", "dev@example.com"})
	expect(t, "repos", opts.repos, []target{{"a", "b"}, {"c", "d"}})
	expect(t, "since", isoTime(opts.window.since), "2026-12-15T04:34:21.849Z")
	expect(t, "out", opts.out, filepath.Join("evidence", "2026-12-29T04-34-21-849Z"))

	for _, bad := range [][]string{
		{"--repos", "a/b"},
		{"--users", "u", "--repos", "a/.."},
		{"--users", "u", "--repos", "a/b", "extra"},
		{"--users", "u", "--repos", "a/b", "--days", "0"},
		{"--users", "u", "--repos", "a/b", "--days", "NaN"},
		{"--users", "u", "--repos", "a/b", "--since", "2027-01-01"},
		{"--users", "u", "--repos", "a/b", "--until", "yesterday"},
		{"--users", "u", "--repos", "a/b", "--out", t.TempDir()},
	} {
		if _, err := parseOptions(bad, now); err == nil {
			t.Errorf("accepted %v", bad)
		}
	}
}

func TestMatchesEmailsAndNoreplyAddresses(t *testing.T) {
	m := newMatcher([]string{"Mallory", "m@corp.com"})
	for email, want := range map[string]bool{
		"123+mallory@users.noreply.github.com": true,
		"M@corp.com":                           true,
		"notmallory@users.noreply.github.com":  false,
	} {
		expect(t, email, m.identity(&gitUser{Email: &email}, nil), want)
	}
}

func TestNeutralisesFormulasAndTerminalEscapes(t *testing.T) {
	expect(t, "csvCell", csvCell(`=HYPERLINK("x")`), `"'=HYPERLINK(""x"")"`)
	expect(t, "csvCell after no-break space", csvCell("\u00a0+1"), "\"'\u00a0+1\"")
	expect(t, "clean", clean("a\u001b[2Jb\u202ec"), "a [2Jb c")
}

func TestMapsHostnamesToAPI(t *testing.T) {
	for hostname, want := range map[string]string{
		"github.com":                  "https://api.github.com",
		"octo.ghe.com":                "https://api.octo.ghe.com",
		"api.octo.ghe.com":            "https://api.octo.ghe.com",
		"https://GitHub.Example.com/": "https://github.example.com/api/v3",
		"ghes.local:8443":             "https://ghes.local:8443/api/v3",
	} {
		host, err := normalizeHost(hostname)
		expect(t, hostname+" error", err, nil)
		expect(t, hostname, apiURLFor(host), want)
	}
	for _, bad := range []string{"", "http://ghes.local", "ghes.local/api/v3", "user@ghes.local"} {
		if _, err := normalizeHost(bad); err == nil {
			t.Errorf("accepted hostname %q", bad)
		}
	}
}

func TestComparesGHESVersionsNumerically(t *testing.T) {
	for version, want := range map[string]bool{
		"3.9.1": false, "3.10.4": false, "3.11.0": true, "3.23.1": true, "4.0.0": true,
	} {
		expect(t, version, hasActivityAPI(version), want)
	}
}
