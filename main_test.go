package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/google/go-github/v94/github"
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
		if events == nil {
			events = []map[string]any{}
		}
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
		if !strings.Contains(r.Header.Get("Accept"), "diff") {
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
	c, err := newClient(server.URL, "test-token")
	if err != nil {
		t.Fatal(err)
	}
	return c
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

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func reply(status int, body string, headers ...string) *http.Response {
	header := http.Header{}
	for i := 0; i < len(headers); i += 2 {
		header.Set(headers[i], headers[i+1])
	}
	return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(body))}
}

func stubClient(t *testing.T, base roundTripFunc) *client {
	t.Helper()
	c, err := newClient("https://api.example.com", "test-token")
	if err != nil {
		t.Fatal(err)
	}
	c.transport.base = base
	c.transport.maxJitter = 0
	return c
}

func TestRetriesFailuresAndRateLimits(t *testing.T) {
	const ok = `{"data":{"login":"octocat"}}`
	unixIn := func(d time.Duration) string { return fmt.Sprint(time.Now().Add(d).Unix()) }
	for name, test := range map[string]struct {
		reply      func(call int) *http.Response // nil drops the connection
		calls      int
		wait       time.Duration
		wantStatus int
	}{
		"server error":       {func(int) *http.Response { return reply(502, "<html>") }, 2, time.Second, 0},
		"dropped connection": {func(int) *http.Response { return nil }, 2, time.Second, 0},
		"unavailable":        {func(int) *http.Response { return reply(503, "", "Retry-After", "5") }, 2, 5 * time.Second, 0},
		"retry after":        {func(int) *http.Response { return reply(403, "", "Retry-After", "30") }, 2, 30 * time.Second, 0},
		"primary limit": {func(int) *http.Response {
			return reply(403, "", "X-RateLimit-Remaining", "0", "X-RateLimit-Reset", unixIn(time.Hour))
		}, 2, time.Hour + time.Second, 0},
		"secondary limit without headers": {func(int) *http.Response {
			return reply(403, `{"message":"You have exceeded a secondary rate limit"}`)
		}, 2, time.Minute, 0},
		"429 without headers": {func(int) *http.Response { return reply(429, "") }, 2, time.Minute, 0},
		"GraphQL limit":       {func(int) *http.Response { return reply(200, `{"errors":[{"type":"RATE_LIMITED"}]}`) }, 2, time.Minute, 0},
		"GraphQL primary limit": {func(int) *http.Response {
			return reply(200, `{"errors":[{"type":"RATE_LIMIT","code":"graphql_rate_limit","message":"API rate limit already exceeded"}]}`,
				"X-RateLimit-Remaining", "0", "X-RateLimit-Reset", unixIn(time.Hour))
		}, 2, time.Hour + time.Second, 0},
		"GraphQL secondary limit": {func(int) *http.Response {
			return reply(200, `{"errors":[{"message":"You have exceeded a secondary rate limit"}]}`, "Retry-After", "30")
		}, 2, 30 * time.Second, 0},
		"endless secondary limits back off": {func(int) *http.Response {
			return reply(403, `{"message":"You have exceeded a secondary rate limit"}`)
		}, 1 + maxRateLimitWaits, (1 + 2 + 4 + 8 + 16) * time.Minute, 403},
		"permission error": {func(int) *http.Response { return reply(403, "") }, 1, 0, 403},
		"no reset time": {func(int) *http.Response {
			return reply(403, "", "X-RateLimit-Remaining", "0")
		}, 1, 0, 403},
		"endless server errors": {func(int) *http.Response { return reply(500, "") }, 1 + maxRetries, 14 * time.Second, 500},
		"endless unavailable":   {func(int) *http.Response { return reply(503, "", "Retry-After", "5") }, 1 + maxRetries, 19 * time.Second, 503},
		"rate limits have a separate budget": {func(call int) *http.Response {
			if call <= maxRetries {
				return reply(503, "", "Retry-After", "5")
			}
			return reply(429, "", "Retry-After", "1")
		}, 1 + maxRetries + maxRateLimitWaits, 24 * time.Second, 429},
		"endless rate limits, clock ahead of GitHub": {func(int) *http.Response {
			return reply(429, "", "X-RateLimit-Remaining", "0", "X-RateLimit-Reset", unixIn(-time.Hour))
		}, 1 + maxRateLimitWaits, maxRateLimitWaits * time.Second, 429},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				c := stubClient(t, func(req *http.Request) (*http.Response, error) {
					calls++
					if body, _ := io.ReadAll(req.Body); !strings.Contains(string(body), "viewer") {
						t.Errorf("call %d sent body %q", calls, body)
					}
					if calls == 2 && test.wantStatus == 0 {
						return reply(200, ok), nil
					}
					if res := test.reply(calls); res != nil {
						return res, nil
					}
					return nil, io.ErrUnexpectedEOF
				})
				start := time.Now()
				var user account
				err := c.graphql("query{viewer{login}}", nil, &user)
				if test.wantStatus == 0 {
					expect(t, "error", err, nil)
					expect(t, "login", text(user.Login), "octocat")
				} else if want := fmt.Sprintf("HTTP %d: ", test.wantStatus); err == nil || !strings.HasPrefix(describe(err), want) {
					t.Errorf("error = %v, want %s", err, want)
				}
				expect(t, "calls", calls, test.calls)
				expect(t, "wait", time.Since(start), test.wait)
			})
		})
	}
}

func TestRetriesPartialGraphQLResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const query = "query($name: String!){viewer{login}}"
		variables := map[string]any{"name": "octocat"}
		wantBody, err := json.Marshal(map[string]any{"query": query, "variables": variables})
		if err != nil {
			t.Fatal(err)
		}
		var bodies []string
		c := stubClient(t, func(req *http.Request) (*http.Response, error) {
			body, err := io.ReadAll(req.Body)
			if err != nil {
				t.Fatal(err)
			}
			bodies = append(bodies, strings.TrimSpace(string(body)))
			if len(bodies) == 1 {
				res := reply(200, "")
				res.Body = io.NopCloser(io.MultiReader(
					strings.NewReader(`{"data":{"login":"partial"}}`),
					iotest.ErrReader(io.ErrUnexpectedEOF),
				))
				return res, nil
			}
			return reply(200, `{"data":{"login":"octocat"}}`), nil
		})
		var user account
		err = c.graphql(query, variables, &user)
		expect(t, "error", err, nil)
		expect(t, "login", text(user.Login), "octocat")
		expect(t, "request bodies", bodies, []string{string(wantBody), string(wantBody)})
	})
}

func TestActivityRequiresValidJSON(t *testing.T) {
	for name, body := range map[string]string{
		"empty": "", "whitespace": " \r\n\t", "null": `null`, "null entry": `[null]`, "truncated": `[{"ref":`,
		"trailing data": `[] {}`, "empty page": `[]`,
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			c := stubClient(t, func(req *http.Request) (*http.Response, error) {
				calls++
				expect(t, "path", req.URL.Path, "/repos/o/r/activity")
				expect(t, "direction", req.URL.Query().Get("direction"), "desc")
				expect(t, "per page", req.URL.Query().Get("per_page"), "100")
				if calls == 1 {
					expect(t, "initial cursor", req.URL.Query().Get("after"), "")
					return reply(200, `[{"activity_type":"push","ref":"refs/heads/gone","after":"abc","timestamp":"2026-12-20T00:00:00Z","actor":{"login":"mallory"}}]`,
						"Link", `<https://api.example.com/repos/o/r/activity?after=next>; rel="next"`), nil
				}
				expect(t, "next cursor", req.URL.Query().Get("after"), "next")
				return reply(200, body), nil
			})
			col := &collector{client: c, owner: "o", repo: "r", window: testWindow}
			events := col.listActivity()
			expect(t, "calls", calls, 2)
			expect(t, "first-page events retained", len(events), 1)
			expect(t, "event type", events[0].Type, "push")
			expect(t, "event actor", text(events[0].Actor.Login), "mallory")
			if name == "empty page" {
				expect(t, "issues", len(col.issues), 0)
			} else {
				expect(t, "issue count", len(col.issues), 1)
				if len(col.issues) == 1 {
					expect(t, "issue step", col.issues[0].Step, "repository activity")
					if !strings.Contains(col.issues[0].Message, "unexpected response") {
						t.Errorf("issue = %q, want JSON error", col.issues[0].Message)
					}
				}
			}
		})
	}
}

func TestBranchPagesRequireValidJSON(t *testing.T) {
	for name, body := range map[string]string{
		"empty": "", "whitespace": " \r\n\t", "null": `null`, "null entry": `[null]`,
		"truncated": `[{"name":`, "trailing data": `[] {}`, "empty page": `[]`,
		"side branch": `[{"name":"side","commit":{"sha":"side"}}]`,
	} {
		t.Run(name, func(t *testing.T) {
			c := (&fakeGitHub{
				graph: map[string]node{
					"root": root,
					"side": {"mallory", "2026-12-20T00:00:00Z", []string{"root"}},
				},
				branches: map[string]string{"main": "root", "side": "side"},
			}).start(t)
			base := c.transport.base
			calls := 0
			c.transport.base = roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path != "/repos/o/r/branches" {
					return base.RoundTrip(req)
				}
				calls++
				expect(t, "per page", req.URL.Query().Get("per_page"), "100")
				switch req.URL.Query().Get("page") {
				case "1":
					return reply(200, `[{"name":"main","commit":{"sha":"root"}}]`,
						"Link", `<https://api.example.com/repos/o/r/branches?page=2>; rel="next"`), nil
				case "2":
					return reply(200, body), nil
				default:
					t.Errorf("unexpected branch page: %s", req.URL.RawQuery)
					return reply(500, ""), nil
				}
			})
			commits, issues := collectRepo(c, "o", "r", []string{"mallory"}, testWindow)
			expect(t, "branch calls", calls, 2)
			switch name {
			case "empty page":
				expect(t, "issues", len(issues), 0)
				expect(t, "commits", len(commits), 0)
			case "side branch":
				expect(t, "issues", len(issues), 0)
				expect(t, "commit count", len(commits), 1)
				if len(commits) == 1 {
					expect(t, "commit SHA", commits[0].SHA, "side")
				}
			default:
				if !slices.ContainsFunc(issues, func(issue issue) bool {
					return issue.Step == "list branches" && strings.Contains(issue.Message, "unexpected response")
				}) {
					t.Errorf("issues = %v, want invalid branch-list response", issues)
				}
			}
		})
	}
}

func TestQueuedRequestsWaitOutRateLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reset := time.Now().Add(time.Hour)
		var rejected atomic.Int32
		started := make(chan struct{}, maxConcurrentRequests)
		release := make(chan struct{})
		c := stubClient(t, func(*http.Request) (*http.Response, error) {
			if time.Now().Before(reset) {
				rejected.Add(1)
				started <- struct{}{}
				<-release
				return reply(403, "", "X-RateLimit-Remaining", "0", "X-RateLimit-Reset", fmt.Sprint(reset.Unix())), nil
			}
			return reply(200, `{}`), nil
		})
		go func() {
			for range maxConcurrentRequests {
				<-started
			}
			close(release)
		}()
		forEach(make([]int, 5*maxConcurrentRequests), func(int, int) {
			if _, _, err := c.Meta.Get(context.Background()); err != nil {
				t.Error(err)
			}
		})
		expect(t, "rejected requests", rejected.Load(), maxConcurrentRequests)
	})
}

func TestMixedResponsesShareRateLimitPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		releaseSuccesses := make(chan struct{})
		var calls atomic.Int32
		var early atomic.Int32
		c := stubClient(t, func(req *http.Request) (*http.Response, error) {
			call := calls.Add(1)
			if call > maxConcurrentRequests && time.Since(start) < 30*time.Second {
				early.Add(1)
			}
			switch req.URL.Path {
			case "/users/retry":
				if call == 1 {
					return reply(503, "", "Retry-After", "5"), nil
				}
			case "/users/limited":
				if call == maxConcurrentRequests {
					return reply(403, "", "Retry-After", "30"), nil
				}
			case "/users/success":
				<-releaseSuccesses
			}
			return reply(200, `{}`), nil
		})
		send := func(user string) {
			go func() {
				if _, _, err := c.Users.Get(context.Background(), user); err != nil {
					t.Error(err)
				}
			}()
			synctest.Wait()
		}
		send("retry")
		for range maxConcurrentRequests - 2 {
			send("success")
		}
		send("limited")
		close(releaseSuccesses)
		send("queued")
		time.Sleep(29 * time.Second)
		expect(t, "calls during pause", calls.Load(), maxConcurrentRequests)
		time.Sleep(time.Second)
		synctest.Wait()
		expect(t, "early attempts", early.Load(), 0)
		expect(t, "total calls", calls.Load(), maxConcurrentRequests+3)
	})
}

func TestRateLimitScope(t *testing.T) {
	for name, test := range map[string]struct {
		limited  *http.Response
		restWait time.Duration
	}{
		"primary limit pauses only GraphQL": {reply(200, `{"errors":[{"type":"RATE_LIMIT"}]}`,
			"X-RateLimit-Remaining", "0", "X-RateLimit-Reset", "946688400"), 0}, // an hour into the synctest clock
		"secondary limit pauses everything": {reply(200, `{"errors":[{"message":"secondary rate limit"}]}`,
			"Retry-After", "30"), 30 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				limited := false
				c := stubClient(t, func(req *http.Request) (*http.Response, error) {
					if req.URL.Path == "/graphql" && !limited {
						limited = true
						return test.limited, nil
					}
					return reply(200, `{"data":{}}`), nil
				})
				// More waiting GraphQL requests than slots must not block REST.
				var wg sync.WaitGroup
				for range maxConcurrentRequests + 1 {
					wg.Go(func() {
						if err := c.graphql("query{viewer{login}}", nil, &account{}); err != nil {
							t.Error(err)
						}
					})
					synctest.Wait()
				}
				if _, _, err := c.Users.Get(context.Background(), "octocat"); err != nil {
					t.Error(err)
				}
				expect(t, "REST wait", time.Since(start), test.restWait)
				wg.Wait()
			})
		})
	}
}

func TestLimitStatus(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		status, body := 200, fmt.Sprintf(`{"resources":{"core":{"limit":15000,"remaining":0,"reset":%d},"graphql":{"limit":10000,"remaining":9983,"reset":%d}}}`,
			start.Add(time.Hour).Unix(), start.Add(30*time.Minute).Unix())
		calls := 0
		c := stubClient(t, func(req *http.Request) (*http.Response, error) {
			calls++
			expect(t, "path", req.URL.Path, "/rate_limit")
			return reply(status, body), nil
		})
		// A check must get through while every slot is held by a paused request.
		for range maxConcurrentRequests {
			c.transport.rest.slots <- struct{}{}
		}
		c.transport.pause(time.Hour, &c.transport.rest)
		expect(t, "limits", c.limitStatus(), "Rate limits remaining:\n"+
			"  Primary (REST): 0 of 15000 requests, resets in 1h0m0s (paused for 1h0m0s)\n"+
			"  GraphQL:        9983 of 10000 points, resets in 30m0s\n")

		status, body = 404, `{"message":"Rate limiting is not enabled."}`
		expect(t, "disabled", c.limitStatus(), "Rate limits remaining:\n"+
			"  Primary (REST): unavailable (HTTP 404: Rate limiting is not enabled.) (paused for 1h0m0s)\n"+
			"  GraphQL:        unavailable (HTTP 404: Rate limiting is not enabled.)\n")
		status = 502
		c.limitStatus()
		expect(t, "calls", calls, 3)
		expect(t, "wait", time.Since(start), 0)
	})
}

func TestJitterSpreadsResumedRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var mu sync.Mutex
		resumed := map[time.Duration]bool{}
		c := stubClient(t, func(*http.Request) (*http.Response, error) {
			elapsed := time.Since(start)
			if elapsed == 0 {
				time.Sleep(time.Nanosecond) // let every request start before the pause
				return reply(429, "", "Retry-After", "30"), nil
			}
			mu.Lock()
			defer mu.Unlock()
			resumed[elapsed] = true
			return reply(200, `{}`), nil
		})
		c.transport.maxJitter = time.Second
		forEach(make([]int, maxConcurrentRequests), func(int, int) {
			if _, _, err := c.Meta.Get(context.Background()); err != nil {
				t.Error(err)
			}
		})
		if len(resumed) < 2 {
			t.Error("all requests resumed at the same instant")
		}
		for elapsed := range resumed {
			if elapsed < 30*time.Second || elapsed > 32*time.Second {
				t.Errorf("resumed after %s, want 30s plus jitter", elapsed)
			}
		}
	})
}

type stalledBody struct{ ctx context.Context }

func (b stalledBody) Read([]byte) (int, error) {
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (stalledBody) Close() error { return nil }

func TestRetriesStalledResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		calls := 0
		c := stubClient(t, func(req *http.Request) (*http.Response, error) {
			calls++
			res := reply(200, `{"data":{"login":"octocat"}}`)
			if calls == 1 {
				res.Body = stalledBody{req.Context()}
			}
			return res, nil
		})
		var user account
		expect(t, "error", c.graphql("query{viewer{login}}", nil, &user), nil)
		expect(t, "login", text(user.Login), "octocat")
		expect(t, "wait", time.Since(start), attemptTimeout+time.Second)
	})
}

func TestCheckServerDoesNotRetryServerErrors(t *testing.T) {
	for _, status := range []int{500, 503, 504} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			calls := 0
			c := stubClient(t, func(*http.Request) (*http.Response, error) {
				calls++
				return reply(status, ""), nil
			})
			if _, err := c.checkServer(); err == nil {
				t.Fatal("expected server error")
			}
			expect(t, "calls", calls, 1)
		})
	}
}

func TestSendsExpectedRequests(t *testing.T) {
	var got []string
	c := stubClient(t, func(req *http.Request) (*http.Response, error) {
		expect(t, "Authorization", req.Header["Authorization"], []string{"Bearer test-token"})
		expect(t, "User-Agent", req.Header["User-Agent"], []string{"gh-retrieve-commits"})
		expect(t, "API version", req.Header["X-Github-Api-Version"], []string{"2022-11-28"})
		got = append(got, req.Header.Get("Accept")+" "+req.URL.String())
		return reply(200, `[]`), nil
	})
	col := &collector{client: c, owner: "o.w", repo: "r.-_", window: testWindow}
	col.listActivity()
	col.history("feature")
	col.compare("a", "b")
	c.Repositories.GetCommitRaw(context.Background(), "o.w", "r.-_", "a", github.RawOptions{Type: github.Diff})
	c.Users.Get(context.Background(), url.PathEscape("a/b"))
	c.listCommits(col.path("/commits"), url.Values{"since": {"2026-12-14T00:00:00Z"}, "until": {"2026-12-28T00:00:00Z"}})
	const repo = "https://api.example.com/repos/o.w/r.-_"
	want := []string{
		"application/vnd.github.v3+json " + repo + "/activity?direction=desc&per_page=100",
		"application/vnd.github.v3+json " + repo + "/commits?page=1&per_page=100&sha=feature",
		"application/vnd.github.v3+json " + repo + "/compare/a...b?page=1&per_page=100",
		"application/vnd.github.v3.diff " + repo + "/commits/a",
		"application/vnd.github.v3+json https://api.example.com/users/a%2Fb",
		"application/vnd.github.v3+json " + repo + "/commits?page=1&per_page=100&since=2026-12-14T00%3A00%3A00Z&until=2026-12-28T00%3A00%3A00Z",
	}
	if !slices.Equal(got, want) {
		t.Errorf("requests =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestSendsCredentialsToGHESGraphQL(t *testing.T) {
	c, err := newClient("https://ghe.example.com/api/v3", "test-token")
	if err != nil {
		t.Fatal(err)
	}
	c.transport.base = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		expect(t, "URL", req.URL.String(), "https://ghe.example.com/api/graphql")
		expect(t, "Authorization", req.Header.Get("Authorization"), "Bearer test-token")
		return reply(200, `{"data":{}}`), nil
	})
	expect(t, "error", c.graphql("query{viewer{login}}", nil, &account{}), nil)
}

func TestKeepsCommitsListedBesideUnparseableDate(t *testing.T) {
	commits, issues := collect(t, &fakeGitHub{
		graph: map[string]node{
			"root": {"alice", "2026-01-01T00:00:00Z", nil},
			"good": {"mallory", "2026-12-20T00:00:00Z", []string{"root"}},
			"odd":  {"mallory", "10000-01-01T00:00:00Z", []string{"good"}},
		},
		branches: map[string]string{"main": "root", "side": "odd"},
	})
	expectSHAs(t, commits, "good")
	expect(t, "issues", len(issues), 0)
}

func TestReadsHistoryBeyondAPILimits(t *testing.T) {
	const total, inBase = 1250, 5
	c := stubClient(t, func(req *http.Request) (*http.Response, error) {
		query := req.URL.Query()
		if strings.Contains(req.URL.Path, "/compare/") {
			return reply(200, fmt.Sprintf(`{"ahead_by":%d,"total_commits":1,"commits":[{"sha":"c%d"}]}`, total-inBase, total)), nil
		}
		reachable := total
		if query.Get("sha") == "base" {
			reachable = inBase
		}
		var page int
		fmt.Sscan(query.Get("page"), &page)
		newest := reachable - (page-1)*pageSize
		oldest := max(newest-pageSize+1, 1)
		var commits []string
		for i := newest; i >= oldest; i-- {
			commits = append(commits, fmt.Sprintf(`{"sha":"c%d"}`, i))
		}
		var link []string
		if oldest > 1 {
			link = []string{"Link", fmt.Sprintf(`<https://api.example.com/repos/o/r/commits?page=%d>; rel="next"`, page+1)}
		}
		return reply(200, "["+strings.Join(commits, ",")+"]", link...), nil
	})
	col := &collector{client: c, owner: "o", repo: "r", window: testWindow}
	for name, test := range map[string]struct {
		base string
		want int
	}{"whole history": {"", total}, "since a base": {"base", total - inBase}} {
		commits, ok := col.commitsSince(test.base, "head", "step")
		expect(t, name+" ok", ok, true)
		expect(t, name+" count", len(commits), test.want)
		expect(t, name+" oldest", commits[len(commits)-1].SHA, fmt.Sprintf("c%d", total-test.want+1))
	}
	expect(t, "issues", len(col.issues), 0)
}

func TestCommitListsRequireValidJSON(t *testing.T) {
	for name, body := range map[string]string{
		"empty": "", "whitespace": " \r\n\t", "truncated": `[{"sha":`,
		"trailing data": `[] {}`, "empty page": `[]`,
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			c := stubClient(t, func(*http.Request) (*http.Response, error) {
				calls++
				if calls == 1 {
					return reply(200, `[{"sha":"first"}]`, "Link",
						`<https://api.example.com/repos/o/r/commits?page=2>; rel="next"`), nil
				}
				return reply(200, body), nil
			})
			commits, err := c.listCommits("repos/o/r/commits", nil)
			expect(t, "calls", calls, 2)
			if name == "empty page" {
				expect(t, "error", err, nil)
				expect(t, "commit count", len(commits), 1)
				expect(t, "sha", commits[0].SHA, "first")
			} else {
				if err == nil {
					t.Fatal("accepted malformed commit-list response")
				}
				expect(t, "partial commits discarded", len(commits), 0)
			}
		})
	}
}

func TestDetectsGraphQLRateLimitOnlyFromErrors(t *testing.T) {
	limited := func(body string) bool {
		return graphQLRateLimit(&response{status: 200, body: []byte(body)}) != nil
	}
	expect(t, "error type", limited(`{"errors":[{"type":"RATE_LIMITED","message":"m"}]}`), true)
	expect(t, "tag name", limited(`{"data":{"name":"RATE_LIMITED"}}`), false)
	expect(t, "title beside another error",
		limited(`{"data":{"title":"Handle secondary rate limits"},"errors":[{"type":"NOT_FOUND","message":"m"}]}`), false)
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
		{"--users", "@", "--repos", "a/b"},
		{"--users", "octocat,@", "--repos", "a/b"},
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

func TestRejectsEmptyNormalizedUserFromFile(t *testing.T) {
	list := filepath.Join(t.TempDir(), "users.txt")
	if err := os.WriteFile(list, []byte("@octocat\n@ # empty login\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := parseOptions([]string{"--users", list, "--repos", "a/b"}, time.Now())
	if err == nil || !strings.Contains(err.Error(), "empty username") {
		t.Fatalf("error = %v, want empty username error", err)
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
