// Command gh-retrieve-commits is a GitHub CLI extension that exports commits
// tied to specific accounts or Git identities for incident review.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const usage = `Collect commits tied to specific users, including commits removed from branches.

Usage:
  gh retrieve-commits --users <list> --repos <list> [options]

  --users   Comma-separated list, or a file with one per line. GitHub usernames
            and/or email addresses (use emails for unlinked git identities).
  --repos   Comma-separated list, or a file with one per line. owner/name.
  --days    Look back this many days (default 14).
  --since   ISO 8601 start, overrides --days (e.g., 2026-12-15T00:00:00Z).
  --until   ISO 8601 end (default now; e.g., 2026-12-29T00:00:00Z).
  --out     Output directory; must not exist (default evidence/<timestamp>).
  --hostname  GitHub host (default GH_HOST, then github.com).

Uses GitHub CLI authentication for that host. To sign in:
  gh auth login --hostname HOST
A private certificate authority must be in the system trust store.
GHES 3.10 and older cannot report pushes, so removed commits will be missed there.

Press r while it runs in a terminal to show the remaining REST and GraphQL rate
limits.

Output: commits.csv, commits.json, and diffs/<owner>/<repo>/<sha>.diff
Exit code: 0 complete, 1 could not run, 2 finished but some data is missing.`

var repoPattern = regexp.MustCompile(`^([\w-]+)/([\w.-]+)$`)

type target struct{ owner, repo string }

func (t target) String() string { return t.owner + "/" + t.repo }

type options struct {
	help   bool
	users  []string
	repos  []target
	window window
	out    string
	host   string
}

func parseOptions(args []string, now time.Time) (options, error) {
	var opts options
	var users, repos, days, since, until, hostname string
	flags := flag.NewFlagSet("gh retrieve-commits", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.StringVar(&users, "users", "", "")
	flags.StringVar(&repos, "repos", "", "")
	flags.StringVar(&days, "days", "14", "")
	flags.StringVar(&since, "since", "", "")
	flags.StringVar(&until, "until", "", "")
	flags.StringVar(&opts.out, "out", "", "")
	flags.StringVar(&hostname, "hostname", firstOf(os.Getenv("GH_HOST"), "github.com"), "")
	err := flags.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		return options{help: true}, nil
	}
	if err == nil && flags.NArg() > 0 {
		err = fmt.Errorf("unexpected argument: %s", flags.Arg(0))
	}
	if err != nil {
		return opts, fmt.Errorf("%w\n\n%s", err, usage)
	}
	if users == "" || repos == "" {
		return opts, errors.New(usage)
	}

	if opts.host, err = normalizeHost(hostname); err != nil {
		return opts, err
	}
	if opts.users, err = readList(users); err != nil {
		return opts, err
	}
	for i, user := range opts.users {
		opts.users[i] = strings.TrimPrefix(user, "@")
		if opts.users[i] == "" {
			return opts, errors.New("The user list must not contain an empty username after removing @.")
		}
	}
	names, err := readList(repos)
	if err != nil {
		return opts, err
	}
	for _, name := range names {
		parts := repoPattern.FindStringSubmatch(name)
		if parts == nil || parts[2] == "." || parts[2] == ".." {
			return opts, fmt.Errorf("Not in owner/name form: %s", name)
		}
		opts.repos = append(opts.repos, target{parts[1], parts[2]})
	}
	if len(opts.users) == 0 || len(opts.repos) == 0 {
		return opts, errors.New("The user and repo lists must not be empty.")
	}

	if opts.window, err = parseWindow(days, since, until, now); err != nil {
		return opts, err
	}
	if opts.out == "" {
		opts.out = filepath.Join("evidence", strings.NewReplacer(":", "-", ".", "-").Replace(isoTime(now)))
	}
	if _, err := os.Lstat(opts.out); err == nil {
		return opts, fmt.Errorf("%s already exists; choose another --out so earlier evidence is not overwritten.", opts.out)
	}
	return opts, nil
}

func readList(value string) ([]string, error) {
	list := strings.ReplaceAll(value, ",", "\n")
	if info, err := os.Stat(value); err == nil && !info.IsDir() {
		data, err := os.ReadFile(value)
		if err != nil {
			return nil, err
		}
		list = strings.TrimPrefix(string(data), "\uFEFF")
	}
	var items []string
	for line := range strings.SplitSeq(list, "\n") {
		item, _, _ := strings.Cut(line, "#")
		if item = strings.TrimSpace(item); item != "" && !slices.Contains(items, item) {
			items = append(items, item)
		}
	}
	return items, nil
}

func parseWindow(days, since, until string, now time.Time) (window, error) {
	invalid := errors.New("Invalid time period: check --days, --since and --until.")
	w := window{until: now.Truncate(time.Millisecond)}
	var err error
	if until != "" {
		if w.until, err = parseDate(until); err != nil {
			return w, invalid
		}
	}
	if since != "" {
		w.since, err = parseDate(since)
	} else {
		var count float64
		count, err = strconv.ParseFloat(days, 64)
		// The upper bound keeps the start date within four-digit years.
		if !(count > 0 && count < 700_000) {
			return w, invalid
		}
		w.since = time.UnixMilli(w.until.UnixMilli() - int64(count*86_400_000))
	}
	if err != nil || !w.since.Before(w.until) {
		return w, invalid
	}
	return w, nil
}

// parseDate reads ISO 8601. A bare date is UTC; a time without an offset is local.
func parseDate(value string) (time.Time, error) {
	for _, layout := range []string{time.RFC3339, "2006-01-02T15:04Z07:00", time.DateOnly} {
		if t, err := time.Parse(layout, value); err == nil {
			return t.Truncate(time.Millisecond), nil
		}
	}
	for _, layout := range []string{"2006-01-02T15:04:05", "2006-01-02T15:04"} {
		if t, err := time.ParseInLocation(layout, value, time.Local); err == nil {
			return t.Truncate(time.Millisecond), nil
		}
	}
	return time.Time{}, fmt.Errorf("not an ISO 8601 date: %s", value)
}

type report struct {
	GeneratedAt string            `json:"generated_at"`
	APIURL      string            `json:"api_url"`
	GHESVersion *string           `json:"ghes_version"`
	Window      map[string]string `json:"window"`
	Users       []string          `json:"users"`
	Repos       []string          `json:"repos"`
	Issues      []issue           `json:"issues"`
	Commits     []commitRecord    `json:"commits"`
}

// export collects and saves the evidence. It reports whether coverage was complete.
func export(c *client, opts options, stdout, stderr io.Writer) (complete bool, err error) {
	version, err := c.checkServer()
	if err != nil {
		return false, err
	}
	result := report{
		APIURL: c.baseURL, GHESVersion: version,
		Window: map[string]string{"since": isoTime(opts.window.since), "until": isoTime(opts.window.until)},
		Users:  opts.users, Issues: []issue{}, Commits: []commitRecord{},
	}
	if version != nil && !hasActivityAPI(*version) {
		result.Issues = append(result.Issues, issue{"-", "GHES " + *version,
			"No repository activity API before GHES 3.11: pushers are unknown and most deleted or force-pushed commits will be missed"})
	}
	for _, user := range opts.users {
		if strings.Contains(user, "@") {
			continue
		}
		if _, _, err := c.Users.Get(context.Background(), url.PathEscape(user)); err != nil {
			result.Issues = append(result.Issues, issue{"-", "user " + user,
				clean(fmt.Sprintf("Lookup failed (%s): check for a typo, rename, or deleted account", describe(err)))})
		}
	}

	if err := os.MkdirAll(filepath.Dir(opts.out), 0o700); err != nil {
		return false, err
	}
	if err := os.Mkdir(opts.out, 0o700); err != nil {
		return false, err
	}
	for _, repo := range opts.repos {
		result.Repos = append(result.Repos, repo.String())
		fmt.Fprintf(stderr, "Scanning %s...\n", repo)
		commits, issues := collectRepo(c, repo.owner, repo.repo, opts.users, opts.window)
		if err := writeDiffs(opts.out, commits); err != nil {
			return false, err
		}
		for i := range commits {
			commits[i].diff = nil
		}
		result.Commits = append(result.Commits, commits...)
		result.Issues = append(result.Issues, issues...)
		fmt.Fprintf(stderr, "  %d commits, %d issues\n", len(commits), len(issues))
	}

	result.GeneratedAt = isoTime(time.Now())
	if err := writeJSON(filepath.Join(opts.out, "commits.json"), result); err != nil {
		return false, err
	}
	if err := os.WriteFile(filepath.Join(opts.out, "commits.csv"), []byte(toCSV(result.Commits)), 0o600); err != nil {
		return false, err
	}

	if len(result.Commits) > 0 {
		printTable(stdout, result.Commits)
	}
	fmt.Fprintf(stdout, "\n%d commits from %s to %s written to %s\n",
		len(result.Commits), result.Window["since"], result.Window["until"], opts.out)
	if len(result.Issues) > 0 {
		fmt.Fprintf(stdout, "\nINCOMPLETE: %d lookups failed or were cut short:\n", len(result.Issues))
		for _, issue := range result.Issues {
			fmt.Fprintf(stdout, "  %s  %s: %s\n", issue.Repo, clean(issue.Step), issue.Message)
		}
	}
	return len(result.Issues) == 0, nil
}

func run(args []string, stdout, stderr io.Writer) int {
	fail := func(err error) int {
		fmt.Fprintln(stderr, err)
		return 1
	}
	opts, err := parseOptions(args, time.Now())
	if err != nil {
		return fail(err)
	}
	if opts.help {
		fmt.Fprintln(stdout, usage)
		return 0
	}
	token, err := authToken(opts.host)
	if err != nil {
		return fail(err)
	}
	c, err := newClient(apiURLFor(opts.host), token)
	if err != nil {
		return fail(err)
	}
	var checking atomic.Bool
	stop, ok := watchKeys(os.Stdin, stderr, func(key byte) {
		// Presses during a check are dropped, so holding r does not queue requests.
		if (key == 'r' || key == 'R') && checking.CompareAndSwap(false, true) {
			go func() {
				defer checking.Store(false)
				fmt.Fprint(stderr, c.limitStatus())
			}()
		}
	})
	if ok {
		defer stop()
		fmt.Fprintln(stderr, "Press r to show remaining rate limits.")
	}
	complete, err := export(c, opts, stdout, stderr)
	if err != nil {
		return fail(err)
	}
	if !complete {
		return 2
	}
	return 0
}

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }
