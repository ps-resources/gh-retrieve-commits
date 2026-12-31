package main

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/go-github/v94/github"
)

const (
	pullCommitCap = 250
	pageSize      = 100
)

const pullsQuery = `query($owner:String!,$repo:String!,$cursor:String){
  repository(owner:$owner,name:$repo){
    pullRequests(first:50,after:$cursor,orderBy:{field:UPDATED_AT,direction:DESC}){
      pageInfo{hasNextPage endCursor}
      nodes{
        number updatedAt headRefOid isCrossRepository author{login}
        timelineItems(first:100,itemTypes:[HEAD_REF_FORCE_PUSHED_EVENT]){
          pageInfo{hasNextPage}
          nodes{... on HeadRefForcePushedEvent{createdAt actor{login} beforeCommit{oid} afterCommit{oid}}}
        }
      }
    }
  }
}`

const tagsQuery = `query($owner:String!,$repo:String!,$cursor:String){
  repository(owner:$owner,name:$repo){
    refs(refPrefix:"refs/tags/",first:100,after:$cursor,orderBy:{field:TAG_COMMIT_DATE,direction:DESC}){
      pageInfo{hasNextPage endCursor}
      nodes{name target{
        __typename oid
        ... on Commit{committedDate}
        ... on Tag{tagger{date} target{__typename oid ... on Commit{committedDate}}}
      }}
    }
  }
}`

type account struct {
	Login *string `json:"login"`
}

func (a *account) login() *string {
	if a == nil {
		return nil
	}
	return a.Login
}

type gitUser struct {
	Name  *string `json:"name"`
	Email *string `json:"email"`
	Date  *string `json:"date"`
}

type apiCommit struct {
	SHA     string `json:"sha"`
	HTMLURL string `json:"html_url"`
	Commit  struct {
		Author       *gitUser `json:"author"`
		Committer    *gitUser `json:"committer"`
		Message      string   `json:"message"`
		Verification struct {
			Verified *bool   `json:"verified"`
			Reason   *string `json:"reason"`
		} `json:"verification"`
	} `json:"commit"`
	Author    *account `json:"author"`
	Committer *account `json:"committer"`
	Parents   []struct {
		SHA string `json:"sha"`
	} `json:"parents"`
	Stats struct {
		Additions *int `json:"additions"`
		Deletions *int `json:"deletions"`
	} `json:"stats"`
	Files []struct {
		Filename         string  `json:"filename"`
		PreviousFilename string  `json:"previous_filename"`
		Status           string  `json:"status"`
		Additions        int     `json:"additions"`
		Deletions        int     `json:"deletions"`
		SHA              *string `json:"sha"`
		Patch            *string `json:"patch"`
	} `json:"files"`
}

type activityEvent struct {
	Type, Ref, Before, After, Timestamp string
	Actor                               *account
}

type gitObject struct {
	OID string `json:"oid"`
}

func (o *gitObject) oid() string {
	if o == nil {
		return ""
	}
	return o.OID
}

type pageInfo struct {
	HasNextPage bool   `json:"hasNextPage"`
	EndCursor   string `json:"endCursor"`
}

type pullRequest struct {
	Number            int      `json:"number"`
	UpdatedAt         string   `json:"updatedAt"`
	HeadRefOID        string   `json:"headRefOid"`
	IsCrossRepository bool     `json:"isCrossRepository"`
	Author            *account `json:"author"`
	TimelineItems     struct {
		PageInfo pageInfo `json:"pageInfo"`
		Nodes    []struct {
			CreatedAt    string     `json:"createdAt"`
			Actor        *account   `json:"actor"`
			BeforeCommit *gitObject `json:"beforeCommit"`
			AfterCommit  *gitObject `json:"afterCommit"`
		} `json:"nodes"`
	} `json:"timelineItems"`
}

type tagTarget struct {
	Typename      string     `json:"__typename"`
	OID           string     `json:"oid"`
	CommittedDate string     `json:"committedDate"`
	Tagger        *gitUser   `json:"tagger"`
	Target        *tagTarget `json:"target"`
}

type tag struct {
	Name   string    `json:"name"`
	Target tagTarget `json:"target"`
}

type issue struct {
	Repo    string `json:"repo"`
	Step    string `json:"step"`
	Message string `json:"message"`
}

type fileRecord struct {
	Filename          string  `json:"filename"`
	PreviousFilename  string  `json:"previous_filename,omitempty"`
	Status            string  `json:"status"`
	Additions         int     `json:"additions"`
	Deletions         int     `json:"deletions"`
	Blob              *string `json:"blob"`
	ContentInAPIPatch bool    `json:"content_in_api_patch"`
}

type commitRecord struct {
	Repo               string       `json:"repo"`
	SHA                string       `json:"sha"`
	PushedAt           *string      `json:"pushed_at"`
	PushedBy           *string      `json:"pushed_by"`
	PushType           *string      `json:"push_type"`
	PushedRef          *string      `json:"pushed_ref"`
	AuthorDate         *string      `json:"author_date"`
	CommitDate         *string      `json:"commit_date"`
	DatesOutsideWindow bool         `json:"dates_outside_window"`
	AuthorLogin        *string      `json:"author_login"`
	AuthorName         *string      `json:"author_name"`
	AuthorEmail        *string      `json:"author_email"`
	CommitterLogin     *string      `json:"committer_login"`
	CommitterName      *string      `json:"committer_name"`
	CommitterEmail     *string      `json:"committer_email"`
	MatchedOn          []string     `json:"matched_on"`
	Location           string       `json:"location"`
	SignatureVerified  *bool        `json:"signature_verified"`
	SignatureReason    *string      `json:"signature_reason"`
	PullRequests       []int        `json:"pull_requests"`
	Parents            []string     `json:"parents"`
	Additions          *int         `json:"additions"`
	Deletions          *int         `json:"deletions"`
	Files              []fileRecord `json:"files"`
	Message            string       `json:"message"`
	URL                string       `json:"url"`
	DiffFile           *string      `json:"diff_file"`

	diff []byte
}

type window struct{ since, until time.Time }

// Commit dates are attacker-controlled, so an unparseable one is simply not in
// the window.
func parseTime(value string) time.Time {
	t, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}
	}
	return t
}

func (w window) contains(value string) bool {
	t := parseTime(value)
	return !t.IsZero() && !t.Before(w.since) && !t.After(w.until)
}

func (w window) startsBy(value string) bool { return !parseTime(value).Before(w.since) }

func (w window) containsDateOf(user *gitUser) bool {
	return user != nil && user.Date != nil && w.contains(*user.Date)
}

var noreplyPattern = regexp.MustCompile(`^(?:\d+\+)?(.+)@users\.noreply\.[\w.-]+$`)

type matcher map[string]bool

func newMatcher(users []string) matcher {
	m := matcher{}
	for _, user := range users {
		m[strings.ToLower(user)] = true
	}
	return m
}

func (m matcher) login(login *string) bool {
	return login != nil && *login != "" && m[strings.ToLower(*login)]
}

func (m matcher) identity(user *gitUser, account *account) bool {
	if m.login(account.login()) {
		return true
	}
	if user == nil || user.Email == nil || *user.Email == "" {
		return false
	}
	email := strings.ToLower(*user.Email)
	if m[email] {
		return true
	}
	noreply := noreplyPattern.FindStringSubmatch(email)
	return noreply != nil && m[noreply[1]]
}

type push struct {
	ref, before, after, timestamp, kind, label string
	actor                                      *string
}

type foundCommit struct {
	commit       apiCommit
	push         *push
	byPullAuthor bool
	pulls        map[int]bool
	reasons      []string
	dated        bool
}

type collector struct {
	client      *client
	owner, repo string
	match       matcher
	window      window

	mu     sync.Mutex
	issues []issue

	found map[string]*foundCommit
	order []*foundCommit
}

func collectRepo(c *client, owner, repo string, users []string, w window) ([]commitRecord, []issue) {
	col := &collector{
		client: c, owner: owner, repo: repo, match: newMatcher(users), window: w,
		found: map[string]*foundCommit{},
	}
	return col.run(), col.issues
}

func forEach[T any](items []T, fn func(int, T)) {
	var wg sync.WaitGroup
	for i, item := range items {
		wg.Go(func() { fn(i, item) })
	}
	wg.Wait()
}

func isZeroSHA(sha string) bool { return sha == "" || strings.Trim(sha, "0") == "" }

func (c *collector) name() string { return c.owner + "/" + c.repo }

func (c *collector) path(rest string) string { return "repos/" + c.name() + rest }

func (c *collector) report(step, message string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.issues = append(c.issues, issue{c.name(), step, clean(message)})
}

// attempt records a failure as an issue so that missing data is never silent.
func (c *collector) attempt(step string, fn func() error) bool {
	if err := fn(); err != nil {
		c.report(step, describe(err))
		return false
	}
	return true
}

func (c *collector) track(commit apiCommit) *foundCommit {
	record := c.found[commit.SHA]
	if record == nil {
		record = &foundCommit{commit: commit, pulls: map[int]bool{}}
		c.found[commit.SHA] = record
		c.order = append(c.order, record)
	}
	return record
}

func (c *collector) compare(base, head string) ([]apiCommit, error) {
	var commits []apiCommit
	for page := 1; ; page++ {
		var data struct {
			AheadBy      int         `json:"ahead_by"`
			TotalCommits int         `json:"total_commits"`
			Commits      []apiCommit `json:"commits"`
		}
		if _, err := c.client.get(c.path("/compare/"+base+"..."+head), pageQuery(page), &data); err != nil {
			return nil, err
		}
		commits = append(commits, data.Commits...)
		if len(data.Commits) == 0 || len(commits) >= data.TotalCommits {
			// GitHub lists at most 10,000 commits, and total_commits hides the rest.
			if data.AheadBy > len(commits) {
				return c.historySince(base, head)
			}
			return commits, nil
		}
	}
}

// history returns every commit reachable from head.
func (c *collector) history(head string) ([]apiCommit, error) {
	return c.client.listCommits(c.path("/commits"), url.Values{"sha": {head}})
}

// historySince does the same as compare without its size limit, but reads the
// whole history of both commits.
func (c *collector) historySince(base, head string) ([]apiCommit, error) {
	commits, err := c.history(head)
	if err != nil {
		return nil, err
	}
	old, err := c.history(base)
	if err != nil {
		return nil, err
	}
	inBase := map[string]bool{}
	for _, commit := range old {
		inBase[commit.SHA] = true
	}
	return slices.DeleteFunc(commits, func(commit apiCommit) bool { return inBase[commit.SHA] }), nil
}

// commitsSince returns commits reachable from head but not base. Unrelated
// histories and missing bases cannot be compared, so it falls back to walking
// back from head. ok is false if the lookup failed.
func (c *collector) commitsSince(base, head, step string) (commits []apiCommit, ok bool) {
	ok = c.attempt(step, func() (err error) {
		if base != "" {
			commits, err = c.compare(base, head)
			if !hasStatus(err, http.StatusNotFound) {
				return err
			}
		}
		commits, err = c.history(head)
		return err
	})
	return commits, ok
}

func (c *collector) listActivity() []activityEvent {
	// Activity after --until is kept so older default-branch tips can be worked out.
	var events []activityEvent
	c.attempt("repository activity", func() error {
		query := url.Values{"direction": {"desc"}, "per_page": {fmt.Sprint(pageSize)}}
		for {
			var page []*github.RepositoryActivity
			res, err := c.client.get(c.path("/activity"), query, &page)
			if err != nil {
				return err
			}
			if page == nil {
				return fmt.Errorf("unexpected response: repository activity is null")
			}
			for _, item := range page {
				if item == nil {
					return fmt.Errorf("unexpected response: repository activity contains a null entry")
				}
			}
			recent := true
			for _, item := range page {
				event := activityEvent{
					Type: item.ActivityType, Ref: item.Ref, Before: item.Before, After: item.After,
					Timestamp: item.GetTimestamp().Format(time.RFC3339Nano),
				}
				if item.Actor != nil {
					event.Actor = &account{item.Actor.Login}
				}
				if recent = c.window.startsBy(event.Timestamp); recent {
					events = append(events, event)
				}
			}
			if !recent || res.After == "" {
				return nil
			}
			query.Set("after", res.After)
		}
	})
	slices.Reverse(events)
	return events
}

func (c *collector) variables(cursor *string) map[string]any {
	return map[string]any{"owner": c.owner, "repo": c.repo, "cursor": cursor}
}

func (c *collector) listPulls() []pullRequest {
	var pulls []pullRequest
	c.attempt("pull requests", func() error {
		for cursor := (*string)(nil); ; {
			var data struct {
				Repository struct {
					PullRequests struct {
						PageInfo pageInfo      `json:"pageInfo"`
						Nodes    []pullRequest `json:"nodes"`
					} `json:"pullRequests"`
				} `json:"repository"`
			}
			if err := c.client.graphql(pullsQuery, c.variables(cursor), &data); err != nil {
				return err
			}
			page := data.Repository.PullRequests
			for _, pull := range page.Nodes {
				if c.window.startsBy(pull.UpdatedAt) {
					pulls = append(pulls, pull)
				}
			}
			if !page.PageInfo.HasNextPage || len(page.Nodes) == 0 ||
				!c.window.startsBy(page.Nodes[len(page.Nodes)-1].UpdatedAt) {
				return nil
			}
			cursor = &page.PageInfo.EndCursor
		}
	})
	return pulls
}

type taggedCommit struct{ name, sha string }

func (c *collector) listRecentTags() []taggedCommit {
	var tags []taggedCommit
	c.attempt("tags", func() error {
		for cursor := (*string)(nil); ; {
			var data struct {
				Repository struct {
					Refs struct {
						PageInfo pageInfo `json:"pageInfo"`
						Nodes    []tag    `json:"nodes"`
					} `json:"refs"`
				} `json:"repository"`
			}
			if err := c.client.graphql(tagsQuery, c.variables(cursor), &data); err != nil {
				return err
			}
			page := data.Repository.Refs
			recent := false
			for _, tag := range page.Nodes {
				target := tag.Target
				recent = target.Tagger != nil && target.Tagger.Date != nil && c.window.startsBy(*target.Tagger.Date)
				if target.Typename == "Tag" && target.Target != nil {
					target = *target.Target
				}
				recent = recent || c.window.startsBy(target.CommittedDate)
				if recent && target.Typename == "Commit" {
					tags = append(tags, taggedCommit{tag.Name, target.OID})
				}
			}
			if !page.PageInfo.HasNextPage || !recent {
				return nil
			}
			cursor = &page.PageInfo.EndCursor
		}
	})
	return tags
}

// introducedBy returns the commits a push added to its ref.
func (c *collector) introducedBy(p push, isDefault bool, defaultTip string) []apiCommit {
	base := p.before
	if isZeroSHA(base) {
		base = ""
	}
	if isDefault {
		defaultTip = ""
	}
	var sinceBefore, notOnDefault []apiCommit
	var haveBefore, haveDefault bool
	var wg sync.WaitGroup
	if base != "" {
		wg.Go(func() { sinceBefore, haveBefore = c.commitsSince(base, p.after, p.label) })
	}
	if defaultTip != "" || base == "" {
		wg.Go(func() { notOnDefault, haveDefault = c.commitsSince(defaultTip, p.after, p.label) })
	}
	wg.Wait()
	if !haveBefore {
		return notOnDefault
	}
	if !haveDefault {
		return sinceBefore
	}
	// Drops commits a branch only gained by syncing with the default branch.
	allowed := map[string]bool{}
	for _, commit := range notOnDefault {
		allowed[commit.SHA] = true
	}
	return slices.DeleteFunc(sinceBefore, func(commit apiCommit) bool { return !allowed[commit.SHA] })
}

func (c *collector) listPushes(activity []activityEvent, pulls []pullRequest) []push {
	var pushes []push
	for _, event := range activity {
		if isZeroSHA(event.After) || !c.window.contains(event.Timestamp) {
			continue
		}
		pushes = append(pushes, push{
			ref: event.Ref, before: event.Before, after: event.After, timestamp: event.Timestamp,
			actor: event.Actor.login(), kind: event.Type,
			label: fmt.Sprintf("%s to %s at %s", event.Type, event.Ref, event.Timestamp),
		})
	}
	// The base repo's activity log does not cover pushes made to a fork's PR branch.
	for _, pull := range pulls {
		if pull.TimelineItems.PageInfo.HasNextPage {
			c.report(fmt.Sprintf("PR #%d", pull.Number), "More than 100 force pushes; later ones not examined")
		}
		if !pull.IsCrossRepository {
			continue
		}
		for _, event := range pull.TimelineItems.Nodes {
			if event.AfterCommit == nil || !c.window.contains(event.CreatedAt) {
				continue
			}
			pushes = append(pushes, push{
				ref: fmt.Sprintf("refs/pull/%d/head", pull.Number), before: event.BeforeCommit.oid(),
				after: event.AfterCommit.oid(), timestamp: event.CreatedAt, actor: event.Actor.login(), kind: "force_push",
				label: fmt.Sprintf("force push to PR #%d at %s", pull.Number, event.CreatedAt),
			})
		}
	}
	slices.SortStableFunc(pushes, func(a, b push) int {
		return parseTime(a.timestamp).Compare(parseTime(b.timestamp))
	})
	return pushes
}

type sweep struct {
	tip, step string
	commits   []apiCommit
	ok        bool
}

func (c *collector) run() []commitRecord {
	ctx := context.Background()
	var repository *github.Repository
	if !c.attempt("repository", func() (err error) {
		repository, _, err = c.client.Repositories.Get(ctx, c.owner, c.repo)
		return err
	}) {
		return nil
	}
	defaultBranch := repository.GetDefaultBranch()
	defaultRef := "refs/heads/" + defaultBranch

	var branches []*github.Branch
	c.attempt("list branches", func() error {
		var all []*github.Branch
		for page := 1; page != 0; {
			var items []*github.Branch
			res, err := c.client.get(c.path("/branches"), pageQuery(page), &items)
			if err != nil {
				return err
			}
			if items == nil {
				return fmt.Errorf("unexpected response: branch list is null")
			}
			for _, branch := range items {
				if branch == nil {
					return fmt.Errorf("unexpected response: branch list contains a null entry")
				}
			}
			all = append(all, items...)
			page = res.NextPage
		}
		branches = all
		return nil
	})
	defaultTip := ""
	for _, branch := range branches {
		if branch.GetName() == defaultBranch {
			defaultTip = branch.GetCommit().GetSHA()
		}
	}
	if defaultTip == "" {
		c.report("default branch", "No default branch tip found (empty repository?)")
		return nil
	}

	var activity []activityEvent
	var pulls []pullRequest
	var tags []taggedCommit
	var defaultCommits []apiCommit
	var wg sync.WaitGroup
	wg.Go(func() { activity = c.listActivity() })
	wg.Go(func() { pulls = c.listPulls() })
	wg.Go(func() { tags = c.listRecentTags() })
	wg.Go(func() {
		c.attempt("default branch commits", func() (err error) {
			defaultCommits, err = c.client.listCommits(c.path("/commits"), url.Values{
				"sha": {defaultTip}, "since": {isoTime(c.window.since)}, "until": {isoTime(c.window.until)},
			})
			return err
		})
	})
	wg.Wait()

	var defaultEvents []activityEvent
	for _, event := range activity {
		if event.Ref == defaultRef {
			defaultEvents = append(defaultEvents, event)
		}
	}
	defaultTipAt := func(timestamp string) string {
		tip := defaultTip
		if len(defaultEvents) > 0 {
			tip = defaultEvents[0].Before
		}
		for _, event := range defaultEvents {
			if parseTime(event.Timestamp).Before(parseTime(timestamp)) {
				tip = event.After
			}
		}
		if isZeroSHA(tip) {
			return ""
		}
		return tip
	}

	pushes := c.listPushes(activity, pulls)
	introduced := make([][]apiCommit, len(pushes))
	forEach(pushes, func(i int, p push) {
		introduced[i] = c.introducedBy(p, p.ref == defaultRef, defaultTipAt(p.timestamp))
	})
	// Pushes are in time order, so the first one to introduce a commit wins.
	for i, commits := range introduced {
		for _, commit := range commits {
			if record := c.track(commit); record.push == nil {
				record.push = &pushes[i]
			}
		}
	}

	swept := map[string]*sweep{}
	var sweeps []*sweep
	plan := func(tip, step string) {
		if !isZeroSHA(tip) && swept[tip] == nil {
			swept[tip] = &sweep{tip: tip, step: step}
			sweeps = append(sweeps, swept[tip])
		}
	}
	for _, branch := range branches {
		if branch.GetName() != defaultBranch {
			plan(branch.GetCommit().GetSHA(), "branch "+branch.GetName())
		}
	}
	for _, event := range activity {
		if event.Type == "branch_deletion" || event.Type == "force_push" {
			plan(event.Before, fmt.Sprintf("%s of %s at %s", event.Type, event.Ref, event.Timestamp))
		}
	}
	for _, pull := range pulls {
		step := fmt.Sprintf("PR #%d", pull.Number)
		plan(pull.HeadRefOID, step)
		for _, event := range pull.TimelineItems.Nodes {
			plan(event.BeforeCommit.oid(), step+" before force push")
		}
	}
	for _, tag := range tags {
		plan(tag.sha, "tag "+tag.name)
	}
	forEach(sweeps, func(_ int, s *sweep) { s.commits, s.ok = c.commitsSince(defaultTip, s.tip, s.step) })
	for _, s := range sweeps {
		for _, commit := range s.commits {
			c.track(commit)
		}
	}
	commitsAt := func(tip string) []apiCommit {
		if s := swept[tip]; s != nil {
			return s.commits
		}
		return nil
	}

	places := locations{
		client: c, defaultBranch: defaultBranch, defaultTip: defaultTip, branchesComplete: true,
		onBranch: map[string][]string{}, onTag: map[string][]string{}, onPull: map[string]bool{},
	}
	for _, branch := range branches {
		if branch.GetName() == defaultBranch {
			continue
		}
		if s := swept[branch.GetCommit().GetSHA()]; s != nil && !s.ok {
			places.branchesComplete = false
		}
		for _, commit := range commitsAt(branch.GetCommit().GetSHA()) {
			places.onBranch[commit.SHA] = append(places.onBranch[commit.SHA], branch.GetName())
		}
	}
	for _, tag := range tags {
		for _, commit := range commitsAt(tag.sha) {
			places.onTag[commit.SHA] = append(places.onTag[commit.SHA], tag.name)
		}
	}
	for _, pull := range pulls {
		for _, commit := range commitsAt(pull.HeadRefOID) {
			places.onPull[commit.SHA] = true
			c.found[commit.SHA].pulls[pull.Number] = true
		}
	}

	pullCommits := make([][]apiCommit, len(pulls))
	forEach(pulls, func(i int, pull pullRequest) {
		if !pull.IsCrossRepository || !c.match.login(pull.Author.login()) {
			return
		}
		step := fmt.Sprintf("PR #%d", pull.Number)
		c.attempt(step+" commits", func() (err error) {
			pullCommits[i], err = c.client.listCommits(c.path(fmt.Sprintf("/pulls/%d/commits", pull.Number)), nil)
			return err
		})
		if len(pullCommits[i]) >= pullCommitCap {
			c.report(step, fmt.Sprintf("GitHub lists at most %d commits per PR; some may be missing", pullCommitCap))
		}
	})
	for i, commits := range pullCommits {
		for _, commit := range commits {
			record := c.track(commit)
			record.byPullAuthor = true
			record.pulls[pulls[i].Number] = true
		}
	}
	for _, commit := range defaultCommits {
		c.track(commit)
	}

	matches := c.matches()
	records := make([]commitRecord, len(matches))
	forEach(matches, func(i int, match *foundCommit) { records[i] = c.describe(match, &places) })
	slices.SortStableFunc(records, func(a, b commitRecord) int { return a.when().Compare(b.when()) })
	return records
}

func (r commitRecord) when() time.Time {
	if r.PushedAt != nil {
		return parseTime(*r.PushedAt)
	}
	return parseTime(text(r.CommitDate))
}

func (c *collector) matches() []*foundCommit {
	var matches []*foundCommit
	for _, record := range c.order {
		git := record.commit.Commit
		record.dated = c.window.containsDateOf(git.Author) || c.window.containsDateOf(git.Committer)
		if record.push == nil && !record.dated && !record.byPullAuthor {
			continue
		}
		if c.match.identity(git.Author, record.commit.Author) {
			record.reasons = append(record.reasons, "author")
		}
		if c.match.identity(git.Committer, record.commit.Committer) {
			record.reasons = append(record.reasons, "committer")
		}
		if record.push != nil && c.match.login(record.push.actor) {
			record.reasons = append(record.reasons, "pusher")
		}
		if record.byPullAuthor {
			record.reasons = append(record.reasons, "pull request author")
		}
		if len(record.reasons) > 0 {
			matches = append(matches, record)
		}
	}
	return matches
}

type locations struct {
	client           *collector
	defaultBranch    string
	defaultTip       string
	branchesComplete bool
	onBranch, onTag  map[string][]string
	onPull           map[string]bool
}

func (l *locations) of(sha string) string {
	if names := l.onBranch[sha]; names != nil {
		return "branch: " + strings.Join(names, ", ")
	}
	var data struct {
		Status string `json:"status"`
	}
	known := l.client.attempt("locate "+sha, func() error {
		_, err := l.client.client.get(l.client.path("/compare/"+sha+"..."+l.defaultTip), url.Values{"per_page": {"1"}}, &data)
		if hasStatus(err, http.StatusNotFound) {
			return nil
		}
		return err
	})
	switch {
	case data.Status == "ahead" || data.Status == "identical":
		return "branch: " + l.defaultBranch
	case !known || !l.branchesComplete:
		return "unknown"
	case l.onTag[sha] != nil:
		return "not on any branch; tag: " + strings.Join(l.onTag[sha], ", ")
	case l.onPull[sha]:
		return "not on any branch; pull request ref only"
	default:
		return "not on any branch; unreferenced"
	}
}

// details returns the commit's stats with its complete, paginated file list.
func (c *collector) details(sha string) (apiCommit, error) {
	var commit apiCommit
	for page := 1; ; page++ {
		var data apiCommit
		if _, err := c.client.get(c.path("/commits/"+sha), pageQuery(page), &data); err != nil {
			return apiCommit{}, err
		}
		count := len(data.Files)
		if page == 1 {
			commit = data
		} else {
			commit.Files = append(commit.Files, data.Files...)
		}
		if count < pageSize {
			return commit, nil
		}
	}
}

func (c *collector) describe(match *foundCommit, places *locations) commitRecord {
	commit := match.commit
	sha := commit.SHA
	var location string
	var detail apiCommit
	var diff []byte
	var haveDiff bool
	var wg sync.WaitGroup
	wg.Go(func() { location = places.of(sha) })
	wg.Go(func() {
		c.attempt("details of "+sha, func() (err error) {
			detail, err = c.details(sha)
			return err
		})
	})
	wg.Go(func() {
		haveDiff = c.attempt("diff of "+sha, func() (err error) {
			text, _, err := c.client.Repositories.GetCommitRaw(context.Background(), c.owner, c.repo, sha, github.RawOptions{Type: github.Diff})
			diff = []byte(text)
			return err
		})
	})
	wg.Wait()

	author, committer := commit.Commit.Author, commit.Commit.Committer
	if author == nil {
		author = &gitUser{}
	}
	if committer == nil {
		committer = &gitUser{}
	}
	record := commitRecord{
		Repo:               c.name(),
		SHA:                sha,
		AuthorDate:         author.Date,
		CommitDate:         committer.Date,
		DatesOutsideWindow: !match.dated,
		AuthorLogin:        commit.Author.login(),
		AuthorName:         author.Name,
		AuthorEmail:        author.Email,
		CommitterLogin:     commit.Committer.login(),
		CommitterName:      committer.Name,
		CommitterEmail:     committer.Email,
		MatchedOn:          match.reasons,
		Location:           location,
		SignatureVerified:  commit.Commit.Verification.Verified,
		SignatureReason:    commit.Commit.Verification.Reason,
		PullRequests:       slices.AppendSeq([]int{}, maps.Keys(match.pulls)),
		Parents:            []string{},
		Additions:          detail.Stats.Additions,
		Deletions:          detail.Stats.Deletions,
		Files:              []fileRecord{},
		Message:            commit.Commit.Message,
		URL:                commit.HTMLURL,
	}
	slices.Sort(record.PullRequests)
	if p := match.push; p != nil {
		record.PushedAt, record.PushedBy, record.PushType, record.PushedRef = &p.timestamp, p.actor, &p.kind, &p.ref
	}
	for _, parent := range commit.Parents {
		record.Parents = append(record.Parents, parent.SHA)
	}
	for _, file := range detail.Files {
		record.Files = append(record.Files, fileRecord{
			Filename: file.Filename, PreviousFilename: file.PreviousFilename, Status: file.Status,
			Additions: file.Additions, Deletions: file.Deletions, Blob: file.SHA,
			ContentInAPIPatch: file.Patch != nil,
		})
	}
	if haveDiff {
		file := path.Join("diffs", c.owner, c.repo, sha+".diff")
		record.DiffFile, record.diff = &file, diff
	}
	return record
}
