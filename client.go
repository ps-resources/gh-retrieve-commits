package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/go-github/v94/github"
)

const (
	maxConcurrentRequests = 10 // for each of REST and GraphQL
	maxRetries            = 3
	maxRateLimitWaits     = 5
	attemptTimeout        = 2 * time.Minute
)

var hostPattern = regexp.MustCompile(`^[a-z\d]([a-z\d.-]*[a-z\d])?(:\d+)?$`)

// apiError unpacks go-github's error types, which put the request URL in their
// text. status is 0 if err did not come from an API response.
func apiError(err error) (status int, message string) {
	var res *http.Response
	if e, ok := errors.AsType[*github.ErrorResponse](err); ok {
		res, message = e.Response, e.Message
	} else if e, ok := errors.AsType[*github.RateLimitError](err); ok {
		res, message = e.Response, e.Message
	} else if e, ok := errors.AsType[*github.AbuseRateLimitError](err); ok {
		res, message = e.Response, e.Message
	} else {
		return 0, err.Error()
	}
	if message == "" {
		message = http.StatusText(res.StatusCode)
	}
	return res.StatusCode, message
}

func describe(err error) string {
	status, message := apiError(err)
	if status == 0 {
		return message
	}
	return fmt.Sprintf("HTTP %d: %s", status, message)
}

func hasStatus(err error, status int) bool {
	if err == nil {
		return false
	}
	got, _ := apiError(err)
	return got == status
}

type client struct {
	*github.Client
	baseURL   string
	transport *transport
}

func newClient(baseURL, token string) (*client, error) {
	base := http.DefaultTransport.(*http.Transport).Clone()
	base.MaxIdleConnsPerHost = maxConcurrentRequests
	base.ResponseHeaderTimeout = time.Minute
	transport := &transport{
		base:       base,
		retryDelay: time.Second,
		maxJitter:  time.Second,
		rest:       quota{slots: make(chan struct{}, maxConcurrentRequests)},
		graphQL:    quota{slots: make(chan struct{}, maxConcurrentRequests)},
	}
	root := baseURL + "/"
	api, err := github.NewClient(
		github.WithURLs(&root, nil),
		github.WithAuthToken(token),
		github.WithUserAgent("gh-retrieve-commits"),
		github.WithTransport(transport),
		// The transport waits out rate limits; the built-in check only returns errors.
		github.WithDisableRateLimitCheck(),
	)
	if err != nil {
		return nil, err
	}
	return &client{Client: api, baseURL: baseURL, transport: transport}, nil
}

type response struct {
	status int
	header http.Header
	body   []byte
}

// noRetryKey marks the context of a request that should fail fast.
type noRetryKey struct{}

// transport adds the waiting and retrying that go-github leaves to its caller.
type transport struct {
	base       http.RoundTripper
	retryDelay time.Duration
	maxJitter  time.Duration

	mu            sync.Mutex // guards resumeAt and primary in both quotas
	rest, graphQL quota
}

// quota tracks REST and GraphQL separately because each has its own primary
// rate limit. Separate slots keep one from blocking the other while it waits.
type quota struct {
	slots    chan struct{}
	resumeAt time.Time
	primary  primaryLimit
}

// primaryLimit is the state GitHub last reported. It is zero until then.
type primaryLimit struct {
	limit, remaining int
	reset            time.Time
}

func (t *transport) quotaFor(req *http.Request) *quota {
	if req.URL.Path == "/graphql" || req.URL.Path == "/api/graphql" {
		return &t.graphQL
	}
	return &t.rest
}

func (t *transport) RoundTrip(req *http.Request) (*http.Response, error) {
	q := t.quotaFor(req)
	q.slots <- struct{}{}
	defer func() { <-q.slots }()

	retries := maxRetries
	if req.Context().Value(noRetryKey{}) != nil {
		retries = 0
	}
	for attempt, waits := 0, 0; ; {
		t.waitForRateLimit(q)
		res, body, err := t.sendOnce(req)
		if err == nil {
			t.recordLimit(q, res.Header)
			kind, wait := rateLimit(&response{res.StatusCode, res.Header, body}, waits)
			if wait > 0 && waits < maxRateLimitWaits {
				waits++
				log.Printf("%s rate limit on %s %s; waiting %s", kind, req.Method, req.URL, wait.Round(time.Second))
				if kind == "Primary" {
					t.pause(wait, q)
				} else {
					t.pause(wait, &t.rest, &t.graphQL)
				}
				continue
			}
			if res.StatusCode < 500 {
				return res, nil
			}
		}
		if attempt >= retries {
			return res, err
		}
		attempt++
		delay := t.retryDelay * time.Duration(attempt*attempt)
		if err == nil {
			if seconds, err := strconv.Atoi(res.Header.Get("Retry-After")); err == nil {
				delay = max(delay, time.Duration(seconds)*time.Second)
			}
		}
		time.Sleep(delay + t.jitter())
	}
}

// jitter keeps requests that waited together from all resuming at once.
func (t *transport) jitter() time.Duration { return rand.N(t.maxJitter + 1) }

func (t *transport) pause(wait time.Duration, quotas ...*quota) {
	t.mu.Lock()
	defer t.mu.Unlock()
	until := time.Now().Add(wait)
	for _, q := range quotas {
		if until.After(q.resumeAt) {
			q.resumeAt = until
		}
	}
}

func (t *transport) waitForRateLimit(q *quota) {
	for {
		t.mu.Lock()
		wait := time.Until(q.resumeAt)
		t.mu.Unlock()
		if wait <= 0 {
			return
		}
		time.Sleep(wait + t.jitter())
	}
}

func (t *transport) recordLimit(q *quota, header http.Header) {
	// Some REST endpoints have a limit of their own.
	if resource := header.Get("X-RateLimit-Resource"); q == &t.rest && resource != "" && resource != "core" {
		return
	}
	limit, limitErr := strconv.Atoi(header.Get("X-RateLimit-Limit"))
	remaining, remainingErr := strconv.Atoi(header.Get("X-RateLimit-Remaining"))
	reset, resetErr := strconv.ParseInt(header.Get("X-RateLimit-Reset"), 10, 64)
	if limitErr != nil || remainingErr != nil || resetErr != nil {
		return
	}
	latest := primaryLimit{limit, remaining, time.Unix(reset, 0)}
	t.mu.Lock()
	defer t.mu.Unlock()
	// Concurrent responses can arrive out of order.
	if latest.reset.After(q.primary.reset) ||
		(latest.reset.Equal(q.primary.reset) && latest.remaining < q.primary.remaining) {
		q.primary = latest
	}
}

// limitStatus describes both primary rate limits without sending a request.
func (t *transport) limitStatus() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return "Rate limits remaining:\n" +
		"  REST:    " + t.rest.status("requests") + "\n" +
		"  GraphQL: " + t.graphQL.status("points") + "\n"
}

func (q *quota) status(unit string) string {
	status := "not reported by GitHub yet"
	if p := q.primary; !p.reset.IsZero() {
		if left := time.Until(p.reset); left > 0 {
			status = fmt.Sprintf("%d of %d %s, resets in %s", p.remaining, p.limit, unit, left.Round(time.Second))
		} else {
			status = fmt.Sprintf("%d of %d %s, reset since the last request", p.limit, p.limit, unit)
		}
	}
	if wait := time.Until(q.resumeAt); wait > 0 {
		status += fmt.Sprintf(" (paused for %s)", wait.Round(time.Second))
	}
	return status
}

// sendOnce buffers the response, so a connection lost or stalled midway is also
// retried.
func (t *transport) sendOnce(req *http.Request) (*http.Response, []byte, error) {
	ctx, cancel := context.WithTimeout(req.Context(), attemptTimeout)
	defer cancel()
	attempt := req.Clone(ctx)
	if req.GetBody != nil {
		body, err := req.GetBody()
		if err != nil {
			return nil, nil, err
		}
		attempt.Body = body
	}
	res, err := t.base.RoundTrip(attempt)
	if err != nil {
		return nil, nil, err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, nil, err
	}
	res.Body = io.NopCloser(bytes.NewReader(body))
	return res, body, nil
}

// rateLimit returns how long to wait before retrying, or 0 if res was not rate
// limited. waits is how many times this request has already waited.
func rateLimit(res *response, waits int) (kind string, wait time.Duration) {
	var secondary bool
	switch res.status {
	case http.StatusForbidden, http.StatusTooManyRequests:
		secondary = isSecondaryLimit(errorMessage(res))
	case http.StatusOK:
		limit := graphQLRateLimit(res)
		if limit == nil {
			return "", 0
		}
		secondary = isSecondaryLimit(limit.Message)
	default:
		return "", 0
	}
	if seconds, err := strconv.Atoi(res.header.Get("Retry-After")); err == nil {
		return "Secondary", time.Duration(max(seconds, 1)) * time.Second
	}
	if res.header.Get("X-RateLimit-Remaining") == "0" {
		if reset, err := strconv.ParseInt(res.header.Get("X-RateLimit-Reset"), 10, 64); err == nil {
			kind = "Primary"
			if secondary {
				kind = "Secondary"
			}
			return kind, max(time.Until(time.Unix(reset, 0))+time.Second, time.Second)
		}
	}
	if secondary || res.status != http.StatusForbidden {
		return "Secondary", time.Minute << waits
	}
	return "", 0
}

func isSecondaryLimit(message string) bool {
	return strings.Contains(strings.ToLower(message), "secondary rate")
}

type graphQLError struct {
	Type    string `json:"type"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

// graphQLRateLimit returns the rate limit error in a 200 response, or nil.
// GitHub has used more than one type for primary limits, and secondary limits
// may be identifiable only by their message.
func graphQLRateLimit(res *response) *graphQLError {
	if !bytes.HasPrefix(bytes.TrimSpace(res.body), []byte("{")) || !bytes.Contains(res.body, []byte(`"errors"`)) {
		return nil
	}
	var body struct {
		Errors []graphQLError `json:"errors"`
	}
	if json.Unmarshal(res.body, &body) != nil {
		return nil
	}
	for _, e := range body.Errors {
		if e.Type == "RATE_LIMITED" || e.Type == "RATE_LIMIT" || e.Code == "graphql_rate_limit" || isSecondaryLimit(e.Message) {
			return &e
		}
	}
	return nil
}

func errorMessage(res *response) string {
	var body struct {
		Message string `json:"message"`
	}
	if json.Unmarshal(res.body, &body) == nil && body.Message != "" {
		return body.Message
	}
	return http.StatusText(res.status)
}

// get strictly decodes JSON. It also permits local commit types because
// go-github rejects a whole page if one commit's date cannot be parsed.
func (c *client) get(path string, query url.Values, out any) (*github.Response, error) {
	if len(query) > 0 {
		path += "?" + query.Encode()
	}
	req, err := c.NewRequest(context.Background(), http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	var body bytes.Buffer
	res, err := c.Do(req, &body)
	if err != nil {
		return res, err
	}
	if err := json.Unmarshal(body.Bytes(), out); err != nil {
		return res, fmt.Errorf("unexpected response from %s: %w", req.URL, err)
	}
	return res, nil
}

func pageQuery(page int) url.Values {
	return url.Values{"page": {strconv.Itoa(page)}, "per_page": {strconv.Itoa(pageSize)}}
}

func (c *client) listCommits(path string, query url.Values) ([]apiCommit, error) {
	var all []apiCommit
	for page := 1; page != 0; {
		var commits []apiCommit
		params := pageQuery(page)
		maps.Copy(params, query)
		res, err := c.get(path, params, &commits)
		if err != nil {
			return nil, err
		}
		all = append(all, commits...)
		page = res.NextPage
	}
	return all, nil
}

func (c *client) graphql(query string, variables map[string]any, out any) error {
	// GHES serves REST from /api/v3 but GraphQL from /api/graphql.
	target := strings.TrimSuffix(c.baseURL, "/v3") + "/graphql"
	req, err := c.NewRequest(context.Background(), http.MethodPost, target, map[string]any{"query": query, "variables": variables})
	if err != nil {
		return err
	}
	var body struct {
		Data   json.RawMessage `json:"data"`
		Errors []graphQLError  `json:"errors"`
	}
	if _, err := c.Do(req, &body); err != nil {
		return err
	}
	if len(body.Errors) > 0 {
		return fmt.Errorf("GraphQL: %s", body.Errors[0].Message)
	}
	return json.Unmarshal(body.Data, out)
}

func normalizeHost(hostname string) (string, error) {
	host := strings.TrimSuffix(strings.TrimPrefix(strings.ToLower(hostname), "https://"), "/")
	if !hostPattern.MatchString(host) {
		return "", fmt.Errorf("Not a valid hostname: %s", hostname)
	}
	if host == "api.github.com" || (strings.HasPrefix(host, "api.") && strings.HasSuffix(host, ".ghe.com")) {
		return strings.TrimPrefix(host, "api."), nil
	}
	return host, nil
}

func apiURLFor(host string) string {
	switch {
	case host == "github.com":
		return "https://api.github.com"
	case strings.HasSuffix(host, ".ghe.com"):
		return "https://api." + host
	default:
		return "https://" + host + "/api/v3"
	}
}

func authToken(host string) (string, error) {
	gh := os.Getenv("GH_PATH")
	if gh == "" {
		gh = "gh"
	}
	out, err := exec.Command(gh, "auth", "token", "--hostname", host).Output()
	if token := strings.TrimSpace(string(out)); err == nil && token != "" {
		return token, nil
	}
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		return "", fmt.Errorf("Could not run GitHub CLI (gh): %w", err)
	}
	return "", fmt.Errorf("No GitHub CLI credential for %s. Run gh auth login --hostname %s.", host, host)
}

// checkServer fails early on a bad host or token. It returns the GHES version,
// or nil elsewhere.
func (c *client) checkServer() (*string, error) {
	req, err := c.NewRequest(context.WithValue(context.Background(), noRetryKey{}, true), http.MethodGet, "meta", nil)
	if err != nil {
		return nil, err
	}
	var body bytes.Buffer
	_, err = c.Do(req, &body)
	if hasStatus(err, http.StatusUnauthorized) {
		return nil, fmt.Errorf("%s rejected the token (401). Use a token created on that host.", c.baseURL)
	}
	if err != nil {
		if status, _ := apiError(err); status != 0 {
			return nil, fmt.Errorf("Could not use %s: HTTP %d; is this a GitHub host?", c.baseURL, status)
		}
		hint := ""
		if strings.Contains(err.Error(), "certificate") {
			hint = "\nIf it uses a private certificate authority, add it to the system trust store (on Linux, SSL_CERT_FILE=ca.pem also works)."
		}
		return nil, fmt.Errorf("Could not use %s: %w%s", c.baseURL, err, hint)
	}
	var meta struct {
		InstalledVersion *string `json:"installed_version"`
	}
	if json.Unmarshal(body.Bytes(), &meta) != nil {
		return nil, fmt.Errorf("Could not use %s: the response was not from a GitHub API", c.baseURL)
	}
	return meta.InstalledVersion, nil
}

// The repository activity API arrived in GHES 3.11.
func hasActivityAPI(version string) bool {
	var major, minor int
	if _, err := fmt.Sscanf(version, "%d.%d", &major, &minor); err != nil {
		return false
	}
	return major > 3 || (major == 3 && minor >= 11)
}
