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
	maxConcurrentRequests = 10
	maxRetries            = 3
	maxRateLimitWaits     = 5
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
	transport := &transport{base: base, retryDelay: time.Second, slots: make(chan struct{}, maxConcurrentRequests)}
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
	slots      chan struct{}

	mu       sync.Mutex
	resumeAt time.Time
}

func (t *transport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.slots <- struct{}{}
	defer func() { <-t.slots }()

	retries := maxRetries
	if req.Context().Value(noRetryKey{}) != nil {
		retries = 0
	}
	for attempt, waits := 0, 0; ; {
		t.waitForRateLimit()
		res, body, err := t.sendOnce(req)
		if err == nil {
			kind, wait := rateLimit(&response{res.StatusCode, res.Header, body})
			if wait > 0 && waits < maxRateLimitWaits {
				waits++
				log.Printf("%s rate limit on %s %s; waiting %s", kind, req.Method, req.URL, wait.Round(time.Second))
				t.pause(wait)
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
		time.Sleep(delay)
	}
}

// A rate limit applies to the whole token, so it pauses every request.
func (t *transport) pause(wait time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if until := time.Now().Add(wait); until.After(t.resumeAt) {
		t.resumeAt = until
	}
}

func (t *transport) waitForRateLimit() {
	for {
		t.mu.Lock()
		wait := time.Until(t.resumeAt)
		t.mu.Unlock()
		if wait <= 0 {
			return
		}
		time.Sleep(wait)
	}
}

// sendOnce buffers the response, so a connection lost midway is also retried.
func (t *transport) sendOnce(req *http.Request) (*http.Response, []byte, error) {
	attempt := req.Clone(req.Context())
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

func rateLimit(res *response) (kind string, wait time.Duration) {
	limited := res.status == http.StatusForbidden || res.status == http.StatusTooManyRequests
	if !limited && !graphQLRateLimited(res) {
		return "", 0
	}
	if seconds, err := strconv.Atoi(res.header.Get("Retry-After")); err == nil {
		return "Secondary", time.Duration(max(seconds, 1)) * time.Second
	}
	if res.header.Get("X-RateLimit-Remaining") == "0" {
		if reset, err := strconv.ParseInt(res.header.Get("X-RateLimit-Reset"), 10, 64); err == nil {
			return "Primary", max(time.Until(time.Unix(reset, 0))+time.Second, time.Second)
		}
	}
	if !limited || res.status == http.StatusTooManyRequests ||
		strings.Contains(strings.ToLower(errorMessage(res)), "secondary rate") {
		return "Secondary", time.Minute
	}
	return "", 0
}

type graphQLError struct {
	Type    string `json:"type"`
	Message string `json:"message"`
}

// GraphQL reports an exhausted rate limit with a 200 response.
func graphQLRateLimited(res *response) bool {
	if res.status != http.StatusOK || !bytes.HasPrefix(bytes.TrimSpace(res.body), []byte("{")) ||
		!bytes.Contains(res.body, []byte("RATE_LIMITED")) {
		return false
	}
	var body struct {
		Errors []graphQLError `json:"errors"`
	}
	if json.Unmarshal(res.body, &body) != nil {
		return false
	}
	for _, e := range body.Errors {
		if e.Type == "RATE_LIMITED" {
			return true
		}
	}
	return false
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

// get decodes into this package's types. It is used for commits because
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
