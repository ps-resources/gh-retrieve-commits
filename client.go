package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	maxConcurrentRequests = 10
	maxRetries            = 3
	maxRateLimitWaits     = 5
	acceptJSON            = "application/vnd.github+json"
	acceptDiff            = "application/vnd.github.diff"
)

var (
	hostPattern = regexp.MustCompile(`^[a-z\d]([a-z\d.-]*[a-z\d])?(:\d+)?$`)
	nextLink    = regexp.MustCompile(`<([^>]+)>;\s*rel="next"`)
)

type apiError struct {
	status  int
	message string
}

func (e *apiError) Error() string { return fmt.Sprintf("HTTP %d: %s", e.status, e.message) }

func hasStatus(err error, status int) bool {
	var apiErr *apiError
	return errors.As(err, &apiErr) && apiErr.status == status
}

type client struct {
	baseURL    string
	token      string
	http       *http.Client
	log        io.Writer
	retryDelay time.Duration
	slots      chan struct{}

	mu       sync.Mutex
	resumeAt time.Time
}

func newClient(baseURL, token string, log io.Writer) *client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = maxConcurrentRequests
	transport.ResponseHeaderTimeout = time.Minute
	return &client{
		baseURL:    baseURL,
		token:      token,
		http:       &http.Client{Transport: transport},
		log:        log,
		retryDelay: time.Second,
		slots:      make(chan struct{}, maxConcurrentRequests),
	}
}

type response struct {
	status int
	header http.Header
	body   []byte
}

func (c *client) sendOnce(method, target, accept string, payload []byte) (*response, error) {
	c.slots <- struct{}{}
	defer func() { <-c.slots }()

	req, err := http.NewRequest(method, target, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", accept)
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("User-Agent", "gh-retrieve-commits")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}
	return &response{res.StatusCode, res.Header, body}, nil
}

func (c *client) send(method, target, accept string, payload []byte, retries int) (*response, error) {
	waits := 0
	for attempt := 0; ; {
		c.waitForRateLimit()
		res, err := c.sendOnce(method, target, accept, payload)
		if err == nil {
			if kind, wait := rateLimit(res); wait > 0 && waits < maxRateLimitWaits {
				waits++
				fmt.Fprintf(c.log, "%s rate limit on %s %s; waiting %s\n", kind, method, target, wait.Round(time.Second))
				c.pause(wait)
				continue
			}
			if res.status < 300 {
				return res, nil
			}
			err = &apiError{res.status, errorMessage(res)}
			if res.status < 500 {
				return nil, err
			}
		}
		if attempt >= retries {
			return nil, err
		}
		attempt++
		time.Sleep(c.retryDelay * time.Duration(attempt*attempt))
	}
}

// A rate limit applies to the whole token, so every request waits for it.
func (c *client) pause(wait time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if until := time.Now().Add(wait); until.After(c.resumeAt) {
		c.resumeAt = until
	}
}

func (c *client) waitForRateLimit() {
	for {
		c.mu.Lock()
		wait := time.Until(c.resumeAt)
		c.mu.Unlock()
		if wait <= 0 {
			return
		}
		time.Sleep(wait)
	}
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

func (c *client) url(path string, query url.Values) string {
	if len(query) == 0 {
		return c.baseURL + path
	}
	return c.baseURL + path + "?" + query.Encode()
}

func (c *client) getURL(target string, out any) (next string, err error) {
	res, err := c.send(http.MethodGet, target, acceptJSON, nil, maxRetries)
	if err != nil {
		return "", err
	}
	if err := json.Unmarshal(res.body, out); err != nil {
		return "", fmt.Errorf("unexpected response from %s: %w", target, err)
	}
	if link := nextLink.FindStringSubmatch(res.header.Get("Link")); link != nil {
		next = link[1]
	}
	return next, nil
}

func (c *client) get(path string, query url.Values, out any) error {
	_, err := c.getURL(c.url(path, query), out)
	return err
}

func (c *client) getDiff(path string) ([]byte, error) {
	res, err := c.send(http.MethodGet, c.url(path, nil), acceptDiff, nil, maxRetries)
	if err != nil {
		return nil, err
	}
	return res.body, nil
}

// paginate follows Link headers until they run out or visit returns false.
func paginate[T any](c *client, path string, query url.Values, visit func([]T) bool) error {
	for next := c.url(path, query); next != ""; {
		var page []T
		link, err := c.getURL(next, &page)
		if err != nil {
			return err
		}
		if !visit(page) {
			return nil
		}
		next = link
	}
	return nil
}

func listAll[T any](c *client, path string, query url.Values) ([]T, error) {
	var all []T
	err := paginate(c, path, query, func(page []T) bool {
		all = append(all, page...)
		return true
	})
	if err != nil {
		return nil, err
	}
	return all, nil
}

func (c *client) graphql(query string, variables map[string]any, out any) error {
	payload, err := json.Marshal(map[string]any{"query": query, "variables": variables})
	if err != nil {
		return err
	}
	// GHES serves REST from /api/v3 but GraphQL from /api/graphql.
	target := strings.TrimSuffix(c.baseURL, "/v3") + "/graphql"
	res, err := c.send(http.MethodPost, target, acceptJSON, payload, maxRetries)
	if err != nil {
		return err
	}
	var body struct {
		Data   json.RawMessage `json:"data"`
		Errors []graphQLError  `json:"errors"`
	}
	if err := json.Unmarshal(res.body, &body); err != nil {
		return fmt.Errorf("unexpected GraphQL response: %w", err)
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
	res, err := c.send(http.MethodGet, c.url("/meta", nil), acceptJSON, nil, 0)
	if hasStatus(err, http.StatusUnauthorized) {
		return nil, fmt.Errorf("%s rejected the token (401). Use a token created on that host.", c.baseURL)
	}
	var apiErr *apiError
	if errors.As(err, &apiErr) {
		return nil, fmt.Errorf("Could not use %s: HTTP %d; is this a GitHub host?", c.baseURL, apiErr.status)
	}
	if err != nil {
		hint := ""
		if strings.Contains(err.Error(), "certificate") {
			hint = "\nIf it uses a private certificate authority, add it to the system trust store (on Linux, SSL_CERT_FILE=ca.pem also works)."
		}
		return nil, fmt.Errorf("Could not use %s: %w%s", c.baseURL, err, hint)
	}
	var meta struct {
		InstalledVersion *string `json:"installed_version"`
	}
	if json.Unmarshal(res.body, &meta) != nil {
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
