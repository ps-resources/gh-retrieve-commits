package main

import (
	"bytes"
	"context"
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

	abs "github.com/microsoft/kiota-abstractions-go"
	kiotahttp "github.com/microsoft/kiota-http-go"
	"github.com/octokit/go-sdk/pkg/authentication"
	"github.com/octokit/go-sdk/pkg/github"
	"github.com/octokit/go-sdk/pkg/handlers"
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
	baseURL   string
	api       *github.ApiClient
	transport *transport
	slots     chan struct{}
}

// newClient assembles the SDK client from its parts because pkg.NewApiClient
// does not accept a transport.
func newClient(baseURL, token string) (*client, error) {
	base := http.DefaultTransport.(*http.Transport).Clone()
	base.MaxIdleConnsPerHost = maxConcurrentRequests
	base.ResponseHeaderTimeout = time.Minute
	transport := &transport{base: base, retryDelay: time.Second}

	retry := kiotahttp.NewRetryHandlerWithOptions(kiotahttp.RetryHandlerOptions{
		MaxRetries:   maxRetries,
		DelaySeconds: 2,
		ShouldRetry: func(_ time.Duration, _ int, req *http.Request, res *http.Response) bool {
			// The rate limit handler has already dealt with 429s.
			state := stateOf(req)
			if res.StatusCode == http.StatusTooManyRequests || state.retries >= state.maxRetries {
				return false
			}
			state.retries++
			return true
		},
	})
	adapter, err := kiotahttp.NewNetHttpRequestAdapterWithParseNodeFactoryAndSerializationWriterFactoryAndHttpClient(
		authentication.NewTokenProvider(
			authentication.WithTokenAuthentication(token),
			authentication.WithUserAgent("gh-retrieve-commits"),
		), nil, nil,
		&http.Client{Transport: kiotahttp.NewCustomTransportWithParentTransport(transport, retry, handlers.NewRateLimitHandler())},
	)
	if err != nil {
		return nil, err
	}
	adapter.SetBaseUrl(baseURL)
	return &client{
		baseURL:   baseURL,
		api:       github.NewApiClient(adapter),
		transport: transport,
		slots:     make(chan struct{}, maxConcurrentRequests),
	}, nil
}

type response struct {
	status int
	header http.Header
	body   []byte
}

type stateKey struct{}

// requestState bounds the work done for one request across the SDK's retries.
type requestState struct {
	body                       []byte
	maxRetries, retries, waits int
}

func stateOf(req *http.Request) *requestState {
	return req.Context().Value(stateKey{}).(*requestState)
}

// transport sits beneath the SDK's handlers and covers what they do not. The
// retry handler only knows 429, 503 and 504, so other server errors and
// connection failures are retried here. The rate limit handler only knows
// GitHub's rate limit headers, retries forever, and panics if the reset time is
// missing, so every rate limit is rewritten into headers it can act on.
type transport struct {
	base       http.RoundTripper
	retryDelay time.Duration

	mu       sync.Mutex
	resumeAt time.Time
}

func (t *transport) RoundTrip(req *http.Request) (*http.Response, error) {
	state := stateOf(req)
	for {
		t.waitForRateLimit()
		res, body, err := t.sendOnce(req, state.body)
		if err == nil && (res.StatusCode < 500 || res.StatusCode == http.StatusServiceUnavailable ||
			res.StatusCode == http.StatusGatewayTimeout) {
			t.signalRateLimit(state, res, body)
			return res, nil
		}
		if state.retries >= state.maxRetries {
			return res, err
		}
		state.retries++
		time.Sleep(t.retryDelay * time.Duration(state.retries*state.retries))
	}
}

// sendOnce buffers the response, so a connection lost midway is also retried.
func (t *transport) sendOnce(req *http.Request, payload []byte) (*http.Response, []byte, error) {
	attempt := req.Clone(req.Context())
	if req.Body != nil {
		attempt.Body = io.NopCloser(bytes.NewReader(payload))
		attempt.ContentLength = int64(len(payload))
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

func (t *transport) signalRateLimit(s *requestState, res *http.Response, body []byte) {
	kind, wait := rateLimit(&response{res.StatusCode, res.Header, body})
	if wait == 0 && res.StatusCode != http.StatusForbidden && res.StatusCode != http.StatusTooManyRequests {
		return
	}
	// Without these headers the SDK returns the response instead of waiting.
	res.Header.Del("Retry-After")
	res.Header.Del("X-RateLimit-Remaining")
	if wait == 0 || s.waits >= maxRateLimitWaits {
		return
	}
	s.waits++
	t.mu.Lock()
	if until := time.Now().Add(wait); until.After(t.resumeAt) {
		t.resumeAt = until
	}
	t.mu.Unlock()
	if res.StatusCode == http.StatusOK {
		res.StatusCode = http.StatusForbidden
	}
	if kind == "Primary" {
		res.Header.Set("X-RateLimit-Remaining", "0")
		res.Header.Set("X-RateLimit-Reset", strconv.FormatInt(time.Now().Add(wait).Unix(), 10))
	} else {
		res.Header.Set("Retry-After", strconv.Itoa(int(wait.Seconds())))
	}
}

// A rate limit applies to the whole token, including SDK and transport retries.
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

// send holds its slot while the SDK waits.
func (c *client) send(info *abs.RequestInformation, accept string, retries int) (*response, error) {
	c.slots <- struct{}{}
	defer func() { <-c.slots }()

	info.Headers.Remove("Accept")
	info.Headers.Add("Accept", accept)
	var res *response
	native := abs.NewRequestHandlerOption()
	native.SetResponseHandler(func(raw any, _ abs.ErrorMappings) (any, error) {
		reply := raw.(*http.Response)
		defer reply.Body.Close()
		body, err := io.ReadAll(reply.Body)
		res = &response{reply.StatusCode, reply.Header, body}
		return nil, err
	})
	info.AddRequestOptions([]abs.RequestOption{native})

	ctx := context.WithValue(context.Background(), stateKey{}, &requestState{body: info.Content, maxRetries: retries})
	if err := c.api.RequestAdapter.SendNoContent(ctx, info, nil); err != nil {
		return nil, err
	}
	if res.status >= 300 {
		return nil, &apiError{res.status, errorMessage(res)}
	}
	return res, nil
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

// endpoint is any of the SDK's request builders that supports GET.
type endpoint[Q any] interface {
	ToGetRequestInformation(context.Context, *abs.RequestConfiguration[Q]) (*abs.RequestInformation, error)
}

type noQuery = abs.DefaultQueryParameters

func newRequest[Q any](e endpoint[Q], query Q) (*abs.RequestInformation, error) {
	return e.ToGetRequestInformation(context.Background(), &abs.RequestConfiguration[Q]{QueryParameters: &query})
}

func rawRequest(method abs.HttpMethod, target string) (*abs.RequestInformation, error) {
	uri, err := url.Parse(target)
	if err != nil {
		return nil, err
	}
	info := abs.NewRequestInformation()
	info.Method = method
	info.SetUri(*uri)
	return info, nil
}

// getJSON decodes into this package's types because the SDK's models fail on
// any commit whose author has a GitHub account.
func (c *client) getJSON(info *abs.RequestInformation, out any) (next string, err error) {
	res, err := c.send(info, acceptJSON, maxRetries)
	if err != nil {
		return "", err
	}
	if err := json.Unmarshal(res.body, out); err != nil {
		uri, _ := info.GetUri()
		return "", fmt.Errorf("unexpected response from %s: %w", uri, err)
	}
	if link := nextLink.FindStringSubmatch(res.header.Get("Link")); link != nil {
		next = link[1]
	}
	return next, nil
}

func get[Q any](c *client, e endpoint[Q], query Q, out any) error {
	info, err := newRequest(e, query)
	if err != nil {
		return err
	}
	_, err = c.getJSON(info, out)
	return err
}

func getDiff[Q any](c *client, e endpoint[Q]) ([]byte, error) {
	info, err := newRequest(e, *new(Q))
	if err != nil {
		return nil, err
	}
	res, err := c.send(info, acceptDiff, maxRetries)
	if err != nil {
		return nil, err
	}
	return res.body, nil
}

// paginate follows Link headers until they run out or visit returns false.
func paginate[T, Q any](c *client, e endpoint[Q], query Q, visit func([]T) bool) error {
	info, err := newRequest(e, query)
	for err == nil {
		var page []T
		var next string
		if next, err = c.getJSON(info, &page); err != nil {
			return err
		}
		if !visit(page) || next == "" {
			return nil
		}
		info, err = rawRequest(abs.GET, next)
	}
	return err
}

func listAll[T, Q any](c *client, e endpoint[Q], query Q) ([]T, error) {
	var all []T
	err := paginate(c, e, query, func(page []T) bool {
		all = append(all, page...)
		return true
	})
	if err != nil {
		return nil, err
	}
	return all, nil
}

// graphql posts through the SDK's adapter, as the SDK only generates REST endpoints.
func (c *client) graphql(query string, variables map[string]any, out any) error {
	payload, err := json.Marshal(map[string]any{"query": query, "variables": variables})
	if err != nil {
		return err
	}
	// GHES serves REST from /api/v3 but GraphQL from /api/graphql.
	info, err := rawRequest(abs.POST, strings.TrimSuffix(c.baseURL, "/v3")+"/graphql")
	if err != nil {
		return err
	}
	info.SetStreamContentAndContentType(payload, "application/json")
	res, err := c.send(info, acceptJSON, maxRetries)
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
	info, err := newRequest(c.api.Meta(), noQuery{})
	if err != nil {
		return nil, err
	}
	res, err := c.send(info, acceptJSON, 0)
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
