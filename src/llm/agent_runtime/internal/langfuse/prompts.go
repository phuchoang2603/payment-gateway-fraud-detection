// Package langfuse runs each model call from the agent's Langfuse prompt.
//
// Langfuse is the source of the system prompt and its A/B test. The production
// version of the agent's prompt may name a test in its config:
// {"abTest": {"label": "variant-b", "share": 0.5}}. Each conversation falls on
// one side by a hash of its session id, so it keeps its variant for every
// model call, and the call is linked to the chosen version in Langfuse.
//
// A prompt version's config may also carry model settings,
// {"model": {"temperature": 0.2, "topP": 0.9, "maxTokens": 256}}, so a variant
// can differ by sampling as well as by text.
package langfuse

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const Production = "production"

type ABTest struct {
	Label string   `json:"label"`
	Share *float64 `json:"share"`
}

type ModelSettings struct {
	Temperature *float64 `json:"temperature"`
	TopP        *float64 `json:"topP"`
	MaxTokens   *int64   `json:"maxTokens"`
}

type Config struct {
	ABTest *ABTest        `json:"abTest"`
	Model  *ModelSettings `json:"model"`
}

type Prompt struct {
	Name    string `json:"name"`
	Version int    `json:"version"`
	Prompt  string `json:"prompt"`
	Config  Config `json:"config"`
}

// VariantLabel picks the label of the prompt version a conversation uses.
func VariantLabel(production Prompt, sessionID string) string {
	test := production.Config.ABTest
	if test == nil || test.Label == "" {
		return Production
	}
	share := 0.5
	if test.Share != nil {
		share = *test.Share
	}
	sum := sha256.Sum256([]byte(production.Name + ":" + sessionID))
	bucket := float64(binary.BigEndian.Uint32(sum[:4])) / float64(^uint32(0))
	if bucket < share {
		return test.Label
	}
	return Production
}

type cached struct {
	prompt Prompt
	due    time.Time
}

// Client reads text prompts from the Langfuse public API. Credentials are not
// held here: the sandbox egress gateway replaces the Authorization header.
type Client struct {
	BaseURL string
	HTTP    *http.Client
	TTL     time.Duration
	Now     func() time.Time

	mu    sync.Mutex
	cache map[string]cached
}

func NewClient(baseURL string) *Client {
	return &Client{
		BaseURL: strings.TrimRight(baseURL, "/"),
		HTTP:    &http.Client{Timeout: 10 * time.Second},
		TTL:     time.Minute,
		Now:     time.Now,
		cache:   map[string]cached{},
	}
}

// Prompt returns the labelled version. A cached version is served at once, and
// once it is a TTL old it is refreshed in the background; a version that is not
// cached yet is fetched before the call returns.
func (c *Client) Prompt(ctx context.Context, name, label string) (Prompt, error) {
	key := name + "@" + label
	c.mu.Lock()
	entry, ok := c.cache[key]
	if ok {
		now := c.Now()
		if now.Before(entry.due) {
			c.mu.Unlock()
			return entry.prompt, nil
		}
		// NOTE: starting a refresh moves the due time a TTL ahead, so one refresh per key runs at a time and a failed one is retried a TTL later.
		c.cache[key] = cached{prompt: entry.prompt, due: now.Add(c.TTL)}
		c.mu.Unlock()
		go c.refresh(key, name, label)
		return entry.prompt, nil
	}
	c.mu.Unlock()
	prompt, err := c.fetch(ctx, name, label)
	if err != nil {
		return Prompt{}, err
	}
	c.mu.Lock()
	c.cache[key] = cached{prompt: prompt, due: c.Now().Add(c.TTL)}
	c.mu.Unlock()
	return prompt, nil
}

// refresh does not use the call's context, which ends when the model call does.
// A failed refresh keeps the cached version.
func (c *Client) refresh(key, name, label string) {
	prompt, err := c.fetch(context.Background(), name, label)
	if err != nil {
		return
	}
	c.mu.Lock()
	c.cache[key] = cached{prompt: prompt, due: c.Now().Add(c.TTL)}
	c.mu.Unlock()
}

func (c *Client) fetch(ctx context.Context, name, label string) (Prompt, error) {
	endpoint := fmt.Sprintf("%s/api/public/v2/prompts/%s?label=%s", c.BaseURL, url.PathEscape(name), url.QueryEscape(label))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return Prompt{}, err
	}
	req.Header.Set("Authorization", "Basic placeholder")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return Prompt{}, fmt.Errorf("fetch prompt %s@%s: %w", name, label, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return Prompt{}, fmt.Errorf("fetch prompt %s@%s: %s", name, label, resp.Status)
	}
	var prompt Prompt
	if err := json.NewDecoder(resp.Body).Decode(&prompt); err != nil {
		return Prompt{}, fmt.Errorf("decode prompt %s@%s: %w", name, label, err)
	}
	return prompt, nil
}
