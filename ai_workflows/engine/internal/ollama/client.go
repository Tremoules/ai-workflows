// Package ollama provides a small, cancellable client for local model inference.
// Workflow and scheduling decisions belong to the caller, not this package.
package ollama

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Client reuses its HTTP transport across sequential requests. Settings are
// explicit so a later experiment can record the inference configuration.
type Client struct {
	endpoint    string
	model       string
	contextSize int
	maxTokens   int
	think       *bool
	http        *http.Client
}

// WithThink sets the reasoning-mode field sent with every request. Nil, the
// default, omits the field so the model's own default applies.
func (c *Client) WithThink(think *bool) *Client {
	c.think = think
	return c
}

// New validates configuration before any model calls. timeout applies to each
// HTTP request; cancellation of the workflow also cancels an in-flight request.
func New(baseURL, model string, contextSize, maxTokens int, timeout time.Duration) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil || u.Host == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("Ollama URL must be an absolute HTTP(S) URL without query or fragment")
	}
	if strings.TrimSpace(model) == "" || contextSize <= 0 || maxTokens <= 0 || timeout <= 0 {
		return nil, fmt.Errorf("model must be nonempty and context, output tokens, and timeout must be positive")
	}
	if maxTokens >= contextSize || contextSize-maxTokens <= TemplateReserve {
		return nil, fmt.Errorf("context must leave room for output and %d template reserve tokens", TemplateReserve)
	}
	return &Client{endpoint: strings.TrimRight(baseURL, "/") + "/api/generate", model: model,
		contextSize: contextSize, maxTokens: maxTokens, http: &http.Client{Timeout: timeout}}, nil
}
