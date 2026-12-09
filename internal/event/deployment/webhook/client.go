package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/google/uuid"

	"cargowatch/internal/event"
	"cargowatch/internal/event/deployment"
	"cargowatch/internal/httpx"
	"cargowatch/internal/secret"
)

type Client struct {
	endpoint secret.Secret
	http     *http.Client
}

func New(baseURL secret.Secret, clusterID string) (*Client, error) {
	id, err := uuid.Parse(clusterID)
	if err != nil || id == uuid.Nil {
		return nil, errors.New("a registered Deployment watcher cluster UUID is required")
	}
	base, err := url.Parse(baseURL.Reveal())
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Hostname() == "" ||
		base.User != nil || base.RawQuery != "" || base.ForceQuery || base.Fragment != "" {
		return nil, errors.New("CARGOWATCH_DEPLOYMENT_URL must be a CargoWatch HTTP or HTTPS base URL")
	}

	endpoint := base.JoinPath("v1", "ingest", id.String(), "deployment-changes")
	client := &http.Client{
		Timeout: 15 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return &Client{endpoint: secret.New(endpoint.String()), http: client}, nil
}

func (c *Client) Publish(ctx context.Context, change deployment.Transition) error {
	body, err := json.Marshal(change)
	if err != nil || len(body) > httpx.MaxWebhookBytes {
		return event.ErrInvalidPayload
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint.Reveal(), bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build Deployment change request: %w", secret.RedactError(err))
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("send Deployment change request: %w", secret.RedactError(err))
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusNoContent:
		return nil
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge:
		return fmt.Errorf("deployment change webhook returned HTTP %d: %w", resp.StatusCode, event.ErrInvalidPayload)
	default:
		return fmt.Errorf("deployment change webhook returned HTTP %d", resp.StatusCode)
	}
}
