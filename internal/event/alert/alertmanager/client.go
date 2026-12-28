package alertmanager

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"cargowatch/internal/event/alert"
	"cargowatch/internal/secret"
)

type Config struct {
	URL         url.URL
	BearerToken secret.Secret
	Username    secret.Secret
	Password    secret.Secret
	Timeout     time.Duration
	ActiveFor   time.Duration
}

type Client struct {
	endpoint string
	settings Config
	http     http.Client
}

var errRequestTooLarge = fmt.Errorf("unexpected HTTP %d from Alertmanager", http.StatusRequestEntityTooLarge)

type postableAlert struct {
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
	StartsAt    time.Time         `json:"startsAt"`
	EndsAt      time.Time         `json:"endsAt"`
}

func NewClient(settings Config) *Client {
	return &Client{
		endpoint: settings.URL.JoinPath("api", "v2", "alerts").String(),
		settings: settings,
		http: http.Client{
			Timeout: settings.Timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

func (c *Client) Send(ctx context.Context, alerts []alert.Notification) error {
	start := time.Now().UTC()
	end := start.Add(c.settings.ActiveFor)
	payload := make([]postableAlert, 0, len(alerts))
	for _, notification := range alerts {
		annotations := map[string]string{
			"summary":    "CargoWatch detection: " + notification.RuleID,
			"event_time": time.UnixMicro(notification.OccurredUS).UTC().Format(time.RFC3339Nano),
		}
		if notification.Namespace != "" {
			annotations["namespace"] = notification.Namespace
		}
		payload = append(payload, postableAlert{
			Labels: map[string]string{
				"alertname":  notification.RuleID,
				"alert_id":   notification.ID,
				"cluster_id": notification.ClusterID,
				"channel":    notification.Channel,
				"source":     notification.Source,
				"service":    "cargowatch",
			},
			Annotations: annotations,
			StartsAt:    start,
			EndsAt:      end,
		})
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode Alertmanager request: %w", secret.RedactError(err))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("prepare Alertmanager request: %w", secret.RedactError(err))
	}
	req.Header.Set("Content-Type", "application/json")
	if !c.settings.BearerToken.IsEmpty() {
		req.Header.Set("Authorization", "Bearer "+c.settings.BearerToken.Reveal())
	} else if !c.settings.Username.IsEmpty() {
		req.SetBasicAuth(c.settings.Username.Reveal(), c.settings.Password.Reveal())
	}

	response, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("post alerts to Alertmanager: %w", secret.RedactError(err))
	}
	defer func() { _ = response.Body.Close() }()
	// Bound reads from proxies and error handlers. Their responses may contain secrets.
	const responseLimit = 4_096 // bytes
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, responseLimit))
	if response.StatusCode == http.StatusRequestEntityTooLarge {
		return errRequestTooLarge
	}
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("unexpected HTTP %d from Alertmanager", response.StatusCode)
	}
	return nil
}
