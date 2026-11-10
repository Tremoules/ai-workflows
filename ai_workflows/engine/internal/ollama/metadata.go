package ollama

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// Metadata is a best-effort pre-workflow snapshot from read-only Ollama APIs.
// Missing observations stay null. SizeVRAM does not identify GPU hardware or
// establish GPU utilization/offload percentage or inference parallelism.
type Metadata struct {
	Endpoint          string            `json:"endpoint"`
	ObservedAt        time.Time         `json:"observed_at"`
	Version           *string           `json:"version"`
	ModelTag          string            `json:"requested_model"`
	Digest            *string           `json:"model_digest"`
	Quantization      *string           `json:"quantization"`
	Resident          *bool             `json:"resident_before_workflow"`
	SizeVRAM          *int64            `json:"resident_size_vram_bytes"`
	ContextLength     *int              `json:"resident_context_length"`
	ServerParallelism *int              `json:"observed_server_parallelism"`
	ServerSettings    map[string]string `json:"server_settings"`
	Provenance        string            `json:"provenance"`
	Unavailable       []string          `json:"unavailable"`
}

type modelMetadata struct {
	Name          string `json:"name"`
	Model         string `json:"model"`
	Digest        string `json:"digest"`
	SizeVRAM      *int64 `json:"size_vram"`
	ContextLength *int   `json:"context_length"`
	Details       struct {
		Quantization string `json:"quantization_level"`
	} `json:"details"`
}

func canonicalTag(tag string) string {
	last := tag[strings.LastIndex(tag, "/")+1:]
	if !strings.Contains(last, ":") {
		return tag + ":latest"
	}
	return tag
}

// Metadata never loads/unloads models and never alters server configuration.
// The total probe budget is three seconds; each request has a one-second timeout.
func (c *Client) Metadata(ctx context.Context) Metadata {
	base := strings.TrimSuffix(c.endpoint, "/api/generate")
	m := Metadata{
		Endpoint:    base,
		ModelTag:    c.model,
		ObservedAt:  time.Now().UTC(),
		Provenance:  "pre-workflow GET /api/version, /api/tags, /api/ps; residency uncontrolled",
		Unavailable: []string{"server parallelism/settings are not exposed by these probes", "backend hardware identity not collected"},
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	client := &http.Client{Timeout: time.Second}
	read := func(path string, target any) error {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
		if err != nil {
			return err
		}
		response, err := client.Do(request)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			return fmt.Errorf("HTTP %d", response.StatusCode)
		}
		return json.NewDecoder(response.Body).Decode(target)
	}
	var version struct {
		Version string `json:"version"`
	}
	if err := read("/api/version", &version); err == nil && version.Version != "" {
		m.Version = &version.Version
	} else {
		m.Unavailable = append(m.Unavailable, "Ollama version unavailable")
	}
	var tags struct {
		Models []modelMetadata `json:"models"`
	}
	if err := read("/api/tags", &tags); err != nil {
		m.Unavailable = append(m.Unavailable, "model inventory unavailable")
	} else {
		for _, model := range tags.Models {
			if canonicalTag(model.Name) == canonicalTag(c.model) || canonicalTag(model.Model) == canonicalTag(c.model) {
				if model.Digest != "" {
					value := model.Digest
					m.Digest = &value
				}
				if model.Details.Quantization != "" {
					value := model.Details.Quantization
					m.Quantization = &value
				}
				break
			}
		}
	}
	var running struct {
		Models *[]modelMetadata `json:"models"`
	}
	if err := read("/api/ps", &running); err != nil || running.Models == nil {
		m.Unavailable = append(m.Unavailable, "residency observation unavailable")
	} else {
		resident := false
		m.Resident = &resident
		for _, model := range *running.Models {
			if canonicalTag(model.Name) == canonicalTag(c.model) || canonicalTag(model.Model) == canonicalTag(c.model) {
				resident = true
				m.SizeVRAM = model.SizeVRAM
				m.ContextLength = model.ContextLength
				if m.Digest == nil && model.Digest != "" {
					value := model.Digest
					m.Digest = &value
				}
				if m.Quantization == nil && model.Details.Quantization != "" {
					value := model.Details.Quantization
					m.Quantization = &value
				}
				break
			}
		}
	}
	if m.Digest == nil {
		m.Unavailable = append(m.Unavailable, "requested model digest unavailable")
	}
	if m.Quantization == nil {
		m.Unavailable = append(m.Unavailable, "requested model quantization unavailable")
	}
	return m
}
