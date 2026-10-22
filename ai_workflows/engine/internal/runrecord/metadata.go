package runrecord

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"time"

	"ai_workflows/internal/analysis"
	"ai_workflows/internal/lexical"
)

type InputFile struct {
	ID               string  `json:"document_id"`
	Filename         *string `json:"filename"`
	OriginalBytes    *int    `json:"original_bytes"`
	OriginalSHA256   *string `json:"original_sha256"`
	NormalizedSHA256 string  `json:"normalized_sha256"`
}

// Inputs hashes exact raw inventory separately from canonical normalized inputs.
// Topic ordering is preserved because it controls presentation. Source ordering is
// sorted by document ID, matching the workflow rather than caller slice order.
type Inputs struct {
	CorpusSHA256           *string          `json:"corpus_sha256"`
	NormalizedCorpusSHA256 string           `json:"normalized_corpus_sha256"`
	TopicsSHA256           *string          `json:"topics_file_sha256"`
	Topics                 []analysis.Topic `json:"topics"`
	Files                  []InputFile      `json:"files"`
	Documents              int              `json:"documents"`
	TopicCount             int              `json:"topic_count"`
	SourceBytes            *int             `json:"original_source_bytes"`
	Normalization          string           `json:"normalization"`
	Provenance             string           `json:"provenance"`
}

func hash(data []byte) string   { return fmt.Sprintf("%x", sha256.Sum256(data)) }
func hashJSON(value any) string { data, _ := json.Marshal(value); return hash(data) }

// Fingerprint does not tokenize or chunk documents. Raw identity comes from the
// same reads as Load; programmatic datasets explicitly lack raw file provenance.
func Fingerprint(dataset analysis.Dataset) Inputs {
	inputs := Inputs{Documents: len(dataset.Documents), TopicCount: len(dataset.Topics), Topics: append([]analysis.Topic{}, dataset.Topics...), Files: []InputFile{}, Normalization: lexical.NormalizationVersion, Provenance: "programmatic dataset; original files unavailable"}
	sources := map[string]analysis.SourceFile{}
	for _, source := range dataset.Sources {
		sources[source.DocumentID] = source
	}
	documents := append([]analysis.Document{}, dataset.Documents...)
	sort.Slice(documents, func(i, j int) bool { return documents[i].ID < documents[j].ID })
	var total int
	complete := len(sources) == len(documents) && dataset.TopicsSHA256 != ""
	normalized := []struct {
		ID     string
		SHA256 string
	}{}
	for _, document := range documents {
		file := InputFile{ID: document.ID, NormalizedSHA256: hash([]byte(lexical.NormalizeText(document.Text)))}
		if source, ok := sources[document.ID]; ok {
			file.Filename = &source.Filename
			file.OriginalBytes = &source.Bytes
			file.OriginalSHA256 = &source.SHA256
			total += source.Bytes
		} else {
			complete = false
		}
		inputs.Files = append(inputs.Files, file)
		normalized = append(normalized, struct {
			ID     string
			SHA256 string
		}{document.ID, file.NormalizedSHA256})
	}
	inputs.NormalizedCorpusSHA256 = hashJSON(struct {
		Topics        []analysis.Topic
		Documents     any
		Normalization string
	}{inputs.Topics, normalized, inputs.Normalization})
	if complete {
		inputs.Provenance = "analysis.Load: exact original file reads"
		inputs.SourceBytes = &total
		topicsHash := dataset.TopicsSHA256
		inputs.TopicsSHA256 = &topicsHash
		corpus := hashJSON(struct {
			Files            []InputFile
			Topics           []analysis.Topic
			TopicsFileSHA256 string
		}{inputs.Files, inputs.Topics, topicsHash})
		inputs.CorpusSHA256 = &corpus
	}
	return inputs
}

type Software struct {
	GoVersion        string           `json:"go_version"`
	Build            *debug.BuildInfo `json:"build_info"`
	BinarySHA256     *string          `json:"binary_sha256"`
	BuildRevision    *string          `json:"build_revision"`
	BuildDirty       *bool            `json:"build_dirty"`
	CheckoutRevision *string          `json:"checkout_revision"`
	CheckoutDirty    *bool            `json:"checkout_dirty"`
	Unavailable      []string         `json:"unavailable"`
}

type Environment struct {
	OS            string   `json:"client_os"`
	Architecture  string   `json:"client_architecture"`
	LogicalCPUs   int      `json:"logical_cpus"`
	GoMaxProcs    int      `json:"gomaxprocs"`
	CPUIdentity   *string  `json:"cpu_identity"`
	PhysicalCores *int     `json:"physical_cores"`
	GPUIdentity   *string  `json:"backend_gpu_identity"`
	Unavailable   []string `json:"unavailable"`
}

// LocalMetadata is best effort outside primary timing. Build revision and current
// checkout state are distinct, since a binary can outlive the checkout that built it.
func LocalMetadata(ctx context.Context) (Software, Environment) {
	s := Software{GoVersion: runtime.Version(), Unavailable: []string{}}
	if build, ok := debug.ReadBuildInfo(); ok {
		s.Build = build
		for _, setting := range build.Settings {
			if setting.Key == "vcs.revision" {
				value := setting.Value
				s.BuildRevision = &value
			}
			if setting.Key == "vcs.modified" {
				value := setting.Value == "true"
				s.BuildDirty = &value
			}
		}
	}
	if path, err := os.Executable(); err == nil {
		if data, err := os.ReadFile(path); err == nil {
			value := hash(data)
			s.BinarySHA256 = &value
		}
	}
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if data, err := exec.CommandContext(probeCtx, "git", "rev-parse", "HEAD").Output(); err == nil {
		value := strings.TrimSpace(string(data))
		s.CheckoutRevision = &value
	} else {
		s.Unavailable = append(s.Unavailable, "checkout revision unavailable (Git probe)")
	}
	if data, err := exec.CommandContext(probeCtx, "git", "status", "--porcelain").Output(); err == nil {
		value := len(strings.TrimSpace(string(data))) != 0
		s.CheckoutDirty = &value
	} else {
		s.Unavailable = append(s.Unavailable, "checkout dirty state unavailable (Git probe)")
	}
	if s.BuildRevision == nil {
		s.Unavailable = append(s.Unavailable, "VCS build stamp unavailable")
	}
	if s.BinarySHA256 == nil {
		s.Unavailable = append(s.Unavailable, "binary hash unavailable")
	}
	e := Environment{OS: runtime.GOOS, Architecture: runtime.GOARCH, LogicalCPUs: runtime.NumCPU(), GoMaxProcs: runtime.GOMAXPROCS(0), Unavailable: []string{"physical core count not collected", "backend GPU identity not collected; backend may be remote"}}
	identity := strings.TrimSpace(os.Getenv("PROCESSOR_IDENTIFIER"))
	if identity == "" && runtime.GOOS == "linux" {
		if data, err := os.ReadFile("/proc/cpuinfo"); err == nil {
			for _, line := range strings.Split(string(data), "\n") {
				if key, value, ok := strings.Cut(line, ":"); ok && strings.TrimSpace(key) == "model name" {
					identity = strings.TrimSpace(value)
					break
				}
			}
		}
	}
	if identity != "" {
		e.CPUIdentity = &identity
	} else {
		e.Unavailable = append(e.Unavailable, "client CPU identity unavailable on this host")
	}
	return s, e
}
