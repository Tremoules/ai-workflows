package runrecord

import (
	"context"
	"os"
	"os/exec"
	"runtime"
	"runtime/debug"
	"strings"
	"time"
)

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
	e := Environment{
		OS:           runtime.GOOS,
		Architecture: runtime.GOARCH,
		LogicalCPUs:  runtime.NumCPU(),
		GoMaxProcs:   runtime.GOMAXPROCS(0),
		Unavailable:  []string{"physical core count not collected", "backend GPU identity not collected; backend may be remote"},
	}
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
