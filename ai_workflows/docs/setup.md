# Setup and run

This guide covers Windows, Debian, Arch Linux, and macOS. Choose your platform's
installation section, then follow the shared model and execution steps. Commands
installing software are instructions for the target machine, not operations that
the executor performs.

## Requirements and scope

- Git to clone the repository, or an existing copy of its files.
- Go **1.27.2 or newer**, matching the minimum version in `../engine/go.mod`.
- Ollama with support for `qwen3:4b-instruct` and structured JSON output.
- Enough memory for the model and the configured context. The model download is
  approximately 2.5 GB; installed tools and inference require additional space.

The engine uses only the Go standard library. Do not run `go mod init` in a clone:
the module is already defined. Docker, Python, Node.js, and a C compiler are not
required to build this application. Ollama's backend and GPU drivers are separate
from the Go application.

The initial development machine used Go 1.27.2 and Ollama 0.40.6. Windows execution
has been tested. Linux and macOS instructions follow upstream installation
documentation; native execution on those platforms has not yet been verified.

## Windows

1. Install [Git for Windows](https://git-scm.com/downloads/win) if you need to clone.
2. Download the Windows Go MSI for your machine from [Go downloads](https://go.dev/dl/).
   Use Windows amd64 for an Intel/AMD 64-bit PC. Run the installer.
3. Install [Ollama for Windows](https://ollama.com/download/windows) and launch it.
   Ollama runs in the background and supplies the local API.
4. Reopen PowerShell so installer PATH changes are available, then check:

```powershell
git --version
go version
ollama --version
Invoke-RestMethod -Uri http://localhost:11434/api/version
```

The original project location is:

```powershell
cd C:\Faculdade\1o-semestre\ppc\project
```

On another machine, enter the root directory of your own checkout instead.
Use a supported Windows release and current GPU drivers as described in the
[Ollama Windows requirements](https://docs.ollama.com/windows).

## Debian

Install the basic download and repository tools:

```sh
sudo apt update
sudo apt install git curl ca-certificates tar gzip zstd
```

### Go

Debian's packaged Go version depends on the Debian release. Use the official Go
archive if the available package is older than 1.27.2. The following installs a
fresh, versioned copy under your home directory without replacing a system Go:

```sh
GO_VERSION=1.27.2
case "$(uname -m)" in
  x86_64) GO_ARCH=amd64 ;;
  aarch64|arm64) GO_ARCH=arm64 ;;
  *) echo "Choose the appropriate archive from https://go.dev/dl/"; exit 1 ;;
esac
GO_ARCHIVE="go${GO_VERSION}.linux-${GO_ARCH}.tar.gz"
curl -fLO "https://go.dev/dl/${GO_ARCHIVE}"
```

Before extracting, compare `sha256sum "$GO_ARCHIVE"` with the SHA-256 shown for
that exact archive on [Go downloads](https://go.dev/dl/). Then install:

```sh
GO_INSTALL_DIR="$HOME/.local/lib/go-${GO_VERSION}"
if test -e "$GO_INSTALL_DIR"; then
  echo "Go destination already exists; reuse it or choose a fresh destination."
else
  mkdir -p "$GO_INSTALL_DIR"
  tar -xzf "$GO_ARCHIVE" -C "$GO_INSTALL_DIR" --strip-components=1
fi
export PATH="$GO_INSTALL_DIR/bin:$PATH"
go version
```

Persist the matching PATH in `~/.profile`, for example:

```sh
export PATH="$HOME/.local/lib/go-1.27.2/bin:$PATH"
```

Add that line once to the profile file using your editor. Start a new login shell
to check persistence. A shell with a custom startup configuration may require
the same PATH entry in its own startup file. Do not extract over an existing Go
installation; see the [official Go installation guide](https://go.dev/doc/install).

### Ollama

Install using the upstream Linux installer:

```sh
curl -fsSL https://ollama.com/install.sh | sh
sudo systemctl enable --now ollama
systemctl status ollama --no-pager
ollama --version
curl -fsS http://localhost:11434/api/version
```

These service commands assume a normal systemd-based Debian installation. Without
systemd, start `ollama serve` in a separate terminal and leave it running. Do not
start a second server if the service is already listening on port 11434.

For NVIDIA acceleration, install the appropriate driver for your Debian release
and verify it with `nvidia-smi`. Use the [Ollama hardware support guide](https://docs.ollama.com/gpu)
for supported devices and driver requirements; the Go executor does not install
or select GPU drivers.

## Arch Linux

Use a full system update when installing the repository packages:

```sh
sudo pacman -Syu --needed git go curl ollama
go version
```

Confirm the installed Go is at least 1.27.2. For NVIDIA inference, Arch also
provides the CUDA backend package:

```sh
sudo pacman -Syu --needed ollama-cuda
nvidia-smi
```

The appropriate NVIDIA driver must already be installed for your GPU and kernel.
For other GPU vendors, choose the matching backend using the Arch package
documentation and [Ollama hardware support](https://docs.ollama.com/gpu).

Start Ollama and check the API:

```sh
sudo systemctl enable --now ollama
systemctl status ollama --no-pager
ollama --version
curl -fsS http://localhost:11434/api/version
```

Use Arch's packages for this path rather than also running the upstream installer.
Package references: [Go](https://archlinux.org/packages/extra/x86_64/go/),
[Ollama](https://archlinux.org/packages/extra/x86_64/ollama/), and
[Ollama CUDA](https://archlinux.org/packages/extra/x86_64/ollama-cuda/).

## macOS

On this checkout's Apple Silicon Mac, Go 1.27.3 and Ollama are installed
through Homebrew. The repository's `mise.toml` selects Go 1.27.3 so the
older global mise Go setting does not override it. With mise activated in
your shell, entering this repository selects that version; `mise exec -- go`
also selects it explicitly. Ollama runs as a Homebrew service and starts at login.
Check or restart it with `brew services info ollama` or
`brew services start ollama`.

1. Install Git if needed, for example through Apple's Command Line Tools with
   `xcode-select --install`. This is for Git availability, not a C build requirement.
2. Install the Go `.pkg` from [Go downloads](https://go.dev/dl/). Choose darwin-arm64
   for Apple Silicon or darwin-amd64 for an Intel Mac.
3. Install [Ollama for macOS](https://ollama.com/download/mac), move the application
   into Applications, and launch it. Allow its CLI setup when prompted.
4. Open a new Terminal window and verify:

```sh
git --version
go version
ollama --version
curl -fsS http://localhost:11434/api/version
```

The current [Ollama macOS requirements](https://docs.ollama.com/macos) specify
macOS Sonoma 14 or newer. Apple Silicon supports GPU inference; Intel Macs use
CPU inference. An NVIDIA GPU or CUDA installation is not required on macOS.

## Download the model and run (all platforms)

With Ollama running, download the local model once:

```sh
ollama pull qwen3:4b-instruct
ollama list
```

From the repository root, enter the existing Go module and run it. The commands
below work in PowerShell, Bash, and Zsh:

```sh
cd ai_workflows/engine
go run ./cmd/ai-workflows -executor sequential -topology T1
```

If already in `ai_workflows/`, enter `engine/`; if already in
`ai_workflows/engine/`, run the Go command directly. No hosted
repository URL is assumed in this guide; if cloning from a remote later, use the
actual URL and enter the resulting checkout first.

For the supplied dataset, mixed T1 runs 36 tasks: per-document preparation,
classification and summaries, CPU corpus/vector/comparison tasks, membership,
topic summaries/terms, and the complete report. There are 15 model calls when all
three topics are populated, and all 15 document pairs are compared on the CPU.
A successful run prints the directory containing schema-1 `run.json`, `report.md`,
and schema-v2 `results.json`. The manifest records all resolved configuration,
environment/backend observations, and task/request wall timings. Failed/canceled
workflows retain their record without complete domain outputs. These are development
runs with uncontrolled model residency, not benchmark repetitions; see the
[run-record guide](run-records.md). All tasks execute sequentially.
For T2, run `go run ./cmd/ai-workflows -executor sequential -topology T2`; default example settings
produce 48 tasks, 27 model calls, and the same 15 CPU comparisons. See the
[T2 guide](engine/sequential-t2.md) for chunk/group/classification settings.

After a model request, `ollama ps` shows model placement while it remains loaded:

```sh
ollama ps
```

`100% GPU` indicates full GPU placement. CPU-only or mixed placement can still run
this functional baseline, but has different performance. No extra warm-up request
is required. The program uses an 8192-token context by default, larger than the
original standalone 4096-token installation test.

## Build and test

From `ai_workflows/engine/`, checks are the same on every platform and do not need Ollama:

```sh
go test ./...
go vet ./...
```

To build and run a binary on Windows:

```powershell
go build -o ../output/bin/ai-workflows.exe ./cmd/ai-workflows
..\output\bin\ai-workflows.exe
```

On Debian, Arch Linux, or macOS:

```sh
go build -o ../output/bin/ai-workflows ./cmd/ai-workflows
../output/bin/ai-workflows
```

Build on the target platform for native execution. The generated binaries and
default `../output/runs/` directory are ignored by Git. Input paths are relative to the
working directory, not the executable; run from the module root or pass explicit
`-dataset` and `-output` paths.

## Configuration and troubleshooting

List flags or choose explicit inputs:

```sh
go run ./cmd/ai-workflows -help
go run ./cmd/ai-workflows -dataset ../data/examples/document-analysis -output ../output/runs
go run ./cmd/ai-workflows -model qwen3:4b-instruct -context 8192 -max-tokens 1024 -timeout 5m
```

- **Command not found:** reopen the terminal, check PATH, and verify `go version`
  and `ollama --version`. On Debian, ensure the Go PATH entry was persisted.
- **Go version too old:** install the version required by `go.mod` or newer. An
  older Go may attempt an automatic toolchain download; explicit installation is
  more predictable, especially offline.
- **Connection refused:** start the Ollama app or service, check `/api/version`,
  and confirm `-ollama-url` matches the server.
- **Port already in use:** Ollama may already be running; use that server instead
  of starting another `ollama serve`.
- **Model not found:** run `ollama pull qwen3:4b-instruct` against the same server
  used by the executor. For a remote server, download its model on that server.
- **Cannot find topics or documents:** run from `ai_workflows/engine/` or set `-dataset`
  to the full dataset path. Paths containing spaces need quotes.
- **Output token limit reached:** increase `-max-tokens`, retaining enough context
  for the input. This error deliberately stops the run rather than saving an
  incomplete summary.
- **Out of memory:** close competing GPU applications or use a smaller model with
  `-model`. Changing context size affects available input capacity; do not shrink
  it blindly when classifying all documents together. Large datasets need future
  chunking or a larger supported context.
- **Linux service errors:** inspect `journalctl -u ollama -n 100 --no-pager` and
  compare your backend and driver configuration with upstream hardware support.
- **Tests blocked by local networking restrictions:** HTTP client tests use
  loopback test servers. Permit local loopback traffic in the development
  environment; no external model connection is needed for tests.

The [executor README](../README.md) documents all lexical flags and input limits.
If a prompt exceeds the conservative byte budget, reduce inputs or increase a
supported `-context`; T1 never silently truncates or drops source material.
The complete report now includes CPU terms and overlap findings as well as AI
summaries. The [executor README](../README.md) documents behavior and limits. The
[design note](design.md) explains why Go workers and Ollama parallelism are
separate controls. Installation references: [Go](https://go.dev/doc/install),
[Ollama Linux](https://docs.ollama.com/linux),
[Ollama Windows](https://docs.ollama.com/windows), and
[Ollama macOS](https://docs.ollama.com/macos).

## Persistent pool

From the engine directory: `go run ./cmd/ai-workflows -executor masterWorker -topology T2 -workers 4 -inference-limit 2`. Substitute T1 for direct aggregation. See the [pool guide](engine/persistent-pool.md).

For critical-path selection, add -policy criticalPath and -cost-profile ../data/costs/development.json. The supplied costs are unmeasured development estimates; see the [policy guide](engine/critical-path.md).

## Fixed fork-join

From the engine directory:

```sh
go run ./cmd/ai-workflows -executor forkJoin -topology T1 -workers 4 -inference-limit 2
go run ./cmd/ai-workflows -executor forkJoin -topology T2 -workers 4 -inference-limit 2
```

FIFO is the default; criticalPath is supported with `-policy criticalPath` and
`-cost-profile ../data/costs/development.json`. The supplied costs are unmeasured. See the [fork-join guide](engine/fixed-fork-join.md)
for fixed partitions, extra region barriers, resource limits and observations.


## MapReduce

From the engine directory:

```sh
go run ./cmd/ai-workflows -executor mapReducer -topology T1 -workers 4 -inference-limit 2
go run ./cmd/ai-workflows -executor mapReducer -topology T2 -workers 4 -inference-limit 2
```

Both policies work; criticalPath requires `-policy criticalPath` plus a frozen
`-cost-profile`. See the [MapReduce guide](engine/map-reduce.md) for stage and
shuffle behavior. No additional runtime dependencies are required.
