package analysis

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Save writes schema-versioned structured results and the complete Markdown
// report to a new directory. Never save a failed run or overwrite an older one.
// A filesystem failure can leave partial artifacts; saving is not transactional.
func Save(baseDirectory string, result Result) (string, error) {
	if strings.TrimSpace(result.Report) == "" || result.Tasks["report"].Report != result.Report {
		return "", fmt.Errorf("cannot save an incomplete run")
	}
	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return "", fmt.Errorf("encode results: %w", err)
	}
	if err := os.MkdirAll(baseDirectory, 0755); err != nil {
		return "", err
	}
	directory, err := os.MkdirTemp(baseDirectory, "run-")
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(directory, "results.json"), append(data, '\n'), 0644); err != nil {
		return "", fmt.Errorf("write results in %s: %w", directory, err)
	}
	if err := os.WriteFile(filepath.Join(directory, "report.md"), []byte(result.Report), 0644); err != nil {
		return "", fmt.Errorf("write report in %s: %w", directory, err)
	}
	return directory, nil
}
