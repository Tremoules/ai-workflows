package analysis

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Save writes schema-versioned structured results and the complete Markdown
// report to a new directory. Never save a failed run or overwrite an older one.
// A filesystem failure can leave partial artifacts; saving is not transactional.
func Save(baseDirectory string, result Result) (string, error) {
	if err := completeResult(result); err != nil {
		return "", err
	}
	if err := os.MkdirAll(baseDirectory, 0755); err != nil {
		return "", err
	}
	directory, err := os.MkdirTemp(baseDirectory, "run-")
	if err != nil {
		return "", err
	}
	return directory, SaveTo(directory, result)
}

func completeResult(result Result) error {
	if strings.TrimSpace(result.Report) == "" || result.Tasks["report"].Report != result.Report {
		return fmt.Errorf("cannot save an incomplete run")
	}
	return nil
}

// SaveTo writes successful artifacts into a directory already reserved by the run
// record writer. Exclusive creation prevents overwriting an existing artifact.
func SaveTo(directory string, result Result) error {
	if err := completeResult(result); err != nil {
		return err
	}
	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return fmt.Errorf("encode results: %w", err)
	}
	if err := writeArtifact(filepath.Join(directory, "results.json"), append(data, '\n')); err != nil {
		return fmt.Errorf("write results in %s: %w", directory, err)
	}
	if err := writeArtifact(filepath.Join(directory, "report.md"), []byte(result.Report)); err != nil {
		return fmt.Errorf("write report in %s: %w", directory, err)
	}
	return nil
}

func writeArtifact(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(data)
	return errors.Join(writeErr, file.Close())
}
