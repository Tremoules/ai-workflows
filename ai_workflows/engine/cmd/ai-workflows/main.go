// Command ai-workflows runs document analysis using sequential, pooled, fixed fork-join or MapReduce execution.
package main

import (
	"fmt"
	"os"
)

// main keeps process exit handling separate from run so deferred cleanup runs.
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
}
