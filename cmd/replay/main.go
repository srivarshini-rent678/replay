// Command replay is the single binary for the Replay engine.
package main

import (
	"fmt"
	"os"
)

func main() {
	fmt.Fprintln(os.Stderr, "usage: replay <command>")
	os.Exit(2)
}
