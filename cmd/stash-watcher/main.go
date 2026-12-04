// Command stash-watcher watches stash library paths and triggers scans over GraphQL.
package main

import (
	"flag"
	"fmt"

	"github.com/stashcoder42/stash-watcher/internal/version"
)

func main() {
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	fmt.Println(version.String())
	if *showVersion {
		return
	}
	// Watcher, scheduler and stash client land in later tickets of epic stash-watcher.
}
