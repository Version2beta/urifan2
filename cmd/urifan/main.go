// Command urifan distributes one source to multiple URI-addressed destinations.
package main

import (
	"os"
	"os/signal"
	"syscall"

	"github.com/Version2beta/urifan/internal/cli"
)

func main() {
	interrupts := make(chan os.Signal, 2)
	signal.Notify(interrupts, os.Interrupt, syscall.SIGTERM)
	os.Exit(cli.Main(os.Args[1:], os.Stderr, interrupts))
}
