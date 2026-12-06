// Package app wires up and runs the emailstats service and its CLI subcommands.
package app

import (
	"context"
	"fmt"
	"os"
)

// Command runs the service, or the subcommand named in args.
func Command(args []string) error {
	if len(args) == 0 {
		return run(context.Background(), os.Getenv, os.Stdout)
	}
	if len(args) == 1 && args[0] == "reset-db" {
		return resetDatabase(context.Background(), os.Getenv("DATABASE_URL"), os.Stdout)
	}
	return fmt.Errorf("usage: emailstats [reset-db]")
}
