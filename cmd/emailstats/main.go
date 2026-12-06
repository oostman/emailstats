// Command emailstats serves the email ingestion and statistics API.
package main

import (
	"context"
	"fmt"
	"os"

	"github.com/oostman/emailstats/internal/app"
)

func main() {
	if err := command(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "emailstats:", err)
		os.Exit(1)
	}
}

func command(args []string) error {
	if len(args) == 0 {
		return app.Run(context.Background(), os.Getenv, os.Stdout)
	}
	if len(args) == 1 && args[0] == "reset-db" {
		return app.ResetDatabase(context.Background(), os.Getenv("DATABASE_URL"), os.Stdout)
	}
	return fmt.Errorf("usage: emailstats [reset-db]")
}
