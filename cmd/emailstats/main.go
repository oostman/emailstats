// Command emailstats serves the email ingestion and statistics API.
package main

import (
	"context"
	"fmt"
	"os"
)

func main() {
	if err := run(context.Background(), os.Getenv, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "emailstats:", err)
		os.Exit(1)
	}
}
