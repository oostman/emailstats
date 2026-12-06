// Command emailstats serves the email ingestion and statistics API.
package main

import (
	"fmt"
	"os"

	"github.com/oostman/emailstats/internal/app"
)

func main() {
	if err := app.Command(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "emailstats:", err)
		os.Exit(1)
	}
}
