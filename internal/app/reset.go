package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/oostman/emailstats/internal/store"
)

// ResetDatabase clears imported emails, sender counts and run history; it refuses to run while an ingestion is active.
func ResetDatabase(ctx context.Context, databaseURL string, out io.Writer) error {
	if databaseURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	st, err := store.Open(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer st.Close() //nolint:errcheck
	if err := st.Reset(ctx); err != nil {
		return fmt.Errorf("reset database: %w", err)
	}
	_, err = fmt.Fprintln(out, "Imported emails, sender counts, and run history cleared.")
	return err
}
