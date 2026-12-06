package migrations

import (
	"strings"
	"testing"

	"github.com/Yulian302/deliverit/platform/inbox"
)

// Order's inbox migration must create exactly the tables platform/inbox
// queries: its Up section is platform/inbox's schema, verbatim.
func TestInboxMigrationMatchesPlatformSchema(t *testing.T) {
	b, err := FS.ReadFile("00008_inbox.sql")
	if err != nil {
		t.Fatal(err)
	}
	up, _, ok := strings.Cut(string(b), "-- +goose Down")
	if !ok {
		t.Fatal("no -- +goose Down section")
	}
	if !strings.Contains(normalize(up), normalize(inbox.Schema)) {
		t.Error("00008_inbox.sql's Up section doesn't contain platform/inbox's Schema verbatim; copy schema.sql again")
	}
}

// normalize collapses all whitespace, so only real differences count.
func normalize(s string) string { return strings.Join(strings.Fields(s), " ") }
