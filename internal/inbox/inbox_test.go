package inbox

import (
	"context"
	"os"
	"testing"

	relayv1 "github.com/iviraa/relay/gen/relay/v1"
)

// Needs a real Postgres: RELAY_TEST_DB=postgres://relay:relay@localhost:5434/relay
func TestStorePendingDelete(t *testing.T) {
	url := os.Getenv("RELAY_TEST_DB")
	if url == "" {
		t.Skip("RELAY_TEST_DB not set")
	}
	ctx := context.Background()
	in, err := Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()

	dev := "test-" + t.Name()
	in.db.Exec(ctx, `DELETE FROM inbox WHERE device_id = $1`, dev)

	for _, id := range []string{"m1", "m2", "m1"} {
		if err := in.Store(ctx, dev, &relayv1.Notification{MessageId: id}); err != nil {
			t.Fatal(err)
		}
	}
	got, err := in.Pending(ctx, dev)
	if err != nil || len(got) != 2 || got[0].MessageId != "m1" || got[1].MessageId != "m2" {
		t.Fatalf("pending = %v, %v; want m1, m2 once each", got, err)
	}

	in.Delete(ctx, dev, "m1")
	got, _ = in.Pending(ctx, dev)
	if len(got) != 1 || got[0].MessageId != "m2" {
		t.Fatalf("after delete pending = %v, want m2", got)
	}

	in.db.Exec(ctx, `UPDATE inbox SET expires_at = now() - interval '1 second' WHERE device_id = $1`, dev)
	if got, _ = in.Pending(ctx, dev); len(got) != 0 {
		t.Fatalf("expired messages still pending: %v", got)
	}
}
