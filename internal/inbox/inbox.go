package inbox

import (
	"context"
	"time"

	relayv1 "github.com/iviraa/relay/gen/relay/v1"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
)

// Undelivered notifications are useless after a day.
const ttl = 24 * time.Hour

const schema = `CREATE TABLE IF NOT EXISTS inbox (
	device_id  text        NOT NULL,
	message_id text        NOT NULL,
	payload    bytea       NOT NULL,
	expires_at timestamptz NOT NULL,
	created_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (device_id, message_id)
)`

type Inbox struct {
	db *pgxpool.Pool
}

func Open(ctx context.Context, url string) (*Inbox, error) {
	db, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	if _, err := db.Exec(ctx, schema); err != nil {
		db.Close()
		return nil, err
	}
	return &Inbox{db: db}, nil
}

func (in *Inbox) Close() { in.db.Close() }

// Store is idempotent, so a Kafka replay of the same message is a no-op.
// shortcut: expired rows are filtered on read but never deleted, add a cleanup job if the table grows.
func (in *Inbox) Store(ctx context.Context, deviceID string, n *relayv1.Notification) error {
	payload, err := proto.Marshal(n)
	if err != nil {
		return err
	}
	_, err = in.db.Exec(ctx,
		`INSERT INTO inbox (device_id, message_id, payload, expires_at) VALUES ($1, $2, $3, $4)
		 ON CONFLICT DO NOTHING`,
		deviceID, n.MessageId, payload, time.Now().Add(ttl))
	return err
}

func (in *Inbox) Pending(ctx context.Context, deviceID string) ([]*relayv1.Notification, error) {
	rows, err := in.db.Query(ctx,
		`SELECT payload FROM inbox WHERE device_id = $1 AND expires_at > now() ORDER BY created_at LIMIT 100`,
		deviceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*relayv1.Notification
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		n := &relayv1.Notification{}
		if err := proto.Unmarshal(payload, n); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

func (in *Inbox) Delete(ctx context.Context, deviceID, messageID string) error {
	_, err := in.db.Exec(ctx, `DELETE FROM inbox WHERE device_id = $1 AND message_id = $2`, deviceID, messageID)
	return err
}
