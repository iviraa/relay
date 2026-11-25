package queue

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const Topic = "notifications"

// Partitions cap how many workers can consume in parallel.
func EnsureTopic(ctx context.Context, cl *kgo.Client, partitions int32) error {
	res, err := kadm.NewClient(cl).CreateTopic(ctx, partitions, 1, nil, Topic)
	if err == nil {
		err = res.Err
	}
	if errors.Is(err, kerr.TopicAlreadyExists) {
		return nil
	}
	return err
}
