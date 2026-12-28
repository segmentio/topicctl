package apply

import (
	"context"
	"os"
	"testing"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/topicctl/pkg/admin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// throttleClient records topic config updates; other Client methods are unused.
type throttleClient struct {
	admin.Client
	updates int
}

func (c *throttleClient) LockHeld(ctx context.Context, path string) (bool, error) {
	return false, nil
}

func (c *throttleClient) UpdateTopicConfig(
	ctx context.Context,
	name string,
	configEntries []kafka.ConfigEntry,
	overwrite bool,
) ([]string, error) {
	c.updates++
	return nil, nil
}

func TestCheckExistingStateThrottleConfirm(t *testing.T) {
	topicInfo := admin.TopicInfo{
		Name:   "test-topic",
		Config: map[string]string{admin.LeaderReplicasThrottledKey: "0:1"},
	}

	for answer, expectedUpdates := range map[string]int{"no\n": 0, "yes\n": 1} {
		reader, writer, err := os.Pipe()
		require.NoError(t, err)
		_, err = writer.WriteString(answer)
		require.NoError(t, err)
		writer.Close()

		origStdin := os.Stdin
		os.Stdin = reader

		client := &throttleClient{}
		applier := &TopicApplier{adminClient: client, topicName: topicInfo.Name}
		err = applier.checkExistingState(context.Background(), topicInfo)

		os.Stdin = origStdin
		reader.Close()

		require.NoError(t, err)
		assert.Equal(t, expectedUpdates, client.updates, "answer: %q", answer)
	}
}
