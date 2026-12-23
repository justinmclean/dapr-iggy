// SPDX-License-Identifier: Apache-2.0

package iggy

import (
	"maps"
	"testing"
	"time"

	contribmd "github.com/dapr/components-contrib/metadata"
	"github.com/dapr/components-contrib/pubsub"
	"github.com/stretchr/testify/require"
)

func properties(change map[string]string) pubsub.Metadata {
	p := map[string]string{"username": "iggy", "password": "iggy"}
	maps.Copy(p, change)
	return pubsub.Metadata{Base: contribmd.Base{Properties: p}}
}

func TestMetadata(t *testing.T) {
	m, err := parseMetadata(properties(map[string]string{
		"address": "iggy:1", "partitions": "3", "createTopics": "false", "consumeRetryInterval": "2s", "consumerID": "app", "enableTLS": "true",
	}))
	require.NoError(t, err)
	require.Equal(t, metadata{
		Address: "iggy:1", Username: "iggy", Password: "iggy", Stream: "dapr", Partitions: 3,
		ConsumeRetryInterval: 2 * time.Second, ConsumerID: "app", EnableTLS: true,
	}, m)

	for name, test := range map[string]struct {
		change map[string]string
		err    string
	}{
		"no port":         {map[string]string{"address": "iggy"}, "host:port"},
		"no auth":         {map[string]string{"username": "", "password": ""}, "is required"},
		"both auth":       {map[string]string{"token": "t"}, "not both"},
		"no password":     {map[string]string{"password": ""}, "set together"},
		"TLS without TLS": {map[string]string{"tlsCAFile": "ca.pem"}, "need enableTLS"},
		"no stream":       {map[string]string{"stream": ""}, "stream must not be empty"},
		"no partitions":   {map[string]string{"partitions": "0"}, "at least 1"},
		"no interval":     {map[string]string{"consumeRetryInterval": "0s"}, "must be positive"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseMetadata(properties(test.change))
			require.ErrorContains(t, err, test.err)
		})
	}
}
