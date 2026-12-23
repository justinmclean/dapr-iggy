// SPDX-License-Identifier: Apache-2.0

package iggy

import (
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/dapr/components-contrib/pubsub"
	kitmd "github.com/dapr/kit/metadata"
)

type metadata struct {
	// Address is the host:port of the server's TCP listener.
	Address string `mapstructure:"address"`

	// Username and Password, or a personal access token.
	Username string `mapstructure:"username"`
	Password string `mapstructure:"password"`
	Token    string `mapstructure:"token"`

	EnableTLS     bool   `mapstructure:"enableTLS"`
	TLSCAFile     string `mapstructure:"tlsCAFile"`
	TLSServerName string `mapstructure:"tlsServerName"`
	TLSSkipVerify bool   `mapstructure:"tlsSkipVerify"`

	// Stream is the Iggy stream that holds the topics.
	Stream string `mapstructure:"stream"`
	// CreateTopics creates the stream and the topics when they are missing.
	CreateTopics bool `mapstructure:"createTopics"`
	// Partitions is the partition count of a topic that the component creates.
	Partitions uint32 `mapstructure:"partitions"`

	// ConsumerID is the consumer group. Dapr sets it to the ID of the app.
	ConsumerID string `mapstructure:"consumerID"`
	// ConsumeRetryInterval is the pause before a message that the app refused
	// is delivered again.
	ConsumeRetryInterval time.Duration `mapstructure:"consumeRetryInterval"`
}

func parseMetadata(from pubsub.Metadata) (metadata, error) {
	m := metadata{
		Address:              "localhost:8090",
		Stream:               "dapr",
		CreateTopics:         true,
		Partitions:           1,
		ConsumeRetryInterval: 100 * time.Millisecond,
	}
	if err := kitmd.DecodeMetadata(from.Properties, &m); err != nil {
		return metadata{}, err
	}
	var errs []error
	if _, _, err := net.SplitHostPort(m.Address); err != nil {
		errs = append(errs, fmt.Errorf("address must be host:port: %w", err))
	}
	user := m.Username != "" || m.Password != ""
	switch {
	case user && m.Token != "":
		errs = append(errs, errors.New("set either username and password or token, not both"))
	case !user && m.Token == "":
		errs = append(errs, errors.New("username and password or token is required"))
	case user && (m.Username == "" || m.Password == ""):
		errs = append(errs, errors.New("username and password must be set together"))
	}
	if !m.EnableTLS && (m.TLSCAFile != "" || m.TLSServerName != "" || m.TLSSkipVerify) {
		// Without this check the password would go out in the clear unnoticed.
		errs = append(errs, errors.New("the TLS settings need enableTLS"))
	}
	if m.Stream == "" {
		errs = append(errs, errors.New("stream must not be empty"))
	}
	if m.CreateTopics && m.Partitions == 0 {
		errs = append(errs, errors.New("partitions must be at least 1"))
	}
	if m.ConsumeRetryInterval <= 0 {
		errs = append(errs, errors.New("consumeRetryInterval must be positive"))
	}
	return m, errors.Join(errs...)
}
