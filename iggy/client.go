// SPDX-License-Identifier: Apache-2.0

package iggy

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/apache/iggy/foreign/go/client"
	"github.com/apache/iggy/foreign/go/client/tcp"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
)

// settleTimeout bounds finding the outcome of an operation after its own
// context ended.
const settleTimeout = 5 * time.Second

// connect connects and signs in. The SDK reconnects a client that connected once.
func connect(ctx context.Context, m *metadata) (iggcon.Client, error) {
	options := []tcp.Option{tcp.WithServerAddress(m.Address)}
	if m.EnableTLS {
		tls := []tcp.TLSOption{tcp.WithTLSValidateCertificate(!m.TLSSkipVerify)}
		if m.TLSCAFile != "" {
			tls = append(tls, tcp.WithTLSCAFile(m.TLSCAFile))
		}
		if m.TLSServerName != "" {
			tls = append(tls, tcp.WithTLSDomain(m.TLSServerName))
		}
		options = append(options, tcp.WithTLS(tls...))
	}
	cli, err := client.NewIggyClient(client.WithTcp(options...))
	if err != nil {
		return nil, fmt.Errorf("cannot create the Iggy client: %w", err)
	}
	if err := cli.Connect(ctx); err != nil {
		_ = cli.Close()
		return nil, fmt.Errorf("cannot connect to Iggy at %s: %w", m.Address, err)
	}
	if m.Token != "" {
		_, err = cli.LoginWithPersonalAccessToken(ctx, m.Token)
	} else {
		_, err = cli.LoginUser(ctx, m.Username, m.Password)
	}
	if err != nil {
		_ = cli.Close()
		return nil, fmt.Errorf("cannot sign in to Iggy at %s: %w", m.Address, err)
	}
	return cli, nil
}

type topicIDs struct{ stream, topic iggcon.Identifier }

// ensureTopic returns the identifiers of a topic. It looks the topic up first,
// so a user who may not create topics can use one that exists.
func ensureTopic(ctx context.Context, cli iggcon.Client, m *metadata, topic string) (ids topicIDs, err error) {
	if ids.stream, err = iggcon.NewIdentifier(m.Stream); err != nil {
		return ids, fmt.Errorf("invalid stream name %q: %w", m.Stream, err)
	}
	if ids.topic, err = iggcon.NewIdentifier(topic); err != nil {
		return ids, fmt.Errorf("invalid topic name %q: %w", topic, err)
	}
	_, err = cli.GetTopic(ctx, ids.stream, ids.topic)
	if err == nil {
		return ids, nil
	}
	if !isNotFound(err) || !m.CreateTopics {
		return ids, fmt.Errorf("cannot read the topic %q of stream %q: %w", topic, m.Stream, err)
	}
	_, err = cli.CreateStream(ctx, m.Stream, nil)
	if err = settle(cli, err); err != nil && !errors.Is(err, ierror.ErrStreamNameAlreadyExists) {
		return ids, fmt.Errorf("cannot create the stream %q: %w", m.Stream, err)
	}
	partitions := m.Partitions
	_, err = cli.CreateTopic(ctx, ids.stream, topic, &iggcon.TopicOptions{PartitionsCount: &partitions})
	if err = settle(cli, err); err != nil && !errors.Is(err, ierror.ErrTopicNameAlreadyExists) {
		return ids, fmt.Errorf("cannot create the topic %q: %w", topic, err)
	}
	return ids, nil
}

// ensureGroup creates the consumer group when it is missing.
func ensureGroup(ctx context.Context, cli iggcon.Client, ids topicIDs, group string) (iggcon.Identifier, error) {
	groupID, err := iggcon.NewIdentifier(group)
	if err != nil {
		return iggcon.Identifier{}, fmt.Errorf("invalid consumer group name %q: %w", group, err)
	}
	if _, err = cli.GetConsumerGroup(ctx, ids.stream, ids.topic, groupID); err == nil {
		return groupID, nil
	} else if !isNotFound(err) {
		return iggcon.Identifier{}, fmt.Errorf("cannot read the consumer group %q: %w", group, err)
	}
	_, err = cli.CreateConsumerGroup(ctx, ids.stream, ids.topic, group)
	if err = settle(cli, err); err != nil && !errors.Is(err, ierror.ErrConsumerGroupNameAlreadyExists) {
		return iggcon.Identifier{}, fmt.Errorf("cannot create the consumer group %q: %w", group, err)
	}
	return groupID, nil
}

func isNotFound(err error) bool {
	for _, missing := range []error{
		ierror.ErrStreamIdNotFound, ierror.ErrStreamNameNotFound,
		ierror.ErrTopicIdNotFound, ierror.ErrTopicNameNotFound,
		ierror.ErrConsumerGroupIdNotFound, ierror.ErrConsumerGroupNameNotFound,
	} {
		if errors.Is(err, missing) {
			return true
		}
	}
	return false
}

// settle finds the outcome of an operation whose reply was lost. The SDK blocks
// later operations of the same kind until the outcome is known. When it stays
// unknown, settle gives the operation up and returns the error, so a retry can
// write the same message twice but never loses it.
func settle(cli iggcon.Client, err error) error {
	var uncertain ierror.OperationUncertain
	if !errors.As(err, &uncertain) {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), settleTimeout)
	defer cancel()
	resolved := cli.ResolveOperation(ctx, uncertain.OperationID)
	if resolved != nil {
		_ = cli.AbandonOperation(context.Background(), uncertain.OperationID)
	}
	return resolved
}
