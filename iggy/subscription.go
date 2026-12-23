// SPDX-License-Identifier: Apache-2.0

package iggy

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/apache/iggy/foreign/go/client/reader"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	"github.com/dapr/components-contrib/pubsub"
	"github.com/dapr/kit/logger"
)

const (
	pollWait       = time.Second
	commitInterval = time.Second
	setupTimeout   = 30 * time.Second
	closeTimeout   = 5 * time.Second
	minBackoff     = 500 * time.Millisecond
	maxBackoff     = 30 * time.Second
)

// subscription reads one topic as a member of the consumer group, over its own
// connection because a connection is one member of a group. A message counts as
// read only once the app accepted it.
type subscription struct {
	logger  logger.Logger
	meta    metadata
	topic   string
	handler pubsub.Handler

	client   iggcon.Client
	consumer *reader.IggyConsumer
}

// Subscribe joins the consumer group and reads until ctx ends or Close.
func (c *component) Subscribe(ctx context.Context, req pubsub.SubscribeRequest, handler pubsub.Handler) error {
	c.mu.RLock()
	cli, meta := c.client, c.meta
	c.mu.RUnlock()
	if cli == nil {
		return errClosed
	}
	if meta.ConsumerID == "" {
		return errors.New("consumerID is required to subscribe")
	}
	s := &subscription{logger: c.logger, meta: meta, topic: req.Topic, handler: handler}
	if err := s.open(ctx); err != nil {
		return err
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.client != cli {
		// Close or another Init came while the subscription connected.
		s.close()
		return errClosed
	}
	// reading ends when either the subscription or the component does. The
	// handler keeps ctx, so Close lets the app finish the message it has.
	reading, cancel := context.WithCancel(ctx)
	stopWatching := context.AfterFunc(c.run, cancel)
	wg := c.wg
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer cancel()
		defer stopWatching()
		s.loop(ctx, reading)
	}()
	return nil
}

// open connects and joins the consumer group.
func (s *subscription) open(ctx context.Context) error {
	setup, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	cli, err := connect(setup, &s.meta)
	if err != nil {
		return err
	}
	ids, err := ensureTopic(setup, cli, &s.meta, s.topic)
	if err != nil {
		_ = cli.Close()
		return err
	}
	group, err := ensureGroup(setup, cli, ids, s.meta.ConsumerID)
	if err != nil {
		_ = cli.Close()
		return err
	}
	options := iggcon.WaitPollOptions(pollWait)
	options.Commit = iggcon.AutoCommitPolicy(iggcon.AutoCommit{Interval: commitInterval, After: iggcon.CommitAfterMarked})
	consumer, err := reader.NewIggyConsumer(setup, cli, ids.stream, ids.topic, iggcon.NewGroupConsumer(group), reader.WithPollOptions(options))
	if err != nil {
		_ = cli.Close()
		return fmt.Errorf("cannot join the consumer group %q: %w", s.meta.ConsumerID, err)
	}
	s.client, s.consumer = cli, consumer
	return nil
}

// close stores the position of the last message that the app accepted.
func (s *subscription) close() {
	ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
	defer cancel()
	if err := s.consumer.Shutdown(ctx); err != nil {
		s.logger.Warnf("Cannot store the last position in topic %s, some messages may come again: %v", s.topic, err)
	}
	_ = s.client.Close()
}

// loop reads until reading ends, and connects again after a failure.
func (s *subscription) loop(ctx, reading context.Context) {
	wait := minBackoff
	for {
		err := s.read(ctx, reading)
		s.close()
		for {
			if reading.Err() != nil {
				return
			}
			s.logger.Errorf("Cannot read from topic %s, trying again in %s: %v", s.topic, wait, err)
			if !sleep(reading, wait) {
				return
			}
			if err = s.open(reading); err == nil {
				wait = minBackoff
				break
			}
			wait = min(2*wait, maxBackoff)
		}
	}
}

func (s *subscription) read(ctx, reading context.Context) error {
	for {
		message, err := s.consumer.Next(reading)
		if err != nil {
			if err = s.readFailed(reading, err); err != nil {
				return err
			}
			continue
		}
		if !s.deliver(ctx, reading, message) {
			return reading.Err()
		}
		if err := s.consumer.Mark(message.Checkpoint); err != nil {
			// The partition moved to another member while the app had the message.
			s.logger.Debugf("Position in partition %d of topic %s not stored: %v", message.PartitionID, s.topic, err)
		}
	}
}

// readFailed returns nil when the reader goes on by itself, or an error that
// needs a new connection.
func (s *subscription) readFailed(reading context.Context, err error) error {
	var readError *reader.ReadError
	if reading.Err() != nil || !errors.As(err, &readError) {
		return err
	}
	if readError.PartitionID == nil {
		s.logger.Warnf("Read from topic %s failed, the client tries again: %v", s.topic, err)
		return nil
	}
	if readError.Skip == nil {
		return err
	}
	s.logger.Errorf("A message of topic %s does not decode, dropping it: %v", s.topic, err)
	return s.consumer.Seek(reading, *readError.PartitionID, *readError.Skip)
}

// deliver hands a message to the app until the app accepts it. It returns false
// when reading ended first, which leaves the message in Iggy for the next
// subscriber.
func (s *subscription) deliver(ctx, reading context.Context, message reader.ReceivedMessage) bool {
	for {
		err := s.handler(ctx, &pubsub.NewMessage{Topic: s.topic, Data: message.Message.Payload})
		if err == nil {
			return true
		}
		if reading.Err() != nil {
			return false
		}
		s.logger.Warnf("The app refused message %d in partition %d of topic %s, trying again: %v",
			message.Checkpoint.Offset(), message.PartitionID, s.topic, err)
		if !sleep(reading, s.meta.ConsumeRetryInterval) {
			return false
		}
	}
}

func sleep(ctx context.Context, wait time.Duration) bool {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
