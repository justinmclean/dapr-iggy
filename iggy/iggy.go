// SPDX-License-Identifier: Apache-2.0

// Package iggy is a Dapr pub/sub component for Apache Iggy.
package iggy

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	contribmd "github.com/dapr/components-contrib/metadata"
	"github.com/dapr/components-contrib/pubsub"
	"github.com/dapr/kit/logger"
)

// partitionKey is the publish metadata that sends messages with the same key to
// the same partition. The Azure Event Hubs, Kafka and Pulsar components use the
// same name.
const partitionKey = "partitionKey"

// errClosed also comes up when a pluggable component restarts without its Dapr
// sidecar, because the sidecar calls Init only once.
var errClosed = errors.New("the Iggy component is closed or not initialised, restart the Dapr sidecar if the component restarted")

type component struct {
	logger logger.Logger

	mu     sync.RWMutex
	meta   metadata
	client iggcon.Client
	topics map[string]topicIDs
	// run ends the subscriptions, and wg waits for them.
	run  context.Context
	stop context.CancelFunc
	wg   *sync.WaitGroup
}

// NewIggy makes a pub/sub component. It connects in Init.
func NewIggy(log logger.Logger) pubsub.PubSub {
	return &component{logger: log}
}

// Init connects. A pluggable component gets a second Init when its Dapr sidecar
// starts again, so Init first closes what an earlier one opened.
func (c *component) Init(ctx context.Context, from pubsub.Metadata) error {
	meta, err := parseMetadata(from)
	if err != nil {
		return fmt.Errorf("invalid metadata: %w", err)
	}
	if err := c.Close(); err != nil {
		c.logger.Warnf("Cannot close the earlier connection: %v", err)
	}
	cli, err := connect(ctx, &meta)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.meta = meta
	c.client = cli
	c.topics = map[string]topicIDs{}
	c.run, c.stop = context.WithCancel(context.Background())
	c.wg = &sync.WaitGroup{}
	return nil
}

// Features declares FeatureBulkSubscribeImmediate because a subscription hands
// over the next message only after the last one was accepted, so Dapr must not
// wait for more messages to fill a batch.
func (c *component) Features() []pubsub.Feature {
	return []pubsub.Feature{pubsub.FeatureBulkPublish, pubsub.FeatureBulkSubscribeImmediate}
}

func (c *component) Ping(ctx context.Context) error {
	c.mu.RLock()
	cli := c.client
	c.mu.RUnlock()
	if cli == nil {
		return errClosed
	}
	return cli.Ping(ctx)
}

func (c *component) Publish(ctx context.Context, req *pubsub.PublishRequest) error {
	message, err := iggcon.NewIggyMessage(req.Data)
	if err != nil {
		return pubsub.NewTerminalError(fmt.Errorf("cannot make an Iggy message of %d bytes: %w", len(req.Data), err))
	}
	return c.send(ctx, req.Topic, req.Metadata[partitionKey], []iggcon.IggyMessage{message})
}

// BulkPublish sends the entries of each partition key as one Iggy batch. The
// response names the entries that failed.
func (c *component) BulkPublish(ctx context.Context, req *pubsub.BulkPublishRequest) (pubsub.BulkPublishResponse, error) {
	type batch struct {
		entries  []pubsub.BulkMessageEntry
		messages []iggcon.IggyMessage
	}
	var (
		keys    []string
		batches = map[string]*batch{}
		failed  []pubsub.BulkPublishResponseFailedEntry
		errs    []error
	)
	fail := func(err error, entries ...pubsub.BulkMessageEntry) {
		failed = append(failed, pubsub.NewBulkPublishResponse(entries, err).FailedEntries...)
		errs = append(errs, err)
	}
	for _, entry := range req.Entries {
		message, err := iggcon.NewIggyMessage(entry.Event)
		if err != nil {
			fail(pubsub.NewTerminalError(fmt.Errorf("cannot make an Iggy message of %d bytes: %w", len(entry.Event), err)), entry)
			continue
		}
		key := entry.Metadata[partitionKey]
		if key == "" {
			key = req.Metadata[partitionKey]
		}
		b := batches[key]
		if b == nil {
			b = &batch{}
			batches[key] = b
			keys = append(keys, key)
		}
		b.entries = append(b.entries, entry)
		b.messages = append(b.messages, message)
	}
	for _, key := range keys {
		b := batches[key]
		if err := c.send(ctx, req.Topic, key, b.messages); err != nil {
			fail(err, b.entries...)
		}
	}
	return pubsub.BulkPublishResponse{FailedEntries: failed}, errors.Join(errs...)
}

func (c *component) send(ctx context.Context, topic, key string, messages []iggcon.IggyMessage) error {
	partitioning := iggcon.None()
	if key != "" {
		var err error
		if partitioning, err = iggcon.EntityIdString(key); err != nil {
			return pubsub.NewTerminalError(fmt.Errorf("invalid %s: %w", partitionKey, err))
		}
	}
	cli, ids, err := c.target(ctx, topic)
	if errors.Is(err, errClosed) {
		return pubsub.NewTerminalError(err)
	}
	if err != nil {
		return pubsub.NewRetriableError(err)
	}
	_, err = cli.SendMessages(ctx, ids.stream, ids.topic, partitioning, messages)
	if err = settle(cli, err); err != nil {
		if isNotFound(err) {
			// The topic was deleted. The next publish makes it again.
			c.mu.Lock()
			delete(c.topics, topic)
			c.mu.Unlock()
		}
		return pubsub.NewRetriableError(fmt.Errorf("cannot send to topic %q: %w", topic, err))
	}
	return nil
}

// target returns the client and the identifiers of a topic, and creates the
// topic on first use.
func (c *component) target(ctx context.Context, topic string) (iggcon.Client, topicIDs, error) {
	c.mu.RLock()
	cli, meta := c.client, c.meta
	ids, known := c.topics[topic]
	c.mu.RUnlock()
	if cli == nil {
		return nil, topicIDs{}, errClosed
	}
	if known {
		return cli, ids, nil
	}
	ids, err := ensureTopic(ctx, cli, &meta, topic)
	if err != nil {
		return nil, topicIDs{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.client == cli {
		c.topics[topic] = ids
	}
	return cli, ids, nil
}

// Close ends the subscriptions, waits for the messages that the app is working
// on, and stores the positions.
func (c *component) Close() error {
	c.mu.Lock()
	cli, stop, wg := c.client, c.stop, c.wg
	c.client = nil
	c.mu.Unlock()
	if cli == nil {
		return nil
	}
	stop()
	wg.Wait()
	return cli.Close()
}

// GetComponentMetadata lists the settings of the component.
func (c *component) GetComponentMetadata() (info contribmd.MetadataMap) {
	_ = contribmd.GetMetadataInfoFromStructType(reflect.TypeFor[metadata](), &info, contribmd.PubSubType)
	return info
}
