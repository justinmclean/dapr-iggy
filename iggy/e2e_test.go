// SPDX-License-Identifier: Apache-2.0

package iggy

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/dapr/components-contrib/pubsub"
	conformance "github.com/dapr/components-contrib/tests/conformance/pubsub"
	"github.com/dapr/kit/logger"
	"github.com/stretchr/testify/require"
)

// These tests run against the servers of docker-compose.yml when IGGY_E2E is set.
const (
	plain   = "localhost:18290"
	withTLS = "localhost:18291"
	soon    = 30 * time.Second
	tick    = 20 * time.Millisecond
	topic   = "orders"
)

func e2e(t *testing.T, change map[string]string) pubsub.Metadata {
	t.Helper()
	if os.Getenv("IGGY_E2E") == "" {
		t.Skip("set IGGY_E2E=1 and start the servers of docker-compose.yml")
	}
	m := properties(map[string]string{
		"address": plain, "consumerID": "app", "stream": fmt.Sprintf("e2e-%d", time.Now().UnixNano()),
	})
	for k, v := range change {
		m.Properties[k] = v
	}
	return m
}

func open(t *testing.T, m pubsub.Metadata) *component {
	t.Helper()
	c := NewIggy(logger.NewLogger(t.Name())).(*component)
	require.NoError(t, c.Init(t.Context(), m))
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	return c
}

func publish(t *testing.T, c *component, from, to int, key string) {
	t.Helper()
	for n := from; n < to; n++ {
		require.NoError(t, c.Publish(t.Context(), &pubsub.PublishRequest{
			Topic: topic, Data: []byte(strconv.Itoa(n)), Metadata: map[string]string{partitionKey: key},
		}))
	}
}

// app records the messages in the order they came. refuse can turn one away.
type app struct {
	mu     sync.Mutex
	got    []string
	calls  int
	refuse func(call int) error
}

func (a *app) handle(_ context.Context, m *pubsub.NewMessage) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls++
	if a.refuse != nil {
		if err := a.refuse(a.calls); err != nil {
			return err
		}
	}
	a.got = append(a.got, string(m.Data))
	return nil
}

func (a *app) messages() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.got...)
}

func (a *app) has(n int) func() bool { return func() bool { return len(a.messages()) >= n } }

func numbers(from, to int) (list []string) {
	for n := from; n < to; n++ {
		list = append(list, strconv.Itoa(n))
	}
	return list
}

func subscribe(t *testing.T, c *component, a *app) {
	t.Helper()
	require.NoError(t, c.Subscribe(t.Context(), pubsub.SubscribeRequest{Topic: topic}, a.handle))
}

// TestConformance runs the tests that Dapr runs on its own pub/sub components.
func TestConformance(t *testing.T) {
	m := e2e(t, nil)
	config, err := conformance.NewTestConfig("iggy", []string{"bulkpublish"}, map[string]any{"checkInOrderProcessing": true})
	require.NoError(t, err)
	conformance.ConformanceTests(t, m.Properties, NewIggy(logger.NewLogger("conformance")), config)
}

func TestTLSAndToken(t *testing.T) {
	m := e2e(t, map[string]string{"address": withTLS, "enableTLS": "true", "tlsSkipVerify": "true"})
	admin := open(t, m)
	name := fmt.Sprintf("t%d", time.Now().UnixNano())
	token, err := admin.client.CreatePersonalAccessToken(t.Context(), name, 0)
	require.NoError(t, err)
	m.Properties["username"], m.Properties["password"], m.Properties["token"] = "", "", token.Token
	c, a := open(t, m), &app{}
	subscribe(t, c, a)
	publish(t, c, 0, 1, "")
	require.Eventually(t, a.has(1), soon, tick)

	m.Properties["tlsSkipVerify"] = "false"
	err = NewIggy(logger.NewLogger("tls")).Init(t.Context(), m)
	require.ErrorContains(t, err, "certificate")
}

// A message that the app refuses comes again, before the ones after it.
func TestRefusedMessageComesAgainInOrder(t *testing.T) {
	c := open(t, e2e(t, nil))
	a := &app{refuse: func(call int) error {
		if call == 2 || call == 3 {
			return errors.New("busy")
		}
		return nil
	}}
	subscribe(t, c, a)
	publish(t, c, 0, 5, "")
	require.Eventually(t, a.has(5), soon, tick)
	require.Equal(t, numbers(0, 5), a.messages())
}

// The next component goes on after the last accepted message.
func TestPositionSurvivesClose(t *testing.T) {
	m := e2e(t, nil)
	first := open(t, m)
	publish(t, first, 0, 10, "")
	a := &app{refuse: func(call int) error {
		if call > 4 {
			return errors.New("busy")
		}
		return nil
	}}
	subscribe(t, first, a)
	require.Eventually(t, func() bool { a.mu.Lock(); defer a.mu.Unlock(); return a.calls > 5 }, soon, tick)
	require.NoError(t, first.Close())
	require.Equal(t, numbers(0, 4), a.messages())

	b := &app{}
	subscribe(t, open(t, m), b)
	require.Eventually(t, b.has(6), soon, tick)
	time.Sleep(time.Second)
	require.Equal(t, numbers(4, 10), b.messages())
}

// Close waits for the app to finish the message it has.
func TestCloseWaitsForTheApp(t *testing.T) {
	c := open(t, e2e(t, nil))
	started, finished := make(chan struct{}), false
	require.NoError(t, c.Subscribe(t.Context(), pubsub.SubscribeRequest{Topic: topic}, func(ctx context.Context, _ *pubsub.NewMessage) error {
		close(started)
		time.Sleep(time.Second)
		finished = ctx.Err() == nil
		return nil
	}))
	publish(t, c, 0, 1, "")
	<-started
	require.NoError(t, c.Close())
	require.True(t, finished)
	require.Error(t, c.Publish(t.Context(), &pubsub.PublishRequest{Topic: topic, Data: []byte("x")}))
	require.Error(t, c.Ping(t.Context()))
}

// A Dapr sidecar that starts again calls Init again on a pluggable component.
func TestSecondInit(t *testing.T) {
	m := e2e(t, nil)
	c := open(t, m)
	subscribe(t, c, &app{})
	require.NoError(t, c.Init(t.Context(), m))
	a := &app{}
	subscribe(t, c, a)
	publish(t, c, 0, 5, "")
	require.Eventually(t, a.has(5), soon, tick)
	require.Equal(t, numbers(0, 5), a.messages())
}

func TestPartitionKeyKeepsOrder(t *testing.T) {
	c := open(t, e2e(t, map[string]string{"partitions": "4"}))
	publish(t, c, 0, 20, "customer-1")
	entries := make([]pubsub.BulkMessageEntry, 0, 20)
	for n := 20; n < 40; n++ {
		entries = append(entries, pubsub.BulkMessageEntry{EntryId: strconv.Itoa(n), Event: []byte(strconv.Itoa(n))})
	}
	response, err := c.BulkPublish(t.Context(), &pubsub.BulkPublishRequest{
		Topic: topic, Entries: entries, Metadata: map[string]string{partitionKey: "customer-1"},
	})
	require.NoError(t, err)
	require.Empty(t, response.FailedEntries)

	details, err := c.client.GetTopic(t.Context(), c.topics[topic].stream, c.topics[topic].topic)
	require.NoError(t, err)
	used := 0
	for _, p := range details.Partitions {
		if p.MessagesCount > 0 {
			used++
		}
	}
	require.Equal(t, 1, used, "one key must use one partition")
	a := &app{}
	subscribe(t, c, a)
	require.Eventually(t, a.has(40), soon, tick)
	require.Equal(t, numbers(0, 40), a.messages())
}

func TestBulkPublishNamesTheFailedEntry(t *testing.T) {
	c := open(t, e2e(t, nil))
	response, err := c.BulkPublish(t.Context(), &pubsub.BulkPublishRequest{Topic: topic, Entries: []pubsub.BulkMessageEntry{
		{EntryId: "good", Event: []byte("0")}, {EntryId: "bad", Event: make([]byte, 65_000_000)},
	}})
	require.Error(t, err)
	require.Len(t, response.FailedEntries, 1)
	require.Equal(t, "bad", response.FailedEntries[0].EntryId)
	a := &app{}
	subscribe(t, c, a)
	require.Eventually(t, a.has(1), soon, tick)
}

// This test stops the plain server, so it runs by itself: IGGY_E2E=restart.
func TestServerRestart(t *testing.T) {
	if os.Getenv("IGGY_E2E") != "restart" {
		t.Skip("set IGGY_E2E=restart")
	}
	docker := func(args ...string) {
		output, err := exec.Command("docker", args...).CombinedOutput() //nolint:gosec // The arguments are constants of this test.
		require.NoError(t, err, string(output))
	}
	c, a := open(t, e2e(t, nil)), &app{}
	subscribe(t, c, a)
	publish(t, c, 0, 100, "")
	require.Eventually(t, a.has(100), soon, tick)
	docker("stop", "dapr-iggy")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	require.Error(t, c.Publish(ctx, &pubsub.PublishRequest{Topic: topic, Data: []byte("down")}))
	time.Sleep(3 * time.Second)
	docker("start", "dapr-iggy")
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		return c.Publish(ctx, &pubsub.PublishRequest{Topic: topic, Data: []byte("100")}) == nil
	}, 60*time.Second, 100*time.Millisecond)
	publish(t, c, 101, 200, "")
	seen := map[string]int{}
	require.Eventually(t, func() bool {
		clear(seen)
		for _, m := range a.messages() {
			seen[m]++
		}
		for _, n := range numbers(0, 200) {
			if seen[n] == 0 {
				return false
			}
		}
		return true
	}, 60*time.Second, tick)
	t.Logf("200 messages sent, %d deliveries", len(a.messages()))
}
