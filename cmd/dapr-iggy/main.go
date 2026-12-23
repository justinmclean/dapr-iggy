// SPDX-License-Identifier: Apache-2.0

// Command dapr-iggy serves the Iggy component to a Dapr sidecar as the
// pluggable component pubsub.iggy.
package main

import (
	"sync"

	dapr "github.com/dapr-sandbox/components-go-sdk"
	sdk "github.com/dapr-sandbox/components-go-sdk/pubsub/v1"
	"github.com/dapr/kit/logger"

	"github.com/justinmclean/dapr-iggy/iggy"
)

func main() {
	log := logger.NewLogger("dapr-iggy")
	var (
		mu        sync.Mutex
		instances []sdk.PubSub
	)
	dapr.Register("iggy", dapr.WithPubSub(func() sdk.PubSub {
		instance := iggy.NewIggy(log)
		mu.Lock()
		defer mu.Unlock()
		instances = append(instances, instance)
		return instance
	}))
	err := dapr.Run()

	// The SDK does not close components, and Close stores the positions.
	mu.Lock()
	defer mu.Unlock()
	for _, instance := range instances {
		if closeErr := instance.Close(); closeErr != nil {
			log.Warnf("Cannot close the component: %v", closeErr)
		}
	}
	if err != nil {
		log.Fatal(err)
	}
}
