# Apache Iggy pub/sub component for Dapr

This component lets [Dapr](https://dapr.io) apps publish and subscribe to [Apache Iggy](https://iggy.apache.org) topics. It runs as a Dapr [pluggable component](https://docs.dapr.io/developing-applications/develop-components/pluggable-components/pluggable-components-overview/), in its own process next to the Dapr sidecar.

It is in development. It is built on the Iggy Go SDK 0.10.0 and tested against Iggy server 0.10.0 and Dapr 1.19.3. It passes the conformance tests that Dapr runs on its own pub/sub components.

## Try it

```bash
docker compose -f example/docker-compose.yml up -d --build
curl localhost:13500/v1.0/publish/orders-pubsub/orders -H 'content-type: application/json' -d '{"id": 1}'
docker compose -f example/docker-compose.yml logs app
```

The log of the app shows the order.

## Use

The component and the sidecar find each other through a Unix socket, so both need the folder `/tmp/dapr-components-sockets`. [example/docker-compose.yml](example/docker-compose.yml) shows the setup.

```yaml
apiVersion: dapr.io/v1alpha1
kind: Component
metadata:
  name: orders-pubsub
spec:
  type: pubsub.iggy
  version: v1
  metadata:
    - name: address
      value: localhost:8090
    - name: username
      secretKeyRef:
        name: iggy
        key: username
    - name: password
      secretKeyRef:
        name: iggy
        key: password
```

| Setting | Default | Description |
| --- | --- | --- |
| `address` | `localhost:8090` | Address of the server's TCP listener. |
| `username`, `password` | | User to sign in with. |
| `token` | | Personal access token, instead of a user. |
| `enableTLS` | `false` | Connects with TLS. |
| `tlsCAFile` | system CAs | Path of the CA certificate that signed the server's certificate. |
| `tlsServerName` | from `address` | Name to check the server's certificate against. |
| `tlsSkipVerify` | `false` | Accepts any server certificate. |
| `stream` | `dapr` | Stream that holds the topics. |
| `createTopics` | `true` | Creates the stream and topics when they are missing. |
| `partitions` | `1` | Partition count of a topic that the component creates. |
| `consumerID` | ID of the app | Consumer group. Dapr sets it. Instances of an app share the partitions of a topic. |
| `consumeRetryInterval` | `100ms` | Pause before a message that the app refused is delivered again. |

Set `partitionKey` in the publish metadata to send messages with the same key to the same partition, which keeps them in order.

## Delivery

- A new consumer group starts at the first message of the topic.
- A message is delivered again until the app accepts it. Later messages in the same partition wait. A Dapr [dead letter topic](https://docs.dapr.io/developing-applications/building-blocks/pubsub/pubsub-deadletter/) moves such a message out of the way.
- The position is stored once a second and at shutdown. After a crash, the messages of the last second can arrive again.
- A publish whose reply was lost can write the message twice when it is retried.

## Limits

- Dapr does not reconnect to a pluggable component. When the component restarts, restart the sidecar too. Until then, publishing returns an error and no messages arrive.
- Publish metadata other than `partitionKey` is not stored with the message.

## Tests

```bash
make test
make up
make test_e2e
make test_restart
```
