# Changelog

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Until 1.0.0, a minor version can break the API.

## [Unreleased]

### Fixed

- On Windows, a cancel or a client stop during the connect could fail with `ConnectionClosedException` instead of `OperationCanceledException`. Windows reports a cancelled socket read as an I/O error.
- `AmqpConnection.UpdateSecretAsync` failed with `AmqpProtocolException` when a protocol error closed the connection during the call. It now fails with `ConnectionClosedException`, like the other calls, with the reason as the inner exception.
- `AmqpQueue.SubscribeAsync` accepted a null handler and made a consumer that never acked its messages. It now throws `ArgumentNullException`.

## [0.1.0-preview.1] - 2026-12-10

The first release, as a preview: the API can still change. Known limitations: the client logs in only with the PLAIN mechanism, and the low-level API does not reconnect.

### Added

- `CloudAMQP.AmqpClient`, an AMQP 0-9-1 client for .NET 10 that works with LavinMQ and RabbitMQ.
- Requirements: .NET 10. Tested with LavinMQ and RabbitMQ 4.4.
- A high-level `AmqpClient` that reconnects and declares its exchanges, queues, bindings and subscriptions again, with publisher confirms, reports of unroutable messages, waits while the broker blocks publishing, stream queues and RPC.
- `PublishAndForgetAsync`, which does not wait for the confirm, and `WaitForConfirmsAsync`, which waits for the confirms of all messages so far.
- `ConsumeAsync`, which consumes a queue as an `IAsyncEnumerable<Message>`.
- When a subscription handler throws, the client requeues the message on its first delivery. It rejects the message without requeue when the broker has redelivered it, or when the handler throws `MessageDecodeException`, so the broker dead-letters or discards it. With `RequeueOnReject = false`, it never requeues.
- Message codecs: JSON and text serializers, your own serializers, and Gzip compression.
- A low-level `AmqpConnection` and `AmqpChannel`, where each method is 1 AMQP method.
- TLS, client certificates, and a `CredentialsProvider` for OAuth 2 tokens that the client refreshes before they expire, or for passwords that a secrets manager rotates.
- Encryption of message bodies with AES-256-GCM.
- OpenTelemetry tracing and metrics.
- Support for trimming and Native AOT.
- `CloudAMQP.AmqpClient.Hosting`, which registers the client for dependency injection and runs it in the .NET generic host, with a health check.
