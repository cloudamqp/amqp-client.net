# Changelog

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Until 1.0.0, a minor version can break the API.

## [Unreleased]

The first release, as a preview: the API can still change.

### Added

- `CloudAMQP.AmqpClient`, an AMQP 0-9-1 client for .NET 10 that works with LavinMQ and RabbitMQ.
- A high-level `AmqpClient` that reconnects and declares its exchanges, queues, bindings and subscriptions again, with publisher confirms, reports of unroutable messages, waits while the broker blocks publishing, stream queues, RPC and message codecs.
- A low-level `AmqpConnection` and `AmqpChannel`, where each method is 1 AMQP method.
- TLS, client certificates, and OAuth 2 tokens that the client refreshes before they expire.
- Encryption of message bodies with AES-256-GCM.
- OpenTelemetry tracing and metrics.
- Support for trimming and Native AOT.
- `CloudAMQP.AmqpClient.Hosting`, which registers the client for dependency injection and runs it in the .NET generic host, with a health check.
