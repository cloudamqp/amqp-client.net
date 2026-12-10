# CloudAMQP.AmqpClient

AMQP 0-9-1 client for .NET 10, for [LavinMQ](https://lavinmq.com) and RabbitMQ.

This is a preview: the API can still change before 1.0.

[API reference](https://cloudamqp.github.io/amqp-client.net/api/)

The library has 2 layers:

- `AmqpClient` is the high-level API. It reconnects automatically. After a reconnect, it declares the exchanges, queues, bindings and subscriptions again.
- `AmqpConnection` and `AmqpChannel` are the low-level API. Each method is 1 AMQP method. The low-level API does not reconnect.

Use `AmqpClient`, unless you need transactions, control over each channel or your own recovery. [Low-level API](#low-level-api) lists what only the low level has. Create 1 `AmqpClient` for the app and share it: it is thread safe, and it uses 1 connection.

The library needs .NET 10. It is tested with LavinMQ and RabbitMQ 4.4. The API follows [amqp-client.rb](https://github.com/cloudamqp/amqp-client.rb).

## Install

```sh
dotnet add package CloudAMQP.AmqpClient --prerelease
```

For dependency injection and the .NET generic host, also add the hosting package (see [Dependency injection and hosting](#dependency-injection-and-hosting)):

```sh
dotnet add package CloudAMQP.AmqpClient.Hosting --prerelease
```

## Quick start

This program declares a queue, subscribes to it, publishes a message and waits until the handler has received it. It needs a broker on localhost that accepts the user `guest`.

```csharp
using CloudAMQP.Amqp;

await using var client = new AmqpClient("amqp://localhost");
await client.StartAsync();

// A queue with a name is durable. Messages are persistent.
AmqpQueue queue = await client.QueueAsync("orders");

var received = new TaskCompletionSource<Order>();
// The client acks the message when the handler returns.
await queue.SubscribeAsync(msg =>
{
    received.TrySetResult(msg.Parse<Order>()!);
    return Task.CompletedTask;
});

// PublishAsync serializes the object to JSON and waits until the broker confirms the message.
await queue.PublishAsync(new Order(42, "book"));

Order order = await received.Task;
Console.WriteLine($"Received order {order.Id}: {order.Item}");

record Order(int Id, string Item);
```

## Connecting

### Connection URI and options

`amqp://user:password@host:port/vhost?option=value`. Use `amqps://` for TLS. Without a port, the client uses 5672, or 5671 with TLS. Without a user and password, the client logs in as `guest` with the password `guest`. Without a vhost, it uses `/`. [URI parameters](#uri-parameters) lists the query parameters. The client ignores query parameters that it does not know, so a URI that other clients also use works.

`AmqpClient` and `AmqpConnection.ConnectAsync` take a URI or a `ConnectionOptions`. To set client certificates and other options that the URI does not have, parse the URI and change the options:

```csharp
var options = ConnectionOptions.Parse("amqps://broker.example.com") with { ClientCertificates = certs };
await using var client = new AmqpClient(options);
```

In `ConnectionOptions`, the times are `TimeSpan` values. `Heartbeat` and the times of `Keepalive` must be whole seconds, and `ConnectTimeout` can have a fraction of a second. `Heartbeat` is null for the value from the broker and `TimeSpan.Zero` for no heartbeats. `Keepalive` is a `TcpKeepalive(idle, interval, count)`, or null to turn it off. `Port` follows `Tls` until you set it: `new ConnectionOptions { Host = "broker.example.com", Tls = true }` connects to port 5671, and a port that you set stays when `Tls` changes.

```csharp
var options = new ConnectionOptions
{
    Host = "broker.example.com",
    Tls = true,
    Heartbeat = TimeSpan.FromSeconds(30),
    Keepalive = new TcpKeepalive(TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(5), 3),
};
```

### TLS

With `amqps://`, the client checks the broker's certificate and host name against the trusted certificates of the operating system.

- To trust a private CA, set `ConnectionOptions.CertificateValidation`. The callback decides instead of the default check:

  ```csharp
  X509Certificate2 ca = X509CertificateLoader.LoadCertificateFromFile("ca.pem");
  var options = ConnectionOptions.Parse("amqps://broker.example.com") with
  {
      CertificateValidation = (_, certificate, chain, errors) =>
      {
          if ((errors & ~SslPolicyErrors.RemoteCertificateChainErrors) != 0)
              return false; // for example, the certificate names another host
          chain!.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
          chain.ChainPolicy.CustomTrustStore.Add(ca);
          return chain.Build((X509Certificate2)certificate!);
      },
  };
  ```

- `verify_peer=false` in the URI, or `VerifyPeer = false`, turns off the check. `AmqpClient` then logs a warning when it starts, unless `CertificateValidation` is set.
- `ClientCertificates` sends a client certificate. The client logs in only with the PLAIN mechanism, so a client certificate adds mutual TLS on top of the user and password. It is not an EXTERNAL login: the broker still checks the user and the password.

A TLS handshake that fails, for example because the broker's certificate has expired, names another host or is not trusted, fails with `TlsAuthenticationException`. Its message gives the reason: the policy errors, or that `CertificateValidation` refused the certificate, and the subject and expiry of the certificate. `StartAsync` and `AmqpConnection.ConnectAsync` throw it.

In a reconnect, the client retries a TLS failure like a network failure, because such a problem is usually fixed on the broker, and the client then reconnects by itself. It logs the first of such failures in a row as an error with the reason, and the next ones as warnings. To stop and alert instead, set `MaxRetries` and `OnFailed` (see [Reconnects](#reconnects)).

### OAuth 2 and token refresh

With OAuth 2, the password is an access token that expires. Give the client a `CredentialsProvider` that returns the current token and when it expires:

```csharp
var client = new AmqpClient("amqps://broker.example.com/vhost", new ClientOptions
{
    CredentialsProvider = async cancellationToken =>
    {
        TokenResponse token = await tokens.GetTokenAsync(cancellationToken); // your OAuth 2 client
        return new Credentials("app", token.AccessToken, DateTimeOffset.UtcNow.AddSeconds(token.ExpiresIn));
    },
});
```

The client calls the provider before every connect and reconnect, and logs in with its user and password instead of those in the URI. When 80 % of the time from the call to `ExpiresAt` has passed, the client calls the provider again and sends the new token on the open connection with `connection.update-secret`. This starts as soon as the connection is open, also while the client declares the topology again and runs `OnConnected`.

LavinMQ closes a connection whose token expires, unless it got a new token in time. The new token must be for the same user. LavinMQ takes the user name from the token, so the user in `Credentials` is only logged.

If the provider throws during a refresh, or returns a token that expires in less than 1 second, the client logs a warning, does not send that token, and tries again with the [reconnect delays](#reconnects). If the token expires first, or the broker refuses the new token, the broker closes the connection. Then the client reconnects, and the reconnect calls the provider again. On a connect, an exception from the provider fails `StartAsync`, or counts as a failed attempt in a reconnect. The provider's `CancellationToken` is cancelled when the client stops, and in a refresh also when the connection closes, so a slow token endpoint does not hold up the reconnect.

Set `ExpiresAt` only when the broker checks the password with OAuth 2. LavinMQ closes the connection of a local user that sends a new password. The provider also fits a password that a secrets manager rotates: without `ExpiresAt`, the client calls it on each connect and sends nothing on the open connection. The client never logs the password: `Credentials.ToString()` and `ConnectionOptions.ToString()` leave it out.

### Connect failures

`StartAsync` does not try the first connect again. It throws the exception of the cause, and so does `AmqpConnection.ConnectAsync`. `catch (AmqpException)` does not cover all of these exceptions:

| Exception | Cause | `AmqpException` |
|---|---|---|
| `SocketException` | The host name does not resolve, or the host refuses the TCP connection. | No |
| `TimeoutException` | TCP, TLS and the AMQP handshake together took longer than `ConnectTimeout` (30 seconds by default), for example when a firewall drops the packets. | No |
| `ConnectionClosedException` | The broker closed the connection during the handshake. `ReplyCode` is 403 when the broker refuses the user or the password, and 530 when the vhost does not exist or the user has no access to it. It is 0 when the connection closed without a reason from the broker, for example when a TLS port gets a connection without TLS. | Yes |
| `TlsAuthenticationException` | The TLS handshake failed (see [TLS](#tls)). It derives from `ConnectionClosedException`. | Yes |
| `AmqpProtocolException` | The peer does not answer like an AMQP 0-9-1 broker, for example with another protocol version. | Yes |
| `AmqpException` | The broker does not offer the PLAIN authentication mechanism. | Yes |
| `OperationCanceledException` | The `CancellationToken` was cancelled, or the client was stopped during the connect. | No |
| What `CredentialsProvider` throws | `StartAsync` passes the exception of the provider on as it is. | Only if it derives from `AmqpException` |

An invalid URI or option throws `ArgumentException` earlier: in the `AmqpClient` constructor, or in `ConnectAsync` before it connects. After a failed `StartAsync`, you can call it again. After the first connect, the client tries again after each of these failures (see [Reconnects](#reconnects)).

### Logging

`AmqpClient` logs nothing unless you set `ClientOptions.Logger`, for example to `loggerFactory.CreateLogger("amqp")`. It logs connects, connection losses, reconnect attempts, and handler and decode errors. `AddAmqpClient` sets the logger for you (see [Dependency injection and hosting](#dependency-injection-and-hosting)). The low-level API logs only the exceptions of event handlers (see [Events](#events)).

## Publishing

### Message bodies and serialization

The publish methods take any object as the body:

- A `string` is sent as UTF-8, with the content type `text/plain` unless you set one.
- A `byte[]`, `ReadOnlyMemory<byte>` or `Memory<byte>` is sent as it is, without a content type. `null` is an empty body.
- Any other object is serialized with the serializer for its content type. Without a content type, the client uses `MessageCodecs.DefaultContentType`, `application/json` by default. The JSON serializer uses System.Text.Json with the web defaults, so property names are camelCase.

`msg.Parse<T>()` reads the body back. It returns a `string`, `byte[]` or `ReadOnlyMemory<byte>` directly, and deserializes other types with the serializer for the content type of the message, or for `DefaultContentType` when the message has none. A content type that ends with `+json` uses the JSON serializer. If no serializer fits, or the body does not deserialize, `Parse<T>` throws `MessageDecodeException`.

To change the serializers, pass a `MessageCodecs` in `ClientOptions.Codecs`. `AddSerializer` adds an `IMessageSerializer`, or replaces the one for the same content type, for example JSON with other options:

```csharp
var codecs = new MessageCodecs().AddSerializer(new JsonMessageSerializer(
    new JsonSerializerOptions(JsonSerializerDefaults.Web) { Converters = { new JsonStringEnumConverter() } }));

await using var client = new AmqpClient("amqp://localhost", new ClientOptions { Codecs = codecs });
```

The codecs also hold the transforms for [compression and encryption](#compression-and-encryption).

### Message properties

Pass a `MessageProperties` to set the properties and headers of a message:

```csharp
await queue.PublishAsync(new Order(42, "book"), new MessageProperties
{
    MessageId = "order-42",
    Headers = new Dictionary<string, object?> { ["tenant"] = "acme" },
});
```

Messages are persistent unless you set `DeliveryMode` to 1, or `Persistent` to false. [Header and argument values](#header-and-argument-values) shows which .NET types a header value can have.

### Publish fast

`PublishAsync` waits for the confirm of 1 message. Concurrent calls share 1 channel, and the broker confirms them independently. Thus many concurrent calls give much higher throughput than 1 call at a time.

`PublishAndForgetAsync` does not wait for a confirm. To wait for all messages, call `WaitForConfirmsAsync`:

```csharp
for (int i = 0; i < 100_000; i++)
    await client.PublishAndForgetAsync($"event {i}", "events", "order.created");
bool allConfirmed = await client.WaitForConfirmsAsync();
```

### Unroutable messages

The broker drops a message that it cannot route to a queue, for example because no queue is bound for its routing key, and still confirms it. Thus a typo in a routing key or a missing binding loses messages without an error. With `mandatory: true`, the broker returns such a message (basic.return) instead, and the call throws `PublishReturnedException`. Here the default exchange `""` has no queue with the name of the routing key:

```csharp
try
{
    await client.PublishAsync(new Order(42, "book"), "", "no-such-queue", mandatory: true);
}
catch (PublishReturnedException e)
{
    Console.WriteLine($"No queue got it: {e.ReplyCode} {e.ReplyText}"); // 312 NO_ROUTE
}
```

`mandatory` is off by default, because a message that no queue gets is normal for publish/subscribe, for example an event to a fanout or topic exchange that nobody subscribes to yet. Turn it on where every message must reach a queue, for example for commands and work queues.

The client counts every return in the metric `amqp.client.publish.returns` (see [Tracing and metrics](#tracing-and-metrics)). A call whose message was returned throws `PublishReturnedException`, also when a cancel or a channel close comes after the return and before the confirm. The client logs a return that comes after the call has ended, for example after a cancel, as a warning, with the exchange, the routing key and the reply code and text.

`PublishAndForgetAsync` with `mandatory: true` has no caller to throw to, so its returns are only logged and counted. It adds no header. `WaitForConfirmsAsync` returns true for them, because the broker acks them.

A basic.return does not say which publish it belongs to. So `PublishAsync` with `mandatory: true` adds the header `x-amqp-client-publish-id` with a number that is unique in the client, and the return carries it back. Thus each returned call throws, also among many concurrent publishes with the same exchange and routing key. The header is added after the serializer and the transforms, so it is not encrypted or compressed. Consumers see it on the message. If the message already has the header, for example because you publish the properties of a received message again, the client replaces the value in its own copy of the headers. Publishes without `mandatory` get no header.

### Nacked messages

The broker can refuse a message with a nack instead of a confirm, for example when the queue is full and has the argument `x-overflow: reject-publish`. `PublishAsync` then throws `PublishNackedException`. For `PublishAndForgetAsync`, `WaitForConfirmsAsync` returns false if the broker nacked a message since the last call that returned false.

### When a publish closes the channel

The broker closes the channel when a publish fails, for example with 404 (NOT_FOUND) for a missing exchange. All publishes of a client share 1 channel, so the close also reaches the other publishes that wait for their confirm. The broker does not say which publish caused the close. It can close the channel before it has confirmed the publishes that it handled before that one, and it drops the publishes that came after that one. So `PublishAsync` does this:

- A publish that was the only unconfirmed publish on the channel, `PublishAndForgetAsync` messages included, throws `ChannelClosedException` with the reply code and text of the broker. This publish caused the close.
- When more than 1 publish was unconfirmed, each `PublishAsync` call among them throws `PublishOutcomeUnknownException`. The broker may or may not have the message. `InnerException` is the `ChannelClosedException` from the broker, which can be about another publish. Publish the message again if duplicates are acceptable, or if the consumer is idempotent.
- A publish that the client has not sent yet goes to a new channel, and the caller does not see the close. If the channel closes 3 times before the client can send the message, the publish throws a `ChannelClosedException` that says that the message was not sent.

`PublishOutcomeUnknownException` derives from `ChannelClosedException`, so catch it first.

`PublishAndForgetAsync` uses the same channel, and also sends on a new channel when it finds the channel closed. For its messages that the broker did not confirm before the close, `WaitForConfirmsAsync` throws `PublishOutcomeUnknownException` 1 time. Here too the close can come from another publish, and `InnerException` has it.

### When the broker is low on memory or disk

RabbitMQ blocks a connection that publishes when it is low on memory or disk (connection.blocked), and stops reading from it. `PublishAsync` and `PublishAndForgetAsync` then wait before they send the message, until the broker unblocks the connection. A cancel ends the wait, and the message is not sent. If the connection closes during the wait, the call fails with `ConnectionClosedException`, like any publish that is in progress when the connection goes down. For the low-level API, `AmqpConnection.WaitWhileBlockedAsync` is the same wait. `BasicPublishAsync` does not wait: it buffers the message, and waits for the socket only when more than `ConnectionOptions.MaxPendingWriteBytes` (4 MiB by default) are not sent.

LavinMQ does not block the connection. When it is low on disk space, it refuses each publish with 406 (PRECONDITION_FAILED) `Server low on disk space` and closes the channel. The publish fails with `ChannelClosedException` with that reply code and text, or with `PublishOutcomeUnknownException` that has it as `InnerException`, as described above. The next publish opens a new channel only when `ClientOptions.ReconnectDelay` (1 second by default) has passed since the close. Thus a publisher tries about once per delay until LavinMQ has disk space again, instead of opening and closing a channel for each message. A publish that comes later than that does not wait.

`RpcCallAsync` does the same. While the broker blocks the connection, it waits before it sends the request. The call's timeout covers that wait, so a call that times out while the connection is blocked sends nothing and throws `TimeoutException`. LavinMQ refuses a request with the same 406 when it is low on disk space, and the call fails with `ChannelClosedException`. The next call opens a new channel for RPC only when `ReconnectDelay` has passed since the close.

LavinMQ also refuses the declare of a new queue when it is low on disk space, with 406 `Server low on disk space, can not create queue`, and `QueueAsync` fails with `ChannelClosedException`. The declare, bind, unbind, purge, delete and `GetAsync` calls of a client share 1 channel, and that is the channel LavinMQ closes. The next of these calls opens a new channel only when `ReconnectDelay` has passed since the close, so code that declares a queue for each request tries about once per delay. A call that comes later than that does not wait.

## Consuming

### Subscribe

```csharp
await queue.SubscribeAsync(async msg =>
{
    Order order = msg.Parse<Order>()!;
    await ShipAsync(order);
}, new SubscribeOptions { Prefetch = 50, Workers = 4 });

static Task ShipAsync(Order order) => Task.CompletedTask; // your code
```

The client acks the message when the handler returns. When the handler throws, the client rejects the message (see [Handler errors and undecodable messages](#handler-errors-and-undecodable-messages)). `client.SubscribeAsync(queueName, handler)` does the same for a queue name. `SubscribeOptions`:

- `Prefetch`: how many unacked messages the broker sends ahead. 20 by default.
- `Workers`: how many handlers run at the same time. 1 by default. With more than 1, the handlers can finish messages out of order.
- `Exclusive`: only this consumer may consume from the queue.
- `RequeueOnReject`: requeue a message once when its handler throws. True by default.
- `NoAck`: the broker counts a message as acked when it sends it. Messages are lost if the handler or the decode fails.
- `ConsumerTag`, `Arguments` (for example `x-priority`, or `x-stream-offset` for [stream queues](#stream-queues)) and `OnError`.

`SubscribeAsync` returns a `Subscription`. `Subscription.CancelAsync` stops it (see [Stop](#stop)), and `Subscription.Completion` completes when it has stopped.

### Consume as a stream

```csharp
var options = new SubscribeOptions { Prefetch = 100 };
await foreach (Message msg in queue.ConsumeAsync(options, cancellationToken))
{
    Console.WriteLine(msg.BodyString);
    await msg.AckAsync();
}
```

When the loop stops, the client cancels the consumer. The broker requeues the unacked messages.

`ConsumeAsync` takes the same `SubscribeOptions` as `SubscribeAsync`: `Prefetch` (20 by default), `ConsumerTag`, `Exclusive`, `NoAck` and `Arguments`. With `NoAck`, `Prefetch` does not apply: the broker sends all messages at once, and the ones that the loop has not read are lost when the loop ends. The options for a handler do not apply: a `Workers` other than 1 and an `OnError` throw `ArgumentException`, and `RequeueOnReject` is not used, because you settle each message yourself.

### Get a single message

```csharp
Message? msg = await queue.GetAsync();
if (msg is not null)
{
    Console.WriteLine(msg.BodyString);
    await msg.AckAsync();
}
```

`GetAsync` returns null when the queue is empty. Ack the message before the connection closes, or the broker requeues it. With `noAck: true`, the broker removes the message when it sends it.

### Handler errors and undecodable messages

When a subscription handler throws, the client logs the error, calls `SubscribeOptions.OnError`, awaits its task and then rejects the message:

- If the message does not have `Redelivered` set, the client requeues it, and the broker delivers it again with `Redelivered` set.
- If the message has `Redelivered` set, the client rejects it without requeue, and the broker dead-letters or discards it. Thus a failing message cannot loop forever.
- If the handler lets a `MessageDecodeException` through, for example from `msg.Parse<T>()` for a body that does not deserialize, the client rejects the message without requeue on the first delivery too.
- With `RequeueOnReject = false`, the client never requeues.

To retry in another way, catch the exception in the handler and settle the message there, for example with `msg.RejectAsync(requeue: true)` after a delay.

`Redelivered` does not mean that the handler failed before. The broker sets it on every message that it delivers again, for any reason. Messages that the broker delivers again after a connection loss, a subscription stop or an app restart (including prefetched messages that the handler never saw) get no second try. The same applies to a message that goes back to the queue from `GetAsync` or `ConsumeAsync`. Thus each stop, restart or deploy of a consumer leaves up to `Prefetch` messages without a second try. If the handler throws 1 time for such a message, a queue without a dead-letter exchange loses it. To keep these messages, declare the queue with the `x-dead-letter-exchange` argument.

Before a handler, `ConsumeAsync` or `GetAsync` gets a message, the client decodes its headers and runs the transforms, such as decompression and decryption. If a message can never be decoded, for example because its headers cannot be read (see [Header and argument values](#header-and-argument-values)) or it cannot be decrypted:

- A subscription and `ConsumeAsync` log the error and reject the message without requeue. The broker then dead-letters or discards it. A subscription also calls `OnError`.
- `GetAsync` rejects the message and throws `MessageDecodeException`.
- `RpcCallAsync` throws `MessageDecodeException` for a reply whose headers cannot be decoded. A reply that is broken outside the headers table has no correlation ID, so the call ends with its timeout.

A transform or a key provider marks such a message by throwing `MessageDecodeException`, as `StaticKeyRing` does for an unknown key ID. From a transform or key provider, `CryptographicException` and `InvalidDataException` count the same. From a serializer, `JsonException` and `NotSupportedException` do.

Any other exception of a transform or key provider counts as a transient failure, for example when a key provider cannot reach its key management service, or gets an error page that does not parse as JSON:

- A subscription, `ConsumeAsync` and `RpcServerAsync` wait and requeue the message, for as long as the failure lasts, also with `RequeueOnReject = false`. A subscription and `RpcServerAsync` call `OnError` for each failure. `ConsumeAsync` logs it.
- The wait is 1 second after the first failure in a row and doubles up to 30 seconds. A successful decode resets it. A worker handles one message at a time, so the wait also slows the subscription down while the failure lasts.
- `StopAsync` and a cancel end the wait at once and requeue the message, and a connection loss ends it too.
- A requeued RPC request is not served after its caller has timed out, because `RpcCallAsync` sets its `Expiration`.
- `GetAsync` puts the message back, unless it is redelivered, and throws the exception.

With `NoAck` or `GetAsync(noAck: true)`, the broker has already removed the message, so there is nothing to reject, and the message is not dead-lettered. The client reports the error in the same way.

`GetAsync` and `ConsumeAsync` decode the message before they return it, but `msg.Parse<T>()` runs in your code. If it throws, settle the message yourself.

### Stream queues

A stream keeps its messages, and each consumer reads from its own offset. Stream consumers must ack and have a prefetch, as `SubscribeAsync` and `ConsumeAsync` do by default (do not set `NoAck`).

```csharp
AmqpQueue events = await client.QueueAsync("events", new QueueOptions
{
    Arguments = new Dictionary<string, object?> { ["x-queue-type"] = "stream" },
});
await events.SubscribeAsync(msg =>
{
    Console.WriteLine($"{msg.Properties.Headers!["x-stream-offset"]}: {msg.BodyString}");
    return Task.CompletedTask;
}, new SubscribeOptions
{
    Arguments = new Dictionary<string, object?> { ["x-stream-offset"] = "first" },
});
```

`x-stream-offset` sets where the consumer starts: `first`, `last`, `next`, an offset number or a timestamp. The broker adds an `x-stream-offset` header with the offset to each message.

After a reconnect, the client starts the subscription at the first message that it has not settled (acked, or nacked or rejected without requeue), not at the original `x-stream-offset`. So `first` does not read the stream again, and `next` does not skip the messages published while the client was disconnected. A message whose handler did not finish is delivered again, and so is a message that was requeued, with the messages after it. Before the subscription has read a message, it starts with the original `x-stream-offset`. A subscription without `x-stream-offset` and `ConsumerTag` does the same. The client keeps the offset in memory, so after a restart of the app the subscription starts at the original `x-stream-offset`.

LavinMQ can track the offset itself: a subscription with a `ConsumerTag` and no `x-stream-offset`, or with `x-stream-automatic-offset-tracking: true`, starts where the last consumer with that tag stopped, also after a restart of the app. The client then leaves the offset to the broker. But an ack stores the offset of the last message that the broker delivered to the consumer, not of the acked message. With a prefetch above 1, a reconnect then skips messages that were delivered but not handled. So set `Prefetch = 1` for such a subscription. With a higher prefetch, the client logs a warning at the first message. RabbitMQ does not track offsets by consumer tag over AMQP 0-9-1, so give `x-stream-offset` there.

To read only some messages, publish them with an `x-stream-filter-value` header and give the consumer an `x-stream-filter` argument. RabbitMQ can also deliver messages that do not match, so check the header in the handler there.

`ConsumeAsync` takes the same arguments, and all of the above applies to it too. After a reconnect, the loop continues at the first message that it has not settled. For example, to read a stream from an offset:

```csharp
var options = new SubscribeOptions
{
    Arguments = new Dictionary<string, object?> { ["x-stream-offset"] = 5000L },
};
await foreach (Message msg in events.ConsumeAsync(options, cancellationToken))
{
    Console.WriteLine($"{msg.Properties.Headers!["x-stream-offset"]}: {msg.BodyString}");
    await msg.AckAsync();
}
```

## Topology

```csharp
AmqpExchange events = await client.TopicExchangeAsync("events");
AmqpQueue audit = await client.QueueAsync("audit");
await audit.BindAsync(events, "order.*");

await events.PublishAsync("order created", "order.created");
```

A queue with a name is durable, not exclusive and not auto-delete. `QueueAsync()` without a name declares a queue that the broker names, and that is exclusive, auto-delete and not durable. `QueueOptions` changes these, and takes queue arguments such as `x-queue-type` or `x-dead-letter-exchange`. Exchanges are durable by default. The client declares the exchanges, queues and bindings again after a reconnect.

The other operations:

- `ExchangeAsync(name, type)` declares an exchange of any type. `DirectExchangeAsync`, `FanoutExchangeAsync`, `TopicExchangeAsync` and `HeadersExchangeAsync` without a name return the built-in `amq.direct`, `amq.fanout`, `amq.topic` and `amq.headers`.
- `ExchangeOptions` sets `Durable` (true by default), `AutoDelete`, `Internal` and `Arguments`, for example `alternate-exchange`.
- `client.DefaultExchange` is the default exchange, which routes to the queue with the name of the routing key.
- `BindExchangeAsync`, or `AmqpExchange.BindAsync`, binds an exchange to another exchange.
- `UnbindQueueAsync` and `UnbindExchangeAsync`, or `UnbindAsync` on the queue or the exchange, remove a binding.
- `PurgeQueueAsync`, or `AmqpQueue.PurgeAsync`, removes the ready messages of a queue and returns how many it removed.
- `DeleteQueueAsync` and `DeleteExchangeAsync`, or `DeleteAsync` on the queue or the exchange, delete it. The client then stops declaring it again after a reconnect.

## RPC

```csharp
await client.RpcServerAsync<int[], int>("sum", numbers => Task.FromResult(numbers!.Sum()));

Message reply = await client.RpcCallAsync("sum", new[] { 1, 2, 3 });
int sum = reply.Parse<int>(); // 6
```

RPC uses direct reply-to (`amq.rabbitmq.reply-to`). `RpcCallAsync` sets the request's `Expiration` to its timeout (default 30 seconds), unless the timeout is infinite or you set a shorter `Expiration`. The broker then drops or dead-letters a request whose caller has given up, so the server does not serve it late. Callers on other clients must set `Expiration` themselves.

`RpcCallAsync` publishes the request with `mandatory`. When no queue has the name, the broker returns the request, and the call fails at once with `PublishReturnedException` instead of waiting for its timeout. A return that comes after the call has timed out or was cancelled is logged as a warning.

## Reconnects and stop

### Reconnects

```csharp
var client = new AmqpClient("amqp://localhost", new ClientOptions
{
    Logger = loggerFactory.CreateLogger("amqp"),
    OnConnected = async (c, cancellationToken) =>
        await c.QueueAsync("work", cancellationToken: cancellationToken),
    MaxRetries = 10,
    OnFailed = error =>
    {
        Environment.FailFast("Broker unreachable", error);
        return Task.CompletedTask;
    },
});
```

`OnConnected`, `OnFailed` and `SubscribeOptions.OnError` return a `Task`, and the client awaits it. A callback that has nothing to await returns `Task.CompletedTask`.

When the connection goes down, the client tries to connect again, after a delay:

- The delay starts at `ReconnectDelay` (1 second by default) and doubles after each failed attempt. Each delay is a random value from 75 to 125 % of that.
- `MaxReconnectDelay` (30 seconds by default) caps the delay: when 125 % of the doubled delay is more than `MaxReconnectDelay`, the delay is a random value from 60 to 100 % of `MaxReconnectDelay`. With the defaults, that is 18 to 30 seconds.
- `MaxRetries` (null by default) is the number of failed attempts in a row after which the client gives up. Null tries forever.

After `MaxRetries` failed attempts to connect, the client stops. Operations fail with `ConnectionClosedException`. `Subscription.Completion` fails with the same exception, and a `ConsumeAsync` loop throws it. Then the client calls `OnFailed`. `IsConnected` is true while the client is connected, and `IsStarted` is true from `StartAsync` until the client stops.

After a reconnect, the client declares the exchanges, queues and bindings again, and starts the subscriptions again. A server-named queue gets a new name. `AmqpQueue.Name` shows the new name. Bindings and subscriptions on the queue follow it to the new name, also those made with the old name, such as `client.SubscribeAsync(queue.Name, ...)`.

The broker deletes an auto-delete queue when its last consumer is cancelled, so the client does not declare such a queue again after its last subscription has stopped. If the last subscription stops while the client declares the queue again after a reconnect, the client deletes the queue, unless it has a consumer. Another client that declared the queue and has not consumed from it yet can lose it this way. To use it again, call `QueueAsync` again.

The broker can refuse a subscription after a reconnect. For example, another connection still holds its exclusive consumer or its exclusive queue for a moment, or a queue that another service declares is not there yet. Then the client tries again, with the same delays as for a reconnect. Each attempt also declares the queue and its bindings again, if the queue has a name and was declared through the client. The reconnect does not wait for these attempts: the other subscriptions run, and `OnConnected` runs. A first `SubscribeAsync` that the broker refuses throws immediately.

If the broker closes only the channel of a subscription (for example on a consumer timeout), the client starts the subscription again on a new channel, after the same delays. If the broker refuses that (for example because the queue is gone), the client tries again in the same way, but it does not declare the queue again.

In both cases, by default, the client tries until the broker accepts the subscription, or until the subscription or the client stops. So a subscription whose queue is gone for good keeps trying. The client logs a warning at each attempt, and `Subscription.Completion` does not complete. With the default delays, that becomes one warning every 18 to 30 seconds. To make such a subscription stop, set `MaxRetries`. Then the client tries again that many times at most. If the broker also refuses the last attempt, the subscription stops. `Subscription.Completion` fails with `ChannelClosedException`, and a `ConsumeAsync` loop throws it. The client stays connected and does not call `OnFailed`.

An operation that is in progress when the connection goes down fails with `ConnectionClosedException`. The client does not send it again.

An operation that starts while the client is disconnected waits until the client connects again. The client sets no time limit for this wait. To set one, pass a `CancellationToken`.

The `OnConnected` callback runs after every connect. Its token is cancelled when the client stops. If the connection goes down while the callback runs, an operation inside the callback does not wait. It fails with `ConnectionClosedException`. The client connects again when the callback returns, and then runs the callback again.

### Stop

`StopAsync` and `DisposeAsync` cancel the subscriptions first. Then they wait until the running handlers return and the client acks their messages. They also wait for the handlers of a subscription that is already stopping, for example after `CancelAsync` or a cancel by the broker. Then they close the connection.

- A handler that calls `StopAsync` is not waited for, and neither are the other handlers of its subscription. Ack the message first, or the broker delivers it again.
- The wait has a time limit, `ClientOptions.StopTimeout`. The default is 30 seconds. After that time the client closes the connection, and the broker delivers the messages of the unfinished handlers again.
- From the first call to `StopAsync`, new subscriptions fail with `ConnectionClosedException`.

`Subscription.CancelAsync` stops 1 subscription in the same way, without a time limit. A handler can call it to stop its own subscription, for example after 10 messages. The call then returns immediately, and the subscription stops when the handler returns.

The client cannot wait for the body of a `ConsumeAsync` loop. Ack the message before you stop the client.

## Dependency injection and hosting

The package `CloudAMQP.AmqpClient.Hosting` registers the client in an `IServiceCollection` and runs it in the .NET generic host, for worker services and ASP.NET Core apps.

```csharp
using CloudAMQP.Amqp;

HostApplicationBuilder builder = Host.CreateApplicationBuilder(args);
builder.Services.AddAmqpClient(); // the URL in ConnectionStrings:Amqp
builder.Services.AddHostedService<OrderWorker>();
builder.Build().Run();

class OrderWorker(AmqpClient client, ILogger<OrderWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        AmqpQueue queue = await client.QueueAsync("orders", cancellationToken: stoppingToken);
        await queue.SubscribeAsync(msg =>
        {
            Order order = msg.Parse<Order>()!;
            logger.LogInformation("Received order {Id}", order.Id);
            return Task.CompletedTask;
        }, cancellationToken: stoppingToken);
    }
}

record Order(int Id, string Item);
```

The sample is a worker service (`dotnet new worker`), whose implicit usings include `Microsoft.Extensions.DependencyInjection`, the namespace of `AddAmqpClient`, and `Microsoft.Extensions.Hosting`. In a plain console app, add the package `Microsoft.Extensions.Hosting` and these 2 usings, and `Microsoft.Extensions.Logging` for `ILogger`.

`appsettings.json`, or the environment variable `ConnectionStrings__Amqp`:

```json
{
  "ConnectionStrings": {
    "Amqp": "amqps://user:password@broker.example.com/vhost"
  }
}
```

`AddAmqpClient` registers 1 `AmqpClient` as a singleton, and a hosted service that starts and stops it. A second call throws `InvalidOperationException`.

- `AddAmqpClient("Orders")` reads `ConnectionStrings:Orders` instead. If the connection string is missing, the host start fails with `InvalidOperationException`.
- To give the URL in code, pass a `ConnectionOptions`, for example `AddAmqpClient(ConnectionOptions.Parse(url))`.
- Both take a `ClientOptions` as the second argument, for example with a `CredentialsProvider` for OAuth 2 (see [OAuth 2 and token refresh](#oauth-2-and-token-refresh)). The URL then needs no password.
- The client logs to the host's `ILoggerFactory`, in the category `CloudAMQP.Amqp.AmqpClient`, unless `ClientOptions.Logger` is set.
- To create the client yourself, for example with options from other services, pass a factory: `AddAmqpClient(sp => new AmqpClient(...))`. The factory then sets the logger itself.

The host start waits until the client is connected, like `StartAsync`. If the first connect fails, the host start fails. When the host stops, the client stops like `DisposeAsync` (see [Stop](#stop)): it waits for the running handlers, up to `ClientOptions.StopTimeout`, and then closes the connection. The broker then returns the unacked messages to the queue. The host waits for this up to its `HostOptions.ShutdownTimeout` (default 30 seconds). Keep `StopTimeout` (default 30 seconds) not longer than that time. Otherwise the host goes on with its stop while handlers still run, and the dispose of the host waits for the rest of the client's stop.

The host starts the hosted services in the order that they are registered, and stops them in the reverse order. Call `AddAmqpClient` before you add services that use the client. Then the client is connected when they start, and it stops after they have stopped.

`AmqpClientHealthCheck` reports `Healthy` while the client is connected and `Degraded` while it connects or reconnects. When the client is not started, is stopped or gave up after `MaxRetries`, it reports the failure status of the registration (`Unhealthy` by default). `AddHealthChecks` is part of ASP.NET Core. In a worker service, add the package `Microsoft.Extensions.Diagnostics.HealthChecks`.

```csharp
builder.Services.AddHealthChecks().AddCheck<AmqpClientHealthCheck>("amqp");
```

## Compression and encryption

Transforms change the body after the serializer on publish, and before `Parse<T>` on consume. Add them to `MessageCodecs` and pass it in `ClientOptions.Codecs`, on the publishers and on the consumers.

### Compression

```csharp
var codecs = new MessageCodecs().AddTransform(new GzipTransform { CompressAll = true });

await using var client = new AmqpClient("amqp://localhost", new ClientOptions { Codecs = codecs });
```

- With `CompressAll`, `GzipTransform` compresses every message that you publish without a content encoding, and sets the content encoding to `gzip`. Without it, it compresses only the messages that you publish with `ContentEncoding = "gzip"`.
- It decompresses every message with the content encoding `gzip`.
- `Level` sets the compression level. The default is `CompressionLevel.Fastest`.
- `MaxDecompressedBytes` (128 MiB by default) limits the size of a decompressed body. A message whose body decompresses to more cannot be decoded (see [Handler errors and undecodable messages](#handler-errors-and-undecodable-messages)).

### Encryption

The client can encrypt message bodies, so that the broker keeps only ciphertext on disk. It uses AES-256-GCM:

```csharp
byte[] key = Convert.FromBase64String(Environment.GetEnvironmentVariable("AMQP_KEY")!); // 32 bytes

var codecs = new MessageCodecs()
    .AddTransform(new GzipTransform { CompressAll = true }) // compress first
    .AddTransform(new AesGcmEncryption("key-2026-12", key));

await using var client = new AmqpClient("amqp://localhost", new ClientOptions { Codecs = codecs });
```

Each body starts with a random 12-byte nonce and ends with a 16-byte authentication tag. The headers `x-encryption` and `x-encryption-key-id` identify encrypted messages. The encryption also authenticates the key ID, content type, content encoding, message ID and correlation ID. If one of them changes, decryption fails. A missing value and an empty value count as the same value.

Consumers reject messages that are not encrypted, like any message that cannot be decoded (see [Handler errors and undecodable messages](#handler-errors-and-undecodable-messages)). To accept them, set `RequireEncryption = false`.

The encryption also authenticates the role of the message in RPC (a request of `RpcCallAsync`, a reply of `RpcServerAsync`, or neither) and, on a request and its reply, the queue of the call. Neither is sent; each side knows them from the method it uses and the queue it calls or serves. Thus:

- a reply cannot be moved to another call,
- a request cannot be moved to the queue of another RPC server,
- a request that is sent back is not accepted as its own reply,
- a message from a queue is not accepted as an RPC request or reply, nor the other way around.

These guarantees need `RequireEncryption = true`, the default: without it, a plain message is accepted as a request or a reply. Both sides of an encrypted RPC call must use `RpcCallAsync` and `RpcServerAsync`, and the caller must use the queue name that the server consumes from. For a server-named queue, that is `Subscription.Queue.Name`, which changes after a reconnect.

When the handler of `RpcServerAsync` throws, the request is rejected without requeue, so it goes to the dead-letter queue if there is one. `SubscribeAsync`, `ConsumeAsync` and `GetAsync` cannot decrypt the requests there, because they decrypt with no RPC role. To read one, fetch it with a client without transforms, and call `AesGcmEncryption.DecodeAsync` with a `MessageContext` whose `RpcRole` is `RpcRole.Request` and whose `RpcQueue` is the queue of the server.

The encryption does not authenticate:

- the exchange and routing key, thus dead-lettered messages decrypt correctly, except RPC requests (see above)
- the reply-to, because the broker rewrites it for direct reply-to
- the timestamp and the expiration, because a broker can change them
- the other properties and headers

The encryption cannot detect a replay: a message that is published again unchanged to the same queue decrypts again. If a consumer must not act twice on the same message, it has to deduplicate, for example by message ID.

Add the encryption after the compression, because ciphertext does not compress. A transform that you add after the encryption must not change the authenticated values. If it does, for example a `GzipTransform` with `CompressAll` that sets the content encoding, the publish fails with `InvalidOperationException`.

To rotate keys, use a `StaticKeyRing` or your own `IEncryptionKeyProvider`, for example a key management service:

```csharp
var keys = new StaticKeyRing("key-2026-12", oldKey).Add("key-2027-01", newKey);
keys.CurrentKeyId = "key-2027-01"; // new messages use the new key; old messages still decrypt
```

A key must be 32 bytes. If a provider returns another length, the publish fails with `InvalidOperationException`, and a consumer handles the message like one with an unknown key ID. Each message gets a random 96-bit nonce, so rotate a key before it has encrypted 2^32 messages (NIST SP 800-38D), counted over all publishers that share it: that is 50 days at 1000 messages per second. `GetKeyAsync` runs for every message, so your own provider can count them.

## Tracing and metrics

The high-level client writes spans to an `ActivitySource` and metrics to a `Meter`, both named `CloudAMQP.AmqpClient`. They follow the OpenTelemetry semantic conventions for messaging and RabbitMQ, version 1.45.0. To export them with the OpenTelemetry SDK (package `OpenTelemetry.Extensions.Hosting`):

```csharp
builder.Services.AddOpenTelemetry()
    .WithTracing(tracing => tracing.AddSource("CloudAMQP.AmqpClient"))
    .WithMetrics(metrics => metrics.AddMeter("CloudAMQP.AmqpClient"));
```

| Span | Kind | Covers |
|---|---|---|
| `publish <exchange>` | Producer | `PublishAsync` until the confirm, `PublishAndForgetAsync` until the message is buffered. To the default exchange, the name has the routing key. |
| `process <queue>` | Consumer | A subscription handler, and the ack or reject after it |
| `process <queue>` | Server | The handler of `RpcServerAsync`, and the reply |
| `receive <queue>` | Client | `GetAsync` |
| `call <queue>` | Client | `RpcCallAsync`, until the reply |

The spans have the attributes `messaging.system.name` (`rabbitmq`), `messaging.operation.name`, `messaging.operation.type`, `messaging.destination.name` (exchange, routing key and, on consume, queue, joined with `:`), `rabbitmq.destination.routing_key`, `messaging.message.id`, `messaging.message.conversation_id` (the correlation ID), `server.address` and `server.port`. The spans of a received message also have `rabbitmq.message.delivery_tag` and `messaging.message.body.size`, and a `process` span has `amqp.client.settle.outcome`: `ack`, `reject` or `requeue`, unless the handler settled the message itself. A span that fails has the status Error and `error.type`, the name of the exception type.

A publish and an RPC call add the trace context to the message headers, with `DistributedContextPropagator.Current`: by default `traceparent`, `tracestate` and `baggage`. A header that the message already has is kept. The `process` span is a child of the context in the headers, so a trace goes from the publisher to the handler. The `receive` span of `GetAsync` is a child of the current span of the caller, with a link to the publisher. A `GetAsync` that finds the queue empty makes no span and no measurement. Messages from `ConsumeAsync` get no span. A message without trace headers starts a new trace, also when you subscribed inside a span.

`AesGcmEncryption` does not encrypt or authenticate these headers. Anyone who can read the message can read the trace context, and it can be changed in transit without the decryption failing.

| Metric | Type | Unit | Records |
|---|---|---|---|
| `messaging.client.sent.messages` | Counter | `{message}` | Publishes and RPC calls, with `error.type` when they failed |
| `messaging.client.operation.duration` | Histogram | `s` | Duration of a publish (until the confirm for `PublishAsync`), `GetAsync` and an RPC call |
| `messaging.client.consumed.messages` | Counter | `{message}` | Messages given to a handler, `GetAsync` or `ConsumeAsync` |
| `messaging.process.duration` | Histogram | `s` | Duration of a subscription or RPC server handler, with the ack or reject |
| `amqp.client.publish.confirms` | Counter | `{confirm}` | Confirms of `PublishAsync`, with `amqp.client.confirm.outcome`: `ack` or `nack`. The broker acks a returned message. |
| `amqp.client.publish.returns` | Counter | `{return}` | Messages of `PublishAsync` and `PublishAndForgetAsync` with `mandatory` that the broker returned |
| `amqp.client.settled.messages` | Counter | `{message}` | Acks and rejects that the client sends itself, not those of your handler, with `amqp.client.settle.outcome`: `ack`, `reject` or `requeue` |
| `amqp.client.decode.errors` | Counter | `{error}` | Messages that the client could not decrypt, decompress or read, with `error.type` |
| `amqp.client.reconnects` | Counter | `{reconnect}` | Reconnects after a connection loss |

The metrics have the attributes `messaging.system.name`, `server.address`, `server.port` and, where it applies, `messaging.operation.name`. They do not have the destination, because its routing key can take many values.

When nothing listens to the source and the meter, the client does not create spans, does not add headers and does not allocate more memory. The low-level `AmqpConnection` and `AmqpChannel` write no spans or metrics.

## Native AOT and trimming

The library is compatible with trimming and Native AOT. Strings and bytes need no setup.

A trimmed app or a Native AOT app turns off reflection in System.Text.Json. In such an app, the client can publish and parse an object only if you give it a source-generated `JsonSerializerContext` that has the type:

```csharp
using System.Text.Json;
using System.Text.Json.Serialization;
using CloudAMQP.Amqp;

var codecs = new MessageCodecs()
    .AddSerializer(new JsonMessageSerializer(AppJsonContext.Default.Options));

await using var client = new AmqpClient("amqp://localhost", new ClientOptions { Codecs = codecs });

record Order(int Id, string Item);

[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)] // camelCase, as without a context
[JsonSerializable(typeof(Order))]
partial class AppJsonContext : JsonSerializerContext;
```

Add each type that you publish or parse to the context, also the request and reply types of RPC. If the context does not have the type, `PublishAsync` throws `NotSupportedException` and `Parse<T>` throws `MessageDecodeException`.

A `Message` from the low-level API has no client. In such an app, its `Parse<T>` can read only strings and bytes. To read an object, deserialize `msg.Body` with your context.

## Low-level API

```csharp
await using AmqpConnection conn = await AmqpConnection.ConnectAsync("amqp://localhost");
AmqpChannel ch = await conn.OpenChannelAsync();

QueueDeclareResult q = await ch.QueueDeclareAsync();
await ch.BasicPublishConfirmAsync("hello"u8.ToArray(), exchange: "", routingKey: q.QueueName);

Message? msg = await ch.BasicGetAsync(q.QueueName, noAck: true);

await ch.BasicQosAsync(prefetchCount: 100);
AmqpConsumer consumer = await ch.BasicConsumeAsync(q.QueueName);
await foreach (Message m in consumer.ReadAllAsync())
    await m.AckAsync();
```

Where you do not give `durable`, `exclusive` or `autoDelete`, `QueueDeclareAsync` follows the name, like `QueueOptions` of the high-level client. A queue with a name is durable, not exclusive and not auto-delete. A queue that the broker names (an empty name) is not durable, exclusive and auto-delete, so it goes away with its connection. A value that you give always wins.

`CloseAsync` waits for the broker's close-ok: a connection at most 5 seconds, a channel at most 30 seconds. Its `CancellationToken` ends the wait earlier, and the connection or the channel is closed anyway. A connection then closes its socket at once and `CloseAsync` returns. A channel throws `OperationCanceledException`, as it throws `TimeoutException` after the 30 seconds, and its ID is not used again on that connection. If the cancel comes while the close waits for room in a full write buffer, the client sends channel.close when the buffer has room, and the ID is free again after the broker's close-ok.

After a cancel, `AmqpConsumer.Completion` completes after your code reads all the buffered messages, not when the broker stops the consumer.

When the channel or the connection closes, also after a cancel, the consumer drops the buffered messages that need an ack, because the broker delivers them again. `Completion` then ends immediately: it fails with the close, or ends as the cancel did if the consumer was already cancelled. A no-ack consumer keeps its buffered messages.

If the client cannot decode the headers of a message, for example because they are nested more than 32 levels deep, the message arrives with `PropertiesError` set and with `Properties.Headers` null. The other properties and the body are unchanged, and the connection stays open. If the properties are broken outside the headers table, `Properties` is empty. Check `PropertiesError` before you use the properties. `AmqpClient` handles such a message as one that cannot be decoded (see [Handler errors and undecodable messages](#handler-errors-and-undecodable-messages)).

The limit of 32 levels also applies to what the client sends. A publish with headers that are nested deeper, or a declare, bind, unbind or consume with arguments that are nested deeper, throws `ArgumentException` and sends nothing.

All public members are thread safe. On 1 channel, synchronous methods (declare, bind, get) run one at a time. Publishes, acks and consumers on 1 channel can run at the same time.

### Only in the low-level API

- Transactions: `TxSelectAsync`, `TxCommitAsync` and `TxRollbackAsync`.
- `BasicRecoverAsync` asks the broker to deliver the unacked messages of the channel again.
- Publisher confirms for each channel: `BasicPublishConfirmAsync` turns on confirm mode on its channel the first time, or call `ConfirmSelectAsync`. `UnconfirmedCount` is the number of publishes that wait for a confirm.
- `AmqpConnection.UpdateSecretAsync` sends a new password or token on the open connection. `AmqpClient` does this itself with a `CredentialsProvider`.
- `AmqpConsumer.Reader` is the `ChannelReader<Message>` of a consumer, for code that does not use `ReadAllAsync`.
- A passive declare (`passive: true`) checks that a queue or exchange exists without creating it.

### Mandatory publishes

With `mandatory: true`, the broker returns a message that it cannot route to a queue (basic.return), and then confirms it. The channel raises `MessageReturned` for each returned message. `BasicPublishConfirmAsync` and `WaitForConfirmsAsync` return only after the tasks of the `MessageReturned` handlers of the returns that came before the confirm have completed.

```csharp
ch.MessageReturned += (r, cancellationToken) =>
{
    Console.WriteLine($"Returned: {r.ReplyCode} {r.ReplyText} {r.RoutingKey}");
    return Task.CompletedTask;
};
try
{
    await ch.BasicPublishConfirmAsync(body, exchange: "", routingKey: "orders", mandatory: true);
}
catch (PublishReturnedException e)
{
    // No queue is bound for the routing key: e.ReplyCode is 312 (NO_ROUTE)
}
```

A basic.return does not say which publish it belongs to. It has the exchange and the routing key of the publish, and the broker sends it before the confirm of that publish. Thus the client knows the publish when exactly 1 unconfirmed mandatory publish on the channel has the exchange and the routing key of the return. Then `BasicPublishConfirmAsync` throws `PublishReturnedException` with the reply code and text, the exchange and the routing key.

If more than 1 had them when the return arrived, the returned publish completes normally, and only the `MessageReturned` handler tells about the return. Thus concurrent mandatory publishes with the same exchange and routing key need a `MessageReturned` handler. `WaitForConfirmsAsync` does not count returned messages. The high-level `AmqpClient` publishes with `mandatory` only when you ask for it, and matches each return to its `PublishAsync` call by a header (see [Unroutable messages](#unroutable-messages)).

### Events

1 event loop for each connection runs the handlers of `AmqpConnection.Blocked` and `Unblocked`, and of `AmqpChannel.MessageReturned` and `Closed`. A handler gets a `CancellationToken` as its last argument and returns a `Task`. A handler that has nothing to await returns `Task.CompletedTask`. The loop runs the handlers one at a time, in the order the broker sent the frames, on the thread pool. It awaits the task of each handler before it runs the next one, and runs the handlers of one event in the order they subscribed. Thus `Unblocked` runs after the task of the `Blocked` handler has completed, and `Closed` runs after the events that came before the close. The loop ends after the connection is closed and the queued events have run.

```csharp
ch.Closed += (channel, reason, cancellationToken) =>
{
    Console.WriteLine($"Channel {channel.Id} closed: {reason.Message}");
    return Task.CompletedTask;
};
// BasicPublishAsync does not wait for a confirm: a handler must not await a confirm of a channel of the same connection
ch.MessageReturned += async (returned, cancellationToken) =>
    await ch.BasicPublishAsync(returned.Body, "", "unroutable", cancellationToken: cancellationToken);
```

The token is cancelled when the connection has closed. Pass it on to what the handler awaits, so that a close of the connection releases the handler. The close does not wait for the handlers: the token releases them on the thread pool, and `CloseAsync` can return and `Completion` can complete while a handler still runs. A handler that runs after the connection has closed gets a token that is already cancelled. Expect that in a `Closed` handler when the connection closes. The token can be used after `DisposeAsync` too.

A handler whose task does not complete holds up the later events of the connection, and the confirms on every channel that has a return queued behind it. So a handler must not await a confirm of a channel of the same connection, or another event of it. A confirm of the handler's own channel waits for the handler, so the handler waits forever. A confirm of another channel does the same when that channel has a return queued behind the handler, for example the return of a mandatory publish that the handler itself made there. A close of the channel does not release the handler, because the close of the confirms also waits behind it. A close of the connection releases it only if the handler passed its token on.

If a handler throws an exception, or its task fails, the client runs the next handlers and events. It logs the exception to `ConnectionOptions.Logger`. `AmqpClient` sets that logger to `ClientOptions.Logger` when it is not set. Without a logger, the client writes the exception to `System.Diagnostics.Trace`, where it is visible only with a `TraceListener` configured. A handler that is cancelled through its token is not reported.

## Reference

### Exceptions

The exception classes of the library derive from `AmqpException`. The client also throws .NET exceptions, such as `ArgumentException`, `TimeoutException`, `OperationCanceledException` and, on a connect, `SocketException` (see [Connect failures](#connect-failures)).

- `AmqpException`: the base class. Thrown as it is when the broker does not offer PLAIN authentication.
  - `ConnectionClosedException`: the connection is closed, by the broker, the client or a network error. `ReplyCode` is 0 after a network error.
    - `TlsAuthenticationException`: the TLS handshake failed (see [TLS](#tls)).
  - `ChannelClosedException`: the channel is closed, often by the broker because of an error, for example 404 (NOT_FOUND).
    - `PublishOutcomeUnknownException`: the publish channel closed after the message was sent and before the broker confirmed it (see [When a publish closes the channel](#when-a-publish-closes-the-channel)).
  - `PublishReturnedException`: the broker returned a mandatory message (see [Unroutable messages](#unroutable-messages)).
  - `PublishNackedException`: the broker nacked a message (see [Nacked messages](#nacked-messages)).
  - `ConsumerCancelledException`: the broker cancelled a consumer, for example because its queue was deleted. `Subscription.Completion` fails with it, and a `ConsumeAsync` loop throws it.
  - `MessageDecodeException`: the properties or the body of a message could not be decoded, decrypted or deserialized (see [Handler errors and undecodable messages](#handler-errors-and-undecodable-messages)).
  - `AmqpProtocolException`: the peer broke the AMQP protocol.

Catch a derived exception before its base class.

### Header and argument values

The values in `MessageProperties.Headers`, in the `arguments` of a declare, bind or consume, and in `AmqpConnection.ServerProperties` are AMQP field values. The client uses the type tags of RabbitMQ and LavinMQ. It maps them to .NET types in the same way in the high-level and the low-level API:

| AMQP field type | Tag | You receive | You can send |
|---|---|---|---|
| Long string | `S` | `string` | `string` |
| Boolean | `t` | `bool` | `bool` |
| Signed 8-bit integer | `b` | `sbyte` | `sbyte` |
| Unsigned 8-bit integer | `B` | `byte` | `byte` |
| Signed 16-bit integer | `s` | `short` | `short` |
| Unsigned 16-bit integer | `u` | `ushort` | `ushort` |
| Signed 32-bit integer | `I` | `int` | `int` |
| Unsigned 32-bit integer | `i` | `uint` | `uint` |
| Signed 64-bit integer | `l` | `long` | `long` |
| 32-bit float | `f` | `float` | `float` |
| 64-bit float | `d` | `double` | `double` |
| Decimal | `D` | `decimal` | `decimal` |
| Timestamp | `T` | `DateTimeOffset` | `DateTimeOffset`, `DateTime` |
| Byte array | `x` | `byte[]` | `byte[]`, `ReadOnlyMemory<byte>` |
| Table | `F` | `Dictionary<string, object?>` | `IDictionary<string, object?>`, `IReadOnlyDictionary<string, object?>` |
| Array | `A` | `object?[]` | Any other `IEnumerable`, for example `object?[]` or `List<int>` |
| No value | `V` | `null` | `null` |

What you receive:

- A long string is a `string`, decoded as UTF-8. RabbitMQ.Client gives a `byte[]` for it. Bytes that are not valid UTF-8 become U+FFFD and are lost, so a publisher must send binary data as a byte array (`x`).
- A number keeps its width and sign. A header that one publisher sends as `int` and another as `long` arrives with 2 different types, so use `Convert.ToInt64(value)` and not a cast if you do not control the publisher.
- Tables and arrays are new objects on each message, also when they are nested. For example, `x-death` is an `object?[]` of `Dictionary<string, object?>`.
- A timestamp has whole seconds and is in UTC. A value outside the range of `DateTimeOffset` becomes the nearest value in that range.
- The client also reads the tag `L` as a `long` and the tag `U` as a `short`, and never sends them. py-amqp sends `L` for an integer outside the 32-bit range. LavinMQ passes both tags on as they are. RabbitMQ changes `L` to `l`, and closes the connection of a publisher that sends `U`.
- A value with another type tag cannot be decoded, and neither can a decimal with a scale over 28. The headers of that message are then null and `PropertiesError` is set (see [Low-level API](#low-level-api) and [Handler errors and undecodable messages](#handler-errors-and-undecodable-messages)).

What you can send:

- The .NET type picks the tag: `1` is sent as a signed 32-bit integer and `1L` as a signed 64-bit integer.
- A value of another type throws `NotSupportedException`, and nothing is sent. Such types are `ulong`, `char`, `Guid`, `TimeSpan`, enums and `Memory<byte>`. Convert the value first. A nested table must have `object?` values. Another dictionary, such as `Dictionary<string, string>`, is sent as an array of its entries: it throws `NotSupportedException`, or is sent as an empty array when it is empty.
- A collection of bytes that is not a `byte[]` or a `ReadOnlyMemory<byte>`, for example a `List<byte>`, is sent as an array of unsigned 8-bit integers.
- A `decimal` is sent as a scale and a 32-bit integer. A value whose digits without the decimal point do not fit in an `int`, for example `0.3333333333`, throws `ArgumentOutOfRangeException`.
- A timestamp is sent in whole seconds, without the fraction. A `DateTime` is converted to UTC first, and one with `DateTimeKind.Unspecified` counts as local time.
- A key can be at most 255 bytes in UTF-8, and tables and arrays can be nested 32 levels deep. More throws `ArgumentException`.

### URI parameters

| Parameter | Default | Description |
|---|---|---|
| `heartbeat` | value from the broker | Heartbeat interval in seconds. Use `0` to turn off heartbeats. If the client gets no data for 2 intervals, it closes the connection. |
| `frame_max` | 131072 | Maximum frame size in bytes. |
| `channel_max` | 2048 | Maximum number of channels. |
| `connection_name` or `name` | process name | Name that the broker management UI shows. |
| `verify_peer` | `true` | Use `false` to skip TLS certificate verification. `AmqpClient` then logs a warning when it starts, unless `ConnectionOptions.CertificateValidation` is set. |
| `connect_timeout` | 30 | Seconds for TCP, TLS and the AMQP handshake. Can have a fraction. At most about 49.7 days. |
| `keepalive` | `60:10:3` | TCP keepalive `idle:interval:count`. Idle time and interval are 1 to 32767 seconds, the count is 1 to 127. Use `0` to turn it off. |
| `max_message_size` | 134217728 | Largest message body in bytes that the client takes from the broker, 128 MiB by default like the limit of LavinMQ. The client checks the size when the header of a message arrives, before it allocates the body, and closes the connection with 501 FRAME_ERROR if the message is larger, so the broker logs the reason. With `AmqpClient`, such a message is redelivered first after every reconnect, so the connection loops: if you raise the broker's `max_message_size`, raise this too. |

## Performance

The write path does not allocate memory and does not use locks that wait. 1 writer task sends all the frames that publishers, acks and channels add, and puts them into large socket writes. If more than `ConnectionOptions.MaxPendingWriteBytes` (4 MiB by default) are not sent yet, publishers wait. The read path parses frames from `System.IO.Pipelines` buffers and reuses the strings for exchange, routing key and consumer tag.

The results below are from `dotnet run -c Release --project benchmarks/AmqpClient.Benchmarks -- throughput`: 200,000 messages of 16 bytes, LavinMQ on localhost, .NET 10, compared with RabbitMQ.Client 7.3.0. Each number is the median of 3 runs.

| Scenario | CloudAMQP.AmqpClient | RabbitMQ.Client |
|---|---|---|
| Publish, no confirms | 2,580,000 msg/s, 1 B/msg | 352,000 msg/s, 420 B/msg |
| Publish, confirm each, 64 concurrent | 436,000 msg/s, 1 B/msg | 241,000 msg/s, 1,441 B/msg |
| Consume and ack | 1,010,000 msg/s, 290 B/msg | 181,000 msg/s, 1,377 B/msg |

The broker sets the limit for most of these numbers. Do your own measurements with your workload.

## License

Apache 2.0

## Contributing

See [CONTRIBUTING.md](https://github.com/cloudamqp/amqp-client.net/blob/main/CONTRIBUTING.md) for how to build, test and check changes.
