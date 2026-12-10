using System.Collections.Concurrent;
using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.HighLevel;

public class CodecTests
{
    private const string Secret = "attack at dawn";

    /// <summary>Fetches the body as the broker stores it, without the client's codecs.</summary>
    private static async Task<Message> RawGetAsync(string queue)
    {
        await using var connection = await AmqpConnection.ConnectAsync(Broker.Uri, Wait.Ct);
        var channel = await connection.OpenChannelAsync(Wait.Ct);
        Message? message = null;
        await Wait.UntilAsync(
            async () =>
                (message = await channel.BasicGetAsync(queue, noAck: true, Wait.Ct)) is not null,
            $"a message on {queue}"
        );
        return message!;
    }

    private static async Task<(AmqpQueue Queue, AmqpQueue DeadLetters)> DeadLetteredQueueAsync(
        AmqpClient client,
        Names names
    )
    {
        var dlq = await client.QueueAsync(names.Queue("codec-dlq"), cancellationToken: Wait.Ct);
        var queue = await client.QueueAsync(
            names.Queue("codec"),
            new QueueOptions
            {
                Arguments = new Dictionary<string, object?>
                {
                    ["x-dead-letter-exchange"] = "",
                    ["x-dead-letter-routing-key"] = dlq.Name,
                },
            },
            Wait.Ct
        );
        return (queue, dlq);
    }

    private static void AssertEncrypted(Message raw, string keyId = "k1")
    {
        Assert.False(Bytes.Contains(raw.Body, Secret));
        Assert.Equal(
            AesGcmEncryption.Algorithm,
            raw.Properties.Headers![AesGcmEncryption.AlgorithmHeader]
        );
        Assert.Equal(keyId, raw.Properties.Headers![AesGcmEncryption.KeyIdHeader]);
    }

    [Fact]
    public async Task Encryption_stores_ciphertext_and_a_subscriber_with_the_key_gets_plaintext()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        var queue = await client.QueueAsync(names.Queue("encrypted"), cancellationToken: Wait.Ct);

        await queue.PublishAsync(Secret, cancellationToken: Wait.Ct);
        AssertEncrypted(await RawGetAsync(queue.Name));

        await queue.PublishAsync(Secret, cancellationToken: Wait.Ct);
        Assert.Equal(Secret, (await queue.GetAsync(noAck: true, Wait.Ct))!.BodyString);

        await using var consumer = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        var received = Wait.Signal<Message>();
        await consumer.SubscribeAsync(
            queue.Name,
            m =>
            {
                received.TrySetResult(m);
                return Task.CompletedTask;
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync(Secret, cancellationToken: Wait.Ct);

        var message = await Wait.For(received.Task);
        Assert.Equal(Secret, message.BodyString);
        Assert.Equal("text/plain", message.Properties.ContentType);
    }

    [Theory]
    [InlineData("wrong key")]
    [InlineData("plaintext")]
    public async Task Undecryptable_messages_are_dead_lettered_once_and_reported(string scenario)
    {
        await using var names = new Names();
        MessageCodecs publisherCodecs =
            scenario == "plaintext" ? new MessageCodecs() : Clients.Encrypted(1);
        await using var publisher = await Clients.StartAsync(
            options: new ClientOptions { Codecs = publisherCodecs }
        );
        await using var consumer = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(2) }
        );
        var (queue, dlq) = await DeadLetteredQueueAsync(consumer, names);
        int handled = 0;
        var errors = new ConcurrentQueue<Exception>();
        await queue.SubscribeAsync(
            _ =>
            {
                Interlocked.Increment(ref handled);
                return Task.CompletedTask;
            },
            new SubscribeOptions
            {
                OnError = (_, e) =>
                {
                    errors.Enqueue(e);
                    return Task.CompletedTask;
                },
            },
            Wait.Ct
        );

        await publisher.PublishAsync(Secret, "", queue.Name, cancellationToken: Wait.Ct);

        await Wait.UntilAsync(
            async () => (await consumer.PassiveDeclareAsync(dlq.Name)).MessageCount == 1,
            "the dead-lettered message"
        );
        await Task.Delay(200, Wait.Ct);
        Assert.IsType<MessageDecodeException>(Assert.Single(errors));
        Assert.Equal(0, Volatile.Read(ref handled));
        Message raw = await RawGetAsync(dlq.Name);
        if (scenario == "plaintext")
            Assert.Equal(Secret, raw.BodyString);
        else
            AssertEncrypted(raw);
    }

    [Fact]
    public async Task A_key_ring_decrypts_messages_encrypted_with_an_old_key()
    {
        await using var names = new Names();
        await using var oldPublisher = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1, "old") }
        );
        var ring = new StaticKeyRing("new", Clients.Key(2)).Add("old", Clients.Key(1));
        await using var client = await Clients.StartAsync(
            options: new ClientOptions
            {
                Codecs = new MessageCodecs().AddTransform(new AesGcmEncryption(ring)),
            }
        );
        var queue = await client.QueueAsync(names.Queue("key-ring"), cancellationToken: Wait.Ct);

        await oldPublisher.PublishAsync(Secret, "", queue.Name, cancellationToken: Wait.Ct);
        await queue.PublishAsync(Secret, cancellationToken: Wait.Ct);

        Assert.Equal(Secret, (await queue.GetAsync(noAck: true, Wait.Ct))!.BodyString);
        Assert.Equal(Secret, (await queue.GetAsync(noAck: true, Wait.Ct))!.BodyString);
        await queue.PublishAsync(Secret, cancellationToken: Wait.Ct);
        AssertEncrypted(await RawGetAsync(queue.Name), "new");
    }

    [Fact]
    public async Task Gzip_then_encryption_compresses_encrypts_and_round_trips()
    {
        await using var names = new Names();
        string large = string.Concat(Enumerable.Repeat(Secret + " ", 1000));
        var codecs = new MessageCodecs()
            .AddTransform(new GzipTransform { CompressAll = true })
            .AddTransform(new AesGcmEncryption("k1", Clients.Key(1)));
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = codecs }
        );
        var queue = await client.QueueAsync(names.Queue("gzip-aes"), cancellationToken: Wait.Ct);

        await queue.PublishAsync(large, cancellationToken: Wait.Ct);
        Message raw = await RawGetAsync(queue.Name);
        AssertEncrypted(raw);
        Assert.Equal("gzip", raw.Properties.ContentEncoding);
        Assert.True(raw.Body.Length < large.Length / 10, $"{raw.Body.Length} bytes on the wire");

        var received = Wait.Signal<string>();
        await queue.SubscribeAsync(
            m =>
            {
                received.TrySetResult(m.BodyString);
                return Task.CompletedTask;
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync(large, cancellationToken: Wait.Ct);
        Assert.Equal(large, await Wait.For(received.Task));
    }

    [Fact]
    public async Task Json_with_encryption_round_trips_objects()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        var queue = await client.QueueAsync(names.Queue("json-aes"), cancellationToken: Wait.Ct);
        var order = new Order(99, Secret);

        await queue.PublishAsync(order, cancellationToken: Wait.Ct);
        Message raw = await RawGetAsync(queue.Name);
        AssertEncrypted(raw);
        Assert.Equal("application/json", raw.Properties.ContentType);
        Assert.False(Bytes.Contains(raw.Body, "orderId"));

        var received = Wait.Signal<Order?>();
        await queue.SubscribeAsync(
            m =>
            {
                received.TrySetResult(m.Parse<Order>());
                return Task.CompletedTask;
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync(order, cancellationToken: Wait.Ct);
        Assert.Equal(order, await Wait.For(received.Task));
    }

    [Fact]
    public async Task ConsumeAsync_dead_letters_undecryptable_messages_and_yields_the_rest()
    {
        await using var names = new Names();
        await using var plain = await Clients.StartAsync();
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        var (queue, dlq) = await DeadLetteredQueueAsync(client, names);

        await plain.PublishAsync("not encrypted", "", queue.Name, cancellationToken: Wait.Ct);
        await queue.PublishAsync(Secret, cancellationToken: Wait.Ct);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        timeout.CancelAfter(Wait.Timeout);
        await foreach (Message message in queue.ConsumeAsync(cancellationToken: timeout.Token))
        {
            Assert.Equal(Secret, message.BodyString);
            await message.AckAsync(Wait.Ct);
            break;
        }
        Assert.Equal("not encrypted", (await RawGetAsync(dlq.Name)).BodyString);
    }

    [Fact]
    public async Task GetAsync_drops_a_message_it_cannot_decode()
    {
        await using var names = new Names();
        await using var plain = await Clients.StartAsync();
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        var queue = await plain.QueueAsync(names.Queue("undecodable"), cancellationToken: Wait.Ct);
        await queue.PublishAsync("not encrypted", cancellationToken: Wait.Ct);

        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            client.GetAsync(queue.Name, cancellationToken: Wait.Ct)
        );

        await Wait.UntilAsync(
            async () => await Mgmt.QueueCountAsync(queue.Name, "messages") == 0,
            "the broker to drop the message"
        );
    }

    [Fact]
    public async Task An_encrypted_rpc_request_is_not_accepted_as_a_plain_message()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        var requests = await client.QueueAsync(
            names.Queue("rpc-requests"),
            cancellationToken: Wait.Ct
        );
        var plain = await client.QueueAsync(names.Queue("plain"), cancellationToken: Wait.Ct);
        Task<Message> call = client.RpcCallAsync(
            requests.Name,
            Secret,
            TimeSpan.FromSeconds(1),
            cancellationToken: Wait.Ct
        );
        Message request = await RawGetAsync(requests.Name);
        await Assert.ThrowsAsync<TimeoutException>(() => call);
        AssertEncrypted(request);

        await using var connection = await AmqpConnection.ConnectAsync(Broker.Uri, Wait.Ct);
        var channel = await connection.OpenChannelAsync(Wait.Ct);
        await channel.BasicPublishAsync(
            request.Body,
            "",
            plain.Name,
            request.Properties with
            {
                Expiration = null,
            },
            cancellationToken: Wait.Ct
        );
        await Wait.UntilAsync(
            async () => (await client.PassiveDeclareAsync(plain.Name)).MessageCount == 1,
            "the moved request"
        );

        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            client.GetAsync(plain.Name, cancellationToken: Wait.Ct)
        );
    }

    [Fact]
    public async Task A_dead_lettered_rpc_request_decrypts_only_as_a_request_to_its_queue()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        var (queue, dlq) = await DeadLetteredQueueAsync(client, names);
        await client.RpcServerAsync<string, string>(
            queue.Name,
            _ => throw new InvalidOperationException("handler failed"),
            cancellationToken: Wait.Ct
        );
        await Assert.ThrowsAsync<TimeoutException>(() =>
            client.RpcCallAsync(
                queue.Name,
                Secret,
                TimeSpan.FromMilliseconds(500),
                cancellationToken: Wait.Ct
            )
        );
        Message request = await RawGetAsync(dlq.Name);
        AssertEncrypted(request);

        var aes = new AesGcmEncryption("k1", Clients.Key(1));
        var context = new MessageContext(request.Properties, request.Exchange, request.RoutingKey);
        await Assert.ThrowsAsync<MessageDecodeException>(() =>
            aes.DecodeAsync(request.Body, context, Wait.Ct).AsTask()
        );
        ReadOnlyMemory<byte> body = await aes.DecodeAsync(
            request.Body,
            context with
            {
                RpcRole = RpcRole.Request,
                RpcQueue = queue.Name,
            },
            Wait.Ct
        );
        Assert.Equal(Secret, Encoding.UTF8.GetString(body.Span));
    }

    [Fact]
    public async Task A_timeout_in_a_transform_requeues_the_message_and_the_worker_goes_on()
    {
        await using var names = new Names();
        int decodes = 0;
        var codecs = new MessageCodecs().AddTransform(
            new HookTransform(decode: _ =>
                Interlocked.Increment(ref decodes) <= 4
                    ? throw new TaskCanceledException("key service timed out")
                    : Task.CompletedTask
            )
        );
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = codecs }
        );
        client.DecodeRetryDelay = TimeSpan.FromMilliseconds(10);
        var (queue, dlq) = await DeadLetteredQueueAsync(client, names);
        var handled = new ConcurrentQueue<string>();
        var errors = new ConcurrentQueue<Exception>();
        await queue.SubscribeAsync(
            m =>
            {
                handled.Enqueue(m.BodyString);
                return Task.CompletedTask;
            },
            new SubscribeOptions
            {
                OnError = (_, e) =>
                {
                    errors.Enqueue(e);
                    return Task.CompletedTask;
                },
            },
            Wait.Ct
        );

        await queue.PublishAsync("one", cancellationToken: Wait.Ct);
        await queue.PublishAsync("two", cancellationToken: Wait.Ct);

        await Wait.UntilAsync(() => handled.Count == 2, "both messages handled");
        Assert.Equal(["one", "two"], handled.Order());
        Assert.Equal(4, errors.Count);
        Assert.All(errors, e => Assert.IsType<TaskCanceledException>(e));
        Assert.Equal(0u, (await client.PassiveDeclareAsync(dlq.Name)).MessageCount);
    }

    [Theory]
    [InlineData(typeof(TimeoutException))]
    [InlineData(typeof(JsonException))]
    public async Task A_key_provider_failure_requeues_the_message_until_the_provider_answers(
        Type failure
    )
    {
        await using var names = new Names();
        await using var publisher = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        await using var consumer = await Clients.StartAsync(
            options: new ClientOptions
            {
                Codecs = new MessageCodecs().AddTransform(
                    new AesGcmEncryption(new Kms(3, failure))
                ),
            }
        );
        consumer.DecodeRetryDelay = TimeSpan.FromMilliseconds(10);
        var (queue, dlq) = await DeadLetteredQueueAsync(consumer, names);
        var errors = new ConcurrentQueue<Exception>();
        var received = Wait.Signal<Message>();
        await queue.SubscribeAsync(
            m =>
            {
                received.TrySetResult(m);
                return Task.CompletedTask;
            },
            new SubscribeOptions
            {
                OnError = (_, e) =>
                {
                    errors.Enqueue(e);
                    return Task.CompletedTask;
                },
            },
            Wait.Ct
        );

        await publisher.PublishAsync(Secret, "", queue.Name, cancellationToken: Wait.Ct);

        Message message = await Wait.For(received.Task);
        Assert.Equal(Secret, message.BodyString);
        Assert.True(message.Redelivered);
        Assert.Equal(3, errors.Count);
        Assert.All(errors, e => Assert.IsType(failure, e));
        Assert.Equal(0u, (await consumer.PassiveDeclareAsync(dlq.Name)).MessageCount);
    }

    [Fact]
    public async Task A_subscription_stopped_while_it_waits_to_requeue_leaves_the_message_queued()
    {
        await using var names = new Names();
        await using var publisher = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        await using var consumer = await Clients.StartAsync(
            options: new ClientOptions
            {
                Codecs = new MessageCodecs().AddTransform(
                    new AesGcmEncryption(new Kms(int.MaxValue))
                ),
            }
        );
        consumer.DecodeRetryDelay = TimeSpan.FromMinutes(1);
        var queue = await consumer.QueueAsync(
            names.Queue("stop-in-backoff"),
            cancellationToken: Wait.Ct
        );
        int errors = 0;
        Subscription subscription = await queue.SubscribeAsync(
            _ => Task.CompletedTask,
            new SubscribeOptions
            {
                OnError = (_, _) =>
                {
                    Interlocked.Increment(ref errors);
                    return Task.CompletedTask;
                },
            },
            Wait.Ct
        );

        await publisher.PublishAsync(Secret, "", queue.Name, cancellationToken: Wait.Ct);
        await Wait.UntilAsync(() => Volatile.Read(ref errors) == 1, "the failed decode");
        await Task.Delay(200, Wait.Ct);
        Assert.Equal(1, Volatile.Read(ref errors));
        await Wait.For(subscription.CancelAsync());

        await Wait.UntilAsync(
            async () => (await consumer.PassiveDeclareAsync(queue.Name)).MessageCount == 1,
            "the requeued message"
        );
    }

    [Fact]
    public async Task The_wait_before_a_requeue_doubles_and_resets_after_a_decode()
    {
        await using var names = new Names();
        int failures = 3;
        var codecs = new MessageCodecs().AddTransform(
            new HookTransform(decode: _ =>
                Interlocked.Decrement(ref failures) >= 0
                    ? throw new TimeoutException("key service timed out")
                    : Task.CompletedTask
            )
        );
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = codecs }
        );
        client.DecodeRetryDelay = TimeSpan.FromMilliseconds(100);
        var queue = await client.QueueAsync(names.Queue("backoff"), cancellationToken: Wait.Ct);
        var clock = Stopwatch.StartNew();
        var errors = new ConcurrentQueue<TimeSpan>();
        var handled = new ConcurrentQueue<TimeSpan>();
        await queue.SubscribeAsync(
            _ =>
            {
                handled.Enqueue(clock.Elapsed);
                return Task.CompletedTask;
            },
            new SubscribeOptions
            {
                OnError = (_, _) =>
                {
                    errors.Enqueue(clock.Elapsed);
                    return Task.CompletedTask;
                },
            },
            Wait.Ct
        );

        await queue.PublishAsync("one", cancellationToken: Wait.Ct);
        await Wait.UntilAsync(() => handled.Count == 1, "the first message handled");
        Volatile.Write(ref failures, 1);
        await queue.PublishAsync("two", cancellationToken: Wait.Ct);
        await Wait.UntilAsync(() => handled.Count == 2, "the second message handled");

        TimeSpan[] e = [.. errors];
        TimeSpan[] h = [.. handled];
        Assert.Equal(4, e.Length);
        Assert.True(e[1] - e[0] >= TimeSpan.FromMilliseconds(95));
        Assert.True(e[2] - e[1] >= TimeSpan.FromMilliseconds(190));
        Assert.True(h[0] - e[2] >= TimeSpan.FromMilliseconds(380));
        Assert.InRange(h[1] - e[3], TimeSpan.FromMilliseconds(95), TimeSpan.FromMilliseconds(799));
    }

    [Fact]
    public async Task A_broker_cancel_ends_the_wait_before_a_requeue()
    {
        await using var names = new Names();
        await using var publisher = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        var kms = new Kms(int.MaxValue);
        await using var consumer = await Clients.StartAsync(
            options: new ClientOptions
            {
                Codecs = new MessageCodecs().AddTransform(new AesGcmEncryption(kms)),
            }
        );
        consumer.DecodeRetryDelay = consumer.MaxDecodeRetryDelay = TimeSpan.FromMinutes(10);
        var queue = await consumer.QueueAsync(
            names.Queue("cancel-in-backoff"),
            cancellationToken: Wait.Ct
        );
        await publisher.PublishAsync(Secret, "", queue.Name, cancellationToken: Wait.Ct);
        await publisher.PublishAsync(Secret, "", queue.Name, cancellationToken: Wait.Ct);
        Subscription subscription = await queue.SubscribeAsync(
            _ => Task.CompletedTask,
            cancellationToken: Wait.Ct
        );

        await Wait.UntilAsync(() => kms.Calls == 1, "the failed decode");
        await Task.Delay(200, Wait.Ct);
        await queue.DeleteAsync(cancellationToken: Wait.Ct);

        await Assert.ThrowsAsync<ConsumerCancelledException>(() =>
            Wait.For(subscription.Completion)
        );
    }

    [Fact]
    public async Task ConsumeAsync_goes_on_after_a_connection_loss_while_it_waits_to_requeue()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        await using var publisher = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        var kms = new Kms(1);
        await using var consumer = await Clients.StartAsync(
            proxy.Uri(),
            new ClientOptions
            {
                Codecs = new MessageCodecs().AddTransform(new AesGcmEncryption(kms)),
            }
        );
        consumer.DecodeRetryDelay = consumer.MaxDecodeRetryDelay = TimeSpan.FromMinutes(10);
        var queue = await consumer.QueueAsync(
            names.Queue("consume-cut"),
            cancellationToken: Wait.Ct
        );
        await publisher.PublishAsync(Secret, "", queue.Name, cancellationToken: Wait.Ct);

        await using var messages = queue
            .ConsumeAsync(cancellationToken: Wait.Ct)
            .GetAsyncEnumerator(Wait.Ct);
        Task<bool> next = messages.MoveNextAsync().AsTask();
        await Wait.UntilAsync(() => kms.Calls == 1, "the failed decode");
        proxy.Cut();

        Assert.True(await Wait.For(next));
        Assert.Equal(Secret, messages.Current.BodyString);
        Assert.True(messages.Current.Redelivered);
        await messages.Current.AckAsync(Wait.Ct);
    }

    [Fact]
    public async Task A_request_requeued_after_its_caller_timed_out_is_dead_lettered_not_served()
    {
        await using var names = new Names();
        await using var caller = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        await using var server = await Clients.StartAsync(
            options: new ClientOptions
            {
                Codecs = new MessageCodecs().AddTransform(new AesGcmEncryption(new Kms(1))),
            }
        );
        server.DecodeRetryDelay = TimeSpan.FromMilliseconds(600);
        var (queue, dlq) = await DeadLetteredQueueAsync(server, names);
        int errors = 0;
        int served = 0;
        await server.RpcServerAsync<string, string>(
            queue.Name,
            request =>
            {
                Interlocked.Increment(ref served);
                return Task.FromResult(request!);
            },
            new SubscribeOptions
            {
                OnError = (_, _) =>
                {
                    Interlocked.Increment(ref errors);
                    return Task.CompletedTask;
                },
            },
            cancellationToken: Wait.Ct
        );

        await Assert.ThrowsAsync<TimeoutException>(() =>
            caller.RpcCallAsync(
                queue.Name,
                Secret,
                TimeSpan.FromMilliseconds(300),
                cancellationToken: Wait.Ct
            )
        );

        await Wait.UntilAsync(
            async () => (await server.PassiveDeclareAsync(dlq.Name)).MessageCount == 1,
            "the expired request"
        );
        Assert.Equal(1, Volatile.Read(ref errors));
        Assert.Equal(0, Volatile.Read(ref served));
    }

    [Theory]
    [InlineData("tampered ciphertext", typeof(AuthenticationTagMismatchException))]
    [InlineData("invalid json", typeof(JsonException))]
    [InlineData("corrupt gzip", typeof(InvalidDataException))]
    public async Task A_bad_message_is_dead_lettered_on_the_first_delivery(
        string scenario,
        Type cause
    )
    {
        await using var names = new Names();
        await using var publisher = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        await using var consumer = await Clients.StartAsync(
            options: new ClientOptions
            {
                Codecs = new MessageCodecs()
                    .AddTransform(new GzipTransform())
                    .AddTransform(new AesGcmEncryption("k1", Clients.Key(1))),
            }
        );
        var (queue, dlq) = await DeadLetteredQueueAsync(consumer, names);
        var errors = new ConcurrentQueue<(bool Redelivered, Exception Error)>();
        await queue.SubscribeAsync(
            m =>
            {
                m.Parse<Order>();
                return Task.CompletedTask;
            },
            new SubscribeOptions
            {
                OnError = (m, e) =>
                {
                    errors.Enqueue((m.Redelivered, e));
                    return Task.CompletedTask;
                },
            },
            Wait.Ct
        );

        switch (scenario)
        {
            case "tampered ciphertext":
                var held = await consumer.QueueAsync(
                    names.Queue("held"),
                    cancellationToken: Wait.Ct
                );
                await publisher.PublishAsync(Secret, "", held.Name, cancellationToken: Wait.Ct);
                Message raw = await RawGetAsync(held.Name);
                byte[] body = raw.Body.ToArray();
                body[^1] ^= 1;
                await using (var plain = await Clients.StartAsync())
                    await plain.PublishAsync(
                        body,
                        "",
                        queue.Name,
                        raw.Properties,
                        cancellationToken: Wait.Ct
                    );
                break;
            case "invalid json":
                await publisher.PublishAsync(
                    "{not json"u8.ToArray(),
                    "",
                    queue.Name,
                    new MessageProperties { ContentType = "application/json" },
                    cancellationToken: Wait.Ct
                );
                break;
            default:
                await publisher.PublishAsync(
                    "not gzip"u8.ToArray(),
                    "",
                    queue.Name,
                    new MessageProperties
                    {
                        ContentType = "application/json",
                        ContentEncoding = "gzip",
                    },
                    cancellationToken: Wait.Ct
                );
                break;
        }

        await Wait.UntilAsync(
            async () => (await consumer.PassiveDeclareAsync(dlq.Name)).MessageCount == 1,
            "the dead-lettered message"
        );
        (bool redelivered, Exception error) = Assert.Single(errors);
        Assert.False(redelivered);
        Assert.IsType(cause, Assert.IsType<MessageDecodeException>(error).InnerException);
    }

    [Fact]
    public async Task ConsumeAsync_requeues_a_message_when_the_key_provider_fails()
    {
        await using var names = new Names();
        await using var publisher = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        await using var client = await Clients.StartAsync(
            options: new ClientOptions
            {
                Codecs = new MessageCodecs().AddTransform(new AesGcmEncryption(new Kms(3))),
            }
        );
        client.DecodeRetryDelay = TimeSpan.FromMilliseconds(10);
        var queue = await client.QueueAsync(names.Queue("consume-kms"), cancellationToken: Wait.Ct);
        await publisher.PublishAsync(Secret, "", queue.Name, cancellationToken: Wait.Ct);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        timeout.CancelAfter(Wait.Timeout);
        await foreach (Message message in queue.ConsumeAsync(cancellationToken: timeout.Token))
        {
            Assert.Equal(Secret, message.BodyString);
            Assert.True(message.Redelivered);
            await message.AckAsync(Wait.Ct);
            break;
        }
    }

    [Fact]
    public async Task GetAsync_puts_the_message_back_when_the_key_provider_fails()
    {
        await using var names = new Names();
        await using var publisher = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        await using var client = await Clients.StartAsync(
            options: new ClientOptions
            {
                Codecs = new MessageCodecs().AddTransform(new AesGcmEncryption(new Kms(1))),
            }
        );
        var queue = await client.QueueAsync(names.Queue("get-kms"), cancellationToken: Wait.Ct);
        await publisher.PublishAsync(Secret, "", queue.Name, cancellationToken: Wait.Ct);
        await Wait.UntilAsync(
            async () => (await client.PassiveDeclareAsync(queue.Name)).MessageCount == 1,
            "the published message"
        );

        await Assert.ThrowsAsync<TimeoutException>(() =>
            client.GetAsync(queue.Name, cancellationToken: Wait.Ct)
        );

        Message? again = await client.GetAsync(queue.Name, noAck: true, Wait.Ct);
        Assert.Equal(Secret, again?.BodyString);
        Assert.True(again!.Redelivered);
    }

    [Fact]
    public async Task GetAsync_drops_a_message_whose_decode_fails_again_on_the_redelivery()
    {
        await using var names = new Names();
        var codecs = new MessageCodecs().AddTransform(
            new HookTransform(decode: _ => throw new InvalidOperationException("broken"))
        );
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = codecs }
        );
        var queue = await client.QueueAsync(names.Queue("get-broken"), cancellationToken: Wait.Ct);
        await queue.PublishAsync("x", cancellationToken: Wait.Ct);
        await Wait.UntilAsync(
            async () => (await client.PassiveDeclareAsync(queue.Name)).MessageCount == 1,
            "the published message"
        );

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            client.GetAsync(queue.Name, cancellationToken: Wait.Ct)
        );
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            client.GetAsync(queue.Name, cancellationToken: Wait.Ct)
        );
        Assert.Null(await client.GetAsync(queue.Name, cancellationToken: Wait.Ct));
    }

    [Fact]
    public async Task GetAsync_cancelled_during_decode_puts_the_message_back()
    {
        await using var names = new Names();
        var decoding = Wait.Signal();
        var codecs = new MessageCodecs().AddTransform(
            new HookTransform(decode: async ct =>
            {
                decoding.TrySetResult();
                await Task.Delay(Timeout.Infinite, ct);
            })
        );
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = codecs }
        );
        var queue = await client.QueueAsync(names.Queue("get-cancel"), cancellationToken: Wait.Ct);
        await queue.PublishAsync("back", cancellationToken: Wait.Ct);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);

        Task<Message?> get = client.GetAsync(queue.Name, cancellationToken: cancel.Token);
        await Wait.For(decoding.Task);
        await cancel.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Wait.For(get));
        Message again = await RawGetAsync(queue.Name);
        Assert.Equal("back", again.BodyString);
        Assert.True(again.Redelivered);
    }

    /// <summary>
    /// A key service that fails the first <paramref name="failures"/> calls, by default with a
    /// timeout.
    /// </summary>
    private sealed class Kms(int failures, Type? failure = null) : IEncryptionKeyProvider
    {
        private int _calls;

        public int Calls => Volatile.Read(ref _calls);

        public string CurrentKeyId => "k1";

        public ValueTask<ReadOnlyMemory<byte>> GetKeyAsync(string keyId, CancellationToken ct) =>
            Interlocked.Increment(ref _calls) <= failures
                ? throw (Exception)Activator.CreateInstance(failure ?? typeof(TimeoutException))!
                : ValueTask.FromResult<ReadOnlyMemory<byte>>(Clients.Key(1));
    }
}
