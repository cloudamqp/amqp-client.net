using System.Collections.Concurrent;
using System.Text;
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
            new SubscribeOptions { OnError = (_, e) => errors.Enqueue(e) },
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
        await Assert.ThrowsAsync<TimeoutException>(() =>
            client.RpcCallAsync(
                requests.Name,
                Secret,
                TimeSpan.FromMilliseconds(100),
                cancellationToken: Wait.Ct
            )
        );
        Message request = await RawGetAsync(requests.Name);
        AssertEncrypted(request);

        await using var connection = await AmqpConnection.ConnectAsync(Broker.Uri, Wait.Ct);
        var channel = await connection.OpenChannelAsync(Wait.Ct);
        await channel.BasicPublishAsync(
            request.Body,
            "",
            plain.Name,
            request.Properties,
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
    public async Task A_timeout_in_a_transform_dead_letters_the_message_and_the_worker_goes_on()
    {
        await using var names = new Names();
        var codecs = new MessageCodecs().AddTransform(
            new HookTransform(decode: _ => throw new TaskCanceledException("key service timed out"))
        );
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = codecs }
        );
        var (queue, dlq) = await DeadLetteredQueueAsync(client, names);
        int handled = 0;
        var errors = new ConcurrentQueue<Exception>();
        await queue.SubscribeAsync(
            _ =>
            {
                Interlocked.Increment(ref handled);
                return Task.CompletedTask;
            },
            new SubscribeOptions { OnError = (_, e) => errors.Enqueue(e) },
            Wait.Ct
        );

        await queue.PublishAsync("one", cancellationToken: Wait.Ct);
        await queue.PublishAsync("two", cancellationToken: Wait.Ct);

        await Wait.UntilAsync(
            async () => await Mgmt.QueueCountAsync(dlq.Name, "messages_ready") == 2,
            "two dead-lettered messages"
        );
        Assert.Equal(2, errors.Count);
        Assert.All(errors, e =>
            Assert.IsType<TaskCanceledException>(
                Assert.IsType<MessageDecodeException>(e).InnerException
            )
        );
        Assert.Equal(0, Volatile.Read(ref handled));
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
}
