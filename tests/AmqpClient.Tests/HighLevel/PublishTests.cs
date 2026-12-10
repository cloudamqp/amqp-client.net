using System.Collections.Concurrent;
using System.Collections.ObjectModel;
using System.Diagnostics;
using System.Text;
using CloudAMQP.Amqp.Protocol;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.HighLevel;

public class PublishTests
{
    [Fact]
    public async Task PublishAsync_is_persistent_unless_the_delivery_mode_is_set()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        await queue.PublishAsync("default", cancellationToken: Wait.Ct);
        await queue.PublishAsync(
            "transient",
            new MessageProperties { DeliveryMode = 1 },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAndForgetAsync("forget", cancellationToken: Wait.Ct);
        Assert.True(await client.WaitForConfirmsAsync(Wait.Ct));

        Assert.Equal(
            (byte)2,
            (await queue.GetAsync(noAck: true, Wait.Ct))!.Properties.DeliveryMode
        );
        Assert.Equal(
            (byte)1,
            (await queue.GetAsync(noAck: true, Wait.Ct))!.Properties.DeliveryMode
        );
        Assert.Equal(
            (byte)2,
            (await queue.GetAsync(noAck: true, Wait.Ct))!.Properties.DeliveryMode
        );
    }

    [Fact]
    public async Task PublishAsync_does_not_change_the_callers_properties()
    {
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);
        var headers = new Dictionary<string, object?> { ["app"] = "test" };
        var props = new MessageProperties { MessageId = "m1", Headers = headers };

        await queue.PublishAsync(new Order(1, "Ada"), props, cancellationToken: Wait.Ct);

        Assert.Null(props.ContentType);
        Assert.Null(props.DeliveryMode);
        Assert.Same(headers, props.Headers);
        Assert.Equal(["app"], headers.Keys);
        var message = (await queue.GetAsync(noAck: true, Wait.Ct))!;
        Assert.Equal("m1", message.Properties.MessageId);
        Assert.Equal("test", message.Properties.Headers!["app"]);
        Assert.Equal(new Order(1, "Ada"), message.Parse<Order>());
    }

    [Fact]
    public async Task Strings_bytes_and_objects_round_trip_with_their_content_type()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        await queue.PublishAsync("text ✓", cancellationToken: Wait.Ct);
        await queue.PublishAsync(new byte[] { 0, 1, 255 }, cancellationToken: Wait.Ct);
        await queue.PublishAsync(new Order(42, "Grace"), cancellationToken: Wait.Ct);
        await queue.PublishAsync(
            "<x/>",
            new MessageProperties { ContentType = "application/xml" },
            cancellationToken: Wait.Ct
        );

        var text = (await queue.GetAsync(noAck: true, Wait.Ct))!;
        Assert.Equal("text/plain", text.Properties.ContentType);
        Assert.Equal("text ✓", text.Parse<string>());
        var bytes = (await queue.GetAsync(noAck: true, Wait.Ct))!;
        Assert.Null(bytes.Properties.ContentType);
        Assert.Equal(new byte[] { 0, 1, 255 }, bytes.Body.ToArray());
        var json = (await queue.GetAsync(noAck: true, Wait.Ct))!;
        Assert.Equal("application/json", json.Properties.ContentType);
        Assert.Equal("""{"orderId":42,"customerName":"Grace"}""", json.BodyString);
        Assert.Equal(new Order(42, "Grace"), json.Parse<Order>());
        Assert.Equal(
            "application/xml",
            (await queue.GetAsync(noAck: true, Wait.Ct))!.Properties.ContentType
        );
    }

    [Fact]
    public async Task Publishing_an_object_with_an_unknown_content_type_throws()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        await Assert.ThrowsAsync<NotSupportedException>(() =>
            queue.PublishAsync(
                new Order(1, "x"),
                new MessageProperties { ContentType = "application/x-unknown" },
                cancellationToken: Wait.Ct
            )
        );
    }

    [Fact]
    public async Task PublishAndForgetAsync_then_WaitForConfirmsAsync_confirms_every_message()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        for (int i = 0; i < 500; i++)
            await queue.PublishAndForgetAsync(i, cancellationToken: Wait.Ct);

        Assert.True(await Wait.For(client.WaitForConfirmsAsync(Wait.Ct)));
        Assert.Equal(500u, await queue.PurgeAsync(Wait.Ct));
    }

    [Fact]
    public async Task Many_concurrent_PublishAsync_calls_are_all_confirmed()
    {
        const int Tasks = 32;
        const int PerTask = 313;
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);
        byte[] body = Encoding.UTF8.GetBytes("payload");

        var publishers = Enumerable
            .Range(0, Tasks)
            .Select(_ =>
                Task.Run(
                    async () =>
                    {
                        for (int i = 0; i < PerTask; i++)
                            await queue.PublishAsync(body, cancellationToken: Wait.Ct);
                    },
                    Wait.Ct
                )
            );
        await Task.WhenAll(publishers).WaitAsync(TimeSpan.FromSeconds(30), Wait.Ct);

        Assert.Equal((uint)(Tasks * PerTask), await queue.PurgeAsync(Wait.Ct));
    }

    [Fact]
    public async Task A_nacked_publish_throws_PublishNackedException()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(
            options: new QueueOptions
            {
                Arguments = new Dictionary<string, object?>
                {
                    ["x-max-length"] = 1,
                    ["x-overflow"] = "reject-publish",
                },
            },
            cancellationToken: Wait.Ct
        );

        await queue.PublishAsync("fits", cancellationToken: Wait.Ct);
        await Assert.ThrowsAsync<PublishNackedException>(() =>
            Wait.For(queue.PublishAsync("overflow", cancellationToken: Wait.Ct))
        );

        await queue.PublishAndForgetAsync("overflow", cancellationToken: Wait.Ct);
        Assert.False(await Wait.For(client.WaitForConfirmsAsync(Wait.Ct)));
        Assert.Equal(1u, await queue.PurgeAsync(Wait.Ct));
        await queue.PublishAsync("fits again", cancellationToken: Wait.Ct);
    }

    [Fact]
    public async Task A_mandatory_publish_that_no_queue_gets_throws_PublishReturnedException()
    {
        int logged = 0;
        await using var client = await Clients.StartAsync(
            options: new ClientOptions
            {
                Logger = new LogHook("MessageReturned", () => Interlocked.Increment(ref logged)),
            }
        );
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);
        string unbound = Broker.Name("unbound");

        await client.PublishAsync("dropped", "amq.direct", unbound, cancellationToken: Wait.Ct);
        var error = await Assert.ThrowsAsync<PublishReturnedException>(() =>
            Wait.For(
                client.PublishAsync(
                    "returned",
                    "amq.direct",
                    unbound,
                    mandatory: true,
                    cancellationToken: Wait.Ct
                )
            )
        );
        await queue.PublishAsync("routed", mandatory: true, cancellationToken: Wait.Ct);

        Assert.Equal(
            (312, "NO_ROUTE", "amq.direct", unbound),
            (error.ReplyCode, error.ReplyText, error.Exchange, error.RoutingKey)
        );
        Assert.Equal("routed", (await queue.GetAsync(noAck: true, Wait.Ct))!.BodyString);
        Assert.Equal(0, Volatile.Read(ref logged));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Concurrent_mandatory_publishes_with_the_same_key_each_throw_when_returned(
        bool encrypted
    )
    {
        const int Publishes = 20;
        int logged = 0;
        await using var client = await Clients.StartAsync(
            options: new ClientOptions
            {
                Logger = new LogHook("MessageReturned", () => Interlocked.Increment(ref logged)),
                Codecs = encrypted ? Clients.Encrypted(1) : null,
            }
        );
        string unbound = Broker.Name("unbound");
        int thrown = 0;

        await Wait.For(
            Task.WhenAll(
                Enumerable
                    .Range(0, Publishes)
                    .Select(async i =>
                    {
                        try
                        {
                            await client.PublishAsync(
                                i,
                                "amq.direct",
                                unbound,
                                mandatory: true,
                                cancellationToken: Wait.Ct
                            );
                        }
                        catch (PublishReturnedException)
                        {
                            Interlocked.Increment(ref thrown);
                        }
                    })
            )
        );

        Assert.Equal(Publishes, Volatile.Read(ref thrown));
        Assert.Equal(0, Volatile.Read(ref logged));
    }

    [Fact]
    public async Task A_mandatory_publish_carries_its_own_publish_id_header()
    {
        await using var client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = Clients.Encrypted(1) }
        );
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);
        var headers = new Dictionary<string, object?>
        {
            ["app"] = "test",
            ["x-amqp-client-publish-id"] = "forwarded",
        };

        await queue.PublishAsync(
            "mandatory",
            new MessageProperties { Headers = headers },
            mandatory: true,
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync("not mandatory", cancellationToken: Wait.Ct);

        Assert.Equal("forwarded", headers["x-amqp-client-publish-id"]);
        var mandatory = (await queue.GetAsync(noAck: true, Wait.Ct))!;
        Assert.Equal("mandatory", mandatory.Parse<string>());
        Assert.Equal("test", mandatory.Properties.Headers!["app"]);
        Assert.IsType<long>(mandatory.Properties.Headers["x-amqp-client-publish-id"]);
        var other = (await queue.GetAsync(noAck: true, Wait.Ct))!;
        Assert.Equal("not mandatory", other.Parse<string>());
        Assert.False(other.Properties.Headers!.ContainsKey("x-amqp-client-publish-id"));
    }

    [Fact]
    public async Task Returned_publishes_throw_their_return_when_another_publish_closes_the_channel()
    {
        int logged = 0;
        await using var proxy = new TcpProxy();
        await using var client = await Clients.StartAsync(
            proxy.Uri(),
            new ClientOptions
            {
                Logger = new LogHook("MessageReturned", () => Interlocked.Increment(ref logged)),
            }
        );
        await client.PublishAsync("opens the channel", "amq.direct", cancellationToken: Wait.Ct);
        string unbound = Broker.Name("unbound");

        // Frozen, so that the broker gets the returned publishes and the failing one together
        proxy.Freeze();
        Task[] returned =
        [
            .. Enumerable
                .Range(0, 2)
                .Select(i =>
                    client.PublishAsync(
                        i,
                        "amq.direct",
                        unbound,
                        mandatory: true,
                        cancellationToken: Wait.Ct
                    )
                ),
        ];
        Task failing = client.PublishAsync(
            "fails",
            Broker.Name("missing"),
            "",
            cancellationToken: Wait.Ct
        );
        proxy.Unfreeze();

        foreach (Task publish in returned)
        {
            var error = await Assert.ThrowsAsync<PublishReturnedException>(() => Wait.For(publish));
            Assert.Equal(312, error.ReplyCode);
        }
        await Assert.ThrowsAnyAsync<ChannelClosedException>(() => Wait.For(failing));
        Assert.Equal(0, Volatile.Read(ref logged));
    }

    [Fact]
    public async Task A_cancel_after_the_return_throws_the_return()
    {
        int logged = 0;
        await using var broker = new FakeBroker();
        await using var client = await StartOnAsync(
            broker,
            new ClientOptions
            {
                Logger = new LogHook("MessageReturned", () => Interlocked.Increment(ref logged)),
            }
        );
        ushort channel = await OpenPublishChannelAsync(broker, client);
        var handled = Wait.Signal();
        client.Connection!.Blocked += (_, _) =>
        {
            handled.TrySetResult();
            return Task.CompletedTask;
        };
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);

        Task publish = client.PublishAsync(
            "returned",
            "amq.direct",
            "nowhere",
            mandatory: true,
            cancellationToken: cancel.Token
        );
        await ReadPublishAsync(broker);
        byte[] headers =
        [
            .. FakeBroker.ShortString("x-amqp-client-publish-id"),
            (byte)'l',
            .. FakeBroker.U64(1),
        ];
        byte[] properties =
        [
            .. FakeBroker.U16(60),
            .. FakeBroker.U16(0),
            .. FakeBroker.U64(8),
            .. FakeBroker.U16(0x2000),
            .. FakeBroker.U32((uint)headers.Length),
            .. headers,
        ];
        await broker.SendFramesAsync(
            [
                .. FakeBroker.MethodFrame(
                    channel,
                    Method.BasicReturn,
                    [
                        .. FakeBroker.U16(312),
                        .. FakeBroker.ShortString("NO_ROUTE"),
                        .. FakeBroker.ShortString("amq.direct"),
                        .. FakeBroker.ShortString("nowhere"),
                    ]
                ),
                .. FakeBroker.EncodeFrame(FrameType.Header, channel, properties),
                .. FakeBroker.EncodeFrame(FrameType.Body, channel, "returned"u8.ToArray()),
                // Runs on the event loop after the return handler
                .. FakeBroker.MethodFrame(
                    0,
                    Method.ConnectionBlocked,
                    FakeBroker.ShortString("low on memory")
                ),
            ],
            Wait.Ct
        );
        await Wait.For(handled.Task);
        await cancel.CancelAsync();

        var error = await Assert.ThrowsAsync<PublishReturnedException>(() => Wait.For(publish));
        Assert.Equal("nowhere", error.RoutingKey);
        Assert.Equal(0, Volatile.Read(ref logged));
    }

    [Fact]
    public async Task A_returned_PublishAndForgetAsync_message_is_logged()
    {
        int logged = 0;
        await using var client = await Clients.StartAsync(
            options: new ClientOptions
            {
                Logger = new LogHook("MessageReturned", () => Interlocked.Increment(ref logged)),
            }
        );

        await client.PublishAndForgetAsync(
            "returned",
            "amq.direct",
            Broker.Name("unbound"),
            mandatory: true,
            cancellationToken: Wait.Ct
        );

        Assert.True(await Wait.For(client.WaitForConfirmsAsync(Wait.Ct)));
        Assert.Equal(1, Volatile.Read(ref logged));
    }

    [Fact]
    public async Task Publishing_to_a_missing_exchange_throws_and_the_next_publish_works()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        var error = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            Wait.For(
                client.PublishAsync("lost", Broker.Name("missing"), "", cancellationToken: Wait.Ct)
            )
        );
        Assert.Equal(404, error.ReplyCode);

        await queue.PublishAsync("next", cancellationToken: Wait.Ct);
        Assert.Equal("next", (await queue.GetAsync(noAck: true, Wait.Ct))!.BodyString);
        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task Publishes_in_flight_get_an_unknown_outcome_when_one_closes_the_channel()
    {
        await using var proxy = new TcpProxy();
        await using var client = await Clients.StartAsync(proxy.Uri());
        var queue = await client.TempQueueAsync();
        await queue.PublishAsync("opens the channel", cancellationToken: Wait.Ct);
        string missing = Broker.Name("missing");

        // Frozen, so that every publish is written before the broker closes the channel
        proxy.Freeze();
        Task[] before =
        [
            .. Enumerable
                .Range(0, 3)
                .Select(i => queue.PublishAsync($"before {i}", cancellationToken: Wait.Ct)),
        ];
        Task failing = client.PublishAsync("fails", missing, "", cancellationToken: Wait.Ct);
        Task[] after =
        [
            .. Enumerable
                .Range(0, 3)
                .Select(i => queue.PublishAsync($"after {i}", cancellationToken: Wait.Ct)),
        ];
        proxy.Unfreeze();

        foreach (Task publish in after.Append(failing))
        {
            var unknown = await Assert.ThrowsAsync<PublishOutcomeUnknownException>(() =>
                Wait.For(publish)
            );
            Assert.Equal(0, unknown.ReplyCode);
            var close = Assert.IsType<ChannelClosedException>(unknown.InnerException);
            Assert.Equal(404, close.ReplyCode);
            Assert.Contains(missing, close.ReplyText, StringComparison.Ordinal);
        }
        // The broker has these, and the client knows it only if the confirm came before the close
        foreach (Task publish in before)
        {
            Exception? error = await Record.ExceptionAsync(() => Wait.For(publish));
            if (error is not null)
                Assert.IsType<PublishOutcomeUnknownException>(error);
        }
        await Wait.UntilAsync(
            async () => (await client.PassiveDeclareAsync(queue.Name)).MessageCount == 4,
            "the publishes before the failing one"
        );
        await queue.PublishAsync("next", cancellationToken: Wait.Ct);
        Assert.Equal(5u, await queue.PurgeAsync(Wait.Ct));
    }

    /// <summary>
    /// Headers that run a callback when the client reads them. A publish reads them after it has
    /// taken the channel and before it writes the frames.
    /// </summary>
    private sealed class HookedHeaders(Action onRead)
        : ReadOnlyDictionary<string, object?>(new Dictionary<string, object?>()),
            IEnumerable<KeyValuePair<string, object?>>
    {
        IEnumerator<KeyValuePair<string, object?>> IEnumerable<
            KeyValuePair<string, object?>
        >.GetEnumerator()
        {
            onRead();
            return GetEnumerator();
        }
    }

    private static Task PublishToMissingExchange(AmqpClient client)
    {
        Task failing = client.PublishAsync(
            "fails",
            Broker.Name("missing"),
            "",
            cancellationToken: Wait.Ct
        );
        SpinWait.SpinUntil(() => failing.IsCompleted, Wait.Timeout);
        return failing;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_publish_that_finds_the_channel_closed_is_sent_once_on_a_new_channel(
        bool forget
    )
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        await queue.PublishAsync("opens the channel", cancellationToken: Wait.Ct);
        Task? failing = null;
        var props = new MessageProperties
        {
            Headers = new HookedHeaders(() => failing ??= PublishToMissingExchange(client)),
        };

        await Wait.For(
            Task.Run(
                () =>
                    forget
                        ? queue.PublishAndForgetAsync("retried", props, cancellationToken: Wait.Ct)
                        : queue.PublishAsync("retried", props, cancellationToken: Wait.Ct),
                Wait.Ct
            )
        );

        var error = await Assert.ThrowsAsync<ChannelClosedException>(() => failing!);
        Assert.Equal(404, error.ReplyCode);
        Assert.True(await client.WaitForConfirmsAsync(Wait.Ct));
        Assert.Equal(2u, await queue.PurgeAsync(Wait.Ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_publish_is_not_sent_when_the_channel_closes_before_each_of_3_tries(
        bool forget
    )
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        await queue.PublishAsync("opens the channel", cancellationToken: Wait.Ct);
        var failing = new List<Task>();
        var props = new MessageProperties
        {
            Headers = new HookedHeaders(() => failing.Add(PublishToMissingExchange(client))),
        };

        var error = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            Wait.For(
                Task.Run(
                    () =>
                        forget
                            ? queue.PublishAndForgetAsync(
                                "not sent",
                                props,
                                cancellationToken: Wait.Ct
                            )
                            : queue.PublishAsync("not sent", props, cancellationToken: Wait.Ct),
                    Wait.Ct
                )
            )
        );

        Assert.Equal(0, error.ReplyCode);
        Assert.Contains("was not sent", error.Message, StringComparison.Ordinal);
        Assert.Equal(404, Assert.IsType<ChannelClosedException>(error.InnerException).ReplyCode);
        Assert.Equal(3, failing.Count);
        foreach (Task publish in failing)
            await Assert.ThrowsAsync<ChannelClosedException>(() => publish);
        await queue.PublishAsync("next", cancellationToken: Wait.Ct);
        Assert.Equal(2u, await queue.PurgeAsync(Wait.Ct));
    }

    [Fact]
    public async Task Publishes_that_race_with_channel_closes_are_never_sent_twice()
    {
        const int Publishers = 8;
        const int PerPublisher = 100;
        await using var client = await Clients.StartAsync();
        var queue = await client.TempQueueAsync();
        string missing = Broker.Name("missing");
        var confirmed = new ConcurrentBag<string>();
        using var done = new CancellationTokenSource();

        Task closing = Task.Run(
            async () =>
            {
                while (!done.IsCancellationRequested)
                    await Assert.ThrowsAnyAsync<ChannelClosedException>(() =>
                        client.PublishAsync("fails", missing, "", cancellationToken: Wait.Ct)
                    );
            },
            Wait.Ct
        );
        var publishers = Enumerable
            .Range(0, Publishers)
            .Select(publisher =>
                Task.Run(
                    async () =>
                    {
                        for (int i = 0; i < PerPublisher; i++)
                        {
                            string id = $"{publisher}-{i}";
                            try
                            {
                                await queue.PublishAsync(id, cancellationToken: Wait.Ct);
                                confirmed.Add(id);
                            }
                            catch (ChannelClosedException e)
                            {
                                // Never the 404 of the failing publish
                                Assert.Equal(0, e.ReplyCode);
                            }
                        }
                    },
                    Wait.Ct
                )
            );
        await Task.WhenAll(publishers).WaitAsync(TimeSpan.FromSeconds(30), Wait.Ct);
        await done.CancelAsync();
        await Wait.For(closing);

        var copies = new Dictionary<string, int>();
        while (await queue.GetAsync(noAck: true, Wait.Ct) is { } message)
            copies[message.BodyString] = copies.GetValueOrDefault(message.BodyString) + 1;
        Assert.All(copies.Values, count => Assert.Equal(1, count));
        Assert.All(confirmed, id => Assert.True(copies.ContainsKey(id), id));
    }

    [Fact]
    public async Task Concurrent_PublishAsync_calls_do_not_wait_for_the_confirms_of_each_other()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        await using var client = await Clients.StartAsync(proxy.Uri());
        await using var direct = await Clients.StartAsync();
        var queue = await client.QueueAsync(names.Queue("overlap"), cancellationToken: Wait.Ct);
        await queue.PublishAsync("opens the channel", cancellationToken: Wait.Ct);

        proxy.FreezeReplies();
        Task[] publishes =
        [
            .. Enumerable
                .Range(0, 50)
                .Select(i => queue.PublishAsync(i, cancellationToken: Wait.Ct)),
        ];
        await Wait.UntilAsync(
            async () => (await direct.PassiveDeclareAsync(queue.Name)).MessageCount == 51,
            "the broker to have every message"
        );
        Assert.All(publishes, publish => Assert.False(publish.IsCompleted));

        proxy.Unfreeze();
        await Wait.For(Task.WhenAll(publishes));
    }

    [Fact]
    public async Task WaitForConfirmsAsync_throws_when_unconfirmed_messages_are_lost()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();

        await client.PublishAndForgetAsync(
            "lost",
            names.Exchange("missing"),
            "k",
            cancellationToken: Wait.Ct
        );

        await Task.Delay(300, Wait.Ct); // Let the broker's 404 close the channel first
        var queue = await client.TempQueueAsync();
        await queue.PublishAndForgetAsync("next", cancellationToken: Wait.Ct);

        await Assert.ThrowsAsync<PublishOutcomeUnknownException>(() =>
            client.WaitForConfirmsAsync(Wait.Ct)
        );
        Assert.True(await client.WaitForConfirmsAsync(Wait.Ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WaitForConfirmsAsync_reports_an_unknown_outcome_when_a_publish_closed_the_channel(
        bool waitFirst
    )
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        await using var client = await Clients.StartAsync(proxy.Uri());
        var queue = await client.QueueAsync(names.Queue("forgotten"), cancellationToken: Wait.Ct);
        await queue.PublishAsync("opens the channel", cancellationToken: Wait.Ct);

        proxy.Freeze();
        Task bad = client.PublishAsync("x", Broker.Name("missing"), "", cancellationToken: Wait.Ct);
        for (int i = 0; i < 5; i++)
            await client.PublishAndForgetAsync(i, "", queue.Name, cancellationToken: Wait.Ct);
        Task<bool>? early = waitFirst ? client.WaitForConfirmsAsync(Wait.Ct) : null;
        proxy.Unfreeze();
        await Assert.ThrowsAnyAsync<ChannelClosedException>(() => Wait.For(bad));

        var error = await Assert.ThrowsAsync<PublishOutcomeUnknownException>(() =>
            Wait.For(early ?? client.WaitForConfirmsAsync(Wait.Ct))
        );
        Assert.Equal(0, error.ReplyCode);
        Assert.Equal(404, Assert.IsType<ChannelClosedException>(error.InnerException).ReplyCode);
    }

    [Fact]
    public async Task WaitForConfirmsAsync_throws_when_the_channel_closed_with_an_unreported_nack()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(
            options: new QueueOptions
            {
                Arguments = new Dictionary<string, object?>
                {
                    ["x-max-length"] = 1,
                    ["x-overflow"] = "reject-publish",
                },
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAndForgetAsync("fits", cancellationToken: Wait.Ct);
        await queue.PublishAndForgetAsync("overflow", cancellationToken: Wait.Ct);
        await Assert.ThrowsAnyAsync<ChannelClosedException>(() =>
            Wait.For(
                client.PublishAsync("lost", Broker.Name("missing"), "", cancellationToken: Wait.Ct)
            )
        );

        await Assert.ThrowsAsync<PublishOutcomeUnknownException>(() =>
            client.WaitForConfirmsAsync(Wait.Ct)
        );
        Assert.True(await client.WaitForConfirmsAsync(Wait.Ct));
    }

    [Fact]
    public async Task Publishes_wait_while_the_broker_blocks_the_connection()
    {
        await using var broker = new FakeBroker();
        await using var client = await StartOnAsync(broker);
        ushort channel = await OpenPublishChannelAsync(broker, client);
        await BlockAsync(broker, client);

        Task confirmed = client.PublishAsync(
            "confirmed",
            "amq.direct",
            "",
            null,
            cancellationToken: Wait.Ct
        );
        Task forgotten = client.PublishAndForgetAsync(
            "forgotten",
            "amq.direct",
            "",
            null,
            cancellationToken: Wait.Ct
        );
        // A frame sent after the publishes shows that they were not sent
        Task<AmqpChannel> other = client.Connection!.OpenChannelAsync(Wait.Ct);
        FakeBroker.Frame open = await broker.ReadAsync(Wait.Ct);
        Assert.Equal(Method.ChannelOpen, open.Method);
        Assert.False(confirmed.IsCompleted);
        Assert.False(forgotten.IsCompleted);
        await broker.SendAsync(open.Channel, Method.ChannelOpenOk, FakeBroker.U32(0), Wait.Ct);
        await Wait.For(other);

        await broker.SendAsync(0, Method.ConnectionUnblocked, [], Wait.Ct);
        string[] bodies =
        [
            (await ReadPublishAsync(broker)).Body,
            (await ReadPublishAsync(broker)).Body,
        ];
        Assert.Equal(["confirmed", "forgotten"], bodies.Order());
        await broker.SendAsync(channel, Method.BasicAck, [.. FakeBroker.U64(3), 1], Wait.Ct);
        await Wait.For(confirmed);
        await Wait.For(forgotten);
        broker.Drop();
    }

    [Fact]
    public async Task A_failing_event_handler_is_logged_to_the_logger_of_the_client()
    {
        var logged = Wait.Signal();
        await using var broker = new FakeBroker();
        await using var client = await StartOnAsync(
            broker,
            new ClientOptions
            {
                Logger = new LogHook("EventHandlerFailed", () => logged.TrySetResult()),
            }
        );
        client.Connection!.Blocked += (_, _) => throw new InvalidOperationException("boom");

        await BlockAsync(broker, client);

        await Wait.For(logged.Task);
    }

    [Fact]
    public async Task A_cancel_ends_the_wait_of_a_blocked_publish_and_nothing_is_sent()
    {
        await using var broker = new FakeBroker();
        await using var client = await StartOnAsync(broker);
        ushort channel = await OpenPublishChannelAsync(broker, client);
        await BlockAsync(broker, client);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);

        Task confirmed = client.PublishAsync(
            "cancelled",
            "amq.direct",
            "",
            null,
            cancellationToken: cancel.Token
        );
        Task forgotten = client.PublishAndForgetAsync(
            "cancelled",
            "amq.direct",
            "",
            null,
            cancellationToken: cancel.Token
        );
        await cancel.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Wait.For(confirmed));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Wait.For(forgotten));
        await broker.SendAsync(0, Method.ConnectionUnblocked, [], Wait.Ct);
        Task next = client.PublishAsync("next", "amq.direct", "", null, cancellationToken: Wait.Ct);
        Assert.Equal((channel, "next"), await ReadPublishAsync(broker));
        await broker.SendAsync(channel, Method.BasicAck, [.. FakeBroker.U64(2), 0], Wait.Ct);
        await Wait.For(next);
        broker.Drop();
    }

    [Fact]
    public async Task A_close_ends_the_wait_of_a_blocked_publish()
    {
        await using var broker = new FakeBroker();
        await using var client = await StartOnAsync(broker);
        await OpenPublishChannelAsync(broker, client);
        await BlockAsync(broker, client);

        Task confirmed = client.PublishAsync(
            "not sent",
            "amq.direct",
            "",
            null,
            cancellationToken: Wait.Ct
        );
        Task forgotten = client.PublishAndForgetAsync(
            "not sent",
            "amq.direct",
            "",
            null,
            cancellationToken: Wait.Ct
        );
        await broker.SendCloseAsync(Wait.Ct);

        await Assert.ThrowsAsync<ConnectionClosedException>(() => Wait.For(confirmed));
        await Assert.ThrowsAsync<ConnectionClosedException>(() => Wait.For(forgotten));
        Assert.Equal(Method.ConnectionCloseOk, (await broker.ReadAsync(Wait.Ct)).Method);
    }

    [Fact]
    public async Task A_refusal_for_low_disk_space_delays_the_next_publish_channel()
    {
        await using var broker = new FakeBroker();
        await using var client = await StartOnAsync(
            broker,
            new ClientOptions { ReconnectDelay = TimeSpan.FromMilliseconds(500) }
        );
        ushort channel = await OpenPublishChannelAsync(broker, client);

        Task refused = client.PublishAsync(
            "refused",
            "amq.direct",
            "",
            null,
            cancellationToken: Wait.Ct
        );
        await ReadPublishAsync(broker);
        var clock = Stopwatch.StartNew();
        await RefuseAsync(broker, channel, LowDiskSpace);
        var error = await Assert.ThrowsAsync<ChannelClosedException>(() => Wait.For(refused));
        Assert.Equal(406, error.ReplyCode);
        Assert.Contains("low on disk space", error.Message, StringComparison.Ordinal);

        Task next = client.PublishAsync("next", "amq.direct", "", null, cancellationToken: Wait.Ct);
        FakeBroker.Frame open = await broker.ReadAsync(Wait.Ct);
        Assert.Equal(Method.ChannelOpen, open.Method);
        Assert.True(
            clock.ElapsedMilliseconds >= 450,
            $"Opened after {clock.ElapsedMilliseconds} ms"
        );
        await broker.SendAsync(open.Channel, Method.ChannelOpenOk, FakeBroker.U32(0), Wait.Ct);
        Assert.Equal(Method.ConfirmSelect, (await broker.ReadAsync(Wait.Ct)).Method);
        await broker.SendAsync(open.Channel, Method.ConfirmSelectOk, [], Wait.Ct);
        Assert.Equal((open.Channel, "next"), await ReadPublishAsync(broker));
        await broker.SendAsync(open.Channel, Method.BasicAck, [.. FakeBroker.U64(1), 0], Wait.Ct);
        await Wait.For(next);
        broker.Drop();
    }

    [Fact]
    public async Task A_publish_long_after_a_refusal_for_low_disk_space_does_not_wait_a_full_delay()
    {
        TimeSpan delay = TimeSpan.FromSeconds(1);
        await using var broker = new FakeBroker();
        await using var client = await StartOnAsync(
            broker,
            new ClientOptions { ReconnectDelay = delay }
        );
        ushort channel = await OpenPublishChannelAsync(broker, client);
        Task refused = client.PublishAsync(
            "refused",
            "amq.direct",
            "",
            null,
            cancellationToken: Wait.Ct
        );
        await ReadPublishAsync(broker);
        await RefuseAsync(broker, channel, LowDiskSpace);
        await Assert.ThrowsAsync<ChannelClosedException>(() => Wait.For(refused));

        await Task.Delay(delay, Wait.Ct);
        var clock = Stopwatch.StartNew();
        await OpenPublishChannelAsync(broker, client);

        Assert.True(
            clock.ElapsedMilliseconds < 500,
            $"Opened after {clock.ElapsedMilliseconds} ms"
        );
        broker.Drop();
    }

    [Fact]
    public async Task A_refusal_with_another_reply_text_does_not_delay_the_next_publish_channel()
    {
        await using var broker = new FakeBroker();
        await using var client = await StartOnAsync(
            broker,
            new ClientOptions { ReconnectDelay = TimeSpan.FromSeconds(2) }
        );
        ushort channel = await OpenPublishChannelAsync(broker, client);
        Task refused = client.PublishAsync(
            "refused",
            "amq.direct",
            "",
            null,
            cancellationToken: Wait.Ct
        );
        await ReadPublishAsync(broker);
        await RefuseAsync(broker, channel, "PRECONDITION_FAILED - Expiration not a number");
        await Assert.ThrowsAsync<ChannelClosedException>(() => Wait.For(refused));

        var clock = Stopwatch.StartNew();
        await OpenPublishChannelAsync(broker, client);

        Assert.True(
            clock.ElapsedMilliseconds < 1000,
            $"Opened after {clock.ElapsedMilliseconds} ms"
        );
        broker.Drop();
    }

    [Fact]
    public async Task A_refusal_for_low_disk_space_delays_the_next_PublishAndForgetAsync()
    {
        await using var broker = new FakeBroker();
        await using var client = await StartOnAsync(
            broker,
            new ClientOptions { ReconnectDelay = TimeSpan.FromMilliseconds(500) }
        );
        ushort channel = await OpenPublishChannelAsync(broker, client);
        await client.PublishAndForgetAsync(
            "refused",
            "amq.direct",
            "",
            null,
            cancellationToken: Wait.Ct
        );
        await ReadPublishAsync(broker);
        var clock = Stopwatch.StartNew();
        await RefuseAsync(broker, channel, LowDiskSpace);

        Task next = client.PublishAndForgetAsync(
            "next",
            "amq.direct",
            "",
            null,
            cancellationToken: Wait.Ct
        );
        FakeBroker.Frame open = await broker.ReadAsync(Wait.Ct);
        Assert.Equal(Method.ChannelOpen, open.Method);
        Assert.True(
            clock.ElapsedMilliseconds >= 450,
            $"Opened after {clock.ElapsedMilliseconds} ms"
        );
        await broker.SendAsync(open.Channel, Method.ChannelOpenOk, FakeBroker.U32(0), Wait.Ct);
        Assert.Equal(Method.ConfirmSelect, (await broker.ReadAsync(Wait.Ct)).Method);
        await broker.SendAsync(open.Channel, Method.ConfirmSelectOk, [], Wait.Ct);
        Assert.Equal((open.Channel, "next"), await ReadPublishAsync(broker));
        await Wait.For(next);
        broker.Drop();
    }

    [Fact]
    public async Task A_refusal_for_low_disk_space_delays_the_next_rpc_channel()
    {
        await using var broker = new FakeBroker();
        await using var client = await StartOnAsync(
            broker,
            new ClientOptions { ReconnectDelay = TimeSpan.FromMilliseconds(500) }
        );
        Task<Message> refused = client.RpcCallAsync(
            "rpc",
            "refused",
            Wait.Timeout,
            cancellationToken: Wait.Ct
        );
        ushort channel = await OpenRpcChannelAsync(broker);
        Assert.Equal((channel, "refused"), await ReadPublishAsync(broker));
        var clock = Stopwatch.StartNew();
        await RefuseAsync(broker, channel, LowDiskSpace);
        var error = await Assert.ThrowsAsync<ChannelClosedException>(() => Wait.For(refused));
        Assert.Equal(406, error.ReplyCode);

        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        Task<Message> next = client.RpcCallAsync(
            "rpc",
            "next",
            Wait.Timeout,
            cancellationToken: cancel.Token
        );
        Assert.Equal(Method.ChannelOpen, (await broker.ReadAsync(Wait.Ct)).Method);
        Assert.True(
            clock.ElapsedMilliseconds >= 450,
            $"Opened after {clock.ElapsedMilliseconds} ms"
        );
        await cancel.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Wait.For(next));
        broker.Drop();
    }

    [Fact]
    public async Task An_rpc_call_that_times_out_while_the_broker_blocks_the_connection_sends_nothing()
    {
        await using var broker = new FakeBroker();
        await using var client = await StartOnAsync(broker);
        await BlockAsync(broker, client);

        Task<Message> call = client.RpcCallAsync(
            "rpc",
            "blocked",
            TimeSpan.FromMilliseconds(200),
            cancellationToken: Wait.Ct
        );
        await OpenRpcChannelAsync(broker);

        await Assert.ThrowsAsync<TimeoutException>(() => Wait.For(call));
        await broker.SendAsync(0, Method.ConnectionUnblocked, [], Wait.Ct);
        // A frame sent after the call shows that its request was not sent
        Task<AmqpChannel> other = client.Connection!.OpenChannelAsync(Wait.Ct);
        FakeBroker.Frame open = await broker.ReadAsync(Wait.Ct);
        Assert.Equal(Method.ChannelOpen, open.Method);
        await broker.SendAsync(open.Channel, Method.ChannelOpenOk, FakeBroker.U32(0), Wait.Ct);
        await Wait.For(other);
        broker.Drop();
    }

    /// <summary>What LavinMQ closes the channel with for each publish while low on disk space.</summary>
    private const string LowDiskSpace = "PRECONDITION_FAILED - Server low on disk space";

    /// <summary>Closes the channel with 406 as a refused publish does.</summary>
    private static async Task RefuseAsync(FakeBroker broker, ushort channel, string text)
    {
        await broker.SendAsync(
            channel,
            Method.ChannelClose,
            [
                .. FakeBroker.U16(406),
                .. FakeBroker.ShortString(text),
                .. FakeBroker.U16(60),
                .. FakeBroker.U16(40),
            ],
            Wait.Ct
        );
        Assert.Equal(Method.ChannelCloseOk, (await broker.ReadAsync(Wait.Ct)).Method);
    }

    /// <summary>Answers the channel.open and the reply consumer of the RPC channel.</summary>
    private static async Task<ushort> OpenRpcChannelAsync(FakeBroker broker)
    {
        FakeBroker.Frame open = await broker.ReadAsync(Wait.Ct);
        Assert.Equal(Method.ChannelOpen, open.Method);
        await broker.SendAsync(open.Channel, Method.ChannelOpenOk, FakeBroker.U32(0), Wait.Ct);
        Assert.Equal(Method.BasicConsume, (await broker.ReadAsync(Wait.Ct)).Method);
        await broker.SendAsync(open.Channel, Method.BasicConsumeOk, [1, (byte)'t'], Wait.Ct);
        return open.Channel;
    }

    private static async Task<AmqpClient> StartOnAsync(
        FakeBroker broker,
        ClientOptions? options = null
    )
    {
        Task accept = broker.AcceptAsync(Wait.Ct);
        AmqpClient client = await Clients.StartAsync(broker.Uri, options);
        await Wait.For(accept);
        return client;
    }

    /// <summary>Opens the publish channel with a publish that the broker acks.</summary>
    private static async Task<ushort> OpenPublishChannelAsync(FakeBroker broker, AmqpClient client)
    {
        Task first = client.PublishAsync(
            "first",
            "amq.direct",
            "",
            null,
            cancellationToken: Wait.Ct
        );
        FakeBroker.Frame open = await broker.ReadAsync(Wait.Ct);
        Assert.Equal(Method.ChannelOpen, open.Method);
        await broker.SendAsync(open.Channel, Method.ChannelOpenOk, FakeBroker.U32(0), Wait.Ct);
        Assert.Equal(Method.ConfirmSelect, (await broker.ReadAsync(Wait.Ct)).Method);
        await broker.SendAsync(open.Channel, Method.ConfirmSelectOk, [], Wait.Ct);
        Assert.Equal((open.Channel, "first"), await ReadPublishAsync(broker));
        await broker.SendAsync(open.Channel, Method.BasicAck, [.. FakeBroker.U64(1), 0], Wait.Ct);
        await Wait.For(first);
        return open.Channel;
    }

    private static async Task BlockAsync(FakeBroker broker, AmqpClient client)
    {
        await broker.SendAsync(
            0,
            Method.ConnectionBlocked,
            FakeBroker.ShortString("low on memory"),
            Wait.Ct
        );
        await Wait.UntilAsync(() => client.Connection!.IsBlocked, "the block");
    }

    /// <summary>Reads the method, header and body frame of a publish.</summary>
    private static async Task<(ushort Channel, string Body)> ReadPublishAsync(FakeBroker broker)
    {
        FakeBroker.Frame method = await broker.ReadAsync(Wait.Ct);
        Assert.Equal(Method.BasicPublish, method.Method);
        Assert.Equal(FrameType.Header, (await broker.ReadAsync(Wait.Ct)).Type);
        FakeBroker.Frame body = await broker.ReadAsync(Wait.Ct);
        Assert.Equal(FrameType.Body, body.Type);
        return (method.Channel, Encoding.UTF8.GetString(body.Payload));
    }
}
