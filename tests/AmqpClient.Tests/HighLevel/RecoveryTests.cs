using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using CloudAMQP.Amqp.Protocol;
using CloudAMQP.Amqp.Tests.Support;
using Microsoft.Extensions.Logging;
using Xunit;

namespace CloudAMQP.Amqp.Tests.HighLevel;

public class RecoveryTests
{
    private static async Task<(AmqpClient Client, Func<int> Connects)> ProxiedClientAsync(
        TcpProxy proxy,
        ClientOptions? options = null
    )
    {
        int connects = 0;
        ClientOptions fast = Clients.Fast(options);
        var client = await Clients.StartAsync(
            proxy.Uri(),
            fast with
            {
                OnConnected = async (c, cancellationToken) =>
                {
                    Interlocked.Increment(ref connects);
                    if (fast.OnConnected is { } inner)
                        await inner(c, cancellationToken);
                },
            }
        );
        return (client, () => Volatile.Read(ref connects));
    }

    /// <summary>Drops the connection and waits until the client has noticed.</summary>
    private static async Task CutAsync(TcpProxy proxy, AmqpClient client)
    {
        proxy.Cut();
        await Wait.UntilAsync(() => client.Connection is null, "the client to notice the cut");
    }

    /// <summary>
    /// Delays and a limit small enough that a subscription the broker keeps refusing stops quickly.
    /// A failed connect counts toward the same limit, so hold the reconnect of such a client with
    /// <see cref="TcpProxy.Freeze"/>, not with <see cref="TcpProxy.Down"/>.
    /// </summary>
    private static readonly ClientOptions Quick = new()
    {
        ReconnectDelay = TimeSpan.FromMilliseconds(10),
        MaxReconnectDelay = TimeSpan.FromMilliseconds(40),
        MaxRetries = 3,
    };

    [Fact]
    public async Task A_connection_cut_while_a_handler_runs_is_not_a_handler_failure()
    {
        await using var proxy = new TcpProxy();
        var logger = new TextLogger();
        var (client, connects) = await ProxiedClientAsync(
            proxy,
            new ClientOptions { Logger = logger }
        );
        await using var _ = client;
        var queue = await client.TempQueueAsync();
        var started = Wait.Signal();
        var release = Wait.Signal();
        int errors = 0;
        await queue.SubscribeAsync(
            async _ =>
            {
                started.TrySetResult();
                await release.Task;
            },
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
        await queue.PublishAsync("x", cancellationToken: Wait.Ct);
        await Wait.For(started.Task);

        await CutAsync(proxy, client);
        release.SetResult();
        await Wait.UntilAsync(
            () => logger.Entries.Any(e => e.Event == "SettleFailed"),
            "the failed ack"
        );
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.Equal(0, Volatile.Read(ref errors));
        Assert.DoesNotContain(logger.Entries, e => e.Event == "HandlerFailed");
    }

    [Fact]
    public async Task The_client_reconnects_after_the_connection_is_cut()
    {
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        AmqpConnection first = client.Connection!;

        proxy.Cut();
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.True(client.IsConnected);
        Assert.True(client.IsStarted);
        Assert.NotSame(first, client.Connection);
        Assert.Equal(2, proxy.Accepted);
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);
        await queue.PublishAsync("after", cancellationToken: Wait.Ct);
        Assert.Equal("after", (await queue.GetAsync(noAck: true, Wait.Ct))!.BodyString);
    }

    [Fact]
    public async Task A_subscription_keeps_receiving_after_a_reconnect()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var queue = await client.QueueAsync(names.Queue("resume"), cancellationToken: Wait.Ct);
        var received = new ConcurrentQueue<string>();
        int acked = 0;
        var subscription = await queue.SubscribeAsync(
            async m =>
            {
                received.Enqueue(m.BodyString);
                await m.AckAsync(Wait.Ct);
                // The reply comes on the same channel, so the broker has handled the ack by then
                await m.Channel.QueueDeclareAsync(
                    queue.Name,
                    passive: true,
                    cancellationToken: Wait.Ct
                );
                Interlocked.Increment(ref acked);
            },
            cancellationToken: Wait.Ct
        );
        await direct.PublishAsync("before", "", queue.Name, cancellationToken: Wait.Ct);
        await Wait.UntilAsync(() => Volatile.Read(ref acked) == 1, "the broker to get the ack");
        string? firstTag = subscription.ConsumerTag;

        proxy.Down = true;
        await CutAsync(proxy, client);
        await direct.PublishAsync("during", "", queue.Name, cancellationToken: Wait.Ct);
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");
        await direct.PublishAsync("after", "", queue.Name, cancellationToken: Wait.Ct);

        await Wait.UntilAsync(() => received.Count == 3, "all three messages");
        Assert.Equal(["before", "during", "after"], received.ToArray());
        Assert.False(subscription.IsStopped);
        Assert.NotNull(subscription.ConsumerTag);
        Assert.NotEqual(firstTag, subscription.ConsumerTag);
    }

    [Fact]
    public async Task Exchanges_queues_and_bindings_are_declared_again_after_a_reconnect()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        var source = await client.TopicExchangeAsync(
            names.Exchange("restore-src"),
            cancellationToken: Wait.Ct
        );
        var exchange = await client.DirectExchangeAsync(
            names.Exchange("restore"),
            cancellationToken: Wait.Ct
        );
        var queue = await client.QueueAsync(names.Queue("restore"), cancellationToken: Wait.Ct);
        await queue.BindAsync(exchange, "orders.created", cancellationToken: Wait.Ct);
        await exchange.BindAsync(source, "orders.#", cancellationToken: Wait.Ct);

        proxy.Down = true;
        await CutAsync(proxy, client);
        await Mgmt.DeleteQueueAsync(queue.Name);
        await Mgmt.DeleteExchangeAsync(exchange.Name);
        await Mgmt.DeleteExchangeAsync(source.Name);
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.NotNull(await Mgmt.ExchangeAsync(source.Name));
        Assert.Equal(
            "direct",
            (await Mgmt.ExchangeAsync(exchange.Name))!.Value.GetProperty("type").GetString()
        );
        Assert.True((await Mgmt.QueueAsync(queue.Name))!.Value.GetProperty("durable").GetBoolean());
        Assert.Contains(await Mgmt.QueueBindingsAsync(queue.Name), b =>
            Source(b) == exchange.Name && Key(b) == "orders.created"
        );
        Assert.Contains(await Mgmt.ExchangeSourceBindingsAsync(source.Name), b =>
            b.GetProperty("destination").GetString() == exchange.Name && Key(b) == "orders.#"
        );
        await source.PublishAsync(
            "through both exchanges",
            "orders.created",
            cancellationToken: Wait.Ct
        );
        await exchange.PublishAsync(
            "through one exchange",
            "orders.created",
            cancellationToken: Wait.Ct
        );
        Assert.Equal(2u, await queue.PurgeAsync(Wait.Ct));
    }

    [Fact]
    public async Task Unbound_and_deleted_topology_is_not_restored()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        var exchange = await client.DirectExchangeAsync(
            names.Exchange("gone"),
            cancellationToken: Wait.Ct
        );
        var queue = await client.QueueAsync(names.Queue("unbound"), cancellationToken: Wait.Ct);
        await queue.BindAsync("amq.direct", queue.Name, cancellationToken: Wait.Ct);
        await queue.UnbindAsync("amq.direct", queue.Name, cancellationToken: Wait.Ct);
        await exchange.DeleteAsync(cancellationToken: Wait.Ct);

        proxy.Cut();
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.Null(await Mgmt.ExchangeAsync(exchange.Name));
        Assert.DoesNotContain(await Mgmt.QueueBindingsAsync(queue.Name), b =>
            Source(b) == "amq.direct"
        );
    }

    [Fact]
    public async Task An_unbind_with_equal_arguments_is_not_restored_after_a_reconnect()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        var queue = await client.QueueAsync(names.Queue("headers"), cancellationToken: Wait.Ct);
        await queue.BindAsync(
            "amq.headers",
            "",
            new Dictionary<string, object?> { ["x-match"] = "all", ["kind"] = "a" },
            Wait.Ct
        );
        await client.UnbindQueueAsync(
            queue.Name,
            "amq.headers",
            "",
            new Dictionary<string, object?> { ["x-match"] = "all", ["kind"] = "a" },
            Wait.Ct
        );

        proxy.Cut();
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.DoesNotContain(await Mgmt.QueueBindingsAsync(queue.Name), b =>
            Source(b) == "amq.headers"
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_queue_is_declared_again_with_the_arguments_of_its_first_declare(
        bool deleted
    )
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        int failed = 0;
        var (client, connects) = await ProxiedClientAsync(
            proxy,
            new ClientOptions
            {
                Logger = new LogHook("RestoreFailed", () => Interlocked.Increment(ref failed)),
            }
        );
        await using var _ = client;
        string first = names.Queue("arguments");
        string second = names.Queue("arguments-reused");
        var arguments = new Dictionary<string, object?> { ["x-max-length"] = 10 };
        await client.QueueAsync(first, new QueueOptions { Arguments = arguments }, Wait.Ct);
        arguments["x-max-length"] = 20;
        await client.QueueAsync(second, new QueueOptions { Arguments = arguments }, Wait.Ct);

        proxy.Down = true;
        await CutAsync(proxy, client);
        if (deleted)
            await Mgmt.DeleteQueueAsync(first);
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.Equal(0, Volatile.Read(ref failed));
        Assert.Equal(10, Argument(await Mgmt.QueueAsync(first), "x-max-length").GetInt32());
        Assert.Equal(20, Argument(await Mgmt.QueueAsync(second), "x-max-length").GetInt32());
    }

    [Fact]
    public async Task An_exchange_is_declared_again_with_the_arguments_of_its_first_declare()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        string first = names.Exchange("arguments");
        var arguments = new Dictionary<string, object?> { ["alternate-exchange"] = "amq.fanout" };
        await client.DirectExchangeAsync(
            first,
            new ExchangeOptions { Arguments = arguments },
            Wait.Ct
        );
        arguments["alternate-exchange"] = "amq.topic";
        await client.DirectExchangeAsync(
            names.Exchange("arguments-reused"),
            new ExchangeOptions { Arguments = arguments },
            Wait.Ct
        );

        proxy.Down = true;
        await CutAsync(proxy, client);
        await Mgmt.DeleteExchangeAsync(first);
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.Equal(
            "amq.fanout",
            Argument(await Mgmt.ExchangeAsync(first), "alternate-exchange").GetString()
        );
    }

    [Fact]
    public async Task Bindings_are_restored_with_the_arguments_of_their_bind()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        var queue = await client.QueueAsync(names.Queue("bound"), cancellationToken: Wait.Ct);
        var arguments = new Dictionary<string, object?> { ["x-match"] = "all", ["kind"] = "a" };
        await queue.BindAsync("amq.headers", "", arguments, Wait.Ct);
        arguments["kind"] = "b";
        await queue.BindAsync("amq.headers", "", arguments, Wait.Ct);

        proxy.Down = true;
        await CutAsync(proxy, client);
        await Mgmt.DeleteQueueAsync(queue.Name);
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.Equal(
            ["a", "b"],
            (await Mgmt.QueueBindingsAsync(queue.Name))
                .Where(b => Source(b) == "amq.headers")
                .Select(b => b.GetProperty("arguments").GetProperty("kind").GetString())
                .Order()
        );
    }

    [Fact]
    public async Task An_unbind_matches_a_binding_whose_nested_argument_was_changed_afterwards()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        var queue = await client.QueueAsync(names.Queue("nested"), cancellationToken: Wait.Ct);
        var kinds = new List<object?> { "a" };
        await queue.BindAsync(
            "amq.headers",
            "",
            new Dictionary<string, object?> { ["x-match"] = "all", ["kinds"] = kinds },
            Wait.Ct
        );
        kinds.Add("b");
        await queue.UnbindAsync(
            "amq.headers",
            "",
            new Dictionary<string, object?>
            {
                ["x-match"] = "all",
                ["kinds"] = new List<object?> { "a" },
            },
            Wait.Ct
        );

        proxy.Cut();
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.DoesNotContain(await Mgmt.QueueBindingsAsync(queue.Name), b =>
            Source(b) == "amq.headers"
        );
    }

    [Fact]
    public async Task An_unbind_forgets_its_binding_when_the_arguments_change_during_the_call()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        var queue = await client.QueueAsync(names.Queue("unbinding"), cancellationToken: Wait.Ct);
        await queue.BindAsync(
            "amq.headers",
            "",
            new Dictionary<string, object?> { ["x-match"] = "all", ["kind"] = "a" },
            Wait.Ct
        );

        var arguments = new Dictionary<string, object?> { ["x-match"] = "all", ["kind"] = "a" };
        proxy.Freeze();
        Task unbind = queue.UnbindAsync("amq.headers", "", arguments, Wait.Ct);
        arguments["kind"] = "b";
        proxy.Unfreeze();
        await unbind;
        proxy.Cut();
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.DoesNotContain(await Mgmt.QueueBindingsAsync(queue.Name), b =>
            Source(b) == "amq.headers"
        );
    }

    [Fact]
    public async Task A_subscription_starts_again_with_the_arguments_of_its_first_start()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var queue = await client.QueueAsync(names.Queue("priority"), cancellationToken: Wait.Ct);
        var receiver = Wait.Signal<string>();
        var arguments = new Dictionary<string, object?> { ["x-priority"] = 10 };
        await queue.SubscribeAsync(
            _ =>
            {
                receiver.TrySetResult("restored");
                return Task.CompletedTask;
            },
            new SubscribeOptions { Arguments = arguments },
            Wait.Ct
        );
        arguments["x-priority"] = 1;
        await direct.SubscribeAsync(
            queue.Name,
            _ =>
            {
                receiver.TrySetResult("other");
                return Task.CompletedTask;
            },
            new SubscribeOptions
            {
                Arguments = new Dictionary<string, object?> { ["x-priority"] = 5 },
            },
            Wait.Ct
        );

        proxy.Cut();
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");
        await direct.PublishAsync(
            "to the highest priority",
            "",
            queue.Name,
            null,
            cancellationToken: Wait.Ct
        );

        Assert.Equal("restored", await Wait.For(receiver.Task));
    }

    private static Task<AmqpQueue> StreamAsync(AmqpClient client, Names names) =>
        client.QueueAsync(
            names.Queue("stream"),
            new QueueOptions
            {
                Arguments = new Dictionary<string, object?> { ["x-queue-type"] = "stream" },
            },
            Wait.Ct
        );

    [Fact]
    public async Task A_stream_subscription_from_first_does_not_read_the_stream_again_after_a_reconnect()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var queue = await StreamAsync(client, names);
        await direct.PublishAsync("before", "", queue.Name, cancellationToken: Wait.Ct);
        var received = new ConcurrentQueue<string>();
        int acked = 0;
        await queue.SubscribeAsync(
            async m =>
            {
                received.Enqueue(m.BodyString);
                await m.AckAsync(Wait.Ct);
                Interlocked.Increment(ref acked);
            },
            new SubscribeOptions
            {
                Arguments = new Dictionary<string, object?> { ["x-stream-offset"] = "first" },
            },
            Wait.Ct
        );
        await Wait.UntilAsync(() => Volatile.Read(ref acked) == 1, "the ack");

        proxy.Cut();
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");
        await direct.PublishAsync("after", "", queue.Name, cancellationToken: Wait.Ct);

        await Wait.UntilAsync(() => received.Contains("after"), "the message after the reconnect");
        Assert.Equal(["before", "after"], received.ToArray());
    }

    [Fact]
    public async Task A_stream_subscription_from_next_gets_the_messages_published_while_disconnected()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var queue = await StreamAsync(client, names);
        var received = new ConcurrentQueue<string>();
        int acked = 0;
        await queue.SubscribeAsync(
            async m =>
            {
                received.Enqueue(m.BodyString);
                await m.AckAsync(Wait.Ct);
                Interlocked.Increment(ref acked);
            },
            new SubscribeOptions
            {
                Arguments = new Dictionary<string, object?> { ["x-stream-offset"] = "next" },
            },
            Wait.Ct
        );
        await direct.PublishAsync("before", "", queue.Name, cancellationToken: Wait.Ct);
        await Wait.UntilAsync(() => Volatile.Read(ref acked) == 1, "the ack");

        proxy.Down = true;
        await CutAsync(proxy, client);
        await direct.PublishAsync("during", "", queue.Name, cancellationToken: Wait.Ct);
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");
        await direct.PublishAsync("after", "", queue.Name, cancellationToken: Wait.Ct);

        await Wait.UntilAsync(() => received.Contains("after"), "the message after the reconnect");
        Assert.Equal(["before", "during", "after"], received.ToArray());
    }

    [Fact]
    public async Task A_stream_subscription_resumes_at_a_message_whose_handler_still_runs()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var queue = await StreamAsync(client, names);
        var started = Wait.Signal();
        var release = Wait.Signal();
        int firstRuns = 0;
        int secondAcked = 0;
        await queue.SubscribeAsync(
            async m =>
            {
                if (m.BodyString == "first")
                {
                    if (Interlocked.Increment(ref firstRuns) == 1)
                    {
                        started.TrySetResult();
                        await release.Task;
                    }
                    return;
                }
                await m.AckAsync(Wait.Ct);
                Interlocked.Increment(ref secondAcked);
            },
            new SubscribeOptions
            {
                Workers = 2,
                Arguments = new Dictionary<string, object?> { ["x-stream-offset"] = "next" },
            },
            Wait.Ct
        );
        await direct.PublishAsync("first", "", queue.Name, cancellationToken: Wait.Ct);
        await direct.PublishAsync("second", "", queue.Name, cancellationToken: Wait.Ct);
        await Wait.For(started.Task);
        await Wait.UntilAsync(() => Volatile.Read(ref secondAcked) == 1, "the second ack");

        try
        {
            proxy.Cut();
            await Wait.UntilAsync(() => connects() == 2, "a reconnect");

            await Wait.UntilAsync(
                () => Volatile.Read(ref firstRuns) == 2,
                "the unfinished message again"
            );
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Fact]
    public async Task A_stream_subscription_delivers_a_message_again_whose_handler_threw_while_disconnected()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        int failed = 0;
        var (client, connects) = await ProxiedClientAsync(
            proxy,
            new ClientOptions
            {
                Logger = new LogHook("HandlerFailed", () => Interlocked.Increment(ref failed)),
            }
        );
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var queue = await StreamAsync(client, names);
        await direct.PublishAsync("one", "", queue.Name, cancellationToken: Wait.Ct);
        await direct.PublishAsync("two", "", queue.Name, cancellationToken: Wait.Ct);
        var started = Wait.Signal();
        var release = Wait.Signal();
        var received = new ConcurrentQueue<string>();
        await queue.SubscribeAsync(
            async m =>
            {
                received.Enqueue(m.BodyString);
                if (received.Count == 1)
                {
                    started.TrySetResult();
                    await release.Task;
                    throw new InvalidOperationException("handler failed");
                }
            },
            new SubscribeOptions
            {
                Arguments = new Dictionary<string, object?> { ["x-stream-offset"] = "first" },
            },
            Wait.Ct
        );
        await Wait.For(started.Task);

        proxy.Down = true;
        await CutAsync(proxy, client);
        release.TrySetResult();
        await Wait.UntilAsync(() => Volatile.Read(ref failed) == 1, "the failed handler");
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        await Wait.UntilAsync(() => received.Contains("two"), "the message after the reject");
        Assert.Equal(["one", "one", "two"], received.ToArray());
    }

    [Fact]
    public async Task A_stream_subscription_delivers_a_requeued_message_again_after_a_reconnect()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var queue = await StreamAsync(client, names);
        await direct.PublishAsync("one", "", queue.Name, cancellationToken: Wait.Ct);
        await direct.PublishAsync("two", "", queue.Name, cancellationToken: Wait.Ct);
        await direct.PublishAsync("three", "", queue.Name, cancellationToken: Wait.Ct);
        var started = Wait.Signal();
        var release = Wait.Signal();
        var received = new ConcurrentQueue<string>();
        await queue.SubscribeAsync(
            async m =>
            {
                received.Enqueue(m.BodyString);
                if (received.Count == 1)
                    throw new InvalidOperationException("handler failed");
                if (received.Count == 2)
                {
                    started.TrySetResult();
                    await release.Task;
                }
            },
            new SubscribeOptions
            {
                Arguments = new Dictionary<string, object?> { ["x-stream-offset"] = "first" },
            },
            Wait.Ct
        );
        await Wait.For(started.Task);

        proxy.Down = true;
        await CutAsync(proxy, client);
        release.TrySetResult();
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        await Wait.UntilAsync(() => received.Contains("three"), "the last message");
        Assert.Equal(["one", "two", "one", "two", "three"], received.ToArray());
    }

    [Fact]
    public async Task ConsumeAsync_on_a_stream_resumes_after_its_last_acked_message()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var queue = await StreamAsync(client, names);
        var received = new ConcurrentQueue<string>();
        int acked = 0;
        async Task ConsumeAsync()
        {
            await foreach (Message m in queue.ConsumeAsync(cancellationToken: Wait.Ct))
            {
                received.Enqueue(m.BodyString);
                await m.AckAsync(Wait.Ct);
                Interlocked.Increment(ref acked);
                if (m.BodyString == "after")
                    break;
            }
        }
        Task consuming = ConsumeAsync();
        await Wait.UntilAsync(
            () => client.Topology.Subscriptions() is [{ ConsumerTag: not null }],
            "the consumer"
        );
        await direct.PublishAsync("before", "", queue.Name, cancellationToken: Wait.Ct);
        await Wait.UntilAsync(() => Volatile.Read(ref acked) == 1, "the ack");

        proxy.Down = true;
        await CutAsync(proxy, client);
        await direct.PublishAsync("during", "", queue.Name, cancellationToken: Wait.Ct);
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");
        await direct.PublishAsync("after", "", queue.Name, cancellationToken: Wait.Ct);

        await Wait.For(consuming);
        Assert.Equal(["before", "during", "after"], received.ToArray());
    }

    [Fact]
    public async Task ConsumeAsync_on_a_stream_keeps_its_filter_and_its_place_after_a_reconnect()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var queue = await StreamAsync(client, names);
        Task PublishAsync(string body, string filterValue) =>
            direct.PublishAsync(
                body,
                "",
                queue.Name,
                new MessageProperties
                {
                    Headers = new Dictionary<string, object?>
                    {
                        ["x-stream-filter-value"] = filterValue,
                    },
                },
                cancellationToken: Wait.Ct
            );
        await PublishAsync("skipped before", "b");
        await PublishAsync("before", "a");
        var received = new ConcurrentQueue<string>();
        int acked = 0;
        async Task ConsumeAsync()
        {
            var options = new SubscribeOptions
            {
                Arguments = new Dictionary<string, object?>
                {
                    ["x-stream-offset"] = "first",
                    ["x-stream-filter"] = "a",
                },
            };
            await foreach (Message m in queue.ConsumeAsync(options, Wait.Ct))
            {
                received.Enqueue(m.BodyString);
                await m.AckAsync(Wait.Ct);
                Interlocked.Increment(ref acked);
                if (m.BodyString == "after")
                    break;
            }
        }
        Task consuming = ConsumeAsync();
        await Wait.UntilAsync(() => Volatile.Read(ref acked) == 1, "the ack");

        proxy.Down = true;
        await CutAsync(proxy, client);
        await PublishAsync("skipped during", "b");
        await PublishAsync("during", "a");
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");
        await PublishAsync("after", "a");

        await Wait.For(consuming);
        Assert.Equal(["before", "during", "after"], received.ToArray());
    }

    [Fact]
    public async Task A_server_named_queue_gets_a_new_name_and_stays_bound_and_consumed()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var exchange = await client.FanoutExchangeAsync(
            names.Exchange("rename"),
            cancellationToken: Wait.Ct
        );
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);
        await queue.BindAsync(exchange, cancellationToken: Wait.Ct);
        var received = new ConcurrentQueue<string>();
        await queue.SubscribeAsync(
            m =>
            {
                received.Enqueue(m.BodyString);
                return Task.CompletedTask;
            },
            cancellationToken: Wait.Ct
        );
        string oldName = queue.Name;

        proxy.Cut();
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");
        await direct.PublishAsync("after", exchange.Name, cancellationToken: Wait.Ct);

        await Wait.UntilAsync(() => received.Contains("after"), "the message after the reconnect");
        Assert.NotEqual(oldName, queue.Name);
        await Wait.UntilAsync(
            async () => await Mgmt.QueueAsync(oldName) is null,
            "the old exclusive queue to go"
        );
        Assert.Contains(await Mgmt.QueueBindingsAsync(queue.Name), b => Source(b) == exchange.Name);
    }

    [Fact]
    public async Task By_name_bind_and_subscribe_follow_a_server_named_queue_across_a_reconnect()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var exchange = await client.DirectExchangeAsync(
            names.Exchange("by-name"),
            cancellationToken: Wait.Ct
        );
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);
        await client.BindQueueAsync(queue.Name, exchange.Name, "key", cancellationToken: Wait.Ct);
        var received = new ConcurrentQueue<string>();
        var subscription = await client.SubscribeAsync(
            queue.Name,
            m =>
            {
                received.Enqueue(m.BodyString);
                return Task.CompletedTask;
            },
            cancellationToken: Wait.Ct
        );
        string oldName = queue.Name;

        proxy.Cut();
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");
        await direct.PublishAsync("after", exchange.Name, "key", cancellationToken: Wait.Ct);

        await Wait.UntilAsync(() => received.Contains("after"), "the message after the reconnect");
        Assert.NotEqual(oldName, queue.Name);
        Assert.Same(queue, subscription.Queue);
        Assert.False(subscription.IsStopped);
    }

    [Fact]
    public async Task Queues_the_broker_auto_deleted_are_not_declared_again_after_a_reconnect()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        var serverNamed = await client.QueueAsync(cancellationToken: Wait.Ct);
        var named = await client.QueueAsync(
            names.Queue("auto-delete"),
            new QueueOptions { AutoDelete = true },
            Wait.Ct
        );
        foreach (AmqpQueue queue in new[] { serverNamed, named })
        {
            var subscription = await queue.SubscribeAsync(
                _ => Task.CompletedTask,
                cancellationToken: Wait.Ct
            );
            await subscription.CancelAsync();
            await Wait.UntilAsync(
                async () => await Mgmt.QueueAsync(queue.Name) is null,
                "the broker to delete the queue"
            );
        }

        proxy.Cut();
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.Null(await Mgmt.QueueAsync(serverNamed.Name));
        Assert.Null(await Mgmt.QueueAsync(named.Name));
    }

    [Fact]
    public async Task Bindings_of_a_queue_the_broker_auto_deleted_are_not_restored()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var options = new QueueOptions { AutoDelete = true };
        var queue = await client.QueueAsync(names.Queue("auto-delete"), options, Wait.Ct);
        await queue.BindAsync("amq.fanout", cancellationToken: Wait.Ct);
        var subscription = await queue.SubscribeAsync(
            _ => Task.CompletedTask,
            cancellationToken: Wait.Ct
        );
        await subscription.CancelAsync();
        await Wait.UntilAsync(
            async () => await Mgmt.QueueAsync(queue.Name) is null,
            "the broker to delete the queue"
        );
        await direct.QueueAsync(queue.Name, options, Wait.Ct);

        proxy.Cut();
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.DoesNotContain(await Mgmt.QueueBindingsAsync(queue.Name), b =>
            Source(b) == "amq.fanout"
        );
    }

    [Fact]
    public async Task A_subscription_started_during_the_cancel_of_the_last_one_keeps_its_queue()
    {
        await using var proxy = new TcpProxy();
        var (client, _) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);
        var first = await queue.SubscribeAsync(_ => Task.CompletedTask, cancellationToken: Wait.Ct);
        var received = Wait.Signal();

        proxy.Down = true;
        proxy.Cut();
        await Wait.UntilAsync(() => client.Connection is null, "the connection loss");
        Task<Subscription> starting = queue.SubscribeAsync(
            _ =>
            {
                received.TrySetResult();
                return Task.CompletedTask;
            },
            cancellationToken: Wait.Ct
        );
        await Wait.For(first.CancelAsync());
        proxy.Down = false;
        var second = await Wait.For(starting);

        await queue.PublishAsync("after", cancellationToken: Wait.Ct);
        await Wait.For(received.Task);
        Assert.False(second.IsStopped);
    }

    [Fact]
    public async Task A_subscription_that_loses_the_race_with_the_last_cancel_forgets_the_queue()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, _) = await ProxiedClientAsync(proxy);
        await using var __ = client;
        var options = new QueueOptions { AutoDelete = true };
        var queue = await client.QueueAsync(names.Queue("auto-delete"), options, Wait.Ct);
        var first = await queue.SubscribeAsync(_ => Task.CompletedTask, cancellationToken: Wait.Ct);

        proxy.Freeze();
        Task<Subscription> starting = queue.SubscribeAsync(
            _ => Task.CompletedTask,
            cancellationToken: Wait.Ct
        );
        Task cancel = first.CancelAsync();
        proxy.Unfreeze();
        await Wait.For(cancel);
        var error = await Assert.ThrowsAsync<ChannelClosedException>(() => Wait.For(starting));

        Assert.Equal(404, error.ReplyCode);
        Assert.NotSame(queue, await client.QueueAsync(queue.Name, options, Wait.Ct));
        Assert.NotNull(await Mgmt.QueueAsync(queue.Name));
    }

    [Fact]
    public async Task The_last_cancel_during_the_restore_deletes_the_auto_delete_queues()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        Subscription[] subscriptions = [];
        // The binding fails after the restore has declared the queues again
        var logger = new LogHook("RestoreFailed", () =>
        {
            foreach (Subscription subscription in subscriptions)
                subscription.CancelAsync();
        });
        var (client, connects) = await ProxiedClientAsync(
            proxy,
            new ClientOptions { Logger = logger }
        );
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var missing = await direct.FanoutExchangeAsync(
            names.Exchange("missing"),
            cancellationToken: Wait.Ct
        );
        var exchange = await client.FanoutExchangeAsync(
            names.Exchange("stale"),
            cancellationToken: Wait.Ct
        );
        var serverNamed = await client.QueueAsync(cancellationToken: Wait.Ct);
        var named = await client.QueueAsync(
            names.Queue("stale"),
            new QueueOptions { AutoDelete = true },
            Wait.Ct
        );
        await named.BindAsync(missing.Name, cancellationToken: Wait.Ct);
        await named.BindAsync(exchange, cancellationToken: Wait.Ct);
        subscriptions =
        [
            await serverNamed.SubscribeAsync(_ => Task.CompletedTask, cancellationToken: Wait.Ct),
            await named.SubscribeAsync(_ => Task.CompletedTask, cancellationToken: Wait.Ct),
        ];
        string oldName = serverNamed.Name;

        proxy.Down = true;
        await CutAsync(proxy, client);
        await Wait.UntilAsync(
            async () => await Mgmt.QueueAsync(named.Name) is null,
            "the broker to delete the queue"
        );
        await missing.DeleteAsync(cancellationToken: Wait.Ct);
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.All(subscriptions, s => Assert.True(s.IsStopped));
        Assert.NotEqual(oldName, serverNamed.Name);
        Assert.Null(await Mgmt.QueueAsync(serverNamed.Name));
        Assert.Null(await Mgmt.QueueAsync(named.Name));
        Assert.DoesNotContain(await Mgmt.ExchangeSourceBindingsAsync(exchange.Name), b =>
            b.GetProperty("destination").GetString() == named.Name
        );
    }

    [Fact]
    public async Task A_refused_delete_of_a_stale_auto_delete_queue_does_not_fail_the_reconnect()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var options = new QueueOptions { AutoDelete = true };
        Subscription[] subscriptions = [];
        var logger = new LogHook("RestoreFailed", () =>
        {
            foreach (Subscription subscription in subscriptions)
                subscription.CancelAsync();
        });
        var (client, connects) = await ProxiedClientAsync(
            proxy,
            new ClientOptions { Logger = logger }
        );
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var missing = await direct.FanoutExchangeAsync(
            names.Exchange("missing"),
            cancellationToken: Wait.Ct
        );
        var inUse = await client.QueueAsync(names.Queue("in-use"), options, Wait.Ct);
        var stale = await client.QueueAsync(names.Queue("stale"), options, Wait.Ct);
        await inUse.BindAsync(missing.Name, cancellationToken: Wait.Ct);
        await missing.DeleteAsync(cancellationToken: Wait.Ct);
        subscriptions =
        [
            await inUse.SubscribeAsync(_ => Task.CompletedTask, cancellationToken: Wait.Ct),
            await stale.SubscribeAsync(_ => Task.CompletedTask, cancellationToken: Wait.Ct),
        ];
        await direct.SubscribeAsync(
            inUse.Name,
            _ => Task.CompletedTask,
            cancellationToken: Wait.Ct
        );

        proxy.Cut();
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.Equal(2, proxy.Accepted);
        Assert.Null(await Mgmt.QueueAsync(stale.Name));
        Assert.NotNull(await Mgmt.QueueAsync(inUse.Name));
        Assert.NotSame(inUse, await client.QueueAsync(inUse.Name, options, Wait.Ct));
    }

    [Fact]
    public async Task A_queue_that_the_restore_could_not_declare_again_is_not_deleted()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        Subscription? subscription = null;
        var logger = new LogHook("RestoreFailed", () => subscription!.CancelAsync());
        var (client, connects) = await ProxiedClientAsync(
            proxy,
            new ClientOptions { Logger = logger }
        );
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var queue = await client.QueueAsync(
            names.Queue("taken"),
            new QueueOptions { AutoDelete = true },
            Wait.Ct
        );
        subscription = await queue.SubscribeAsync(
            _ => Task.CompletedTask,
            cancellationToken: Wait.Ct
        );

        proxy.Down = true;
        await CutAsync(proxy, client);
        await Wait.UntilAsync(
            async () => await Mgmt.QueueAsync(queue.Name) is null,
            "the broker to delete the queue"
        );
        await direct.QueueAsync(queue.Name, cancellationToken: Wait.Ct);
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.True(subscription.IsStopped);
        Assert.NotNull(await Mgmt.QueueAsync(queue.Name));
    }

    [Fact]
    public async Task The_next_restore_deletes_the_stale_queue_of_a_restore_that_was_cut()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        Subscription? subscription = null;
        // The binding fails after the restore has declared the queue again
        var logger = new LogHook("RestoreFailed", () =>
        {
            subscription!.CancelAsync();
            proxy.Cut();
        });
        var (client, connects) = await ProxiedClientAsync(
            proxy,
            new ClientOptions { Logger = logger }
        );
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var missing = await direct.FanoutExchangeAsync(
            names.Exchange("missing"),
            cancellationToken: Wait.Ct
        );
        var queue = await client.QueueAsync(
            names.Queue("stale"),
            new QueueOptions { AutoDelete = true },
            Wait.Ct
        );
        await queue.BindAsync(missing.Name, cancellationToken: Wait.Ct);
        await missing.DeleteAsync(cancellationToken: Wait.Ct);
        subscription = await queue.SubscribeAsync(
            _ => Task.CompletedTask,
            cancellationToken: Wait.Ct
        );

        proxy.Down = true;
        await CutAsync(proxy, client);
        await Wait.UntilAsync(
            async () => await Mgmt.QueueAsync(queue.Name) is null,
            "the broker to delete the queue"
        );
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.True(subscription.IsStopped);
        Assert.Null(await Mgmt.QueueAsync(queue.Name));
    }

    [Fact]
    public async Task A_queue_that_the_next_restore_could_not_declare_again_is_not_deleted()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        Subscription? subscription = null;
        var cut = Wait.Signal();
        // The binding fails after the first restore has declared the queue again, and the declare
        // fails in the next restore
        var logger = new LogHook("RestoreFailed", () =>
        {
            if (cut.Task.IsCompleted)
            {
                subscription!.CancelAsync();
                return;
            }
            proxy.Down = true;
            proxy.Cut();
            cut.SetResult();
        });
        var (client, connects) = await ProxiedClientAsync(
            proxy,
            new ClientOptions { Logger = logger }
        );
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var missing = await direct.FanoutExchangeAsync(
            names.Exchange("missing"),
            cancellationToken: Wait.Ct
        );
        var queue = await client.QueueAsync(
            names.Queue("taken"),
            new QueueOptions { AutoDelete = true },
            Wait.Ct
        );
        await queue.BindAsync(missing.Name, cancellationToken: Wait.Ct);
        await missing.DeleteAsync(cancellationToken: Wait.Ct);
        subscription = await queue.SubscribeAsync(
            _ => Task.CompletedTask,
            cancellationToken: Wait.Ct
        );

        proxy.Down = true;
        await CutAsync(proxy, client);
        await Wait.UntilAsync(
            async () => await Mgmt.QueueAsync(queue.Name) is null,
            "the broker to delete the queue"
        );
        proxy.Down = false;
        await Wait.For(cut.Task);
        await direct.DeleteQueueAsync(queue.Name, cancellationToken: Wait.Ct);
        await direct.QueueAsync(queue.Name, cancellationToken: Wait.Ct);
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.True(subscription.IsStopped);
        Assert.NotNull(await Mgmt.QueueAsync(queue.Name));
    }

    [Fact]
    public async Task A_subscription_that_fails_to_resume_does_not_leak_a_channel()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        int connects = 0;
        await using var client = await Clients.StartAsync(
            proxy.Uri("?channel_max=2"),
            Quick with
            {
                OnConnected = (_, _) =>
                {
                    Interlocked.Increment(ref connects);
                    return Task.CompletedTask;
                },
            }
        );
        await using var direct = await Clients.StartAsync();
        var queue = await direct.QueueAsync(names.Queue("gone"), cancellationToken: Wait.Ct);
        var subscription = await client.SubscribeAsync(
            queue.Name,
            _ => Task.CompletedTask,
            cancellationToken: Wait.Ct
        );

        proxy.Freeze();
        await CutAsync(proxy, client);
        await queue.DeleteAsync(cancellationToken: Wait.Ct);
        proxy.Unfreeze();
        await Wait.UntilAsync(() => Volatile.Read(ref connects) == 2, "a reconnect");

        await Assert.ThrowsAsync<ChannelClosedException>(() => Wait.For(subscription.Completion));
        // The restore holds one channel, so the publish channel is the second of two
        await client.PublishAsync("fits", "", queue.Name, cancellationToken: Wait.Ct);
    }

    [Fact]
    public async Task An_exclusive_subscription_starts_again_when_the_other_consumer_is_gone()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        int refused = 0;
        var (client, connects) = await ProxiedClientAsync(
            proxy,
            new ClientOptions
            {
                Logger = new LogHook("SubscriptionResumeRefused", () =>
                    Interlocked.Increment(ref refused)
                ),
            }
        );
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var queue = await client.QueueAsync(names.Queue("exclusive"), cancellationToken: Wait.Ct);
        var exclusive = new SubscribeOptions { Exclusive = true };
        var received = Wait.Signal<string>();
        var subscription = await queue.SubscribeAsync(
            m =>
            {
                received.TrySetResult(m.BodyString);
                return Task.CompletedTask;
            },
            exclusive,
            Wait.Ct
        );

        proxy.Down = true;
        await CutAsync(proxy, client);
        await Wait.UntilAsync(
            async () => (await direct.PassiveDeclareAsync(queue.Name)).ConsumerCount == 0,
            "the broker to drop the consumer"
        );
        var other = await direct.SubscribeAsync(
            queue.Name,
            _ => Task.CompletedTask,
            exclusive,
            Wait.Ct
        );
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");
        await Wait.UntilAsync(() => Volatile.Read(ref refused) >= 2, "a refused retry");
        Assert.False(subscription.IsStopped);
        Assert.Null(subscription.ConsumerTag);
        await Wait.For(other.CancelAsync());
        await direct.PublishAsync("after", "", queue.Name, cancellationToken: Wait.Ct);

        Assert.Equal("after", await Wait.For(received.Task));
        Assert.False(subscription.IsStopped);
    }

    [Fact]
    public async Task A_subscription_on_an_exclusive_queue_starts_again_when_the_queue_is_free()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        int refused = 0;
        var (client, connects) = await ProxiedClientAsync(
            proxy,
            new ClientOptions
            {
                Logger = new LogHook("SubscriptionResumeRefused", () =>
                    Interlocked.Increment(ref refused)
                ),
            }
        );
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var exchange = await client.FanoutExchangeAsync(
            names.Exchange("locked"),
            cancellationToken: Wait.Ct
        );
        var exclusive = new QueueOptions { Exclusive = true };
        // Not from names: the broker deletes the queue with its connection
        var queue = await client.QueueAsync(Broker.Name("locked"), exclusive, Wait.Ct);
        await queue.BindAsync(exchange, cancellationToken: Wait.Ct);
        var received = Wait.Signal<string>();
        var subscription = await queue.SubscribeAsync(
            m =>
            {
                received.TrySetResult(m.BodyString);
                return Task.CompletedTask;
            },
            cancellationToken: Wait.Ct
        );

        proxy.Down = true;
        await CutAsync(proxy, client);
        await Wait.UntilAsync(
            async () => await Mgmt.QueueAsync(queue.Name) is null,
            "the broker to delete the queue with its connection"
        );
        // Stands in for the client's old connection, which the broker has not dropped yet
        await using var owner = await Clients.StartAsync();
        await owner.QueueAsync(queue.Name, exclusive, Wait.Ct);
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");
        await Wait.UntilAsync(() => Volatile.Read(ref refused) >= 2, "a refused retry");
        Assert.False(subscription.IsStopped);
        await Wait.For(owner.StopAsync());
        await Wait.UntilAsync(
            () => subscription.ConsumerTag is not null,
            "the subscription to consume again"
        );
        await direct.PublishAsync("after", exchange.Name, cancellationToken: Wait.Ct);

        Assert.Equal("after", await Wait.For(received.Task));
        Assert.False(subscription.IsStopped);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_delete_waits_for_the_declare_of_a_retry(bool retryFirst)
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        await using var client = await Clients.StartAsync(proxy.Uri());
        await using var direct = await Clients.StartAsync();
        var queue = await client.QueueAsync(names.Queue("deleted"), cancellationToken: Wait.Ct);
        await queue.BindAsync("amq.fanout", cancellationToken: Wait.Ct);
        AmqpChannel channel = await client.Connection!.OpenChannelAsync(Wait.Ct);
        // The broker lost the queue, so a declare of the retry brings it back
        await direct.DeleteQueueAsync(queue.Name, cancellationToken: Wait.Ct);

        // The first of the two holds the lock while its call waits in the proxy
        proxy.Freeze();
        Func<Task> retry = () => client.Topology.RestoreQueueAsync(queue, channel, Wait.Ct);
        Func<Task> delete = () => queue.DeleteAsync(cancellationToken: Wait.Ct);
        Task first = (retryFirst ? retry : delete)();
        Task second = (retryFirst ? delete : retry)();
        proxy.Unfreeze();
        await Wait.For(first);
        await Wait.For(second);

        Assert.Null(await Mgmt.QueueAsync(queue.Name));
        // The next attempt
        await client.Topology.RestoreQueueAsync(queue, channel, Wait.Ct);
        Assert.Null(await Mgmt.QueueAsync(queue.Name));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_binding_that_is_removed_during_the_declare_of_a_retry_is_not_restored(
        bool retryFirst
    )
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        await using var client = await Clients.StartAsync(proxy.Uri());
        var queue = await client.QueueAsync(names.Queue("unbound"), cancellationToken: Wait.Ct);
        await queue.BindAsync("amq.fanout", cancellationToken: Wait.Ct);
        AmqpChannel channel = await client.Connection!.OpenChannelAsync(Wait.Ct);

        // The first of the two holds the lock while its call waits in the proxy
        proxy.Freeze();
        Func<Task> retry = () => client.Topology.RestoreQueueAsync(queue, channel, Wait.Ct);
        Func<Task> unbind = () => queue.UnbindAsync("amq.fanout", cancellationToken: Wait.Ct);
        Task first = (retryFirst ? retry : unbind)();
        Task second = (retryFirst ? unbind : retry)();
        proxy.Unfreeze();
        await Wait.For(first);
        await Wait.For(second);

        Assert.DoesNotContain(await Mgmt.QueueBindingsAsync(queue.Name), b =>
            Source(b) == "amq.fanout"
        );
        // The next attempt
        await client.Topology.RestoreQueueAsync(queue, channel, Wait.Ct);
        Assert.DoesNotContain(await Mgmt.QueueBindingsAsync(queue.Name), b =>
            Source(b) == "amq.fanout"
        );
    }

    [Fact]
    public async Task A_queue_that_is_deleted_while_its_subscription_retries_stays_deleted()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        int connects = 0;
        int refused = 0;
        await using var client = await Clients.StartAsync(
            proxy.Uri(),
            Quick with
            {
                MaxRetries = null,
                Logger = new LogHook("SubscriptionResumeRefused", () =>
                    Interlocked.Increment(ref refused)
                ),
                OnConnected = (_, _) =>
                {
                    Interlocked.Increment(ref connects);
                    return Task.CompletedTask;
                },
            }
        );
        await using var direct = await Clients.StartAsync();
        var queue = await client.QueueAsync(names.Queue("retried"), cancellationToken: Wait.Ct);
        await queue.BindAsync("amq.fanout", cancellationToken: Wait.Ct);
        var exclusive = new SubscribeOptions { Exclusive = true };
        var subscription = await queue.SubscribeAsync(_ => Task.CompletedTask, exclusive, Wait.Ct);

        proxy.Down = true;
        await CutAsync(proxy, client);
        await Wait.UntilAsync(
            async () => (await direct.PassiveDeclareAsync(queue.Name)).ConsumerCount == 0,
            "the broker to drop the consumer"
        );
        await direct.SubscribeAsync(queue.Name, _ => Task.CompletedTask, exclusive, Wait.Ct);
        proxy.Down = false;
        await Wait.UntilAsync(() => Volatile.Read(ref connects) == 2, "a reconnect");
        await Wait.UntilAsync(() => Volatile.Read(ref refused) >= 2, "a refused retry");
        // Each attempt declares and binds the queue again
        await queue.DeleteAsync(cancellationToken: Wait.Ct);
        int before = Volatile.Read(ref refused);
        await Wait.UntilAsync(() => Volatile.Read(ref refused) >= before + 3, "3 more attempts");

        Assert.Null(await Mgmt.QueueAsync(queue.Name));
        Assert.False(subscription.IsStopped);
        await Wait.For(subscription.CancelAsync());
    }

    [Fact]
    public async Task A_retry_that_waits_for_a_client_call_ends_when_its_subscription_stops()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        await using var client = await Clients.StartAsync(proxy.Uri());
        await using var direct = await Clients.StartAsync();
        var queue = await client.QueueAsync(names.Queue("waiting"), cancellationToken: Wait.Ct);
        var other = await client.QueueAsync(names.Queue("purged"), cancellationToken: Wait.Ct);
        AmqpChannel channel = await client.Connection!.OpenChannelAsync(Wait.Ct);
        // The broker lost the queue, so a declare of the retry brings it back
        await direct.DeleteQueueAsync(queue.Name, cancellationToken: Wait.Ct);
        // Stands in for the stop token of the subscription
        using var stop = new CancellationTokenSource();

        proxy.Freeze();
        Task<uint> call = other.PurgeAsync(Wait.Ct);
        Task restore = client.Topology.RestoreQueueAsync(queue, channel, stop.Token);
        await stop.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Wait.For(restore));
        proxy.Unfreeze();
        await Wait.For(call);

        // A declare that is cancelled after it was sent closes its channel
        Assert.False(channel.IsClosed);
        Assert.Null(await Mgmt.QueueAsync(queue.Name));
    }

    [Fact]
    public async Task A_retry_on_a_lost_connection_does_not_hold_up_the_client_calls()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        var queue = await client.QueueAsync(names.Queue("lost"), cancellationToken: Wait.Ct);
        AmqpChannel channel = await client.Connection!.OpenChannelAsync(Wait.Ct);

        proxy.Freeze();
        Task restore = client.Topology.RestoreQueueAsync(queue, channel, Wait.Ct);
        proxy.Cut();
        // Before the reconnect, which the frozen proxy holds
        await Assert.ThrowsAsync<ConnectionClosedException>(() => Wait.For(restore));
        Assert.Equal(1, connects());
        Task<uint> call = queue.PurgeAsync(Wait.Ct);
        proxy.Unfreeze();

        Assert.Equal(0u, await Wait.For(call));
    }

    [Fact]
    public async Task A_subscription_starts_again_when_its_missing_queue_is_back()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        int refused = 0;
        var (client, connects) = await ProxiedClientAsync(
            proxy,
            new ClientOptions
            {
                Logger = new LogHook("SubscriptionResumeRefused", () =>
                    Interlocked.Increment(ref refused)
                ),
            }
        );
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        // Declared by another client, so this client does not declare it again
        var queue = await direct.QueueAsync(names.Queue("back"), cancellationToken: Wait.Ct);
        var received = Wait.Signal<string>();
        var subscription = await client.SubscribeAsync(
            queue.Name,
            m =>
            {
                received.TrySetResult(m.BodyString);
                return Task.CompletedTask;
            },
            cancellationToken: Wait.Ct
        );

        proxy.Down = true;
        await CutAsync(proxy, client);
        await queue.DeleteAsync(cancellationToken: Wait.Ct);
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");
        await Wait.UntilAsync(() => Volatile.Read(ref refused) >= 2, "a refused retry");
        Assert.False(subscription.IsStopped);
        await direct.QueueAsync(queue.Name, cancellationToken: Wait.Ct);
        await direct.PublishAsync("after", "", queue.Name, cancellationToken: Wait.Ct);

        Assert.Equal("after", await Wait.For(received.Task));
        Assert.False(subscription.IsStopped);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(3)]
    public async Task A_subscription_stops_when_the_broker_keeps_refusing_it_after_a_reconnect(
        int maxRetries
    )
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        int refused = 0;
        await using var client = await Clients.StartAsync(
            proxy.Uri(),
            Quick with
            {
                MaxRetries = maxRetries,
                Logger = new LogHook("SubscriptionResumeRefused", () =>
                    Interlocked.Increment(ref refused)
                ),
            }
        );
        await using var direct = await Clients.StartAsync();
        var queue = await direct.QueueAsync(names.Queue("refused"), cancellationToken: Wait.Ct);
        var subscription = await client.SubscribeAsync(
            queue.Name,
            _ => Task.CompletedTask,
            cancellationToken: Wait.Ct
        );

        proxy.Freeze();
        await CutAsync(proxy, client);
        await queue.DeleteAsync(cancellationToken: Wait.Ct);
        proxy.Unfreeze();

        var error = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            Wait.For(subscription.Completion)
        );
        Assert.Equal(404, error.ReplyCode);
        Assert.True(subscription.IsStopped);
        // The restore and every attempt but the last, which stopped the subscription. Like the
        // reconnect, a limit below 1 allows 1 attempt
        Assert.Equal(Math.Max(maxRetries, 1), Volatile.Read(ref refused));
        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task A_refused_subscription_keeps_trying_when_MaxRetries_is_not_set()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var logger = new RestoreFaultLogger(new InvalidOperationException(), faults: 0);
        int connects = 0;
        await using var client = await Clients.StartAsync(
            proxy.Uri(),
            Quick with
            {
                MaxRetries = null,
                Logger = logger,
                OnConnected = (_, _) =>
                {
                    Interlocked.Increment(ref connects);
                    return Task.CompletedTask;
                },
            }
        );
        await using var direct = await Clients.StartAsync();
        var queue = await direct.QueueAsync(names.Queue("refused"), cancellationToken: Wait.Ct);
        var subscription = await client.SubscribeAsync(
            queue.Name,
            _ => Task.CompletedTask,
            cancellationToken: Wait.Ct
        );

        proxy.Freeze();
        await CutAsync(proxy, client);
        await queue.DeleteAsync(cancellationToken: Wait.Ct);
        proxy.Unfreeze();
        await Wait.UntilAsync(() => Volatile.Read(ref connects) == 2, "a reconnect");
        int logged = logger.Entries.Count;
        await Wait.UntilAsync(() => logger.Entries.Count >= logged + 12, "12 refused attempts");

        Assert.False(subscription.IsStopped);
        Assert.False(subscription.Completion.IsCompleted);
        Assert.Null(subscription.ConsumerTag);
        Assert.True(client.IsConnected);
        // Each attempt logs its refusal and nothing else
        Assert.All(logger.Entries.Skip(logged), e =>
            Assert.Equal((LogLevel.Warning, 17), (e.Level, e.Id))
        );
        await Wait.For(subscription.CancelAsync());
        await Wait.For(subscription.Completion);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_stop_ends_the_retries_of_a_refused_subscription(bool stopClient)
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        int refused = 0;
        // Each retry waits 60 to 100 ms
        var delay = TimeSpan.FromMilliseconds(100);
        await using var client = await Clients.StartAsync(
            proxy.Uri(),
            new ClientOptions
            {
                ReconnectDelay = delay,
                MaxReconnectDelay = delay,
                Logger = new LogHook("SubscriptionResumeRefused", () =>
                    Interlocked.Increment(ref refused)
                ),
            }
        );
        await using var direct = await Clients.StartAsync();
        var queue = await direct.QueueAsync(names.Queue("stopped"), cancellationToken: Wait.Ct);
        var subscription = await client.SubscribeAsync(
            queue.Name,
            _ => Task.CompletedTask,
            cancellationToken: Wait.Ct
        );
        // A running handler holds the client's stop, which would close the connection under the
        // retries and end them that way
        var busy = await client.QueueAsync(names.Queue("busy"), cancellationToken: Wait.Ct);
        var handling = Wait.Signal();
        var release = Wait.Signal();
        await busy.SubscribeAsync(
            async _ =>
            {
                handling.TrySetResult();
                await Wait.For(release.Task);
            },
            cancellationToken: Wait.Ct
        );

        proxy.Down = true;
        await CutAsync(proxy, client);
        await queue.DeleteAsync(cancellationToken: Wait.Ct);
        proxy.Down = false;
        await Wait.UntilAsync(() => Volatile.Read(ref refused) >= 1, "the refusal");
        await busy.PublishAsync("held", cancellationToken: Wait.Ct);
        await Wait.For(handling.Task);
        Task stop = stopClient ? client.StopAsync() : subscription.CancelAsync();
        await Wait.For(subscription.Completion);
        int before = Volatile.Read(ref refused);

        Assert.True(subscription.IsStopped);
        await Task.Delay(3 * delay, Wait.Ct);
        // An attempt that was in progress at the stop can still be refused
        Assert.InRange(Volatile.Read(ref refused), before, before + 1);
        Assert.True(client.IsConnected);
        release.TrySetResult();
        await Wait.For(stop);
    }

    [Fact]
    public async Task A_refused_subscription_starts_again_after_another_reconnect()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        int refused = 0;
        var (client, connects) = await ProxiedClientAsync(
            proxy,
            new ClientOptions
            {
                Logger = new LogHook("SubscriptionResumeRefused", () =>
                    Interlocked.Increment(ref refused)
                ),
            }
        );
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var queue = await direct.QueueAsync(names.Queue("again"), cancellationToken: Wait.Ct);
        var received = Wait.Signal<string>();
        var subscription = await client.SubscribeAsync(
            queue.Name,
            m =>
            {
                received.TrySetResult(m.BodyString);
                return Task.CompletedTask;
            },
            cancellationToken: Wait.Ct
        );

        proxy.Down = true;
        await CutAsync(proxy, client);
        await queue.DeleteAsync(cancellationToken: Wait.Ct);
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");
        await Wait.UntilAsync(() => Volatile.Read(ref refused) >= 1, "the refusal");
        proxy.Down = true;
        await CutAsync(proxy, client);
        await direct.QueueAsync(queue.Name, cancellationToken: Wait.Ct);
        proxy.Down = false;
        await Wait.UntilAsync(() => connects() == 3, "a second reconnect");
        await direct.PublishAsync("after", "", queue.Name, cancellationToken: Wait.Ct);

        Assert.Equal("after", await Wait.For(received.Task));
        Assert.False(subscription.IsStopped);
        Assert.Equal(1u, (await client.PassiveDeclareAsync(queue.Name)).ConsumerCount);
    }

    [Fact]
    public async Task A_publish_waits_for_the_reconnect_while_the_broker_is_unreachable()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        var queue = await client.QueueAsync(names.Queue("outage"), cancellationToken: Wait.Ct);
        await using var direct = await Clients.StartAsync();

        proxy.Down = true;
        await CutAsync(proxy, client);
        Task publish = queue.PublishAsync("during", cancellationToken: Wait.Ct);
        await Task.Delay(300, Wait.Ct);
        Assert.False(publish.IsCompleted);
        proxy.Down = false;
        await Wait.For(publish);

        Assert.Equal(2, connects());
        Assert.Equal(
            "during",
            (await direct.GetAsync(queue.Name, noAck: true, Wait.Ct))!.BodyString
        );
    }

    [Fact]
    public async Task A_publish_in_flight_when_the_connection_drops_fails()
    {
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);
        await queue.PublishAsync("warm up", cancellationToken: Wait.Ct);

        proxy.Freeze();
        Task publish = queue.PublishAsync("unconfirmed", cancellationToken: Wait.Ct);
        await Task.Delay(100, Wait.Ct);
        Assert.False(publish.IsCompleted);
        proxy.Cut();
        proxy.Unfreeze();

        await Assert.ThrowsAsync<ConnectionClosedException>(() => Wait.For(publish));
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");
    }

    [Fact]
    public async Task Client_calls_in_OnConnected_fail_after_its_connection_dropped()
    {
        await using var proxy = new TcpProxy();
        int calls = 0;
        var dropped = Wait.Signal();
        var outsideWaits = Wait.Signal();
        var errors = Wait.Signal<Exception?[]>();
        var (client, connects) = await ProxiedClientAsync(
            proxy,
            new ClientOptions
            {
                OnConnected = async (c, _) =>
                {
                    if (Interlocked.Increment(ref calls) != 2)
                        return;
                    proxy.Cut();
                    await Wait.UntilAsync(() => !c.IsConnected, "the drop");
                    dropped.TrySetResult();
                    await Wait.For(outsideWaits.Task);
                    errors.TrySetResult([
                        await Record.ExceptionAsync(() =>
                            Wait.For(c.QueueAsync(cancellationToken: Wait.Ct))
                        ),
                        await Record.ExceptionAsync(() =>
                            Wait.For(c.PublishAsync("x", "", "q", cancellationToken: Wait.Ct))
                        ),
                    ]);
                },
            }
        );
        await using var _ = client;

        proxy.Cut();
        await Wait.For(dropped.Task);
        Task<AmqpQueue> outside = client.QueueAsync(cancellationToken: Wait.Ct);
        outsideWaits.TrySetResult();

        Assert.All(await Wait.For(errors.Task), error =>
            Assert.IsType<ConnectionClosedException>(error)
        );
        AmqpQueue queue = await Wait.For(outside);
        await Wait.UntilAsync(() => connects() == 3, "a reconnect after the drop in OnConnected");
        await queue.PublishAsync("after", cancellationToken: Wait.Ct);
        Assert.Equal("after", (await queue.GetAsync(noAck: true, Wait.Ct))!.BodyString);
    }

    [Fact]
    public async Task A_handler_subscribed_in_OnConnected_waits_for_the_reconnect()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        string requests = names.Queue("onconnected-in");
        string replies = names.Queue("onconnected-out");
        int calls = 0;
        var handling = Wait.Signal();
        var disconnected = Wait.Signal();
        var published = Wait.Signal<Exception?>();
        CancellationToken ct = Wait.Ct;
        var (client, _) = await ProxiedClientAsync(
            proxy,
            new ClientOptions
            {
                OnConnected = async (c, _) =>
                {
                    if (Interlocked.Increment(ref calls) != 1)
                        return;
                    await c.QueueAsync(replies, cancellationToken: ct);
                    var queue = await c.QueueAsync(requests, cancellationToken: ct);
                    await queue.SubscribeAsync(
                        async _ =>
                        {
                            handling.TrySetResult();
                            await disconnected.Task;
                            published.TrySetResult(
                                await Record.ExceptionAsync(() =>
                                    c.PublishAsync("reply", "", replies, cancellationToken: ct)
                                )
                            );
                        },
                        cancellationToken: ct
                    );
                },
            }
        );
        await using var __ = client;
        await client.PublishAsync("request", "", requests, cancellationToken: ct);
        await Wait.For(handling.Task);

        proxy.Down = true;
        await CutAsync(proxy, client);
        disconnected.TrySetResult();
        await Task.Delay(300, ct);
        Assert.False(published.Task.IsCompleted);
        proxy.Down = false;

        Assert.Null(await Wait.For(published.Task));
    }

    [Fact]
    public async Task An_unexpected_exception_in_a_reconnect_is_logged_and_retried()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        await using var direct = await Clients.StartAsync();
        var unexpected = new InvalidOperationException("Unexpected");
        var logger = new RestoreFaultLogger(unexpected, faults: 2);
        var (client, connects) = await ProxiedClientAsync(
            proxy,
            new ClientOptions { Logger = logger }
        );
        await using var _ = client;
        string name = names.Queue("unexpected");
        await client.QueueAsync(name, cancellationToken: Wait.Ct);
        await Mgmt.DeleteQueueAsync(name);
        await direct.QueueAsync(name, new QueueOptions { AutoDelete = true }, Wait.Ct);

        proxy.Cut();
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.Equal(
            2,
            logger.Entries.Count(e =>
                e.Level == LogLevel.Error && e.Id == 11 && e.Error == unexpected
            )
        );
    }

    [Fact]
    public async Task StopAsync_after_giving_up_waits_for_a_running_handler()
    {
        await using var proxy = new TcpProxy();
        var (client, _) = await ProxiedClientAsync(proxy, new ClientOptions { MaxRetries = 1 });
        await using var __ = client;
        var queue = await client.TempQueueAsync();
        var running = Wait.Signal();
        var release = Wait.Signal();
        var subscription = await queue.SubscribeAsync(
            async _ =>
            {
                running.TrySetResult();
                await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
            },
            cancellationToken: Wait.Ct
        );
        await queue.PublishAsync("work", cancellationToken: Wait.Ct);
        await Wait.For(running.Task);
        proxy.Down = true;
        proxy.Cut();
        await Wait.UntilAsync(() => subscription.IsStopped, "the client to give up");

        Task stop = client.StopAsync();
        await Task.Delay(100, Wait.Ct);
        Assert.False(stop.IsCompleted);
        release.SetResult();
        await Wait.For(stop);
    }

    [Fact]
    public async Task The_client_gives_up_after_MaxRetries_and_calls_OnFailed()
    {
        await using var proxy = new TcpProxy();
        var failed = Wait.Signal<Exception>();
        var (client, _) = await ProxiedClientAsync(
            proxy,
            new ClientOptions
            {
                MaxRetries = 3,
                OnFailed = e =>
                {
                    failed.TrySetResult(e);
                    return Task.CompletedTask;
                },
            }
        );
        await using var __ = client;

        proxy.Down = true;
        proxy.Cut();
        Exception error = await Wait.For(failed.Task);

        Assert.NotNull(error);
        Assert.Equal(4, proxy.Accepted);
        Assert.False(client.IsStarted);
        Assert.False(client.IsConnected);
        proxy.Down = false;
        var giveUp = await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            Wait.For(client.QueueAsync(cancellationToken: Wait.Ct))
        );
        Assert.Contains("Gave up", giveUp.Message, StringComparison.Ordinal);
        await Wait.For(client.StopAsync());
    }

    [Fact]
    public async Task Giving_up_with_no_waiting_call_leaves_no_unobserved_exception()
    {
        Exception? error = null;
        List<Exception> unobserved = await Unobserved.CollectAsync(async () =>
        {
            await using var proxy = new TcpProxy();
            var failed = Wait.Signal<Exception>();
            var (client, _) = await ProxiedClientAsync(
                proxy,
                new ClientOptions
                {
                    MaxRetries = 1,
                    OnFailed = e =>
                    {
                        failed.TrySetResult(e);
                        return Task.CompletedTask;
                    },
                }
            );
            await using var __ = client;
            proxy.Down = true;
            proxy.Cut();
            error = await Wait.For(failed.Task);
        });

        Assert.DoesNotContain(unobserved, e => e.InnerException == error);
    }

    [Fact]
    public async Task Giving_up_after_MaxRetries_ends_the_subscription()
    {
        await using var proxy = new TcpProxy();
        var (client, _) = await ProxiedClientAsync(proxy, new ClientOptions { MaxRetries = 1 });
        await using var __ = client;
        var queue = await client.TempQueueAsync();
        var subscription = await queue.SubscribeAsync(
            _ => Task.CompletedTask,
            cancellationToken: Wait.Ct
        );

        proxy.Down = true;
        proxy.Cut();

        var gaveUp = await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            Wait.For(subscription.Completion)
        );
        Assert.Contains("Gave up", gaveUp.Message, StringComparison.Ordinal);
        Assert.True(subscription.IsStopped);
    }

    [Fact]
    public async Task ConsumeAsync_throws_when_the_client_gives_up()
    {
        await using var proxy = new TcpProxy();
        var (client, _) = await ProxiedClientAsync(proxy, new ClientOptions { MaxRetries = 1 });
        await using var __ = client;
        var queue = await client.TempQueueAsync();
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        timeout.CancelAfter(Wait.Timeout);
        Task consume = Task.Run(
            async () =>
            {
                await foreach (Message _ in queue.ConsumeAsync(cancellationToken: timeout.Token))
                { }
            },
            Wait.Ct
        );
        await Wait.UntilAsync(
            async () => await Mgmt.QueueCountAsync(queue.Name, "consumers") == 1,
            "the consumer"
        );

        proxy.Down = true;
        proxy.Cut();

        var gaveUp = await Assert.ThrowsAsync<ConnectionClosedException>(() => consume);
        Assert.Contains("Gave up", gaveUp.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ConsumeAsync_throws_when_its_queue_is_gone_after_a_reconnect()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        await using var client = await Clients.StartAsync(proxy.Uri(), Quick);
        await using var direct = await Clients.StartAsync();
        string name = names.Queue("consume-gone");
        await direct.QueueAsync(name, cancellationToken: Wait.Ct);
        // Not declared through this client, so the client does not declare it again
        var queue = new AmqpQueue(client, name, new QueueOptions());
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        timeout.CancelAfter(Wait.Timeout);
        Task consume = Task.Run(
            async () =>
            {
                await foreach (Message _ in queue.ConsumeAsync(cancellationToken: timeout.Token))
                { }
            },
            Wait.Ct
        );
        await Wait.UntilAsync(
            async () => await Mgmt.QueueCountAsync(name, "consumers") == 1,
            "the consumer"
        );

        proxy.Freeze();
        await CutAsync(proxy, client);
        await Mgmt.DeleteQueueAsync(name);
        proxy.Unfreeze();

        await Assert.ThrowsAsync<ChannelClosedException>(() => consume);
        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task A_throwing_OnFailed_does_not_break_the_stop()
    {
        await using var proxy = new TcpProxy();
        var (client, _) = await ProxiedClientAsync(
            proxy,
            new ClientOptions
            {
                MaxRetries = 1,
                OnFailed = _ => throw new InvalidOperationException("boom"),
            }
        );
        await using var __ = client;

        proxy.Down = true;
        proxy.Cut();
        await Wait.UntilAsync(() => !client.IsStarted, "the client to give up");

        await Wait.For(client.StopAsync());
    }

    [Fact]
    public async Task A_throwing_cancellation_callback_does_not_break_the_give_up()
    {
        await using var proxy = new TcpProxy();
        var failed = Wait.Signal();
        var (client, _) = await ProxiedClientAsync(
            proxy,
            new ClientOptions
            {
                MaxRetries = 1,
                OnFailed = _ =>
                {
                    failed.TrySetResult();
                    return Task.CompletedTask;
                },
            }
        );
        await using var __ = client;
        var queue = await client.TempQueueAsync();
        var subscription = await queue.SubscribeAsync(
            _ => Task.CompletedTask,
            cancellationToken: Wait.Ct
        );
        using var failing = client.StoppingToken.Register(() =>
            throw new InvalidOperationException("boom")
        );

        proxy.Down = true;
        proxy.Cut();

        await Wait.For(failed.Task);
        await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            Wait.For(subscription.Completion)
        );
        await Wait.For(client.StopAsync());
    }

    [Fact]
    public async Task StopAsync_after_giving_up_waits_for_OnFailed()
    {
        await using var proxy = new TcpProxy();
        var failing = Wait.Signal();
        var release = Wait.Signal();
        var (client, _) = await ProxiedClientAsync(
            proxy,
            new ClientOptions
            {
                MaxRetries = 1,
                OnFailed = async _ =>
                {
                    failing.TrySetResult();
                    await release.Task.WaitAsync(Wait.Timeout, Wait.Ct);
                },
            }
        );
        await using var __ = client;

        proxy.Down = true;
        proxy.Cut();
        await Wait.For(failing.Task);
        Task stop = client.StopAsync();
        await Task.Delay(100, Wait.Ct);
        Assert.False(stop.IsCompleted);
        release.TrySetResult();

        await Wait.For(stop);
    }

    [Fact]
    public async Task OnFailed_can_block_on_StopAsync()
    {
        await using var proxy = new TcpProxy();
        AmqpClient? client = null;
        var stopped = Wait.Signal();
        client = await Clients.StartAsync(
            proxy.Uri(),
            Clients.Fast(
                new ClientOptions
                {
                    MaxRetries = 1,
                    OnFailed = _ =>
                    {
                        client!.StopAsync().GetAwaiter().GetResult();
                        stopped.TrySetResult();
                        return Task.CompletedTask;
                    },
                }
            )
        );

        proxy.Down = true;
        proxy.Cut();

        await Wait.For(stopped.Task);
        await Wait.For(client.DisposeAsync().AsTask());
    }

    [Fact]
    public async Task StopAsync_closes_a_connection_that_a_reconnect_finishes_late()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        await using var direct = await Clients.StartAsync();
        AmqpClient? client = null;
        Task? waiting = null;
        Task? stop = null;
        // The failed declare is the last step of the reconnect, and nothing after it is cancellable
        var logger = new LogHook("RestoreFailed", () =>
        {
            stop = client!.StopAsync();
            // The stop fails the waiting operation after it has looked for a connection to
            // close
            ((IAsyncResult)waiting!).AsyncWaitHandle.WaitOne(Wait.Timeout);
        });
        client = await Clients.StartAsync(
            proxy.Uri(),
            Clients.Fast(new ClientOptions { Logger = logger })
        );
        await using var _ = client;
        string name = names.Queue("late");
        await client.QueueAsync(name, cancellationToken: Wait.Ct);
        proxy.Down = true;
        await CutAsync(proxy, client);
        await Mgmt.DeleteQueueAsync(name);
        await direct.QueueAsync(name, new QueueOptions { AutoDelete = true }, Wait.Ct);
        waiting = client.QueueAsync(cancellationToken: Wait.Ct);

        proxy.Down = false;
        await Wait.UntilAsync(() => stop is not null, "the reconnect to fail the declare");
        await Wait.For(stop!);

        Assert.False(client.IsConnected);
        await Assert.ThrowsAsync<ConnectionClosedException>(() => waiting);
    }

    [Fact]
    public async Task StopAsync_during_the_reconnect_backoff_returns_promptly()
    {
        await using var proxy = new TcpProxy();
        var slow = new AmqpClient(
            proxy.Uri(),
            new ClientOptions
            {
                ReconnectDelay = TimeSpan.FromSeconds(30),
                MaxReconnectDelay = TimeSpan.FromSeconds(30),
            }
        );
        await slow.StartAsync(Wait.Ct);

        proxy.Down = true;
        proxy.Cut();
        await Wait.UntilAsync(() => slow.Connection is null, "the client to notice the cut");
        var watch = Stopwatch.StartNew();
        await Wait.For(slow.StopAsync());

        Assert.True(watch.Elapsed < TimeSpan.FromSeconds(1), $"StopAsync took {watch.Elapsed}");
        Assert.False(slow.IsStarted);
        await slow.DisposeAsync();
    }

    [Fact]
    public async Task A_frozen_connection_is_detected_by_heartbeats_and_replaced()
    {
        await using var proxy = new TcpProxy();
        int connects = 0;
        await using var client = await Clients.StartAsync(
            proxy.Uri("?heartbeat=1"),
            Clients.Fast(
                new ClientOptions
                {
                    OnConnected = (_, _) =>
                    {
                        Interlocked.Increment(ref connects);
                        return Task.CompletedTask;
                    },
                }
            )
        );

        proxy.Freeze();
        await Wait.UntilAsync(() => client.Connection is null, "the heartbeat timeout");
        proxy.Unfreeze();
        await Wait.UntilAsync(() => Volatile.Read(ref connects) == 2, "a reconnect");

        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task ConsumeAsync_keeps_yielding_after_a_reconnect()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        await using var direct = await Clients.StartAsync();
        var queue = await client.QueueAsync(
            names.Queue("consume-resume"),
            cancellationToken: Wait.Ct
        );
        await direct.PublishAsync("before", "", queue.Name, cancellationToken: Wait.Ct);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        timeout.CancelAfter(Wait.Timeout);
        var bodies = new List<string>();
        await foreach (Message message in queue.ConsumeAsync(cancellationToken: timeout.Token))
        {
            bodies.Add(message.BodyString);
            await message.AckAsync(Wait.Ct);
            if (bodies.Count == 2)
                break;
            // The reply comes on the same channel, so the broker has handled the ack by then
            await message.Channel.QueueDeclareAsync(
                queue.Name,
                passive: true,
                cancellationToken: Wait.Ct
            );
            proxy.Cut();
            await Wait.UntilAsync(() => connects() == 2, "a reconnect");
            await direct.PublishAsync("after", "", queue.Name, cancellationToken: Wait.Ct);
        }

        Assert.Equal(["before", "after"], bodies);
    }

    [Fact]
    public async Task A_subscription_keeps_receiving_after_the_broker_closes_its_channel()
    {
        await using var client = await Clients.StartAsync(options: Clients.Fast());
        var queue = await client.TempQueueAsync();
        var channels = new ConcurrentQueue<AmqpChannel>();
        var subscription = await queue.SubscribeAsync(
            async m =>
            {
                channels.Enqueue(m.Channel);
                if (channels.Count == 1)
                    await CloseByBrokerAsync(m.Channel);
            },
            cancellationToken: Wait.Ct
        );

        await queue.PublishAsync("one", cancellationToken: Wait.Ct);

        await Wait.UntilAsync(() => channels.Count == 2, "the redelivery on a new channel");
        await Wait.UntilAsync(
            async () => await Mgmt.QueueCountAsync(queue.Name, "messages") == 0,
            "the broker to get the ack"
        );
        Assert.True(channels.First().IsClosed);
        Assert.False(channels.Last().IsClosed);
        Assert.True(client.IsConnected);
        Assert.False(subscription.IsStopped);
        Assert.NotNull(subscription.ConsumerTag);
        await Wait.For(subscription.CancelAsync());
        Assert.Equal(0u, (await client.PassiveDeclareAsync(queue.Name)).ConsumerCount);
        Assert.True(channels.Last().IsClosed);
    }

    [Fact]
    public async Task A_subscription_stops_when_its_queue_is_gone_after_a_channel_close()
    {
        await using var names = new Names();
        int refused = 0;
        await using var client = await Clients.StartAsync(
            options: Quick with
            {
                Logger = new LogHook("SubscriptionResumeRefused", () =>
                    Interlocked.Increment(ref refused)
                ),
            }
        );
        var queue = await client.QueueAsync(names.Queue("gone"), cancellationToken: Wait.Ct);
        int handled = 0;
        var subscription = await queue.SubscribeAsync(
            async m =>
            {
                Interlocked.Increment(ref handled);
                await CloseByBrokerAsync(m.Channel);
                await Mgmt.DeleteQueueAsync(queue.Name);
            },
            cancellationToken: Wait.Ct
        );

        await queue.PublishAsync("one", cancellationToken: Wait.Ct);

        var error = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            Wait.For(subscription.Completion)
        );
        Assert.Equal(404, error.ReplyCode);
        Assert.True(subscription.IsStopped);
        Assert.Null(subscription.ConsumerTag);
        Assert.True(client.IsConnected);
        Assert.Equal(1, handled);
        // Every attempt but the last, which stopped the subscription
        Assert.Equal(Quick.MaxRetries - 1, Volatile.Read(ref refused));
    }

    [Fact]
    public async Task A_subscription_starts_again_when_its_queue_is_back_after_a_channel_close()
    {
        await using var names = new Names();
        int refused = 0;
        await using var client = await Clients.StartAsync(
            options: Clients.Fast(
                new ClientOptions
                {
                    Logger = new LogHook("SubscriptionResumeRefused", () =>
                        Interlocked.Increment(ref refused)
                    ),
                }
            )
        );
        await using var direct = await Clients.StartAsync();
        var queue = await client.QueueAsync(names.Queue("back"), cancellationToken: Wait.Ct);
        var received = Wait.Signal<string>();
        int handled = 0;
        var subscription = await queue.SubscribeAsync(
            async m =>
            {
                if (Interlocked.Increment(ref handled) > 1)
                {
                    received.TrySetResult(m.BodyString);
                    return;
                }
                await CloseByBrokerAsync(m.Channel);
                await Mgmt.DeleteQueueAsync(queue.Name);
            },
            cancellationToken: Wait.Ct
        );

        await queue.PublishAsync("one", cancellationToken: Wait.Ct);
        await Wait.UntilAsync(() => Volatile.Read(ref refused) >= 1, "a refused attempt");
        Assert.False(subscription.IsStopped);
        await direct.QueueAsync(queue.Name, cancellationToken: Wait.Ct);
        await direct.PublishAsync("two", "", queue.Name, cancellationToken: Wait.Ct);

        Assert.Equal("two", await Wait.For(received.Task));
        Assert.False(subscription.IsStopped);
    }

    [Fact]
    public async Task A_subscription_stops_when_its_resume_fails_with_an_unexpected_exception()
    {
        await using var names = new Names();
        var unexpected = new InvalidOperationException("Unexpected");
        await using var client = await Clients.StartAsync(
            options: Clients.Fast(
                new ClientOptions
                {
                    Logger = new LogHook("SubscriptionChannelClosed", () => throw unexpected),
                }
            )
        );
        var queue = await client.QueueAsync(names.Queue("fault"), cancellationToken: Wait.Ct);
        var subscription = await queue.SubscribeAsync(
            m => CloseByBrokerAsync(m.Channel),
            cancellationToken: Wait.Ct
        );

        await queue.PublishAsync("one", cancellationToken: Wait.Ct);

        Assert.Same(
            unexpected,
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                Wait.For(subscription.Completion)
            )
        );
        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task ConsumeAsync_throws_when_its_queue_is_gone_after_a_channel_close()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync(options: Quick);
        var queue = await client.QueueAsync(names.Queue("gone-stream"), cancellationToken: Wait.Ct);
        await queue.PublishAsync("one", cancellationToken: Wait.Ct);
        int received = 0;
        async Task ConsumeAsync()
        {
            await foreach (Message m in queue.ConsumeAsync(cancellationToken: Wait.Ct))
            {
                received++;
                await CloseByBrokerAsync(m.Channel);
                await Mgmt.DeleteQueueAsync(queue.Name);
            }
        }

        var error = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            Wait.For(ConsumeAsync())
        );

        Assert.Equal(404, error.ReplyCode);
        Assert.Equal(1, received);
    }

    [Fact]
    public async Task A_subscription_survives_a_connection_drop_while_it_waits_to_resume()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        // The resume on a new channel waits this long, which leaves time to cut the connection
        var delay = TimeSpan.FromMilliseconds(300);
        await using var client = await Clients.StartAsync(
            proxy.Uri(),
            new ClientOptions { ReconnectDelay = delay, MaxReconnectDelay = delay }
        );
        await using var direct = await Clients.StartAsync();
        var queue = await client.QueueAsync(names.Queue("close-cut"), cancellationToken: Wait.Ct);
        int handled = 0;
        var subscription = await queue.SubscribeAsync(
            async m =>
            {
                if (Interlocked.Increment(ref handled) == 1)
                    await CloseByBrokerAsync(m.Channel);
            },
            cancellationToken: Wait.Ct
        );

        await direct.PublishAsync("one", "", queue.Name, cancellationToken: Wait.Ct);
        await Wait.UntilAsync(
            () => subscription.ConsumerTag is null,
            "the resume to start waiting"
        );
        proxy.Down = true;
        await CutAsync(proxy, client);
        // Two reconnect attempts take at least 1.5 delays, so the resume has run by then
        await Wait.UntilAsync(() => proxy.Accepted >= 3, "two failed reconnects");
        Assert.False(subscription.IsStopped);
        proxy.Down = false;

        await Wait.UntilAsync(
            async () => await Mgmt.QueueCountAsync(queue.Name, "messages") == 0,
            "the broker to get the ack"
        );
        Assert.False(subscription.IsStopped);
        Assert.Equal(1u, (await client.PassiveDeclareAsync(queue.Name)).ConsumerCount);
    }

    [Fact]
    public async Task ConsumeAsync_keeps_yielding_after_the_broker_closes_its_channel()
    {
        await using var client = await Clients.StartAsync(options: Clients.Fast());
        var queue = await client.TempQueueAsync();
        await queue.PublishAsync("one", cancellationToken: Wait.Ct);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        timeout.CancelAfter(Wait.Timeout);
        var channels = new List<AmqpChannel>();
        await foreach (Message message in queue.ConsumeAsync(cancellationToken: timeout.Token))
        {
            channels.Add(message.Channel);
            if (channels.Count == 2)
            {
                await message.AckAsync(Wait.Ct);
                break;
            }
            await CloseByBrokerAsync(message.Channel);
        }

        Assert.NotSame(channels[0], channels[1]);
        Assert.Equal(0u, (await client.PassiveDeclareAsync(queue.Name)).ConsumerCount);
    }

    [Fact]
    public async Task Messages_buffered_on_a_dead_channel_are_not_handed_to_the_handler()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        var queue = await client.QueueAsync(names.Queue("stale"), cancellationToken: Wait.Ct);
        var first = Wait.Signal();
        var gate = Wait.Signal();
        int handled = 0;
        int onDeadChannel = 0;
        await queue.SubscribeAsync(
            async m =>
            {
                Interlocked.Increment(ref handled);
                if (m.Channel.IsClosed)
                    Interlocked.Increment(ref onDeadChannel);
                first.TrySetResult();
                await gate.Task;
            },
            new SubscribeOptions { Prefetch = 10 },
            Wait.Ct
        );
        for (int i = 0; i < 10; i++)
            await queue.PublishAsync($"m{i}", cancellationToken: Wait.Ct);
        await Wait.For(first.Task);
        await Wait.UntilAsync(
            async () => await Mgmt.QueueCountAsync(queue.Name, "messages_unacknowledged") == 10,
            "the broker to deliver all ten"
        );

        await CutAsync(proxy, client);
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");
        gate.TrySetResult();

        await Wait.UntilAsync(
            async () => await Mgmt.QueueCountAsync(queue.Name, "messages") == 0,
            "the broker to get all ten acks"
        );
        Assert.Equal(0, onDeadChannel);
        Assert.Equal(11, handled);
    }

    [Fact]
    public async Task A_no_ack_subscription_handles_messages_buffered_on_a_dead_channel()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, _) = await ProxiedClientAsync(proxy);
        await using var __ = client;
        var queue = await client.QueueAsync(names.Queue("stale-noack"), cancellationToken: Wait.Ct);
        var first = Wait.Signal();
        var gate = Wait.Signal();
        var bodies = new ConcurrentQueue<string>();
        await queue.SubscribeAsync(
            async m =>
            {
                bodies.Enqueue(m.BodyString);
                first.TrySetResult();
                await gate.Task;
            },
            new SubscribeOptions { NoAck = true },
            Wait.Ct
        );
        for (int i = 0; i < 10; i++)
            await queue.PublishAsync($"m{i}", cancellationToken: Wait.Ct);
        await Wait.For(first.Task);
        await Wait.UntilAsync(
            async () => await Mgmt.QueueCountAsync(queue.Name, "messages") == 0,
            "the broker to send all ten"
        );
        // The reply comes after the deliveries, so the client has them all when the get returns
        Assert.Null(await queue.GetAsync(noAck: true, Wait.Ct));

        await CutAsync(proxy, client);
        gate.TrySetResult();

        await Wait.UntilAsync(() => bodies.Count == 10, "the ten buffered messages");
        Assert.Equal(Enumerable.Range(0, 10).Select(i => $"m{i}"), bodies);
    }

    [Fact]
    public async Task ConsumeAsync_does_not_yield_messages_buffered_on_a_dead_channel()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        var queue = await client.QueueAsync(
            names.Queue("consume-stale"),
            cancellationToken: Wait.Ct
        );
        for (int i = 0; i < 10; i++)
            await queue.PublishAsync($"m{i}", cancellationToken: Wait.Ct);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);
        timeout.CancelAfter(Wait.Timeout);
        int yielded = 0;
        var options = new SubscribeOptions { Prefetch = 10 };
        await foreach (Message message in queue.ConsumeAsync(options, timeout.Token))
        {
            Assert.False(message.Channel.IsClosed);
            if (++yielded == 1)
            {
                await Wait.UntilAsync(
                    async () =>
                        await Mgmt.QueueCountAsync(queue.Name, "messages_unacknowledged") == 10,
                    "the broker to deliver all ten"
                );
                await CutAsync(proxy, client);
                await Wait.UntilAsync(() => connects() == 2, "a reconnect");
                continue;
            }
            await message.AckAsync(Wait.Ct);
            if (yielded == 11)
                break;
        }

        Assert.Null(await queue.GetAsync(noAck: true, Wait.Ct));
    }

    [Fact]
    public async Task Rpc_calls_and_servers_work_after_a_reconnect()
    {
        await using var names = new Names();
        string queue = names.Queue("rpc-reconnect");
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        await client.RpcServerAsync<int, int>(
            queue,
            n => Task.FromResult(n + 1),
            cancellationToken: Wait.Ct
        );
        Assert.Equal(
            2,
            (
                await client.RpcCallAsync(queue, 1, Wait.Timeout, cancellationToken: Wait.Ct)
            ).Parse<int>()
        );

        proxy.Cut();
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");

        Assert.Equal(
            3,
            (
                await client.RpcCallAsync(queue, 2, Wait.Timeout, cancellationToken: Wait.Ct)
            ).Parse<int>()
        );
    }

    [Fact]
    public async Task A_reconnect_logs_in_with_new_credentials_from_the_provider()
    {
        int calls = 0;
        await using var broker = new FakeBroker();
        Task<(string User, string Password)> first = broker.AcceptAsync(Wait.Ct);
        await using var client = await Clients.StartAsync(
            broker.Uri,
            Clients.Fast(
                new ClientOptions
                {
                    CredentialsProvider = _ =>
                        ValueTask.FromResult(
                            new Credentials("app", $"token-{Interlocked.Increment(ref calls)}")
                        ),
                }
            )
        );
        Assert.Equal(("app", "token-1"), await Wait.For(first));

        broker.Drop();

        Assert.Equal(("app", "token-2"), await Wait.For(broker.AcceptAsync(Wait.Ct)));
        broker.Drop();
    }

    [Fact]
    public async Task The_client_sends_a_new_password_before_the_current_one_expires()
    {
        TimeSpan lifetime = TimeSpan.FromSeconds(3);
        int calls = 0;
        long expiresAt = 0;
        await using var broker = new FakeBroker();
        Task accept = broker.AcceptAsync(Wait.Ct);
        await using var client = await Clients.StartAsync(
            broker.Uri,
            new ClientOptions
            {
                CredentialsProvider = _ =>
                {
                    DateTimeOffset expires = DateTimeOffset.UtcNow + lifetime;
                    Interlocked.Exchange(ref expiresAt, expires.UtcTicks);
                    return ValueTask.FromResult(
                        new Credentials("app", $"token-{Interlocked.Increment(ref calls)}", expires)
                    );
                },
            }
        );
        await Wait.For(accept);
        var firstExpiry = new DateTimeOffset(Interlocked.Read(ref expiresAt), TimeSpan.Zero);

        FakeBroker.Frame update = await Wait.For(broker.ReadAsync(Wait.Ct));

        DateTimeOffset now = DateTimeOffset.UtcNow;
        Assert.True(now < firstExpiry, $"Sent {now - firstExpiry} after the expiry");
        Assert.True(
            now > firstExpiry - lifetime / 2,
            $"Sent {firstExpiry - now} before the expiry"
        );
        Assert.Equal(Method.ConnectionUpdateSecret, update.Method);
        Assert.Equal("token-2", Secret(update));
        await broker.SendAsync(0, Method.ConnectionUpdateSecretOk, [], Wait.Ct);
        Assert.Equal("token-3", Secret(await Wait.For(broker.ReadAsync(Wait.Ct))));
        broker.Drop();
    }

    [Fact]
    public async Task A_failed_refresh_is_logged_without_the_password_and_tried_again()
    {
        int calls = 0;
        var logger = new TextLogger();
        await using var broker = new FakeBroker();
        Task accept = broker.AcceptAsync(Wait.Ct);
        await using var client = await Clients.StartAsync(
            broker.Uri,
            Clients.Fast(
                new ClientOptions
                {
                    Logger = logger,
                    CredentialsProvider = _ =>
                    {
                        int call = Interlocked.Increment(ref calls);
                        if (call is 2 or 3)
                            throw new HttpRequestException("Token endpoint unavailable");
                        return ValueTask.FromResult(
                            new Credentials(
                                "app",
                                $"secret-{call}",
                                DateTimeOffset.UtcNow.AddSeconds(2)
                            )
                        );
                    },
                }
            )
        );
        await Wait.For(accept);

        FakeBroker.Frame update = await Wait.For(broker.ReadAsync(Wait.Ct));

        Assert.Equal("secret-4", Secret(update));
        Assert.True(client.IsConnected);
        var failed = logger.Entries.Where(e => e.Event == "CredentialsRefreshFailed").ToArray();
        Assert.Equal(2, failed.Length);
        Assert.All(failed, e =>
        {
            Assert.Equal(LogLevel.Warning, e.Level);
            Assert.IsType<HttpRequestException>(e.Error);
        });
        Assert.Contains(logger.Entries, e => e.Event == "Connected");
        Assert.DoesNotContain(logger.Entries, e =>
            e.Text.Contains("secret-", StringComparison.Ordinal)
        );
        broker.Drop();
    }

    [Fact]
    public async Task A_refresh_that_hangs_does_not_hold_up_the_reconnect()
    {
        int calls = 0;
        var refreshing = Wait.Signal();
        var cancelled = Wait.Signal();
        await using var broker = new FakeBroker();
        Task accept = broker.AcceptAsync(Wait.Ct);
        await using var client = await Clients.StartAsync(
            broker.Uri,
            Clients.Fast(
                new ClientOptions
                {
                    CredentialsProvider = async cancellationToken =>
                    {
                        int call = Interlocked.Increment(ref calls);
                        if (call == 2)
                        {
                            refreshing.SetResult();
                            try
                            {
                                await Task.Delay(Timeout.Infinite, cancellationToken);
                            }
                            catch (OperationCanceledException)
                            {
                                cancelled.SetResult();
                                throw;
                            }
                        }
                        return new Credentials(
                            "app",
                            $"token-{call}",
                            call == 1 ? DateTimeOffset.UtcNow.AddSeconds(2) : null
                        );
                    },
                }
            )
        );
        await Wait.For(accept);
        await Wait.For(refreshing.Task);

        broker.Drop();

        Assert.Equal(("app", "token-3"), await Wait.For(broker.AcceptAsync(Wait.Ct)));
        await Wait.For(cancelled.Task);
        broker.Drop();
    }

    [Fact]
    public async Task Expired_credentials_are_refreshed_at_once_and_not_sent()
    {
        int calls = 0;
        var called = new ConcurrentQueue<long>();
        var logger = new TextLogger();
        await using var broker = new FakeBroker();
        Task accept = broker.AcceptAsync(Wait.Ct);
        await using var client = await Clients.StartAsync(
            broker.Uri,
            Clients.Fast(
                new ClientOptions
                {
                    Logger = logger,
                    CredentialsProvider = _ =>
                    {
                        called.Enqueue(Stopwatch.GetTimestamp());
                        int call = Interlocked.Increment(ref calls);
                        DateTimeOffset expires = DateTimeOffset.UtcNow.AddMinutes(
                            call < 4 ? -1 : 1
                        );
                        return ValueTask.FromResult(
                            new Credentials("app", $"token-{call}", expires)
                        );
                    },
                }
            )
        );
        await Wait.For(accept);

        FakeBroker.Frame update = await Wait.For(broker.ReadAsync(Wait.Ct));

        Assert.Equal("token-4", Secret(update));
        Assert.Equal(4, Volatile.Read(ref calls));
        long[] times = [.. called];
        Assert.True(
            Stopwatch.GetElapsedTime(times[0], times[1]) < TimeSpan.FromMilliseconds(500),
            $"Refreshed after {Stopwatch.GetElapsedTime(times[0], times[1])}"
        );
        Assert.Equal(2, logger.Entries.Count(e => e.Event == "CredentialsRefreshFailed"));
        broker.Drop();
    }

    [Fact]
    public async Task The_refresh_starts_before_OnConnected_returns()
    {
        int calls = 0;
        var release = Wait.Signal();
        await using var broker = new FakeBroker();
        Task accept = broker.AcceptAsync(Wait.Ct);
        await using var client = new AmqpClient(
            broker.Uri,
            new ClientOptions
            {
                OnConnected = (_, _) => release.Task.WaitAsync(Wait.Timeout, Wait.Ct),
                CredentialsProvider = _ =>
                    ValueTask.FromResult(
                        new Credentials(
                            "app",
                            $"token-{Interlocked.Increment(ref calls)}",
                            DateTimeOffset.UtcNow.AddSeconds(2)
                        )
                    ),
            }
        );
        Task start = client.StartAsync(Wait.Ct);
        await Wait.For(accept);

        FakeBroker.Frame update = await Wait.For(broker.ReadAsync(Wait.Ct));

        Assert.Equal("token-2", Secret(update));
        Assert.False(start.IsCompleted);
        release.SetResult();
        await broker.SendAsync(0, Method.ConnectionUpdateSecretOk, [], Wait.Ct);
        await Wait.For(start);
        broker.Drop();
    }

    private static string Secret(FakeBroker.Frame updateSecret) =>
        Encoding.UTF8.GetString(
            updateSecret.Payload,
            8,
            BinaryPrimitives.ReadInt32BigEndian(updateSecret.Payload.AsSpan(4))
        );

    /// <summary>
    /// Makes the broker close <paramref name="channel"/> with a 404, as a stand-in for any channel
    /// error such as a consumer timeout.
    /// </summary>
    private static Task<ChannelClosedException> CloseByBrokerAsync(AmqpChannel channel) =>
        Assert.ThrowsAsync<ChannelClosedException>(() =>
            channel.QueueDeclareAsync(
                Broker.Name("missing"),
                passive: true,
                cancellationToken: Wait.Ct
            )
        );

    private static JsonElement Argument(JsonElement? declared, string name) =>
        declared!.Value.GetProperty("arguments").GetProperty(name);

    private static string? Source(JsonElement binding) => binding.GetProperty("source").GetString();

    private static string? Key(JsonElement binding) =>
        binding.GetProperty("routing_key").GetString();

    /// <summary>
    /// Records what the client logs, and throws <paramref name="fault"/> from the first
    /// <paramref name="faults"/> entries for a failed restore.
    /// </summary>
    private sealed class RestoreFaultLogger(Exception fault, int faults) : ILogger
    {
        private int _restoreFailures;

        public ConcurrentQueue<(LogLevel Level, int Id, Exception? Error)> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        )
        {
            Entries.Enqueue((logLevel, eventId.Id, exception));
            if (
                eventId.Name == "RestoreFailed"
                && Interlocked.Increment(ref _restoreFailures) <= faults
            )
                throw fault;
        }
    }

    private sealed class TextLogger : ILogger
    {
        public ConcurrentQueue<(
            string? Event,
            LogLevel Level,
            string Text,
            Exception? Error
        )> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        ) => Entries.Enqueue((eventId.Name, logLevel, formatter(state, exception), exception));
    }
}
