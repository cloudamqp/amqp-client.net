using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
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
                OnConnected = async c =>
                {
                    Interlocked.Increment(ref connects);
                    if (fast.OnConnected is { } inner)
                        await inner(c);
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
        var subscription = await queue.SubscribeAsync(
            m =>
            {
                received.Enqueue(m.BodyString);
                return Task.CompletedTask;
            },
            cancellationToken: Wait.Ct
        );
        await direct.PublishAsync("before", "", queue.Name, cancellationToken: Wait.Ct);
        await Wait.UntilAsync(() => received.Count == 1, "the first message");
        await Wait.UntilAsync(
            async () => await Mgmt.UnackedAsync(queue.Name) == 0,
            "the broker to get the ack"
        );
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
        await client.UnbindAsync(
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
    public async Task The_client_gives_up_after_MaxRetries_and_calls_OnFailed()
    {
        await using var proxy = new TcpProxy();
        var failed = Wait.Signal<Exception>();
        var (client, _) = await ProxiedClientAsync(
            proxy,
            new ClientOptions { MaxRetries = 3, OnFailed = e => failed.TrySetResult(e) }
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
            async () =>
                (await Mgmt.QueueAsync(queue.Name))?.GetProperty("consumers").GetInt32() == 1,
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
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var __ = client;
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
            async () => (await Mgmt.QueueAsync(name))?.GetProperty("consumers").GetInt32() == 1,
            "the consumer"
        );

        proxy.Down = true;
        await CutAsync(proxy, client);
        await Mgmt.DeleteQueueAsync(name);
        proxy.Down = false;

        await Assert.ThrowsAsync<ChannelClosedException>(() => consume);
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");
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
            new ClientOptions { MaxRetries = 1, OnFailed = _ => failed.TrySetResult() }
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
        using var release = new ManualResetEventSlim();
        var (client, _) = await ProxiedClientAsync(
            proxy,
            new ClientOptions
            {
                MaxRetries = 1,
                OnFailed = _ =>
                {
                    failing.TrySetResult();
                    release.Wait(Wait.Timeout, Wait.Ct);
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
        release.Set();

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
        var logger = new RestoreFailedHook(() =>
        {
            stop = client!.StopAsync();
            // The stop fails the waiting operation after it has looked for a connection to close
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
        await direct.QueueAsync(name, new QueueOptions { Durable = false }, Wait.Ct);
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
                    OnConnected = _ =>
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
            await Wait.UntilAsync(
                async () => await Mgmt.UnackedAsync(queue.Name) == 0,
                "the broker to get the ack"
            );
            proxy.Cut();
            await Wait.UntilAsync(() => connects() == 2, "a reconnect");
            await direct.PublishAsync("after", "", queue.Name, cancellationToken: Wait.Ct);
        }

        Assert.Equal(["before", "after"], bodies);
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

    private sealed class RestoreFailedHook(Action hook) : ILogger
    {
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
            if (eventId.Name == "RestoreFailed")
                hook();
        }
    }

    private static string? Source(JsonElement binding) => binding.GetProperty("source").GetString();

    private static string? Key(JsonElement binding) =>
        binding.GetProperty("routing_key").GetString();
}
