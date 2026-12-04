#pragma warning disable xUnit1051 // Reproduction tests: delays and helper calls use their own time limits
using CloudAMQP.Amqp.Tests.HighLevel;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.Extra;

internal sealed class CancellingTransform : IMessageTransform
{
    public ValueTask<ReadOnlyMemory<byte>> EncodeAsync(
        ReadOnlyMemory<byte> body,
        MessageContext context,
        CancellationToken cancellationToken
    ) => new(body);

    // What an HttpClient timeout inside a key management lookup looks like
    public ValueTask<ReadOnlyMemory<byte>> DecodeAsync(
        ReadOnlyMemory<byte> body,
        MessageContext context,
        CancellationToken cancellationToken
    ) => throw new TaskCanceledException("key service timed out");
}

public class ReproTests2
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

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

    private static async Task CutAsync(TcpProxy proxy, AmqpClient client)
    {
        proxy.Cut();
        await Wait.UntilAsync(() => client.Connection is null, "the client to notice the cut");
    }

    [Fact]
    public async Task A_drop_during_OnConnected_does_not_stop_reconnection()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        string queue = names.Queue("onconnected");
        int calls = 0;
        var (client, connects) = await ProxiedClientAsync(
            proxy,
            new ClientOptions
            {
                OnConnected = async c =>
                {
                    if (Interlocked.Increment(ref calls) == 2)
                    {
                        proxy.Cut();
                        await Wait.UntilAsync(() => c.Connection is null, "the drop");
                    }
                    await c.QueueAsync(queue);
                },
            }
        );
        try
        {
            await CutAsync(proxy, client);
            Task done = Wait.UntilAsync(() => connects() >= 3, "a third connect");
            Exception? error = await Record.ExceptionAsync(() => done);
            Assert.True(error is null, $"stuck after {connects()} connects: {error?.Message}");
        }
        finally
        {
            Task stop = client.StopAsync();
            await Task.WhenAny(stop, Task.Delay(3000, CancellationToken.None));
        }
    }

    [Fact]
    public async Task A_cancelled_key_lookup_does_not_kill_the_subscription_silently()
    {
        var codecs = new MessageCodecs().AddTransform(new CancellingTransform());
        await using AmqpClient client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = codecs }
        );
        AmqpQueue queue = await client.TempQueueAsync();
        int errors = 0;
        int handled = 0;
        Subscription sub = await queue.SubscribeAsync(
            _ =>
            {
                Interlocked.Increment(ref handled);
                return Task.CompletedTask;
            },
            new SubscribeOptions { OnError = (_, _) => Interlocked.Increment(ref errors) }
        );
        await queue.PublishAsync("one");
        await queue.PublishAsync("two");
        await Task.Delay(1500, Ct);
        uint unacked = (uint)
            (await Mgmt.QueueAsync(queue.Name))!
                .Value.GetProperty("messages_unacknowledged")
                .GetInt32();
        Assert.True(
            errors >= 1,
            $"OnError calls={errors}, handled={handled}, unacked={unacked}, "
                + $"IsStopped={sub.IsStopped}, Completion={sub.Completion.Status}"
        );
    }

    [Fact]
    public async Task Giving_up_after_MaxRetries_ends_the_subscription()
    {
        await using var proxy = new TcpProxy();
        TaskCompletionSource failed = Wait.Signal();
        var (client, _) = await ProxiedClientAsync(
            proxy,
            new ClientOptions { MaxRetries = 1, OnFailed = _ => failed.TrySetResult() }
        );
        AmqpQueue queue = await client.TempQueueAsync();
        Subscription sub = await queue.SubscribeAsync(_ => Task.CompletedTask);
        proxy.Down = true;
        proxy.Cut();
        await Wait.For(failed.Task);
        await Task.WhenAny(sub.Completion, Task.Delay(3000, Ct));
        Assert.True(
            sub.Completion.IsCompleted,
            $"Completion={sub.Completion.Status}, IsStopped={sub.IsStopped}"
        );
    }

    [Fact]
    public async Task By_name_bind_and_subscribe_follow_a_server_named_queue_across_a_reconnect()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        AmqpExchange exchange = await client.DirectExchangeAsync(
            names.Exchange("byname"),
            cancellationToken: Ct
        );
        AmqpQueue queue = await client.QueueAsync(cancellationToken: Ct);
        string before = queue.Name;
        await client.BindAsync(queue.Name, exchange.Name, "k", cancellationToken: Ct);
        int received = 0;
        Subscription sub = await client.SubscribeAsync(
            queue.Name,
            _ =>
            {
                Interlocked.Increment(ref received);
                return Task.CompletedTask;
            },
            cancellationToken: Ct
        );
        await exchange.PublishAsync("before", "k", cancellationToken: Ct);
        await Wait.UntilAsync(() => Volatile.Read(ref received) == 1, "the first message");

        await CutAsync(proxy, client);
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");
        await exchange.PublishAsync("after", "k", cancellationToken: Ct);
        await Task.Delay(1500, Ct);
        Assert.True(
            received == 2,
            $"received={received}, queue {before} -> {queue.Name}, IsStopped={sub.IsStopped}"
        );
    }

    [Fact]
    public async Task RpcServer_with_custom_options_still_rejects_a_failed_request_without_requeue()
    {
        await using var names = new Names();
        await using AmqpClient client = await Clients.StartAsync();
        string queue = names.Queue("rpcopts");
        int calls = 0;
        await client.RpcServerAsync<string, string>(
            queue,
            _ =>
            {
                Interlocked.Increment(ref calls);
                throw new InvalidOperationException("boom");
            },
            new SubscribeOptions { Prefetch = 5 },
            cancellationToken: Ct
        );
        await Assert.ThrowsAnyAsync<Exception>(() =>
            client.RpcCallAsync(queue, "x", TimeSpan.FromMilliseconds(500))
        );
        Assert.True(calls == 1, $"the handler ran {calls} times in 0.5 s");
    }

    [Fact]
    public async Task Encrypt_then_gzip_round_trips_or_is_refused_up_front()
    {
        MessageCodecs? codecs = null;
        Exception? config = Record.Exception(() =>
            codecs = new MessageCodecs()
                .AddTransform(new AesGcmEncryption("k1", Clients.Key(1)))
                .AddTransform(new GzipTransform { CompressAll = true })
        );
        if (config is not null)
            return; // refused up front: fine
        await using AmqpClient client = await Clients.StartAsync(
            options: new ClientOptions { Codecs = codecs }
        );
        AmqpQueue queue = await client.TempQueueAsync();
        TaskCompletionSource<string> got = Wait.Signal<string>();
        Exception? decodeError = null;
        await queue.SubscribeAsync(
            m =>
            {
                got.TrySetResult(m.BodyString);
                return Task.CompletedTask;
            },
            new SubscribeOptions { OnError = (_, e) => decodeError = e }
        );
        Exception? publish = await Record.ExceptionAsync(() => queue.PublishAsync("hello"));
        await Task.WhenAny(got.Task, Task.Delay(2000, Ct));
        if (publish is InvalidOperationException)
        {
            // Refused on publish: fine if nothing reached the consumer
            Assert.False(got.Task.IsCompleted, "refused, but a message arrived");
            Assert.Null(decodeError);
            return;
        }
        Assert.True(
            got.Task.IsCompleted,
            $"published fine, never decoded: {decodeError?.GetType().Name}: {decodeError?.Message}"
        );
    }

    [Fact]
    public async Task One_failing_declare_does_not_fail_unrelated_concurrent_declares()
    {
        await using var names = new Names();
        await using AmqpClient client = await Clients.StartAsync();
        string conflict = names.Queue("conflict");
        await client.QueueAsync(conflict, cancellationToken: Ct);
        await using AmqpClient other = await Clients.StartAsync();
        var tasks = new List<Task>();
        for (int i = 0; i < 20; i++)
        {
            tasks.Add(other.QueueAsync(names.Queue("ok"), cancellationToken: Ct));
            if (i == 3)
                tasks.Add(
                    other.QueueAsync(
                        conflict,
                        new QueueOptions
                        {
                            Arguments = new Dictionary<string, object?> { ["x-max-length"] = 1 },
                        },
                        Ct
                    )
                );
        }
        try
        {
            await Task.WhenAll(tasks);
        }
        catch (AmqpException) { }
        int failed = tasks.Count(t => t.IsFaulted);
        Assert.True(failed == 1, $"{failed} of {tasks.Count} declares failed (expected only 1)");
    }

    [Fact]
    public async Task Rpc_reply_to_a_string_request_can_be_parsed_as_the_response_type()
    {
        await using var names = new Names();
        await using AmqpClient client = await Clients.StartAsync();
        string queue = names.Queue("rpctype");
        await client.RpcServerAsync<string, int>(
            queue,
            s => Task.FromResult(s!.Length),
            cancellationToken: Ct
        );
        Message reply = await client.RpcCallAsync(queue, "four", TimeSpan.FromSeconds(5));
        Exception? error = Record.Exception(() => reply.Parse<int>());
        Assert.True(
            error is null,
            $"content-type {reply.Properties.ContentType}, body '{reply.BodyString}': {error?.Message}"
        );
    }

    [Fact]
    public async Task Messages_buffered_on_a_dead_channel_are_not_handed_to_the_handler()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        var (client, connects) = await ProxiedClientAsync(proxy);
        await using var _ = client;
        AmqpQueue queue = await client.QueueAsync(names.Queue("stale"), cancellationToken: Ct);
        TaskCompletionSource gate = Wait.Signal();
        TaskCompletionSource first = Wait.Signal();
        int onDeadChannel = 0;
        int total = 0;
        await queue.SubscribeAsync(
            async m =>
            {
                Interlocked.Increment(ref total);
                if (m.Channel.IsClosed)
                    Interlocked.Increment(ref onDeadChannel);
                first.TrySetResult();
                await gate.Task;
            },
            new SubscribeOptions { Prefetch = 10 }
        );
        for (int i = 0; i < 10; i++)
            await queue.PublishAsync($"m{i}");
        await Wait.For(first.Task);
        await Task.Delay(200, Ct);
        await CutAsync(proxy, client);
        await Wait.UntilAsync(() => connects() == 2, "a reconnect");
        gate.TrySetResult();
        await Task.Delay(1500, Ct);
        Assert.True(
            onDeadChannel == 0,
            $"{onDeadChannel} handler calls on the dead channel, {total} calls for 10 messages"
        );
    }
}
