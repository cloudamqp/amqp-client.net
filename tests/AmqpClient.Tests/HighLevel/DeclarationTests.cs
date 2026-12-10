using System.Diagnostics;
using System.Text.Json;
using CloudAMQP.Amqp.Protocol;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.HighLevel;

public class DeclarationTests
{
    private static bool Flag(JsonElement e, string name) => e.GetProperty(name).GetBoolean();

    [Fact]
    public async Task A_named_queue_is_durable_and_not_exclusive_or_auto_delete_by_default()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        string name = names.Queue("durable");

        var queue = await client.QueueAsync(name, cancellationToken: Wait.Ct);

        Assert.Equal(name, queue.Name);
        JsonElement info = (await Mgmt.QueueAsync(name))!.Value;
        Assert.True(Flag(info, "durable"));
        Assert.False(Flag(info, "exclusive"));
        Assert.False(Flag(info, "auto_delete"));
    }

    [Fact]
    public async Task A_server_named_queue_is_exclusive_auto_delete_and_not_durable()
    {
        await using var client = await Clients.StartAsync();

        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        Assert.NotEmpty(queue.Name);
        JsonElement info = (await Mgmt.QueueAsync(queue.Name))!.Value;
        Assert.False(Flag(info, "durable"));
        Assert.True(Flag(info, "exclusive"));
        Assert.True(Flag(info, "auto_delete"));

        await using var other = await AmqpConnection.ConnectAsync(Broker.Uri, Wait.Ct);
        var channel = await other.OpenChannelAsync(Wait.Ct);
        var error = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            channel.QueueDeclareAsync(queue.Name, passive: true, cancellationToken: Wait.Ct)
        );
        Assert.Equal(405, error.ReplyCode); // RESOURCE_LOCKED: exclusive to the client's connection
    }

    [Fact]
    public async Task Redeclaring_a_named_queue_with_other_flags_fails_with_precondition_failed()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        string name = names.Queue("flags");
        await client.QueueAsync(name, cancellationToken: Wait.Ct);

        await using var other = await AmqpConnection.ConnectAsync(Broker.Uri, Wait.Ct);
        var channel = await other.OpenChannelAsync(Wait.Ct);
        var error = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            channel.QueueDeclareAsync(name, durable: false, cancellationToken: Wait.Ct)
        );
        Assert.Equal(406, error.ReplyCode);
    }

    [Fact]
    public async Task QueueAsync_with_the_same_name_returns_the_same_object()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        string name = names.Queue("same");

        var first = await client.QueueAsync(name, cancellationToken: Wait.Ct);
        var second = await client.QueueAsync(name, cancellationToken: Wait.Ct);
        var serverNamed1 = await client.QueueAsync(cancellationToken: Wait.Ct);
        var serverNamed2 = await client.QueueAsync(cancellationToken: Wait.Ct);

        Assert.Same(first, second);
        Assert.NotSame(serverNamed1, serverNamed2);
        Assert.NotEqual(serverNamed1.Name, serverNamed2.Name);
    }

    [Fact]
    public async Task QueueAsync_with_the_name_of_a_server_named_queue_returns_the_same_object()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        var byName = await client.QueueAsync(queue.Name, cancellationToken: Wait.Ct);

        Assert.Same(queue, byName);
    }

    [Fact]
    public async Task QueueAsync_after_delete_declares_a_new_queue()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        string name = names.Queue("redeclare");
        var first = await client.QueueAsync(name, cancellationToken: Wait.Ct);
        await first.DeleteAsync(cancellationToken: Wait.Ct);

        var second = await client.QueueAsync(name, cancellationToken: Wait.Ct);

        Assert.NotSame(first, second);
        Assert.NotNull(await Mgmt.QueueAsync(name));
    }

    [Theory]
    [InlineData("direct")]
    [InlineData("fanout")]
    [InlineData("topic")]
    [InlineData("headers")]
    public async Task Typed_exchange_helpers_declare_durable_exchanges_of_their_type(string type)
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        string name = names.Exchange(type);

        AmqpExchange exchange = type switch
        {
            "direct" => await client.DirectExchangeAsync(name, cancellationToken: Wait.Ct),
            "fanout" => await client.FanoutExchangeAsync(name, cancellationToken: Wait.Ct),
            "topic" => await client.TopicExchangeAsync(name, cancellationToken: Wait.Ct),
            _ => await client.HeadersExchangeAsync(name, cancellationToken: Wait.Ct),
        };

        Assert.Equal(name, exchange.Name);
        Assert.Equal(type, exchange.Type);
        JsonElement info = (await Mgmt.ExchangeAsync(name))!.Value;
        Assert.Equal(type, info.GetProperty("type").GetString());
        Assert.True(Flag(info, "durable"));
        Assert.Same(exchange, await client.ExchangeAsync(name, type, cancellationToken: Wait.Ct));
    }

    [Fact]
    public async Task Typed_exchange_helpers_default_to_the_built_in_exchanges()
    {
        await using var client = await Clients.StartAsync();

        Assert.Equal(
            "amq.direct",
            (await client.DirectExchangeAsync(cancellationToken: Wait.Ct)).Name
        );
        Assert.Equal(
            "amq.fanout",
            (await client.FanoutExchangeAsync(cancellationToken: Wait.Ct)).Name
        );
        Assert.Equal(
            "amq.topic",
            (await client.TopicExchangeAsync(cancellationToken: Wait.Ct)).Name
        );
        Assert.Equal(
            "amq.headers",
            (await client.HeadersExchangeAsync(cancellationToken: Wait.Ct)).Name
        );
    }

    [Fact]
    public async Task DefaultExchange_routes_by_queue_name()
    {
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        await client.DefaultExchange.PublishAsync("hello", queue.Name, cancellationToken: Wait.Ct);

        Assert.Equal("", client.DefaultExchange.Name);
        Assert.Equal("hello", (await queue.GetAsync(noAck: true, Wait.Ct))!.BodyString);
    }

    [Fact]
    public async Task Bind_routes_messages_to_the_queue_and_unbind_stops_it()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        var exchange = await client.DirectExchangeAsync(
            names.Exchange("bind"),
            cancellationToken: Wait.Ct
        );
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        await queue.BindAsync(exchange, "key", cancellationToken: Wait.Ct);
        await exchange.PublishAsync("routed", "key", cancellationToken: Wait.Ct);
        await exchange.PublishAsync("other key", "nope", cancellationToken: Wait.Ct);
        Assert.Equal("routed", (await queue.GetAsync(noAck: true, Wait.Ct))!.BodyString);
        Assert.Null(await queue.GetAsync(noAck: true, Wait.Ct));

        await queue.UnbindAsync(exchange, "key", cancellationToken: Wait.Ct);
        await exchange.PublishAsync("dropped", "key", cancellationToken: Wait.Ct);
        Assert.Null(await queue.GetAsync(noAck: true, Wait.Ct));
    }

    [Fact]
    public async Task Client_BindQueueAsync_and_UnbindQueueAsync_work_by_name()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        string exchange = names.Exchange("bind-by-name");
        await client.FanoutExchangeAsync(exchange, cancellationToken: Wait.Ct);
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);

        await client.BindQueueAsync(queue.Name, exchange, cancellationToken: Wait.Ct);
        await client.PublishAsync("one", exchange, cancellationToken: Wait.Ct);
        await client.UnbindQueueAsync(queue.Name, exchange, cancellationToken: Wait.Ct);
        await client.PublishAsync("two", exchange, cancellationToken: Wait.Ct);

        Assert.Equal("one", (await queue.GetAsync(noAck: true, Wait.Ct))!.BodyString);
        Assert.Null(await queue.GetAsync(noAck: true, Wait.Ct));
    }

    [Fact]
    public async Task Exchange_to_exchange_bindings_route_and_unbind()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        var source = await client.TopicExchangeAsync(
            names.Exchange("e2e-src"),
            cancellationToken: Wait.Ct
        );
        var destination = await client.FanoutExchangeAsync(
            names.Exchange("e2e-dst"),
            cancellationToken: Wait.Ct
        );
        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);
        await queue.BindAsync(destination, cancellationToken: Wait.Ct);

        await destination.BindAsync(source, "orders.*", cancellationToken: Wait.Ct);
        await source.PublishAsync("match", "orders.created", cancellationToken: Wait.Ct);
        await source.PublishAsync("no match", "users.created", cancellationToken: Wait.Ct);
        Assert.Equal("match", (await queue.GetAsync(noAck: true, Wait.Ct))!.BodyString);
        Assert.Null(await queue.GetAsync(noAck: true, Wait.Ct));

        await destination.UnbindAsync(source.Name, "orders.*", cancellationToken: Wait.Ct);
        await source.PublishAsync("after unbind", "orders.created", cancellationToken: Wait.Ct);
        Assert.Null(await queue.GetAsync(noAck: true, Wait.Ct));
    }

    [Fact]
    public async Task Purge_and_delete_return_message_counts()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        var queue = await client.QueueAsync(names.Queue("counts"), cancellationToken: Wait.Ct);
        for (int i = 0; i < 3; i++)
            await queue.PublishAsync($"m{i}", cancellationToken: Wait.Ct);

        Assert.Equal(3u, await queue.PurgeAsync(Wait.Ct));
        Assert.Equal(0u, await client.PurgeQueueAsync(queue.Name, Wait.Ct));

        for (int i = 0; i < 2; i++)
            await queue.PublishAsync($"m{i}", cancellationToken: Wait.Ct);
        Assert.Equal(2u, await queue.DeleteAsync(cancellationToken: Wait.Ct));
        Assert.Null(await Mgmt.QueueAsync(queue.Name));
    }

    [Fact]
    public async Task DeleteAsync_on_an_exchange_removes_it()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        var exchange = await client.DirectExchangeAsync(
            names.Exchange("delete"),
            cancellationToken: Wait.Ct
        );

        await exchange.DeleteAsync(cancellationToken: Wait.Ct);

        Assert.Null(await Mgmt.ExchangeAsync(exchange.Name));
        Assert.NotSame(
            exchange,
            await client.DirectExchangeAsync(exchange.Name, cancellationToken: Wait.Ct)
        );
    }

    [Fact]
    public async Task Declaring_with_conflicting_flags_throws_and_the_client_keeps_working()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        string name = names.Queue("conflict");
        await using (var other = await AmqpConnection.ConnectAsync(Broker.Uri, Wait.Ct))
        {
            var channel = await other.OpenChannelAsync(Wait.Ct);
            await channel.QueueDeclareAsync(name, autoDelete: true, cancellationToken: Wait.Ct);
        }

        var error = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            client.QueueAsync(name, cancellationToken: Wait.Ct)
        );
        Assert.Equal(406, error.ReplyCode);

        var queue = await client.QueueAsync(cancellationToken: Wait.Ct);
        Assert.NotEmpty(queue.Name);
    }

    [Fact]
    public async Task Concurrent_calls_that_fail_each_get_their_own_error()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        string conflict = names.Queue("conflict");
        await using (var other = await AmqpConnection.ConnectAsync(Broker.Uri, Wait.Ct))
        {
            var channel = await other.OpenChannelAsync(Wait.Ct);
            await channel.QueueDeclareAsync(conflict, autoDelete: true, cancellationToken: Wait.Ct);
        }
        string missing = names.Queue("missing");
        var source = await client.TempQueueAsync();
        await source.PublishAsync("hello", cancellationToken: Wait.Ct);
        var declares = new List<Task<AmqpQueue>>();
        Task<AmqpQueue>? conflicting = null;
        Task<Message?>? notFound = null;

        for (int i = 0; i < 20; i++)
        {
            declares.Add(client.QueueAsync(names.Queue("ok"), cancellationToken: Wait.Ct));
            if (i == 3)
                conflicting = client.QueueAsync(conflict, cancellationToken: Wait.Ct);
            if (i == 11)
                notFound = client.GetAsync(missing, noAck: true, Wait.Ct);
        }
        Task<Message?> found = source.GetAsync(noAck: true, Wait.Ct);

        var error = await Assert.ThrowsAsync<ChannelClosedException>(() => Wait.For(conflicting!));
        Assert.Equal(406, error.ReplyCode);
        Assert.Contains(conflict, error.ReplyText, StringComparison.Ordinal);
        error = await Assert.ThrowsAsync<ChannelClosedException>(() => Wait.For(notFound!));
        Assert.Equal(404, error.ReplyCode);
        Assert.Contains(missing, error.ReplyText, StringComparison.Ordinal);
        await Wait.For(Task.WhenAll(declares));
        Assert.Equal("hello", (await Wait.For(found))!.BodyString);
    }

    [Fact]
    public async Task Calls_that_wait_behind_a_failing_call_run_once()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        var queues = new List<AmqpQueue>();
        for (int i = 0; i < 8; i++)
        {
            queues.Add(await client.TempQueueAsync());
            for (int m = 0; m <= i; m++)
                await queues[i].PublishAsync("m", cancellationToken: Wait.Ct);
        }

        var purges = new List<Task<uint>>();
        Task<uint>? failing = null;

        for (int i = 0; i < queues.Count; i++)
        {
            purges.Add(queues[i].PurgeAsync(Wait.Ct));
            if (i == 1)
                failing = client.PurgeQueueAsync(names.Queue("missing"), Wait.Ct);
        }

        var error = await Assert.ThrowsAsync<ChannelClosedException>(() => Wait.For(failing!));
        Assert.Equal(404, error.ReplyCode);
        uint[] purged = await Wait.For(Task.WhenAll(purges));
        Assert.Equal([1u, 2u, 3u, 4u, 5u, 6u, 7u, 8u], purged);
    }

    [Fact]
    public async Task A_cancelled_call_does_not_fail_the_calls_that_wait_behind_it()
    {
        await using var names = new Names();
        await using var proxy = new TcpProxy();
        await using var client = await Clients.StartAsync(proxy.Uri());
        await client.QueueAsync(cancellationToken: Wait.Ct);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Wait.Ct);

        proxy.Freeze();
        Task<AmqpQueue> cancelled = client.QueueAsync(
            names.Queue("cancelled"),
            cancellationToken: cancel.Token
        );
        Task<AmqpQueue>[] waiting =
        [
            .. Enumerable
                .Range(0, 5)
                .Select(_ => client.QueueAsync(names.Queue("ok"), cancellationToken: Wait.Ct)),
        ];
        await cancel.CancelAsync();
        proxy.Unfreeze();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Wait.For(cancelled));
        foreach (AmqpQueue queue in await Wait.For(Task.WhenAll(waiting)))
            Assert.NotNull(await Mgmt.QueueAsync(queue.Name));
    }

    [Fact]
    public async Task Concurrent_QueueAsync_calls_for_one_name_return_one_object()
    {
        await using var names = new Names();
        await using var client = await Clients.StartAsync();
        string name = names.Queue("same");

        AmqpQueue[] queues = await Task.WhenAll(
            Enumerable.Range(0, 8).Select(_ => client.QueueAsync(name, cancellationToken: Wait.Ct))
        );

        Assert.All(queues, q => Assert.Same(queues[0], q));
    }

    [Fact]
    public async Task A_refusal_for_low_disk_space_delays_the_next_channel_for_declares()
    {
        await using var broker = new FakeBroker();
        Task accept = broker.AcceptAsync(Wait.Ct);
        await using var client = await Clients.StartAsync(
            broker.Uri,
            new ClientOptions { ReconnectDelay = TimeSpan.FromMilliseconds(500) }
        );
        await Wait.For(accept);

        Task<AmqpQueue> refused = client.QueueAsync("refused", cancellationToken: Wait.Ct);
        FakeBroker.Frame open = await broker.ReadAsync(Wait.Ct);
        Assert.Equal(Method.ChannelOpen, open.Method);
        await broker.SendAsync(open.Channel, Method.ChannelOpenOk, FakeBroker.U32(0), Wait.Ct);
        Assert.Equal(Method.QueueDeclare, (await broker.ReadAsync(Wait.Ct)).Method);
        var clock = Stopwatch.StartNew();
        await broker.SendAsync(
            open.Channel,
            Method.ChannelClose,
            [
                .. FakeBroker.U16(406),
                .. FakeBroker.ShortString(
                    "PRECONDITION_FAILED - Server low on disk space, can not create queue"
                ),
                .. FakeBroker.U16(50),
                .. FakeBroker.U16(10),
            ],
            Wait.Ct
        );
        Assert.Equal(Method.ChannelCloseOk, (await broker.ReadAsync(Wait.Ct)).Method);
        var error = await Assert.ThrowsAsync<ChannelClosedException>(() => Wait.For(refused));
        Assert.Equal(406, error.ReplyCode);

        Task<AmqpQueue> next = client.QueueAsync("next", cancellationToken: Wait.Ct);
        open = await broker.ReadAsync(Wait.Ct);
        Assert.Equal(Method.ChannelOpen, open.Method);
        Assert.True(
            clock.ElapsedMilliseconds >= 450,
            $"Opened after {clock.ElapsedMilliseconds} ms"
        );
        await broker.SendAsync(open.Channel, Method.ChannelOpenOk, FakeBroker.U32(0), Wait.Ct);
        Assert.Equal(Method.QueueDeclare, (await broker.ReadAsync(Wait.Ct)).Method);
        await broker.SendAsync(
            open.Channel,
            Method.QueueDeclareOk,
            [.. FakeBroker.ShortString("next"), .. FakeBroker.U32(0), .. FakeBroker.U32(0)],
            Wait.Ct
        );
        Assert.Equal("next", (await Wait.For(next)).Name);
        broker.Drop();
    }
}
