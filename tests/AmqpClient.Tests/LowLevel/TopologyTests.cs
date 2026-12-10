using System.Text.Json;
using Xunit;

namespace CloudAMQP.Amqp.Tests.LowLevel;

public class TopologyTests : LowLevelTest
{
    [Fact]
    public async Task Server_named_queue_gets_a_generated_name()
    {
        AmqpChannel ch = await OpenChannelAsync();

        QueueDeclareResult q = await ch.QueueDeclareAsync(
            "",
            false,
            true,
            true,
            cancellationToken: Ct
        );

        Assert.StartsWith("amq.gen-", q.QueueName, StringComparison.Ordinal);
        Assert.Equal(0u, q.MessageCount);
        Assert.Equal(0u, q.ConsumerCount);
    }

    [Fact]
    public async Task Queue_without_a_name_is_temporary_by_default()
    {
        AmqpChannel ch = await OpenChannelAsync();

        QueueDeclareResult q = await ch.QueueDeclareAsync(cancellationToken: Ct);

        JsonElement queue = await Management.GetQueueAsync(q.QueueName, Ct);
        Assert.False(queue.GetProperty("durable").GetBoolean());
        Assert.True(queue.GetProperty("exclusive").GetBoolean());
        Assert.True(queue.GetProperty("auto_delete").GetBoolean());
    }

    [Fact]
    public async Task Queue_with_a_name_is_durable_by_default()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string name = Broker.Name("durable");

        await ch.QueueDeclareAsync(name, cancellationToken: Ct);

        JsonElement queue = await Management.GetQueueAsync(name, Ct);
        await ch.QueueDeleteAsync(name, cancellationToken: Ct);
        Assert.True(queue.GetProperty("durable").GetBoolean());
        Assert.False(queue.GetProperty("exclusive").GetBoolean());
        Assert.False(queue.GetProperty("auto_delete").GetBoolean());
    }

    [Fact]
    public async Task Queue_flags_that_are_given_win_over_the_defaults()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string name = Broker.Name("temporary");

        QueueDeclareResult kept = await ch.QueueDeclareAsync(
            "",
            true,
            false,
            false,
            false,
            null,
            Ct
        );
        await ch.QueueDeclareAsync(name, false, true, true, cancellationToken: Ct);

        JsonElement durable = await Management.GetQueueAsync(kept.QueueName, Ct);
        await ch.QueueDeleteAsync(kept.QueueName, cancellationToken: Ct);
        JsonElement temporary = await Management.GetQueueAsync(name, Ct);
        Assert.True(durable.GetProperty("durable").GetBoolean());
        Assert.False(durable.GetProperty("exclusive").GetBoolean());
        Assert.False(durable.GetProperty("auto_delete").GetBoolean());
        Assert.False(temporary.GetProperty("durable").GetBoolean());
        Assert.True(temporary.GetProperty("exclusive").GetBoolean());
        Assert.True(temporary.GetProperty("auto_delete").GetBoolean());
    }

    [Fact]
    public async Task Passive_declare_reports_message_and_consumer_counts()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        for (int i = 0; i < 3; i++)
            await PublishConfirmedAsync(ch, "", queue);
        await ch.BasicConsumeAsync(queue, cancellationToken: Ct);
        AmqpChannel other = await ch.Connection.OpenChannelAsync(Ct);

        QueueDeclareResult q = await other.QueueDeclareAsync(
            queue,
            passive: true,
            cancellationToken: Ct
        );

        Assert.Equal(queue, q.QueueName);
        Assert.Equal(1u, q.ConsumerCount);
        Assert.InRange(q.MessageCount, 0u, 3u);
    }

    [Fact]
    public async Task Queue_arguments_reach_the_broker()
    {
        AmqpChannel ch = await OpenChannelAsync();
        var arguments = new Dictionary<string, object?>
        {
            ["x-max-length"] = 10,
            ["x-message-ttl"] = 60_000,
            ["x-overflow"] = "reject-publish",
        };

        string queue = await TempQueueAsync(ch, arguments);

        JsonElement args = (await Management.GetQueueAsync(queue, Ct)).GetProperty("arguments");
        Assert.Equal(10, args.GetProperty("x-max-length").GetInt32());
        Assert.Equal(60_000, args.GetProperty("x-message-ttl").GetInt32());
        Assert.Equal("reject-publish", args.GetProperty("x-overflow").GetString());
    }

    [Fact]
    public async Task Redeclare_with_different_arguments_closes_the_channel_with_406()
    {
        AmqpConnection conn = await ConnectAsync();
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        string queue = Broker.Name("redeclare");
        await ch.QueueDeclareAsync(
            queue,
            false,
            true,
            true,
            arguments: new Dictionary<string, object?> { ["x-max-length"] = 10 },
            cancellationToken: Ct
        );

        var e = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            ch.QueueDeclareAsync(
                queue,
                false,
                true,
                true,
                arguments: new Dictionary<string, object?> { ["x-max-length"] = 20 },
                cancellationToken: Ct
            )
        );

        Assert.Equal(406, e.ReplyCode);
    }

    [Fact]
    public async Task Purge_and_delete_return_message_counts()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        for (int i = 0; i < 5; i++)
            await PublishConfirmedAsync(ch, "", queue);

        Assert.Equal(5u, await ch.QueuePurgeAsync(queue, Ct));
        Assert.Equal(0u, await ch.QueuePurgeAsync(queue, Ct));
        for (int i = 0; i < 3; i++)
            await PublishConfirmedAsync(ch, "", queue);
        Assert.Equal(3u, await ch.QueueDeleteAsync(queue, cancellationToken: Ct));

        var e = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            ch.QueueDeclareAsync(queue, passive: true, cancellationToken: Ct)
        );
        Assert.Equal(404, e.ReplyCode);
    }

    [Fact]
    public async Task Delete_if_empty_refuses_a_queue_with_messages()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        await PublishConfirmedAsync(ch, "", queue);

        var e = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            ch.QueueDeleteAsync(queue, ifEmpty: true, cancellationToken: Ct)
        );

        Assert.Equal(406, e.ReplyCode);
    }

    [Fact]
    public async Task Queue_bind_and_unbind_control_routing()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string exchange = ExchangeName("direct");
        await ch.ExchangeDeclareAsync(exchange, "direct", durable: false, cancellationToken: Ct);
        string queue = await TempQueueAsync(ch);

        await ch.QueueBindAsync(queue, exchange, "key", cancellationToken: Ct);
        await PublishConfirmedAsync(ch, exchange, "key");
        await PublishConfirmedAsync(ch, exchange, "other");
        await ch.QueueUnbindAsync(queue, exchange, "key", cancellationToken: Ct);
        await PublishConfirmedAsync(ch, exchange, "key");

        Assert.Equal(1u, await MessageCountAsync(ch, queue));
    }

    [Fact]
    public async Task Exchange_to_exchange_binding_routes_and_unbind_stops_it()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string source = ExchangeName("src");
        string destination = ExchangeName("dst");
        await ch.ExchangeDeclareAsync(source, "topic", durable: false, cancellationToken: Ct);
        await ch.ExchangeDeclareAsync(destination, "fanout", durable: false, cancellationToken: Ct);
        string queue = await TempQueueAsync(ch);
        await ch.QueueBindAsync(queue, destination, cancellationToken: Ct);

        await ch.ExchangeBindAsync(destination, source, "a.*", cancellationToken: Ct);
        await PublishConfirmedAsync(ch, source, "a.b");
        await PublishConfirmedAsync(ch, source, "b.a");
        await ch.ExchangeUnbindAsync(destination, source, "a.*", cancellationToken: Ct);
        await PublishConfirmedAsync(ch, source, "a.b");

        Message? routed = await ch.BasicGetAsync(queue, true, Ct);
        Assert.Equal(source, routed!.Exchange);
        Assert.Equal("a.b", routed.RoutingKey);
        Assert.Null(await ch.BasicGetAsync(queue, true, Ct));
    }

    [Fact]
    public async Task Headers_exchange_binding_arguments_match()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string exchange = ExchangeName("headers");
        await ch.ExchangeDeclareAsync(exchange, "headers", durable: false, cancellationToken: Ct);
        string queue = await TempQueueAsync(ch);
        await ch.QueueBindAsync(
            queue,
            exchange,
            arguments: new Dictionary<string, object?>
            {
                ["x-match"] = "all",
                ["kind"] = "a",
                ["level"] = 2,
            },
            cancellationToken: Ct
        );

        await PublishConfirmedAsync(
            ch,
            exchange,
            "",
            properties: Headers(("kind", "a"), ("level", 2))
        );
        await PublishConfirmedAsync(
            ch,
            exchange,
            "",
            properties: Headers(("kind", "a"), ("level", 3))
        );

        Assert.Equal(1u, await MessageCountAsync(ch, queue));
    }

    [Fact]
    public async Task Exchange_delete_removes_it_and_passive_declare_then_fails()
    {
        AmqpConnection conn = await ConnectAsync();
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        string exchange = Broker.Name("deleted");
        await ch.ExchangeDeclareAsync(exchange, "fanout", durable: false, cancellationToken: Ct);
        await ch.ExchangeDeclareAsync(
            exchange,
            "fanout",
            durable: false,
            passive: true,
            cancellationToken: Ct
        );

        await ch.ExchangeDeleteAsync(exchange, cancellationToken: Ct);

        var e = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            ch.ExchangeDeclareAsync(exchange, "fanout", passive: true, cancellationToken: Ct)
        );
        Assert.Equal(404, e.ReplyCode);
    }

    [Fact]
    public async Task Exchange_redeclare_with_another_type_closes_the_channel_with_406()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string exchange = ExchangeName("type");
        await ch.ExchangeDeclareAsync(exchange, "fanout", durable: false, cancellationToken: Ct);

        var e = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            ch.ExchangeDeclareAsync(exchange, "topic", durable: false, cancellationToken: Ct)
        );

        Assert.Equal(406, e.ReplyCode);
    }

    private static Properties Headers(params (string Key, object Value)[] headers) =>
        new() { Headers = headers.ToDictionary(h => h.Key, h => (object?)h.Value) };
}
