using CloudAMQP.Amqp.Tests.Unit;
using Xunit;

namespace CloudAMQP.Amqp.Tests.LowLevel;

public class ChannelTests : LowLevelTest
{
    [Fact]
    public async Task Opens_many_channels_concurrently_with_distinct_ids()
    {
        AmqpConnection conn = await ConnectAsync();

        AmqpChannel[] channels = await Task.WhenAll(
            Enumerable.Range(0, 200).Select(_ => conn.OpenChannelAsync(Ct))
        );

        Assert.Equal(200, channels.Select(c => c.Id).Distinct().Count());
        Assert.All(channels, c => Assert.InRange(c.Id, 1, 200));
        await Task.WhenAll(channels.Select(c => c.BasicQosAsync(10, cancellationToken: Ct)));
    }

    [Fact]
    public async Task Channel_id_is_reused_after_close()
    {
        AmqpConnection conn = await ConnectAsync();
        AmqpChannel first = await conn.OpenChannelAsync(Ct);
        AmqpChannel second = await conn.OpenChannelAsync(Ct);

        await Within(first.CloseAsync());
        AmqpChannel third = await conn.OpenChannelAsync(Ct);

        Assert.Equal(first.Id, third.Id);
        Assert.NotEqual(second.Id, third.Id);
        await TempQueueAsync(third);
        await TempQueueAsync(second);
    }

    [Fact]
    public async Task Broker_channel_close_fails_the_call_and_later_calls_fast()
    {
        AmqpConnection conn = await ConnectAsync();
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        var closed = Signal<Exception>();
        ch.Closed += (_, reason) => closed.TrySetResult(reason);

        var e = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            ch.QueueDeclareAsync(Broker.Name("missing"), passive: true, cancellationToken: Ct)
        );

        Assert.Equal(404, e.ReplyCode);
        Assert.Equal(ch.Id, e.ChannelId);
        Assert.True(ch.IsClosed);
        var reason = Assert.IsType<ChannelClosedException>(await Within(closed.Task));
        Assert.Equal(404, reason.ReplyCode);
        var again = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            ch.QueueDeclareAsync("", false, true, true, cancellationToken: Ct)
        );
        Assert.Equal(404, again.ReplyCode);
        await Assert.ThrowsAsync<ChannelClosedException>(() =>
            ch.BasicPublishAsync("x"u8.ToArray(), "", "q", cancellationToken: Ct).AsTask()
        );
        await Assert.ThrowsAsync<ChannelClosedException>(() =>
            ch.BasicConsumeAsync("q", cancellationToken: Ct)
        );
        await Within(ch.CloseAsync());

        AmqpChannel next = await conn.OpenChannelAsync(Ct);
        await TempQueueAsync(next);
        Assert.False(conn.IsClosed);
    }

    [Fact]
    public async Task Closed_event_fires_once_on_client_close()
    {
        AmqpChannel ch = await OpenChannelAsync();
        int fired = 0;
        var closed = Signal<Exception>();
        ch.Closed += (_, reason) =>
        {
            Interlocked.Increment(ref fired);
            closed.TrySetResult(reason);
        };

        await Within(ch.CloseAsync());
        await Within(ch.CloseAsync());
        await Within(ch.DisposeAsync());

        Assert.IsType<ChannelClosedException>(await Within(closed.Task));
        await Task.Delay(100, Ct);
        Assert.Equal(1, fired);
        await Assert.ThrowsAsync<ChannelClosedException>(() =>
            ch.BasicQosAsync(1, cancellationToken: Ct)
        );
    }

    [Fact]
    public async Task Ack_after_close_throws_and_does_not_reach_a_reused_channel_id()
    {
        AmqpConnection conn = await ConnectAsync();
        AmqpChannel setup = await conn.OpenChannelAsync(Ct);
        string queue = await TempQueueAsync(setup);
        for (int i = 0; i < 2; i++)
            await PublishConfirmedAsync(setup, "", queue);
        AmqpChannel old = await conn.OpenChannelAsync(Ct);
        Message stale = (await old.BasicGetAsync(queue, cancellationToken: Ct))!;
        await Within(old.CloseAsync());

        AmqpChannel reused = await conn.OpenChannelAsync(Ct);
        Assert.Equal(old.Id, reused.Id);
        Message fresh = (await reused.BasicGetAsync(queue, cancellationToken: Ct))!;
        Assert.Equal(stale.DeliveryTag, fresh.DeliveryTag);

        await Assert.ThrowsAsync<ChannelClosedException>(() => stale.AckAsync(Ct).AsTask());
        await fresh.AckAsync(Ct);
        // A double ack of the tag would make the broker close this channel with 406.
        await reused.BasicQosAsync(1, cancellationToken: Ct);
        Assert.False(reused.IsClosed);
        QueueDeclareResult q = await reused.QueueDeclareAsync(
            queue,
            passive: true,
            cancellationToken: Ct
        );
        Assert.Equal(1u, q.MessageCount);
    }

    [Fact]
    public async Task Ack_of_an_unknown_delivery_tag_closes_the_channel_with_406()
    {
        AmqpChannel ch = await OpenChannelAsync();
        var closed = Signal<Exception>();
        ch.Closed += (_, reason) => closed.TrySetResult(reason);

        await ch.BasicAckAsync(999, cancellationToken: Ct);

        var reason = Assert.IsType<ChannelClosedException>(await Within(closed.Task));
        Assert.Equal(406, reason.ReplyCode);
        Assert.False(ch.Connection.IsClosed);
    }

    [Fact]
    public async Task Too_long_short_string_throws_before_sending_and_keeps_the_channel_open()
    {
        AmqpChannel ch = await OpenChannelAsync();

        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            ch.BasicPublishAsync("x"u8.ToArray(), "", new string('k', 256), cancellationToken: Ct)
                .AsTask()
        );
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            ch.QueueDeclareAsync(new string('q', 256), cancellationToken: Ct)
        );

        Assert.False(ch.IsClosed);
        await TempQueueAsync(ch);
    }

    [Fact]
    public async Task Channel_max_limits_open_channels_until_one_closes()
    {
        AmqpConnection conn = await ConnectAsync(Options with { ChannelMax = 2 });
        AmqpChannel first = await conn.OpenChannelAsync(Ct);
        await conn.OpenChannelAsync(Ct);

        await Assert.ThrowsAsync<AmqpException>(() => conn.OpenChannelAsync(Ct));
        await Within(first.CloseAsync());
        AmqpChannel reopened = await conn.OpenChannelAsync(Ct);

        Assert.Equal(2, conn.ChannelMax);
        Assert.Equal(first.Id, reopened.Id);
        await TempQueueAsync(reopened);
    }

    [Fact]
    public async Task Arguments_larger_than_frame_max_throw_and_keep_the_channel()
    {
        AmqpChannel ch = await OpenChannelAsync();
        var arguments = new Dictionary<string, object?> { ["big"] = new string('x', 200_000) };

        await Assert.ThrowsAsync<ArgumentException>(() =>
            ch.QueueDeclareAsync(
                "",
                durable: false,
                exclusive: true,
                arguments: arguments,
                cancellationToken: Ct
            )
        );

        Assert.False(ch.IsClosed);
        await TempQueueAsync(ch);
    }

    [Fact]
    public async Task Arguments_nested_too_deep_throw_and_keep_the_channel()
    {
        AmqpChannel ch = await OpenChannelAsync();
        var tooDeep = new Dictionary<string, object?>
        {
            ["deep"] = FieldTableTests.Nested(33, "AF"),
        };
        var cyclic = new Dictionary<string, object?>();
        cyclic["self"] = new object?[] { cyclic };

        foreach (Dictionary<string, object?> arguments in new[] { tooDeep, cyclic })
        {
            Func<Task>[] calls =
            [
                () =>
                    ch.QueueDeclareAsync(
                        "",
                        durable: false,
                        exclusive: true,
                        arguments: arguments,
                        cancellationToken: Ct
                    ),
                () =>
                    ch.ExchangeDeclareAsync(
                        "x",
                        "direct",
                        arguments: arguments,
                        cancellationToken: Ct
                    ),
                () => ch.QueueBindAsync("q", "x", arguments: arguments, cancellationToken: Ct),
                () => ch.QueueUnbindAsync("q", "x", arguments: arguments, cancellationToken: Ct),
                () => ch.ExchangeBindAsync("x", "y", arguments: arguments, cancellationToken: Ct),
                () => ch.ExchangeUnbindAsync("x", "y", arguments: arguments, cancellationToken: Ct),
                () => ch.BasicConsumeAsync("q", arguments: arguments, cancellationToken: Ct),
            ];
            foreach (Func<Task> call in calls)
                await Assert.ThrowsAsync<ArgumentException>(call);
        }

        Assert.False(ch.IsClosed);
        await TempQueueAsync(ch);
    }
}
