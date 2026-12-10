using CloudAMQP.Amqp.Protocol;
using CloudAMQP.Amqp.Tests.HighLevel;
using CloudAMQP.Amqp.Tests.Support;
using CloudAMQP.Amqp.Tests.Unit;
using Xunit;

namespace CloudAMQP.Amqp.Tests.LowLevel;

public class ChannelTests : LowLevelTest
{
    /// <summary>The arguments of channel.close with 404 NOT_FOUND for queue.declare.</summary>
    private static readonly byte[] NotFound =
    [
        .. FakeBroker.U16(404),
        9,
        .. "NOT_FOUND"u8,
        .. FakeBroker.U16(50),
        .. FakeBroker.U16(10),
    ];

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

        await Within(first.CloseAsync(cancellationToken: Ct));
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
        ch.Closed += (_, reason, _) =>
        {
            closed.TrySetResult(reason);
            return Task.CompletedTask;
        };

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
        await Within(ch.CloseAsync(cancellationToken: Ct));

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
        ch.Closed += (_, reason, _) =>
        {
            Interlocked.Increment(ref fired);
            closed.TrySetResult(reason);
            return Task.CompletedTask;
        };

        await Within(ch.CloseAsync(cancellationToken: Ct));
        await Within(ch.CloseAsync(cancellationToken: Ct));
        await Within(ch.DisposeAsync());

        Assert.IsType<ChannelClosedException>(await Within(closed.Task));
        await Task.Delay(100, Ct);
        Assert.Equal(1, fired);
        await Assert.ThrowsAsync<ChannelClosedException>(() =>
            ch.BasicQosAsync(1, cancellationToken: Ct)
        );
    }

    [Theory]
    [InlineData("publish")]
    [InlineData("ack")]
    [InlineData("call")]
    public async Task A_send_while_the_close_waits_for_close_ok_fails_and_keeps_the_connection(
        string kind
    )
    {
        await using var proxy = new TcpProxy();
        AmqpConnection conn = await ConnectAsync(ConnectionOptions.Parse(proxy.Uri()));
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        Func<Task> send = kind switch
        {
            "publish" => () =>
                ch.BasicPublishAsync("m"u8.ToArray(), "", "q", cancellationToken: Ct).AsTask(),
            "ack" => () => ch.BasicAckAsync(1, cancellationToken: Ct).AsTask(),
            _ => () => ch.BasicQosAsync(1, cancellationToken: Ct),
        };
        proxy.FreezeReplies();
        Task closing = ch.CloseAsync(cancellationToken: Ct);

        var during = await Assert.ThrowsAsync<ChannelClosedException>(() => Within(send()));
        proxy.Unfreeze();
        await Within(closing);

        var after = await Assert.ThrowsAsync<ChannelClosedException>(send);
        Assert.Equal(after.Message, during.Message);
        await TempQueueAsync(await conn.OpenChannelAsync(Ct));
        Assert.False(conn.IsClosed);
    }

    [Fact]
    public async Task A_second_close_during_the_close_sends_nothing_and_waits_for_close_ok()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);

        Task first = ch.CloseAsync(cancellationToken: Ct);
        Task second = ch.CloseAsync(cancellationToken: Ct);
        Assert.Equal(Method.ChannelClose, (await broker.ReadAsync(Ct)).Method);
        Assert.False(second.IsCompleted);
        await broker.SendAsync(ch.Id, Method.ChannelCloseOk, [], Ct);
        await Within(first);
        await Within(second);

        Assert.True(ch.IsClosed);
        AmqpChannel next = await broker.OpenChannelAsync(Ct);
        Assert.Equal(ch.Id, next.Id);
        Assert.False(conn.IsClosed);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_close_with_a_cancelled_token_closes_the_channel_and_keeps_its_id(
        bool before
    )
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        if (before)
            await cts.CancelAsync();

        Task closing = ch.CloseAsync(cancellationToken: cts.Token);
        Assert.Equal(Method.ChannelClose, (await broker.ReadAsync(Ct)).Method);
        if (!before)
        {
            Assert.False(closing.IsCompleted);
            await cts.CancelAsync();
        }
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Within(closing));

        Assert.True(ch.IsClosed);
        AmqpChannel other = await broker.OpenChannelAsync(Ct);
        Assert.NotEqual(ch.Id, other.Id);
        Assert.False(conn.IsClosed);
    }

    [Fact]
    public async Task A_close_cancelled_on_a_full_write_buffer_is_sent_later_with_its_reason()
    {
        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct);
        AmqpChannel publishing = await broker.OpenChannelAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        Task publisher = await PublishUntilBlockedAsync(publishing, "q", stop.Token);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);

        Task closing = ch.CloseAsync("bye", 320, cts.Token);
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Within(closing));
        await stop.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Within(publisher));

        FakeBroker.Frame frame;
        do frame = await broker.ReadAsync(Ct);
        while (frame.Method != Method.ChannelClose);
        Assert.Equal(ch.Id, frame.Channel);
        Assert.Equal(
            [.. FakeBroker.U16(320), .. FakeBroker.ShortString("bye"), 0, 0, 0, 0],
            frame.Payload[4..]
        );
    }

    [Theory]
    [InlineData("", null, null, null, false, 0b1100)]
    [InlineData("q", null, null, null, false, 0b0010)]
    [InlineData("q", null, null, null, true, 0b0011)]
    [InlineData("", true, false, false, false, 0b0010)]
    [InlineData("q", false, true, true, false, 0b1100)]
    [InlineData("", null, false, null, false, 0b1000)]
    [InlineData("q", null, true, null, false, 0b0110)]
    public async Task Queue_declare_flags_follow_the_name_unless_they_are_given(
        string name,
        bool? durable,
        bool? exclusive,
        bool? autoDelete,
        bool passive,
        byte expected
    )
    {
        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);

        Task declare = ch.QueueDeclareAsync(
            name,
            durable,
            exclusive,
            autoDelete,
            passive,
            cancellationToken: Ct
        );
        FakeBroker.Frame frame = await broker.ReadAsync(Ct);
        byte[] ok = [.. FakeBroker.ShortString("q"), .. FakeBroker.U32(0), .. FakeBroker.U32(0)];
        await broker.SendAsync(ch.Id, Method.QueueDeclareOk, ok, Ct);
        await Within(declare);

        Assert.Equal(Method.QueueDeclare, frame.Method);
        Assert.Equal(expected, frame.Payload[4 + 2 + 1 + name.Length]);
    }

    [Fact]
    public async Task A_cancel_from_the_broker_during_the_close_is_not_answered()
    {
        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        Task<AmqpConsumer> consume = ch.BasicConsumeAsync("q", cancellationToken: Ct);
        Assert.Equal(Method.BasicConsume, (await broker.ReadAsync(Ct)).Method);
        await broker.SendAsync(ch.Id, Method.BasicConsumeOk, [1, (byte)'t'], Ct);
        AmqpConsumer consumer = await Within(consume);

        Task closing = ch.CloseAsync(cancellationToken: Ct);
        Assert.Equal(Method.ChannelClose, (await broker.ReadAsync(Ct)).Method);
        await broker.SendAsync(ch.Id, Method.BasicCancel, [1, (byte)'t', 0], Ct);
        await broker.SendAsync(ch.Id, Method.ChannelCloseOk, [], Ct);
        await Within(closing);

        await Assert.ThrowsAsync<ConsumerCancelledException>(() => Within(consumer.Completion));
        AmqpChannel next = await broker.OpenChannelAsync(Ct);
        Assert.Equal(ch.Id, next.Id);
    }

    [Fact]
    public async Task A_close_that_crosses_a_close_from_the_broker_completes()
    {
        await using var proxy = new TcpProxy();
        AmqpConnection conn = await ConnectAsync(ConnectionOptions.Parse(proxy.Uri()));
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        proxy.FreezeReplies();
        long forwarded = proxy.Forwarded;
        Task declare = ch.QueueDeclareAsync(
            Broker.Name("missing"),
            passive: true,
            cancellationToken: Ct
        );
        await Wait.UntilAsync(() => proxy.Forwarded > forwarded, "the declare to be forwarded");
        proxy.FreezeRequests();
        Task closing = ch.CloseAsync(cancellationToken: Ct);

        proxy.UnfreezeReplies();
        var e = await Assert.ThrowsAsync<ChannelClosedException>(() => Within(declare));
        Task<AmqpChannel> opening = conn.OpenChannelAsync(Ct);
        proxy.Unfreeze();
        AmqpChannel other = await Within(opening);
        await Within(closing);

        Assert.Equal(404, e.ReplyCode);
        var after = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            ch.BasicQosAsync(1, cancellationToken: Ct)
        );
        Assert.Equal(404, after.ReplyCode);
        Assert.NotEqual(ch.Id, other.Id);
        AmqpChannel next = await conn.OpenChannelAsync(Ct);
        Assert.Equal(ch.Id, next.Id);
        await TempQueueAsync(next);
        Assert.False(conn.IsClosed);
    }

    [Fact]
    public async Task A_close_crossed_by_a_close_from_the_broker_keeps_the_id_until_its_close_ok()
    {
        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);

        Task closing = ch.CloseAsync(cancellationToken: Ct);
        Assert.Equal(Method.ChannelClose, (await broker.ReadAsync(Ct)).Method);
        await broker.SendAsync(ch.Id, Method.ChannelClose, NotFound, Ct);
        Assert.Equal(Method.ChannelCloseOk, (await broker.ReadAsync(Ct)).Method);
        AmqpChannel other = await broker.OpenChannelAsync(Ct);
        Assert.NotEqual(ch.Id, other.Id);
        Assert.False(closing.IsCompleted);

        await broker.SendAsync(ch.Id, Method.ChannelCloseOk, [], Ct);
        await Within(closing);
        AmqpChannel next = await broker.OpenChannelAsync(Ct);
        Assert.Equal(ch.Id, next.Id);
    }

    [Fact]
    public async Task Channel_flow_from_the_broker_closes_the_channel_before_another_publish()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        var closed = Signal<Exception>();
        ch.Closed += (_, reason, _) =>
        {
            closed.TrySetResult(reason);
            return Task.CompletedTask;
        };

        await broker.SendAsync(ch.Id, Method.ChannelFlow, [0], Ct);
        FakeBroker.Frame close = await broker.ReadAsync(Ct);
        var e = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            ch.BasicPublishAsync("m"u8.ToArray(), "", "q", cancellationToken: Ct).AsTask()
        );
        await broker.SendAsync(ch.Id, Method.ChannelCloseOk, [], Ct);

        Assert.Equal(Method.ChannelClose, close.Method);
        Assert.Equal(ch.Id, close.Channel);
        Assert.Equal(FakeBroker.U16(540), close.Payload[4..6]);
        Assert.Equal([.. FakeBroker.U16(20), .. FakeBroker.U16(20)], close.Payload[^4..]);
        Assert.Equal(540, e.ReplyCode);
        var reason = Assert.IsType<ChannelClosedException>(await Within(closed.Task));
        Assert.Equal(540, reason.ReplyCode);
        // The next frame is channel.open, so the publish was not sent
        await broker.OpenChannelAsync(Ct);
        Assert.False(conn.IsClosed);
    }

    [Fact]
    public async Task A_close_crossed_by_a_close_from_the_broker_returns_when_the_connection_closes()
    {
        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);

        Task closing = ch.CloseAsync(cancellationToken: Ct);
        Assert.Equal(Method.ChannelClose, (await broker.ReadAsync(Ct)).Method);
        await broker.SendAsync(ch.Id, Method.ChannelClose, NotFound, Ct);
        Assert.Equal(Method.ChannelCloseOk, (await broker.ReadAsync(Ct)).Method);
        await broker.SendCloseAsync(Ct);

        await Within(closing);
    }

    [Fact]
    public async Task A_close_while_a_call_waits_to_be_sent_leaves_no_unobserved_exception()
    {
        string reason = Broker.Name("call");

        List<Exception> unobserved = await Unobserved.CollectAsync(async () =>
        {
            await using var broker = new FakeBroker();
            await broker.ConnectAsync(Ct);
            AmqpChannel publishing = await broker.OpenChannelAsync(Ct);
            AmqpChannel ch = await broker.OpenChannelAsync(Ct);
            using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
            Task publisher = await PublishUntilBlockedAsync(publishing, "q", stop.Token);
            Task declare = ch.QueueDeclareAsync("q", passive: true, cancellationToken: stop.Token);
            byte[] close =
            [
                .. FakeBroker.U16(404),
                .. FakeBroker.ShortString(reason),
                .. FakeBroker.U16(50),
                .. FakeBroker.U16(10),
            ];
            await broker.SendAsync(ch.Id, Method.ChannelClose, close, Ct);
            await Wait.UntilAsync(() => ch.IsClosed, "the channel to close");
            await stop.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Within(declare));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Within(publisher));
        });

        Assert.DoesNotContain(unobserved, e =>
            e.Message.Contains(reason, StringComparison.Ordinal)
        );
    }

    [Fact]
    public async Task An_open_that_the_broker_closes_releases_the_id_after_its_close_ok()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);

        Task<AmqpChannel> open = conn.OpenChannelAsync(Ct);
        FakeBroker.Frame request = await broker.ReadAsync(Ct);
        Assert.Equal(Method.ChannelOpen, request.Method);
        await broker.SendAsync(request.Channel, Method.ChannelClose, NotFound, Ct);
        await Assert.ThrowsAsync<ChannelClosedException>(() => Within(open));
        Assert.Equal(Method.ChannelCloseOk, (await broker.ReadAsync(Ct)).Method);

        AmqpChannel next = await broker.OpenChannelAsync(Ct);
        Assert.Equal(request.Channel, next.Id);
    }

    [Fact]
    public async Task An_open_that_the_broker_closes_keeps_the_id_while_its_close_ok_is_not_sent()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        Task<AmqpChannel> open = conn.OpenChannelAsync(Ct);
        FakeBroker.Frame request = await broker.ReadAsync(Ct);
        Assert.Equal(Method.ChannelOpen, request.Method);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        Task publisher = await PublishUntilBlockedAsync(ch, "q", stop.Token);

        await broker.SendAsync(request.Channel, Method.ChannelClose, NotFound, Ct);
        await Assert.ThrowsAsync<ChannelClosedException>(() => Within(open));
        await stop.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Within(publisher));
        Task<AmqpChannel> next = conn.OpenChannelAsync(Ct);

        FakeBroker.Frame frame;
        do frame = await broker.ReadAsync(Ct);
        while (frame.Method != Method.ChannelOpen);
        Assert.NotEqual(request.Channel, frame.Channel);
        await broker.SendCloseAsync(Ct);
        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(next));
    }

    [Fact]
    public async Task A_close_that_times_out_keeps_the_id()
    {
        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        ch.CloseTimeout = TimeSpan.FromMilliseconds(100);

        Task closing = ch.CloseAsync(cancellationToken: Ct);
        Assert.Equal(Method.ChannelClose, (await broker.ReadAsync(Ct)).Method);
        await Assert.ThrowsAsync<TimeoutException>(() => Within(closing));

        AmqpChannel other = await broker.OpenChannelAsync(Ct);
        Assert.NotEqual(ch.Id, other.Id);
    }

    [Fact]
    public async Task An_abort_that_times_out_keeps_the_id()
    {
        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        ch.CloseTimeout = TimeSpan.FromMilliseconds(50);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);

        Task qos = ch.BasicQosAsync(1, cancellationToken: cts.Token);
        Assert.Equal(Method.BasicQos, (await broker.ReadAsync(Ct)).Method);
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Within(qos));
        Assert.Equal(Method.ChannelClose, (await broker.ReadAsync(Ct)).Method);
        await Task.Delay(300, Ct);

        AmqpChannel other = await broker.OpenChannelAsync(Ct);
        Assert.NotEqual(ch.Id, other.Id);
    }

    [Fact]
    public async Task An_abort_crossed_by_a_close_from_the_broker_keeps_the_id_until_its_close_ok()
    {
        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);

        Task qos = ch.BasicQosAsync(1, cancellationToken: cts.Token);
        Assert.Equal(Method.BasicQos, (await broker.ReadAsync(Ct)).Method);
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Within(qos));
        Assert.Equal(Method.ChannelClose, (await broker.ReadAsync(Ct)).Method);
        await broker.SendAsync(ch.Id, Method.ChannelClose, NotFound, Ct);
        Assert.Equal(Method.ChannelCloseOk, (await broker.ReadAsync(Ct)).Method);

        AmqpChannel other = await broker.OpenChannelAsync(Ct);
        Assert.NotEqual(ch.Id, other.Id);
    }

    [Fact]
    public async Task An_abort_during_a_close_sends_no_second_close()
    {
        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);

        Task qos = ch.BasicQosAsync(1, cancellationToken: cts.Token);
        Assert.Equal(Method.BasicQos, (await broker.ReadAsync(Ct)).Method);
        Task closing = ch.CloseAsync(cancellationToken: Ct);
        Assert.Equal(Method.ChannelClose, (await broker.ReadAsync(Ct)).Method);
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Within(qos));
        await broker.SendAsync(ch.Id, Method.ChannelCloseOk, [], Ct);
        await Within(closing);

        AmqpChannel next = await broker.OpenChannelAsync(Ct);
        Assert.Equal(ch.Id, next.Id);
    }

    [Fact]
    public async Task Disposing_a_consumer_while_its_channel_closes_returns_and_keeps_the_connection()
    {
        await using var proxy = new TcpProxy();
        AmqpConnection conn = await ConnectAsync(ConnectionOptions.Parse(proxy.Uri()));
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        AmqpConsumer consumer = await ch.BasicConsumeAsync(
            await TempQueueAsync(ch),
            cancellationToken: Ct
        );
        proxy.FreezeReplies();
        Task closing = ch.CloseAsync(cancellationToken: Ct);

        await Within(consumer.DisposeAsync());
        proxy.Unfreeze();
        await Within(closing);

        await TempQueueAsync(await conn.OpenChannelAsync(Ct));
        Assert.False(conn.IsClosed);
    }

    [Fact]
    public async Task Disposing_a_channel_does_not_throw_when_the_broker_does_not_answer_the_close()
    {
        await using var proxy = new TcpProxy();
        AmqpConnection conn = await ConnectAsync(ConnectionOptions.Parse(proxy.Uri()));
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        ch.CloseTimeout = TimeSpan.FromMilliseconds(200);
        proxy.FreezeReplies();

        await Within(ch.DisposeAsync());

        Assert.True(ch.IsClosed);
        proxy.Unfreeze();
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
        await Within(old.CloseAsync(cancellationToken: Ct));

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
        ch.Closed += (_, reason, _) =>
        {
            closed.TrySetResult(reason);
            return Task.CompletedTask;
        };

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
        await Within(first.CloseAsync(cancellationToken: Ct));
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
        var arguments = new Dictionary<string, object?>
        {
            ["deep"] = FieldTableTests.Nested(33, "AF"),
        };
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
                ch.ExchangeDeclareAsync("x", "direct", arguments: arguments, cancellationToken: Ct),
            () => ch.QueueBindAsync("q", "x", arguments: arguments, cancellationToken: Ct),
            () => ch.QueueUnbindAsync("q", "x", arguments: arguments, cancellationToken: Ct),
            () => ch.ExchangeBindAsync("x", "y", arguments: arguments, cancellationToken: Ct),
            () => ch.ExchangeUnbindAsync("x", "y", arguments: arguments, cancellationToken: Ct),
            () => ch.BasicConsumeAsync("q", arguments: arguments, cancellationToken: Ct),
        ];

        foreach (Func<Task> call in calls)
            await Assert.ThrowsAsync<ArgumentException>(call);

        Assert.False(ch.IsClosed);
        await TempQueueAsync(ch);
    }
}
