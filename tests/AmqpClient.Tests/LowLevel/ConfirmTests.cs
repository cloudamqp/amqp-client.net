using System.Buffers.Binary;
using CloudAMQP.Amqp.Protocol;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.LowLevel;

public class ConfirmTests : LowLevelTest
{
    [Fact]
    public async Task BasicPublishConfirmAsync_turns_on_confirm_mode_and_returns_when_confirmed()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        Assert.False(ch.ConfirmMode);

        await PublishConfirmedAsync(ch, "", queue);

        Assert.True(ch.ConfirmMode);
        Assert.Equal(0, ch.UnconfirmedCount);
        Assert.Equal(1u, await MessageCountAsync(ch, queue));
    }

    [Fact]
    public async Task Concurrent_publishers_on_one_fresh_channel_are_all_confirmed()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        const int Tasks = 16,
            PerTask = 500;

        await Task.WhenAll(
                Enumerable
                    .Range(0, Tasks)
                    .Select(t =>
                        Task.Run(
                            async () =>
                            {
                                for (int i = 0; i < PerTask; i++)
                                    await ch.BasicPublishConfirmAsync(
                                        BitConverter.GetBytes(t * PerTask + i),
                                        "",
                                        queue,
                                        cancellationToken: Ct
                                    );
                            },
                            Ct
                        )
                    )
            )
            .WaitAsync(Timeout, Ct);

        Assert.False(ch.IsClosed, ch.CloseReason?.Message);
        Assert.Equal(0, ch.UnconfirmedCount);
        QueueDeclareResult q = await ch.QueueDeclareAsync(
            queue,
            passive: true,
            cancellationToken: Ct
        );
        Assert.Equal((uint)(Tasks * PerTask), q.MessageCount);
    }

    [Fact]
    public async Task Concurrent_large_publishes_on_one_channel_do_not_interleave_frames()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        await ch.ConfirmSelectAsync(Ct);
        const int Tasks = 8,
            PerTask = 4;
        int size = 3 * ch.Connection.FrameMax + 123;

        await Task.WhenAll(
                Enumerable
                    .Range(0, Tasks)
                    .Select(t =>
                        Task.Run(
                            async () =>
                            {
                                for (int i = 0; i < PerTask; i++)
                                    await ch.BasicPublishConfirmAsync(
                                        PatternBody(t * PerTask + i, size),
                                        "",
                                        queue,
                                        cancellationToken: Ct
                                    );
                            },
                            Ct
                        )
                    )
            )
            .WaitAsync(Timeout, Ct);

        var seen = new HashSet<int>();
        for (int n = 0; n < Tasks * PerTask; n++)
        {
            Message msg = (await ch.BasicGetAsync(queue, true, Ct))!;
            int id = BinaryPrimitives.ReadInt32BigEndian(msg.Body.Span);
            Assert.True(
                PatternBody(id, size).AsSpan().SequenceEqual(msg.Body.Span),
                $"Body {id} is corrupt"
            );
            Assert.True(seen.Add(id));
        }
        Assert.Null(await ch.BasicGetAsync(queue, true, Ct));
    }

    [Fact]
    public async Task WaitForConfirmsAsync_waits_for_every_earlier_publish()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch);
        await ch.ConfirmSelectAsync(Ct);
        await ch.ConfirmSelectAsync(Ct);

        for (int i = 0; i < 2000; i++)
            await ch.BasicPublishAsync("m"u8.ToArray(), "", queue, cancellationToken: Ct);
        bool allAcked = await ch.WaitForConfirmsAsync(Ct);

        Assert.True(allAcked);
        Assert.Equal(0, ch.UnconfirmedCount);
        Assert.Equal(2000u, await MessageCountAsync(ch, queue));
        Assert.True(await ch.WaitForConfirmsAsync(Ct));
    }

    [Fact]
    public async Task WaitForConfirmsAsync_without_confirm_mode_throws()
    {
        AmqpChannel ch = await OpenChannelAsync();

        await Assert.ThrowsAsync<InvalidOperationException>(() => ch.WaitForConfirmsAsync(Ct));
    }

    [Fact]
    public async Task Reject_publish_overflow_nacks_and_throws_PublishNackedException()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch, RejectPublish());
        await PublishConfirmedAsync(ch, "", queue);

        await Assert.ThrowsAsync<PublishNackedException>(() =>
            PublishConfirmedAsync(ch, "", queue)
        );

        Assert.False(ch.IsClosed);
        await ch.QueuePurgeAsync(queue, Ct);
        await PublishConfirmedAsync(ch, "", queue);
    }

    [Fact]
    public async Task WaitForConfirmsAsync_returns_false_after_a_nack_and_true_for_the_next_batch()
    {
        AmqpChannel ch = await OpenChannelAsync();
        string queue = await TempQueueAsync(ch, RejectPublish());
        await ch.ConfirmSelectAsync(Ct);

        for (int i = 0; i < 3; i++)
            await ch.BasicPublishAsync("m"u8.ToArray(), "", queue, cancellationToken: Ct);
        Assert.False(await ch.WaitForConfirmsAsync(Ct));

        await ch.QueuePurgeAsync(queue, Ct);
        await ch.BasicPublishAsync("m"u8.ToArray(), "", queue, cancellationToken: Ct);
        Assert.True(await ch.WaitForConfirmsAsync(Ct));
    }

    [Fact]
    public async Task WaitForConfirmsAsync_returns_false_for_a_nack_that_a_canceled_call_missed()
    {
        await using var proxy = new TcpProxy();
        AmqpConnection conn = await ConnectAsync(ConnectionOptions.Parse(proxy.Uri()));
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        string queue = await TempQueueAsync(ch, RejectPublish());
        await ch.ConfirmSelectAsync(Ct);
        proxy.Freeze();
        for (int i = 0; i < 3; i++)
            await ch.BasicPublishAsync("m"u8.ToArray(), "", queue, cancellationToken: Ct);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ch.WaitForConfirmsAsync(new CancellationToken(canceled: true))
        );

        proxy.Unfreeze();
        Assert.False(await ch.WaitForConfirmsAsync(Ct));
        Assert.True(await ch.WaitForConfirmsAsync(Ct));
    }

    [Fact]
    public async Task Publish_to_a_missing_exchange_fails_the_pending_confirm_with_404()
    {
        AmqpConnection conn = await ConnectAsync();
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);

        var e = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            PublishConfirmedAsync(ch, Broker.Name("missing-exchange"), "key")
        );

        Assert.Equal(404, e.ReplyCode);
        Assert.True(ch.IsClosed);
        Assert.False(conn.IsClosed);
        var again = await Assert.ThrowsAsync<ChannelClosedException>(() =>
            PublishConfirmedAsync(ch, "", "q")
        );
        Assert.Equal(404, again.ReplyCode);
        await TempQueueAsync(await conn.OpenChannelAsync(Ct));
    }

    [Fact]
    public async Task Pending_wait_for_confirms_fails_when_the_channel_closes()
    {
        AmqpConnection conn = await ConnectAsync();
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        await ch.ConfirmSelectAsync(Ct);

        await ch.BasicPublishAsync(
            "m"u8.ToArray(),
            Broker.Name("missing-exchange"),
            "key",
            cancellationToken: Ct
        );
        var e = await Assert.ThrowsAsync<ChannelClosedException>(() => ch.WaitForConfirmsAsync(Ct));

        Assert.Equal(404, e.ReplyCode);
    }

    [Fact]
    public async Task A_close_after_a_cancelled_confirm_wait_leaves_no_unobserved_exception()
    {
        string reason = Broker.Name("confirm");

        List<Exception> unobserved = await Unobserved.CollectAsync(async () =>
        {
            await using var broker = new FakeBroker();
            AmqpConnection conn = await broker.ConnectAsync(Ct);
            AmqpChannel ch = await broker.OpenChannelAsync(Ct);
            Task select = ch.ConfirmSelectAsync(Ct);
            Assert.Equal(Method.ConfirmSelect, (await broker.ReadAsync(Ct)).Method);
            await broker.SendAsync(ch.Id, Method.ConfirmSelectOk, [], Ct);
            await Within(select);
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
            Task publish = ch.BasicPublishConfirmAsync(
                    "m"u8.ToArray(),
                    "",
                    "q",
                    cancellationToken: cts.Token
                )
                .AsTask();
            Assert.Equal(Method.BasicPublish, (await broker.ReadAsync(Ct)).Method);
            await cts.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => publish);
            byte[] close = [.. FakeBroker.U16(320), .. FakeBroker.ShortString(reason), 0, 0, 0, 0];
            await broker.SendAsync(0, Method.ConnectionClose, close, Ct);
            await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(conn.Completion));
        });

        Assert.DoesNotContain(unobserved, e =>
            e.Message.Contains(reason, StringComparison.Ordinal)
        );
    }

    private static Dictionary<string, object?> RejectPublish() =>
        new() { ["x-max-length"] = 1, ["x-overflow"] = "reject-publish" };

    private static byte[] PatternBody(int id, int size)
    {
        byte[] body = new byte[size];
        BinaryPrimitives.WriteInt32BigEndian(body, id);
        for (int i = 4; i < size; i++)
            body[i] = (byte)(id * 31 + i);
        return body;
    }
}
