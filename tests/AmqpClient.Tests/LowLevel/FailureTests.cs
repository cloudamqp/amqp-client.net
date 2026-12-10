using System.Buffers;
using System.Diagnostics;
using System.Security.Authentication;
using CloudAMQP.Amqp.Protocol;
using CloudAMQP.Amqp.Tests.HighLevel;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.LowLevel;

public class FailureTests : LowLevelTest
{
    [Fact]
    public async Task Network_cut_fails_the_connection_consumers_rpcs_and_confirms_fast()
    {
        await using var proxy = new TcpProxy();
        AmqpConnection conn = await ConnectAsync(ConnectionOptions.Parse(proxy.Uri()));
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        string queue = await TempQueueAsync(ch);
        AmqpConsumer consumer = await ch.BasicConsumeAsync(queue, cancellationToken: Ct);
        AmqpChannel rpcChannel = await conn.OpenChannelAsync(Ct);
        AmqpChannel confirmChannel = await conn.OpenChannelAsync(Ct);
        await confirmChannel.ConfirmSelectAsync(Ct);
        proxy.Freeze();
        Task rpc = rpcChannel.QueueDeclareAsync("", false, true, true, cancellationToken: Ct);
        Task confirm = confirmChannel
            .BasicPublishConfirmAsync("m"u8.ToArray(), "", queue, cancellationToken: Ct)
            .AsTask();
        await confirmChannel.BasicPublishAsync("m"u8.ToArray(), "", queue, cancellationToken: Ct);
        Task<bool> waitAll = confirmChannel.WaitForConfirmsAsync(Ct);
        await Task.Delay(200, Ct);
        Assert.False(rpc.IsCompleted || confirm.IsCompleted || waitAll.IsCompleted);
        var sw = Stopwatch.StartNew();

        proxy.Cut();

        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(conn.Completion));
        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(consumer.Completion));
        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(rpc));
        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(confirm));
        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(waitAll));
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(2), $"Took {sw.Elapsed}");
        Assert.True(conn.IsClosed);
        Assert.True(ch.IsClosed);
        await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            ch.BasicPublishAsync("m"u8.ToArray(), "", queue, cancellationToken: Ct).AsTask()
        );
        await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            PublishConfirmedAsync(confirmChannel, "", queue)
        );
        await Assert.ThrowsAsync<ConnectionClosedException>(() => conn.OpenChannelAsync(Ct));
        await Within(conn.CloseAsync(cancellationToken: Ct));
    }

    [Fact]
    public async Task ReadAllAsync_ends_with_ConnectionClosedException_on_a_network_cut()
    {
        await using var proxy = new TcpProxy();
        AmqpConnection conn = await ConnectAsync(ConnectionOptions.Parse(proxy.Uri()));
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        AmqpConsumer consumer = await ch.BasicConsumeAsync(
            await TempQueueAsync(ch),
            cancellationToken: Ct
        );
        Task reading = Task.Run(
            async () =>
            {
                await foreach (Message _ in consumer.ReadAllAsync(Ct)) { }
            },
            Ct
        );

        proxy.Cut();

        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(reading));
    }

    [Fact]
    public async Task Frozen_peer_is_detected_by_heartbeats_within_a_few_seconds()
    {
        await using var proxy = new TcpProxy();
        AmqpConnection conn = await ConnectAsync(
            ConnectionOptions.Parse(proxy.Uri("?heartbeat=1"))
        );
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        Assert.Equal(TimeSpan.FromSeconds(1), conn.Heartbeat);
        var sw = Stopwatch.StartNew();

        proxy.Freeze();

        var e = await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(conn.Completion));
        Assert.InRange(sw.Elapsed, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5));
        Assert.Contains("heartbeat", e.Message, StringComparison.OrdinalIgnoreCase);
        Assert.True(ch.IsClosed);
    }

    [Fact]
    public async Task Idle_connection_with_heartbeat_2_stays_open()
    {
        AmqpConnection conn = await ConnectAsync(
            Options with
            {
                Heartbeat = TimeSpan.FromSeconds(2),
            }
        );
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);

        await Task.Delay(5000, Ct);

        Assert.False(conn.IsClosed, conn.Completion.Exception?.Message);
        await TempQueueAsync(ch);
    }

    [Fact]
    public async Task Call_cancelled_after_sending_closes_the_channel_and_keeps_the_connection()
    {
        await using var proxy = new TcpProxy();
        AmqpConnection conn = await ConnectAsync(ConnectionOptions.Parse(proxy.Uri()));
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        string late = Broker.Name("late");
        proxy.Freeze();
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(300);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ch.QueueDeclareAsync(late, false, true, true, cancellationToken: cts.Token)
        );

        Assert.True(ch.IsClosed);
        await Assert.ThrowsAsync<ChannelClosedException>(() =>
            ch.BasicQosAsync(1, cancellationToken: Ct)
        );
        proxy.Unfreeze();
        for (int i = 0; i < 5; i++)
        {
            AmqpChannel next = await conn.OpenChannelAsync(Ct);
            string expected = Broker.Name("next");
            QueueDeclareResult q = await next.QueueDeclareAsync(
                expected,
                false,
                true,
                true,
                cancellationToken: Ct
            );
            Assert.Equal(expected, q.QueueName);
            await Within(next.CloseAsync(cancellationToken: Ct));
        }
        Assert.False(conn.IsClosed);
    }

    [Fact]
    public async Task Call_cancelled_before_sending_leaves_the_channel_open()
    {
        AmqpChannel ch = await OpenChannelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ch.QueueDeclareAsync(
                "",
                false,
                true,
                true,
                cancellationToken: new CancellationToken(true)
            )
        );

        Assert.False(ch.IsClosed);
        await TempQueueAsync(ch);
    }

    [Fact]
    public async Task A_cancel_right_after_the_reply_returns_the_result_and_keeps_the_channel()
    {
        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        // Queue q with 7 messages and 0 consumers
        byte[] declareOk =
        [
            .. FakeBroker.U32(Method.QueueDeclareOk),
            1,
            (byte)'q',
            .. FakeBroker.U32(7),
            .. FakeBroker.U32(0),
        ];

        for (int attempt = 0; attempt < 100; attempt++)
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
            Task<QueueDeclareResult> call = ch.QueueDeclareAsync("q", cancellationToken: cts.Token);
            Assert.Equal(Method.QueueDeclare, (await broker.ReadAsync(Ct)).Method);
            // The read loop's work for the reply, done here so that the cancel is right behind it
            ch.HandleMethod(declareOk);
#pragma warning disable CA1849 // CancelAsync would give the reply time to reach the caller
            cts.Cancel();
#pragma warning restore CA1849

            Assert.Equal(new QueueDeclareResult("q", 7, 0), await Within(call));
            Assert.False(ch.IsClosed);
        }
    }

    [Fact]
    public async Task A_cancel_right_after_get_ok_returns_the_message_to_ack()
    {
        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);

        for (uint tag = 1; tag <= 100; tag++)
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
            Task<Message?> get = ch.BasicGetAsync("q", cancellationToken: cts.Token);
            Assert.Equal(Method.BasicGet, (await broker.ReadAsync(Ct)).Method);
            // The read loop's work for the reply, done here so that the cancel is right behind it:
            // get-ok from exchange "" with routing key q, then 1 body byte without properties
            ch.HandleMethod([
                .. FakeBroker.U32(Method.BasicGetOk),
                .. FakeBroker.U32(0),
                .. FakeBroker.U32(tag),
                0,
                0,
                1,
                (byte)'q',
                .. FakeBroker.U32(0),
            ]);
            ch.HandleHeader([0, 60, 0, 0, .. FakeBroker.U32(0), .. FakeBroker.U32(1), 0, 0]);
            ch.HandleBody(new ReadOnlySequence<byte>("m"u8.ToArray()));
#pragma warning disable CA1849 // CancelAsync would give the reply time to reach the caller
            cts.Cancel();
#pragma warning restore CA1849

            Message msg = (await Within(get))!;
            Assert.Equal(tag, msg.DeliveryTag);
            await msg.AckAsync(Ct);
            Assert.Equal(Method.BasicAck, (await broker.ReadAsync(Ct)).Method);
        }
    }

    [Fact]
    public async Task A_cancel_right_after_open_ok_returns_the_open_channel()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        var ids = new HashSet<ushort>();

        for (int attempt = 0; attempt < 100; attempt++)
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
            Task<AmqpChannel> open = conn.OpenChannelAsync(cts.Token);
            ushort id = (await broker.ReadAsync(Ct)).Channel;
            AmqpChannel opening = conn.GetChannel(id)!;
            // The read loop's work for the reply, done here so that the cancel is right behind it
            opening.HandleMethod([.. FakeBroker.U32(Method.ChannelOpenOk), 0, 0, 0, 0]);
#pragma warning disable CA1849 // CancelAsync would give the reply time to reach the caller
            cts.Cancel();
#pragma warning restore CA1849

            Assert.Same(opening, await Within(open));
            Assert.False(opening.IsClosed);
            // The broker has this channel open, so its ID must not be given out again
            Assert.True(ids.Add(id), $"Channel ID {id} was given out twice");
        }
    }

    [Fact]
    public async Task Socket_dropped_in_the_handshake_fails_with_ConnectionClosedException()
    {
        await using var proxy = new TcpProxy { Down = true };

        await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            AmqpConnection.ConnectAsync(ConnectionOptions.Parse(proxy.Uri()), Ct)
        );

        Assert.Equal(1, proxy.Accepted);
    }

    [Fact]
    public async Task A_certificate_that_fails_verification_throws_TlsAuthenticationException_with_the_reason()
    {
        await using var proxy = new TcpProxy(tls: true);

        var e = await Assert.ThrowsAsync<TlsAuthenticationException>(() =>
            AmqpConnection.ConnectAsync(ConnectionOptions.Parse(proxy.Uri()), Ct)
        );

        Assert.Contains("127.0.0.1", e.Message);
        Assert.Contains("RemoteCertificateNameMismatch", e.Message);
        Assert.Contains("certificate CN=not-the-broker, expires ", e.Message);
        Assert.IsType<AuthenticationException>(e.InnerException);
    }

    [Fact]
    public async Task CloseAsync_returns_when_the_broker_never_answers()
    {
        await using var proxy = new TcpProxy();
        AmqpConnection conn = await ConnectAsync(ConnectionOptions.Parse(proxy.Uri()));
        await conn.OpenChannelAsync(Ct);
        proxy.Freeze();

        await Within(conn.CloseAsync(cancellationToken: Ct));

        Assert.True(conn.IsClosed);
    }

    [Fact]
    public async Task CloseAsync_keeps_its_time_limit_when_the_write_buffer_is_full()
    {
        await using var proxy = new TcpProxy();
        ConnectionOptions options = ConnectionOptions.Parse(proxy.Uri("?heartbeat=0")) with
        {
            MaxPendingWriteBytes = 256 * 1024,
        };
        AmqpConnection conn = await ConnectAsync(options);
        conn.CloseTimeout = TimeSpan.FromSeconds(1);
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        proxy.Freeze();
        Task publisher = await PublishUntilBlockedAsync(ch, Broker.Name("nowhere"), Ct);
        var sw = Stopwatch.StartNew();

        await Within(conn.CloseAsync(cancellationToken: Ct));

        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(3), $"Took {sw.Elapsed}");
        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(publisher));
    }

    [Fact]
    public async Task Channel_CloseAsync_cancelled_on_a_full_write_buffer_sends_the_close_later()
    {
        await using var proxy = new TcpProxy();
        ConnectionOptions options = ConnectionOptions.Parse(proxy.Uri("?heartbeat=0")) with
        {
            MaxPendingWriteBytes = 256 * 1024,
        };
        AmqpConnection conn = await ConnectAsync(options);
        AmqpChannel publishing = await conn.OpenChannelAsync(Ct);
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        string queue = await TempQueueAsync(publishing);
        await ch.BasicConsumeAsync(queue, cancellationToken: Ct);
        proxy.FreezeRequests();
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        Task publisher = await PublishUntilBlockedAsync(
            publishing,
            Broker.Name("nowhere"),
            stop.Token
        );
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);

        Task closing = ch.CloseAsync(cancellationToken: cts.Token);
        await cts.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Within(closing));
        Assert.True(ch.IsClosed);
        Assert.False(conn.IsClosed);
        await stop.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Within(publisher));
        proxy.Unfreeze();
        await Wait.UntilAsync(
            async () =>
                (
                    await publishing.QueueDeclareAsync(queue, passive: true, cancellationToken: Ct)
                ).ConsumerCount == 0,
            "the broker to cancel the consumer"
        );
        for (int i = 0; i < 10; i++)
            await PublishConfirmedAsync(publishing, "", queue);
        Assert.Equal(10u, await MessageCountAsync(publishing, queue));
        await Wait.UntilAsync(
            () => conn.GetChannel(ch.Id) is null,
            "the close-ok to release the channel ID"
        );
    }

    [Fact]
    public async Task Channel_open_cancelled_after_sending_keeps_the_connection_usable()
    {
        await using var proxy = new TcpProxy();
        AmqpConnection conn = await ConnectAsync(ConnectionOptions.Parse(proxy.Uri()));
        proxy.Freeze();
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(300);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            conn.OpenChannelAsync(cts.Token)
        );
        Task<AmqpChannel> sentWhileFrozen = conn.OpenChannelAsync(Ct);
        await Task.Delay(100, Ct);
        proxy.Unfreeze();

        await TempQueueAsync(await sentWhileFrozen);
        for (int i = 0; i < 3; i++)
        {
            AmqpChannel ch = await conn.OpenChannelAsync(Ct);
            string expected = Broker.Name("after-open");
            QueueDeclareResult q = await ch.QueueDeclareAsync(
                expected,
                false,
                true,
                true,
                cancellationToken: Ct
            );
            Assert.Equal(expected, q.QueueName);
        }
        Assert.False(conn.IsClosed, conn.Completion.Exception?.InnerException?.Message);
    }

    [Fact]
    public async Task Heartbeat_detects_a_frozen_peer_while_a_publisher_waits_on_backpressure()
    {
        await using var proxy = new TcpProxy();
        ConnectionOptions options = ConnectionOptions.Parse(proxy.Uri("?heartbeat=1")) with
        {
            MaxPendingWriteBytes = 256 * 1024,
        };
        AmqpConnection conn = await ConnectAsync(options);
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        byte[] body = new byte[1024 * 1024];
        proxy.Freeze();
        var sw = Stopwatch.StartNew();

        Task publishing = Task.Run(
            async () =>
            {
                while (true)
                    await ch.BasicPublishAsync(
                        body,
                        "",
                        Broker.Name("nowhere"),
                        cancellationToken: Ct
                    );
            },
            Ct
        );

        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(conn.Completion));
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(6), $"Took {sw.Elapsed}");
        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(publishing));
    }

    [Fact]
    public async Task Cancelling_the_confirm_wait_throws_and_keeps_the_channel()
    {
        await using var proxy = new TcpProxy();
        AmqpConnection conn = await ConnectAsync(ConnectionOptions.Parse(proxy.Uri()));
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        string queue = await TempQueueAsync(ch);
        await ch.ConfirmSelectAsync(Ct);
        proxy.Freeze();
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(300);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ch.BasicPublishConfirmAsync("x"u8.ToArray(), "", queue, cancellationToken: cts.Token)
                .AsTask()
        );

        proxy.Unfreeze();
        Assert.True(await ch.WaitForConfirmsAsync(Ct));
        await ch.BasicPublishConfirmAsync("y"u8.ToArray(), "", queue, cancellationToken: Ct);
        Assert.Equal(
            2u,
            (await ch.QueueDeclareAsync(queue, passive: true, cancellationToken: Ct)).MessageCount
        );
    }

    [Fact]
    public async Task An_ack_cancelled_on_backpressure_can_be_sent_again()
    {
        await using var proxy = new TcpProxy();
        ConnectionOptions options = ConnectionOptions.Parse(proxy.Uri()) with
        {
            MaxPendingWriteBytes = 256 * 1024,
        };
        AmqpConnection conn = await ConnectAsync(options);
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        AmqpChannel other = await conn.OpenChannelAsync(Ct);
        string queue = await TempQueueAsync(other);
        await PublishConfirmedAsync(other, "", queue);
        Message message = (await ch.BasicGetAsync(queue, cancellationToken: Ct))!;
        proxy.Freeze();
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        Task publisher = await PublishUntilBlockedAsync(ch, Broker.Name("nowhere"), stop.Token);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            message.AckAsync(new CancellationToken(true)).AsTask()
        );

        Assert.False(message.IsSettled);
        await stop.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Within(publisher));
        proxy.Unfreeze();
        await Within(message.AckAsync(Ct));
        Assert.True(message.IsSettled);
        await Within(ch.CloseAsync(cancellationToken: Ct));
        // Without the ack, closing the channel would have put the message back
        Assert.Null(await other.BasicGetAsync(queue, noAck: true, Ct));
    }

    [Fact]
    public async Task An_ack_cancelled_after_it_was_buffered_stays_settled()
    {
        // Every frame is over this limit, so every write waits for the socket
        AmqpConnection conn = await ConnectAsync(Options with { MaxPendingWriteBytes = 16 });
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        AmqpChannel other = await conn.OpenChannelAsync(Ct);
        string queue = await TempQueueAsync(other);
        await PublishConfirmedAsync(other, "", queue);
        Message message = (await ch.BasicGetAsync(queue, cancellationToken: Ct))!;

        Exception? e = await Record.ExceptionAsync(() =>
            message.AckAsync(new CancellationToken(true)).AsTask()
        );

        if (e is not null)
            Assert.IsType<TaskCanceledException>(e);
        Assert.True(message.IsSettled);
        await Within(message.AckAsync(Ct));
        // A second ack for the same tag would make the broker close the channel with 406
        Assert.Equal(0u, await MessageCountAsync(ch, queue));
        await Within(ch.CloseAsync(cancellationToken: Ct));
        Assert.Null(await other.BasicGetAsync(queue, noAck: true, Ct));
    }

    [Fact]
    public async Task Settle_calls_that_wait_on_backpressure_together_send_1_frame()
    {
        await using var proxy = new TcpProxy();
        ConnectionOptions options = ConnectionOptions.Parse(proxy.Uri()) with
        {
            MaxPendingWriteBytes = 256 * 1024,
        };
        AmqpConnection conn = await ConnectAsync(options);
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        AmqpChannel other = await conn.OpenChannelAsync(Ct);
        string queue = await TempQueueAsync(other);
        await PublishConfirmedAsync(other, "", queue);
        Message message = (await ch.BasicGetAsync(queue, cancellationToken: Ct))!;
        proxy.Freeze();
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        Task publisher = await PublishUntilBlockedAsync(ch, Broker.Name("nowhere"), stop.Token);

        Task ack = message.AckAsync(Ct).AsTask();
        Task nack = message.NackAsync(cancellationToken: Ct).AsTask();
        Task reject = message.RejectAsync(cancellationToken: Ct).AsTask();

        Assert.False(message.IsSettled);
        await stop.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Within(publisher));
        proxy.Unfreeze();
        await Within(Task.WhenAll(ack, nack, reject));
        Assert.True(message.IsSettled);
        // A second frame for the same tag would make the broker close the channel with 406
        Assert.Equal(0u, await MessageCountAsync(ch, queue));
    }
}
