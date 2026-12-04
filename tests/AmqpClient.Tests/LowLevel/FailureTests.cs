using System.Buffers;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using CloudAMQP.Amqp.Protocol;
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
        await Within(conn.CloseAsync());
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
        Assert.Equal(1, conn.Heartbeat);
        var sw = Stopwatch.StartNew();

        proxy.Freeze();

        var e = await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(conn.Completion));
        Assert.InRange(sw.Elapsed, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5));
        Assert.Contains("heartbeat", e.Message, StringComparison.OrdinalIgnoreCase);
        Assert.True(ch.IsClosed);
    }

    [Fact]
    public async Task Idle_connection_with_heartbeat_1_stays_open()
    {
        AmqpConnection conn = await ConnectAsync(Options with { Heartbeat = 1 });
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);

        await Task.Delay(3500, Ct);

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
            await Within(next.CloseAsync());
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
    public async Task Socket_dropped_in_the_handshake_fails_with_ConnectionClosedException()
    {
        await using var proxy = new TcpProxy { Down = true };

        await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            AmqpConnection.ConnectAsync(ConnectionOptions.Parse(proxy.Uri()), Ct)
        );

        Assert.Equal(1, proxy.Accepted);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Peer_closing_after_the_protocol_header_fails_with_ConnectionClosedException(
        bool reset
    )
    {
        (int port, Task peer) = DroppingPeer(reset, stream =>
            stream.ReadExactlyAsync(new byte[8], Ct).AsTask()
        );

        var e = await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            AmqpConnection.ConnectAsync($"amqp://127.0.0.1:{port}/", Ct)
        );

        Assert.Contains($"expected {Method.Name(Method.ConnectionStart)}", e.Message);
        Assert.Equal(reset, e.InnerException?.InnerException is SocketException);
        Assert.Contains(e.InnerException!.Message.TrimEnd('.'), e.Message);
        await peer;
    }

    [Fact]
    public async Task Reset_while_the_client_writes_start_ok_fails_with_ConnectionClosedException()
    {
        var start = new ArrayBufferWriter<byte>();
        var w = new WireWriter(FrameWriter.BeginMethod(start, 0, Method.ConnectionStart, 24));
        w.WriteUInt8(0);
        w.WriteUInt8(9);
        w.WriteTable(new Dictionary<string, object?>());
        w.WriteLongString("PLAIN");
        w.WriteLongString("en_US");
        FrameWriter.Finish(start, 24);
        (int port, Task peer) = DroppingPeer(reset: true, async stream =>
        {
            await stream.ReadExactlyAsync(new byte[8], Ct);
            await stream.WriteAsync(start.WrittenMemory, Ct);
            await stream.ReadExactlyAsync(new byte[1], Ct);
        });
        // A start-ok larger than the socket buffers: the client is still writing when the RST comes
        ConnectionOptions options = ConnectionOptions.Parse($"amqp://127.0.0.1:{port}/") with
        {
            Password = new string('x', 16 * 1024 * 1024),
        };

        var e = await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            AmqpConnection.ConnectAsync(options, Ct)
        );

        Assert.Contains($"expected {Method.Name(Method.ConnectionTune)}", e.Message);
        Assert.IsType<SocketException>(e.InnerException?.InnerException);
        await peer;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Peer_closing_in_the_TLS_handshake_fails_with_ConnectionClosedException(
        bool reset
    )
    {
        (int port, Task peer) = DroppingPeer(reset, async stream =>
        {
            byte[] recordHeader = new byte[5];
            await stream.ReadExactlyAsync(recordHeader, Ct);
            await stream.ReadExactlyAsync(new byte[recordHeader[3] << 8 | recordHeader[4]], Ct);
        });

        var e = await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            AmqpConnection.ConnectAsync($"amqps://127.0.0.1:{port}/", Ct)
        );

        Assert.Contains("TLS handshake", e.Message);
        Assert.Equal(reset, e.InnerException?.InnerException is SocketException);
        await peer;
    }

    /// <summary>
    /// A peer that accepts 1 connection, runs <paramref name="serve"/> and closes the socket: with
    /// an RST and no FIN if <paramref name="reset"/> is true, else with a FIN.
    /// </summary>
    private (int Port, Task Served) DroppingPeer(bool reset, Func<NetworkStream, Task> serve)
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        Task served = Task.Run(
            async () =>
            {
                using (listener)
                using (TcpClient client = await listener.AcceptTcpClientAsync(Ct))
                {
                    await serve(client.GetStream());
                    if (reset)
                        client.Client.Close(0);
                }
            },
            Ct
        );
        return (((IPEndPoint)listener.LocalEndpoint).Port, served);
    }

    [Fact]
    public async Task CloseAsync_returns_when_the_broker_never_answers()
    {
        await using var proxy = new TcpProxy();
        AmqpConnection conn = await ConnectAsync(ConnectionOptions.Parse(proxy.Uri()));
        await conn.OpenChannelAsync(Ct);
        proxy.Freeze();

        await Within(conn.CloseAsync());

        Assert.True(conn.IsClosed);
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
}
