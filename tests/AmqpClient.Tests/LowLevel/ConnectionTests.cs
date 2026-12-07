using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using CloudAMQP.Amqp.Protocol;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.LowLevel;

public class ConnectionTests : LowLevelTest
{
    [Fact]
    public async Task Connect_exposes_server_properties_and_negotiated_limits()
    {
        AmqpConnection conn = await ConnectAsync();

        Assert.Contains(conn.ServerProperties["product"], new object[] { "LavinMQ", "RabbitMQ" });
        Assert.IsType<string>(conn.ServerProperties["version"]);
        var capabilities = Assert.IsType<Dictionary<string, object?>>(
            conn.ServerProperties["capabilities"]
        );
        Assert.Equal(true, capabilities["publisher_confirms"]);
        Assert.Equal(131_072, conn.FrameMax);
        Assert.InRange(conn.ChannelMax, 1, 2048);
        Assert.False(conn.IsClosed);
        Assert.False(conn.Completion.IsCompleted);
    }

    [Fact]
    public async Task Bad_credentials_fail_with_access_refused()
    {
        ConnectionOptions options = Options with { Password = "wrong-password" };

        var e = await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            AmqpConnection.ConnectAsync(options, Ct)
        );

        Assert.Equal(403, e.ReplyCode);
    }

    [Fact]
    public async Task Unknown_vhost_fails_with_a_close_code()
    {
        ConnectionOptions options = Options with { VirtualHost = Broker.Name("vhost") };

        var e = await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            AmqpConnection.ConnectAsync(options, Ct)
        );

        Assert.NotEqual(0, e.ReplyCode);
    }

    [Fact]
    public async Task Connect_to_a_closed_port_fails_fast()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        var sw = Stopwatch.StartNew();

        await Assert.ThrowsAsync<SocketException>(() =>
            AmqpConnection.ConnectAsync(Options with { Host = "127.0.0.1", Port = port }, Ct)
        );

        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(3), $"Took {sw.Elapsed}");
    }

    [Fact]
    public async Task Connect_times_out_when_the_server_never_answers()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start(); // Accepts TCP in the backlog but never speaks AMQP
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        ConnectionOptions options = Options with
        {
            Host = "127.0.0.1",
            Port = port,
            ConnectTimeout = TimeSpan.FromMilliseconds(500),
        };
        var sw = Stopwatch.StartNew();

        await Assert.ThrowsAsync<TimeoutException>(() => AmqpConnection.ConnectAsync(options, Ct));

        Assert.InRange(sw.Elapsed, TimeSpan.FromMilliseconds(400), TimeSpan.FromSeconds(3));
    }

    [Fact]
    public async Task Connect_honors_the_callers_cancellation_token()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(300);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            AmqpConnection.ConnectAsync(Options with { Host = "127.0.0.1", Port = port }, cts.Token)
        );
    }

    [Fact]
    public async Task Connection_name_is_visible_in_the_management_api()
    {
        string name = Broker.Name("conn-name");

        await ConnectAsync(Options with { ConnectionName = name });

        var conn = await Management.WaitForConnectionAsync(name, Ct);
        Assert.Equal(
            "CloudAMQP.AmqpClient",
            conn.GetProperty("client_properties").GetProperty("product").GetString()
        );
    }

    [Fact]
    public async Task Heartbeat_zero_turns_heartbeats_off()
    {
        AmqpConnection conn = await ConnectAsync(Options with { Heartbeat = 0 });

        Assert.Equal(0, conn.Heartbeat);
    }

    [Fact]
    public async Task Heartbeat_null_takes_the_broker_value()
    {
        AmqpConnection conn = await ConnectAsync(Options with { Heartbeat = null });

        Assert.True(conn.Heartbeat > 0, $"Heartbeat {conn.Heartbeat}");
    }

    [Fact]
    public async Task Heartbeat_negotiates_the_lower_value_and_the_broker_uses_it()
    {
        string name = Broker.Name("heartbeat");
        AmqpConnection brokerDefault = await ConnectAsync(Options with { Heartbeat = null });

        AmqpConnection low = await ConnectAsync(
            Options with
            {
                Heartbeat = 7,
                ConnectionName = name,
            }
        );
        AmqpConnection high = await ConnectAsync(Options with { Heartbeat = ushort.MaxValue });

        Assert.Equal(7, low.Heartbeat);
        Assert.Equal(brokerDefault.Heartbeat, high.Heartbeat);
        var info = await Management.WaitForConnectionAsync(name, Ct);
        Assert.Equal(7, info.GetProperty("timeout").GetInt32());
    }

    [Fact]
    public async Task Broker_forced_close_faults_completion_with_its_reply_code()
    {
        string name = Broker.Name("forced");
        AmqpConnection conn = await ConnectAsync(Options with { ConnectionName = name });
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        var info = await Management.WaitForConnectionAsync(name, Ct);

        await Management.CloseConnectionAsync(info.GetProperty("name").GetString()!, Ct);

        var e = await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(conn.Completion));
        Assert.Equal(320, e.ReplyCode);
        Assert.True(conn.IsClosed);
        var chError = await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            ch.QueueDeclareAsync("", false, true, true, cancellationToken: Ct)
        );
        Assert.Equal(320, chError.ReplyCode);
    }

    [Fact]
    public async Task Close_ok_is_sent_when_the_broker_closes_the_connection()
    {
        const int Connections = 100;
        byte[] closeOk = FakeBroker.MethodFrame(0, Method.ConnectionCloseOk, []);
        int sent = 0;
        for (int i = 0; i < Connections; i++)
        {
            await using var broker = new FakeBroker();
            AmqpConnection conn = await broker.ConnectAsync(Ct);

            await broker.SendCloseAsync(Ct);

            await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(conn.Completion));
            if ((await broker.ReadToEndAsync(Ct)).AsSpan().IndexOf(closeOk) >= 0)
                sent++;
        }

        Assert.Equal(Connections, sent);
    }

    [Fact]
    public async Task Close_ok_is_sent_when_the_broker_closes_while_the_write_buffer_is_full()
    {
        byte[] closeOk = FakeBroker.MethodFrame(0, Method.ConnectionCloseOk, []);
        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        byte[] body = new byte[1024 * 1024];
        int published = 0;
        Task publisher = Task.Run(
            async () =>
            {
                while (true)
                {
                    await ch.BasicPublishAsync(body, "", "q", cancellationToken: Ct);
                    Interlocked.Increment(ref published);
                }
            },
            Ct
        );
        int seen;
        do
        {
            seen = Volatile.Read(ref published);
            await Task.Delay(200, Ct);
        } while (Volatile.Read(ref published) != seen);

        await broker.SendCloseAsync(Ct);

        List<byte[]> frames = Frames(await broker.ReadToEndAsync(Ct));
        Assert.Contains(frames, f => f.AsSpan().SequenceEqual(closeOk));
        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(publisher));
    }

    [Fact]
    public async Task Close_ok_is_the_last_frame_when_the_broker_closes_during_publishing()
    {
        byte[] closeOk = FakeBroker.MethodFrame(0, Method.ConnectionCloseOk, []);
        for (int i = 0; i < 20; i++)
        {
            await using var broker = new FakeBroker();
            await broker.ConnectAsync(Ct);
            AmqpChannel ch = await broker.OpenChannelAsync(Ct);
            Task<byte[]> received = broker.ReadToEndAsync(Ct);
            var publishing = Signal<bool>();
            Task publisher = Task.Run(
                async () =>
                {
                    while (true)
                    {
                        await ch.BasicPublishAsync("m"u8.ToArray(), "", "q", cancellationToken: Ct);
                        publishing.TrySetResult(true);
                    }
                },
                Ct
            );
            await Within(publishing.Task);

            await broker.SendCloseAsync(Ct);

            List<byte[]> frames = Frames(await Within(received));
            await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(publisher));
            Assert.Equal(
                frames.Count - 1,
                frames.FindIndex(f => f.AsSpan().SequenceEqual(closeOk))
            );
        }
    }

    [Fact]
    public async Task CloseAsync_returns_after_the_socket_closes_when_the_broker_closes_too()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        Task close = conn.CloseAsync();
        await broker.ReadAsync(Ct); // connection.close

        await broker.SendCloseAsync(Ct);

        await Within(close);
        Assert.True(conn.Completion.IsCompleted);
    }

    [Fact]
    public async Task CloseAsync_is_graceful_and_idempotent()
    {
        AmqpConnection conn = await ConnectAsync();
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);

        await Within(conn.CloseAsync());
        await Within(conn.CloseAsync());
        await Within(Task.WhenAll(conn.CloseAsync(), conn.CloseAsync()));

        Assert.True(conn.IsClosed);
        Assert.True(conn.Completion.IsCompletedSuccessfully);
        Assert.True(ch.IsClosed);
        await Assert.ThrowsAsync<ConnectionClosedException>(() => conn.OpenChannelAsync(Ct));
        await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            ch.BasicPublishAsync("x"u8.ToArray(), "", "q", cancellationToken: Ct).AsTask()
        );
    }

    [Fact]
    public async Task Concurrent_CloseAsync_calls_all_complete()
    {
        AmqpConnection conn = await ConnectAsync();

        await Within(Task.WhenAll(Enumerable.Range(0, 8).Select(_ => conn.CloseAsync())));

        Assert.True(conn.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task DisposeAsync_can_run_twice()
    {
        AmqpConnection conn = await AmqpConnection.ConnectAsync(Broker.Uri, Ct);

        await Within(conn.DisposeAsync());
        await Within(conn.DisposeAsync());

        Assert.True(conn.IsClosed);
    }

    [Fact]
    public async Task UpdateSecretAsync_succeeds_or_fails_fast_with_the_brokers_reason()
    {
        AmqpConnection conn = await ConnectAsync();

        Exception? error = await Record.ExceptionAsync(() =>
            conn.UpdateSecretAsync("guest", "refresh", Ct).WaitAsync(Timeout, Ct)
        );

        if (error is null)
        {
            await TempQueueAsync(await conn.OpenChannelAsync(Ct));
            return;
        }
        // LavinMQ 2.11 refuses update-secret for PLAIN logins and closes the connection.
        var closed = Assert.IsType<ConnectionClosedException>(error);
        Assert.Equal(403, closed.ReplyCode);
        Assert.True(conn.IsClosed);
    }

    [Fact]
    public async Task Concurrent_UpdateSecretAsync_calls_all_finish()
    {
        AmqpConnection conn = await ConnectAsync();

        Task[] calls = Enumerable
            .Range(0, 4)
            .Select(_ => conn.UpdateSecretAsync("guest", "refresh", Ct))
            .ToArray();

        // A call fails only when the broker refused an update and closed the connection
        foreach (Task call in calls)
        {
            Exception? error = await Record.ExceptionAsync(() => call.WaitAsync(Timeout, Ct));
            Assert.True(error is null or ConnectionClosedException, error?.ToString());
        }
    }

    [Fact]
    public async Task UpdateSecretAsync_larger_than_frame_max_throws_and_keeps_the_connection()
    {
        AmqpConnection conn = await ConnectAsync();

        await Assert.ThrowsAsync<ArgumentException>(() =>
            conn.UpdateSecretAsync(new string('x', 200_000), "refresh", Ct)
        );

        Assert.False(conn.IsClosed);
        await TempQueueAsync(await conn.OpenChannelAsync(Ct));
    }

    /// <summary>Splits what the client sent into frames; a cut last frame is kept as it is.</summary>
    private static List<byte[]> Frames(byte[] bytes)
    {
        var frames = new List<byte[]>();
        for (int i = 0; i < bytes.Length; )
        {
            int end = i + 8 + BinaryPrimitives.ReadInt32BigEndian(bytes.AsSpan(i + 3));
            frames.Add(bytes[i..Math.Min(end, bytes.Length)]);
            i = end;
        }
        return frames;
    }
}
