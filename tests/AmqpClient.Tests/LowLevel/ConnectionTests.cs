using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using CloudAMQP.Amqp.Protocol;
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

    [Fact]
    public async Task Unblocked_does_not_overtake_a_Blocked_handler_that_is_still_running()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        using var unblocked = new ManualResetEventSlim();
        TaskCompletionSource<bool> overtaken = Signal<bool>();
        string state = "";
        conn.Blocked += _ =>
        {
            bool ranMeanwhile = unblocked.Wait(TimeSpan.FromMilliseconds(200), Ct);
            state = "blocked";
            overtaken.TrySetResult(ranMeanwhile);
        };
        conn.Unblocked += () =>
        {
            state = "unblocked";
            unblocked.Set();
        };

        await broker.WriteAsync([.. BlockedFrame, .. UnblockedFrame], Ct);

        Assert.False(
            await Within(overtaken.Task),
            "Unblocked ran while the Blocked handler was running"
        );
        Assert.True(unblocked.Wait(Timeout, Ct));
        Assert.Equal("unblocked", state);
    }

    [Fact]
    public async Task A_handler_that_throws_does_not_stop_later_events()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        var unblocked = Signal<bool>();
        conn.Blocked += _ => throw new InvalidOperationException("A bug in the handler");
        conn.Unblocked += () => unblocked.TrySetResult(true);

        await broker.WriteAsync([.. BlockedFrame, .. UnblockedFrame], Ct);

        Assert.True(await Within(unblocked.Task));
        Assert.False(conn.IsClosed);
    }

    [Fact]
    public async Task The_event_loop_ends_with_the_connection_after_the_queued_events()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        using var release = new ManualResetEventSlim();
        var blocked = Signal<bool>();
        var closed = Signal<bool>();
        conn.Blocked += _ =>
        {
            blocked.TrySetResult(true);
            release.Wait(Ct);
        };
        ch.Closed += (_, _) => closed.TrySetResult(release.IsSet);
        byte[] close = MethodFrame(
            0,
            Method.ConnectionClose,
            [.. U16(320), 0, .. U16(0), .. U16(0)]
        );

        await broker.WriteAsync([.. BlockedFrame, .. close], Ct);

        await Within(blocked.Task);
        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(conn.Completion));
        Assert.False(conn.EventLoop.IsCompleted);
        release.Set();
        Assert.True(await Within(closed.Task), "Closed ran before the Blocked handler was done");
        await Within(conn.EventLoop);
    }

    [Fact]
    public async Task An_event_after_the_close_runs_after_the_events_queued_before_it()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        using var release = new ManualResetEventSlim();
        var blocked = Signal<bool>();
        var late = Signal<bool>();
        conn.Blocked += _ =>
        {
            blocked.TrySetResult(true);
            release.Wait(Ct);
        };
        byte[] close = MethodFrame(
            0,
            Method.ConnectionClose,
            [.. U16(320), 0, .. U16(0), .. U16(0)]
        );
        await broker.WriteAsync([.. BlockedFrame, .. close], Ct);
        await Within(blocked.Task);
        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(conn.Completion));

        conn.QueueEvent(() => late.TrySetResult(release.IsSet));

        await Task.WhenAny(late.Task, Task.Delay(100, Ct));
        Assert.False(late.Task.IsCompleted, "The event ran while the Blocked handler was running");
        release.Set();
        Assert.True(await Within(late.Task));
    }

    private static readonly byte[] BlockedFrame = MethodFrame(
        0,
        Method.ConnectionBlocked,
        [3, (byte)'l', (byte)'o', (byte)'w']
    );

    private static readonly byte[] UnblockedFrame = MethodFrame(0, Method.ConnectionUnblocked, []);

    private static byte[] U16(int value) => [(byte)(value >> 8), (byte)value];

    private static byte[] U32(uint value) =>
        [(byte)(value >> 24), (byte)(value >> 16), (byte)(value >> 8), (byte)value];

    private static byte[] MethodFrame(ushort channel, uint method, byte[] args) =>
        [1, .. U16(channel), .. U32((uint)args.Length + 4), .. U32(method), .. args, 0xCE];

    /// <summary>
    /// A hand-written broker for 1 connection. It does the handshake and opens channels; after
    /// that it sends only what the test tells it to.
    /// </summary>
    private sealed class FakeBroker : IAsyncDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private TcpClient? _peer;
        private AmqpConnection? _connection;

        public FakeBroker() => _listener.Start();

        public async Task<AmqpConnection> ConnectAsync(CancellationToken ct)
        {
            Task handshake = HandshakeAsync(ct);
            _connection = await AmqpConnection.ConnectAsync(
                $"amqp://127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}/",
                ct
            );
            await handshake;
            return _connection;
        }

        private async Task HandshakeAsync(CancellationToken ct)
        {
            _peer = await _listener.AcceptTcpClientAsync(ct);
            await _peer.GetStream().ReadExactlyAsync(new byte[8], ct);
            byte[] plain = [.. U32(5), .. "PLAIN"u8];
            byte[] locale = [.. U32(5), .. "en_US"u8];
            await WriteAsync(
                MethodFrame(0, Method.ConnectionStart, [0, 9, .. U32(0), .. plain, .. locale]),
                ct
            );
            await ReadAsync(ct); // start-ok
            await WriteAsync(
                MethodFrame(0, Method.ConnectionTune, [.. U16(2047), .. U32(131_072), .. U16(0)]),
                ct
            );
            await ReadAsync(ct); // tune-ok
            await ReadAsync(ct); // open
            await WriteAsync(MethodFrame(0, Method.ConnectionOpenOk, [0]), ct);
        }

        public async Task<AmqpChannel> OpenChannelAsync(CancellationToken ct)
        {
            Task<AmqpChannel> open = _connection!.OpenChannelAsync(ct);
            ushort channel = await ReadAsync(ct);
            await WriteAsync(MethodFrame(channel, Method.ChannelOpenOk, U32(0)), ct);
            return await open;
        }

        /// <summary>Reads 1 frame from the client. Returns its channel.</summary>
        private async Task<ushort> ReadAsync(CancellationToken ct)
        {
            NetworkStream stream = _peer!.GetStream();
            byte[] header = new byte[7];
            await stream.ReadExactlyAsync(header, ct);
            int size = BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(3));
            await stream.ReadExactlyAsync(new byte[size + 1], ct);
            return BinaryPrimitives.ReadUInt16BigEndian(header.AsSpan(1));
        }

        public async Task WriteAsync(byte[] bytes, CancellationToken ct) =>
            await _peer!.GetStream().WriteAsync(bytes, ct);

        public async ValueTask DisposeAsync()
        {
            _peer?.Dispose();
            _listener.Dispose();
            if (_connection is not null)
                await _connection.DisposeAsync().AsTask().WaitAsync(Timeout);
        }
    }
}
