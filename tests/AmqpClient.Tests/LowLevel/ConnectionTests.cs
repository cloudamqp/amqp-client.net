using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using CloudAMQP.Amqp.Protocol;
using CloudAMQP.Amqp.Tests.HighLevel;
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
    public async Task Connect_to_an_IPv6_literal_reaches_the_host()
    {
        using var listener = new TcpListener(IPAddress.IPv6Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;

        Task<AmqpConnection> connect = AmqpConnection.ConnectAsync($"amqp://[::1]:{port}/", Ct);

        using (TcpClient peer = await listener.AcceptTcpClientAsync(Ct))
        {
            byte[] header = new byte[8];
            await peer.GetStream().ReadExactlyAsync(header, Ct);
            Assert.Equal([.. "AMQP"u8, 0, 0, 9, 1], header);
        }
        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(connect));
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
        AmqpConnection conn = await ConnectAsync(Options with { Heartbeat = TimeSpan.Zero });

        Assert.Equal(TimeSpan.Zero, conn.Heartbeat);
    }

    [Fact]
    public async Task Heartbeat_null_takes_the_broker_value()
    {
        AmqpConnection conn = await ConnectAsync(Options with { Heartbeat = null });

        Assert.True(conn.Heartbeat > TimeSpan.Zero, $"Heartbeat {conn.Heartbeat}");
    }

    [Fact]
    public async Task Heartbeat_negotiates_the_lower_value_and_the_broker_uses_it()
    {
        string name = Broker.Name("heartbeat");
        AmqpConnection brokerDefault = await ConnectAsync(Options with { Heartbeat = null });

        AmqpConnection low = await ConnectAsync(
            Options with
            {
                Heartbeat = TimeSpan.FromSeconds(7),
                ConnectionName = name,
            }
        );
        AmqpConnection high = await ConnectAsync(
            Options with
            {
                Heartbeat = TimeSpan.FromSeconds(ushort.MaxValue),
            }
        );

        Assert.Equal(TimeSpan.FromSeconds(7), low.Heartbeat);
        Assert.Equal(brokerDefault.Heartbeat, high.Heartbeat);
        var info = await Management.WaitForConnectionAsync(name, Ct);
        Assert.Equal(7, info.GetProperty("timeout").GetInt32());
    }

    [Theory]
    [InlineData(8u)]
    [InlineData(4095u)]
    public async Task A_frame_max_from_the_broker_below_4096_fails_the_connect(uint frameMax)
    {
        await using var broker = new FakeBroker();

        var e = await Assert.ThrowsAsync<AmqpProtocolException>(() =>
            broker.ConnectAsync(Ct, frameMax: frameMax)
        );

        Assert.Contains($"frame_max {frameMax} ", e.Message);
    }

    [Fact]
    public async Task A_frame_max_from_the_broker_of_4096_splits_a_publish_into_frames_of_4096()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct, frameMax: 4096);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);

        await ch.BasicPublishAsync(new byte[10_000], "", "q", cancellationToken: Ct);

        Assert.Equal(4096, conn.FrameMax);
        Assert.Equal(Method.BasicPublish, (await broker.ReadAsync(Ct)).Method);
        Assert.Equal(FrameType.Header, (await broker.ReadAsync(Ct)).Type);
        int[] bodies = new int[3];
        for (int i = 0; i < bodies.Length; i++)
            bodies[i] = (await broker.ReadAsync(Ct)).Payload.Length;
        Assert.Equal([4088, 4088, 1824], bodies);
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
        Task publisher = await PublishUntilBlockedAsync(ch, "q", Ct);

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
        Task close = conn.CloseAsync(cancellationToken: Ct);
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

        await Within(conn.CloseAsync(cancellationToken: Ct));
        await Within(conn.CloseAsync(cancellationToken: Ct));
        await Within(
            Task.WhenAll(
                conn.CloseAsync(cancellationToken: Ct),
                conn.CloseAsync(cancellationToken: Ct)
            )
        );

        Assert.True(conn.IsClosed);
        Assert.True(conn.Completion.IsCompletedSuccessfully);
        Assert.True(ch.IsClosed);
        await Assert.ThrowsAsync<ConnectionClosedException>(() => conn.OpenChannelAsync(Ct));
        await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            ch.BasicPublishAsync("x"u8.ToArray(), "", "q", cancellationToken: Ct).AsTask()
        );
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CloseAsync_with_a_cancelled_token_closes_without_the_close_ok(bool before)
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        conn.CloseTimeout = TimeSpan.FromMinutes(1);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        if (before)
            await cts.CancelAsync();

        Task close = conn.CloseAsync(cancellationToken: cts.Token);
        if (!before)
        {
            Assert.Equal(Method.ConnectionClose, (await broker.ReadAsync(Ct)).Method);
            Assert.False(close.IsCompleted);
            await cts.CancelAsync();
        }
        await Within(close);

        Assert.True(conn.IsClosed);
        await Within(conn.Completion);
        await Assert.ThrowsAsync<ConnectionClosedException>(() => conn.OpenChannelAsync(Ct));
    }

    [Fact]
    public async Task Concurrent_CloseAsync_calls_all_complete()
    {
        AmqpConnection conn = await ConnectAsync();

        await Within(
            Task.WhenAll(Enumerable.Range(0, 8).Select(_ => conn.CloseAsync(cancellationToken: Ct)))
        );

        Assert.True(conn.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task Nothing_is_sent_after_connection_close()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        Task close = conn.CloseAsync(cancellationToken: Ct);
        Assert.Equal(Method.ConnectionClose, (await broker.ReadAsync(Ct)).Method);
        Task<byte[]> rest = broker.ReadToEndAsync(Ct);

        Task open = conn.OpenChannelAsync(Ct);
        Task qos = ch.BasicQosAsync(1, cancellationToken: Ct);
        Task second = conn.CloseAsync(cancellationToken: Ct);
        Task closeChannel = ch.CloseAsync(cancellationToken: Ct);
        await Task.Delay(300, Ct); // Time for anything sent to arrive
        Assert.False(second.IsCompleted);
        Assert.False(closeChannel.IsCompleted);
        await broker.SendAsync(0, Method.ConnectionCloseOk, [], Ct);

        await Within(Task.WhenAll(close, second, closeChannel));
        Assert.Empty(
            Frames(await Within(rest))
                .Select(f => Method.Name(BinaryPrimitives.ReadUInt32BigEndian(f.AsSpan(7))))
        );
        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(open));
        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(qos));
        Assert.True(conn.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task Only_close_ok_is_sent_after_connection_close_when_the_broker_closes_too()
    {
        byte[] closeOk = FakeBroker.MethodFrame(0, Method.ConnectionCloseOk, []);
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        Task close = conn.CloseAsync(cancellationToken: Ct);
        Assert.Equal(Method.ConnectionClose, (await broker.ReadAsync(Ct)).Method);
        Task<byte[]> rest = broker.ReadToEndAsync(Ct);
        await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            ch.BasicPublishAsync("m"u8.ToArray(), "", "q", cancellationToken: Ct).AsTask()
        );

        await broker.SendCloseAsync(Ct);

        await Within(close);
        Assert.Equal([closeOk], Frames(await Within(rest)));
    }

    [Theory]
    [InlineData(Method.ConnectionOpenOk, new byte[] { 0 }, 505, "UNEXPECTED_FRAME - Unexpected")]
    [InlineData(Method.ConnectionBlocked, new byte[] { 50 }, 502, "SYNTAX_ERROR - ")]
    public async Task A_protocol_error_sends_connection_close_and_closes_the_socket_on_close_ok(
        uint method,
        byte[] args,
        ushort code,
        string text
    )
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        conn.CloseTimeout = TimeSpan.FromMinutes(1);

        await broker.SendAsync(0, method, args, Ct);

        FakeBroker.Frame close = await broker.ReadAsync(Ct);
        Assert.Equal(Method.ConnectionClose, close.Method);
        Assert.Equal(code, BinaryPrimitives.ReadUInt16BigEndian(close.Payload.AsSpan(4)));
        Assert.StartsWith(text, Encoding.UTF8.GetString(close.Payload, 7, close.Payload[6]));
        var open = await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            conn.OpenChannelAsync(Ct)
        );
        Assert.IsType<AmqpProtocolException>(open.InnerException);
        Assert.False(conn.Completion.IsCompleted);
        await broker.SendAsync(0, Method.ConnectionCloseOk, [], Ct);
        Assert.Empty(await Within(broker.ReadToEndAsync(Ct)));
        var e = await Assert.ThrowsAsync<AmqpProtocolException>(() => Within(conn.Completion));
        Assert.StartsWith("Read loop failed: ", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_protocol_error_closes_the_socket_when_no_close_ok_comes_in_time()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        conn.CloseTimeout = TimeSpan.FromMilliseconds(500);

        await broker.SendAsync(0, Method.ConnectionOpenOk, [0], Ct);

        Assert.Equal(Method.ConnectionClose, (await broker.ReadAsync(Ct)).Method);
        Assert.Empty(await Within(broker.ReadToEndAsync(Ct)));
        await Assert.ThrowsAsync<AmqpProtocolException>(() => Within(conn.Completion));
    }

    [Fact]
    public async Task A_framing_error_sends_connection_close_and_waits_for_the_broker_to_close()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        conn.CloseTimeout = TimeSpan.FromMinutes(1);
        byte[] badEnd = FakeBroker.MethodFrame(0, Method.ConnectionUnblocked, []);
        badEnd[^1] = 0;

        await broker.SendFramesAsync(badEnd, Ct);

        FakeBroker.Frame close = await broker.ReadAsync(Ct);
        Assert.Equal(Method.ConnectionClose, close.Method);
        Assert.Equal(501, BinaryPrimitives.ReadUInt16BigEndian(close.Payload.AsSpan(4)));
        broker.Drop();
        var e = await Assert.ThrowsAsync<AmqpProtocolException>(() => Within(conn.Completion));
        Assert.Contains("Missing frame end byte", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task CloseAsync_with_a_too_long_reason_keeps_the_connection_usable()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);

        await Assert.ThrowsAsync<ArgumentException>(() =>
            conn.CloseAsync(new string('x', 256), cancellationToken: Ct)
        );

        Task close = conn.CloseAsync(cancellationToken: Ct);
        Assert.Equal(Method.ConnectionClose, (await broker.ReadAsync(Ct)).Method);
        await broker.SendAsync(0, Method.ConnectionCloseOk, [], Ct);
        await Within(close);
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
    public async Task The_reply_to_a_cancelled_UpdateSecretAsync_does_not_complete_the_next_call()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        Task first = conn.UpdateSecretAsync("one", "test", cts.Token);
        Assert.Equal(Method.ConnectionUpdateSecret, (await broker.ReadAsync(Ct)).Method);
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first);

        Task second = conn.UpdateSecretAsync("two", "test", Ct);
        Assert.Equal(Method.ConnectionUpdateSecret, (await broker.ReadAsync(Ct)).Method);
        // The broker's reply to the first call. It has not answered the second one.
        await broker.SendAsync(0, Method.ConnectionUpdateSecretOk, [], Ct);
        await Task.WhenAny(second, Task.Delay(300, Ct));
        Assert.False(second.IsCompleted, "The second call returned on the reply to the first one");

        await broker.SendAsync(0, Method.ConnectionUpdateSecretOk, [], Ct);
        await Within(second);
        Task third = conn.UpdateSecretAsync("three", "test", Ct);
        Assert.Equal(Method.ConnectionUpdateSecret, (await broker.ReadAsync(Ct)).Method);
        await broker.SendAsync(0, Method.ConnectionUpdateSecretOk, [], Ct);
        await Within(third);
        Assert.False(conn.IsClosed);
    }

    [Fact]
    public async Task A_protocol_error_during_UpdateSecretAsync_fails_it_with_ConnectionClosedException()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        conn.CloseTimeout = TimeSpan.FromMilliseconds(500);
        Task update = conn.UpdateSecretAsync("secret", "test", Ct);
        Assert.Equal(Method.ConnectionUpdateSecret, (await broker.ReadAsync(Ct)).Method);

        await broker.SendAsync(0, Method.ConnectionOpenOk, [0], Ct);

        var e = await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(update));
        Assert.IsType<AmqpProtocolException>(e.InnerException);
    }

    [Fact]
    public async Task A_broker_close_that_nobody_reads_leaves_no_unobserved_exception()
    {
        string reason = Broker.Name("unread-close");

        List<Exception> unobserved = await Unobserved.CollectAsync(async () =>
        {
            await using var broker = new FakeBroker();
            AmqpConnection conn = await broker.ConnectAsync(Ct);
            byte[] close = [.. FakeBroker.U16(320), .. FakeBroker.ShortString(reason), 0, 0, 0, 0];
            await broker.SendAsync(0, Method.ConnectionClose, close, Ct);
            Assert.Equal(Method.ConnectionCloseOk, (await broker.ReadAsync(Ct)).Method);
            await Within(conn.EventLoop);
            Assert.True(conn.IsClosed);
        });

        Assert.DoesNotContain(unobserved, e =>
            e.Message.Contains(reason, StringComparison.Ordinal)
        );
    }

    [Fact]
    public async Task A_close_after_a_cancelled_UpdateSecretAsync_leaves_no_unobserved_exception()
    {
        string reason = Broker.Name("update-secret");

        List<Exception> unobserved = await Unobserved.CollectAsync(async () =>
        {
            await using var broker = new FakeBroker();
            AmqpConnection conn = await broker.ConnectAsync(Ct);
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
            Task call = conn.UpdateSecretAsync("secret", "test", cts.Token);
            Assert.Equal(Method.ConnectionUpdateSecret, (await broker.ReadAsync(Ct)).Method);
            await cts.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => call);
            byte[] close = [.. FakeBroker.U16(320), .. FakeBroker.ShortString(reason), 0, 0, 0, 0];
            await broker.SendAsync(0, Method.ConnectionClose, close, Ct);
            await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(conn.Completion));
        });

        Assert.DoesNotContain(unobserved, e =>
            e.Message.Contains(reason, StringComparison.Ordinal)
        );
    }

    [Fact]
    public async Task A_close_after_a_refused_UpdateSecretAsync_leaves_no_unobserved_exception()
    {
        string reason = Broker.Name("update-secret");

        List<Exception> unobserved = await Unobserved.CollectAsync(async () =>
        {
            await using var broker = new FakeBroker();
            AmqpConnection conn = await broker.ConnectAsync(Ct);
            await Assert.ThrowsAsync<ArgumentException>(() =>
                conn.UpdateSecretAsync(new string('s', conn.FrameMax), "test", Ct)
            );
            byte[] close = [.. FakeBroker.U16(320), .. FakeBroker.ShortString(reason), 0, 0, 0, 0];
            await broker.SendAsync(0, Method.ConnectionClose, close, Ct);
            await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(conn.Completion));
        });

        Assert.DoesNotContain(unobserved, e =>
            e.Message.Contains(reason, StringComparison.Ordinal)
        );
    }

    [Fact]
    public async Task An_unsolicited_update_secret_ok_does_not_make_later_calls_hang()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        await broker.SendAsync(0, Method.ConnectionUpdateSecretOk, [], Ct);

        for (int i = 0; i < 3; i++)
        {
            Task call = conn.UpdateSecretAsync("secret", "test", Ct);
            Assert.Equal(Method.ConnectionUpdateSecret, (await broker.ReadAsync(Ct)).Method);
            await broker.SendAsync(0, Method.ConnectionUpdateSecretOk, [], Ct);
            await Within(call);
        }
    }

    [Fact]
    public async Task UpdateSecretAsync_after_a_cancelled_call_fails_when_the_connection_closes()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        Task first = conn.UpdateSecretAsync("one", "test", cts.Token);
        Assert.Equal(Method.ConnectionUpdateSecret, (await broker.ReadAsync(Ct)).Method);
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first);
        Task second = conn.UpdateSecretAsync("two", "test", Ct);
        Assert.Equal(Method.ConnectionUpdateSecret, (await broker.ReadAsync(Ct)).Method);

        // No reply to either call
        await broker.SendCloseAsync(Ct);

        var closed = await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(second));
        Assert.Equal(320, closed.ReplyCode);
        await Assert.ThrowsAsync<ConnectionClosedException>(() =>
            Within(conn.UpdateSecretAsync("three", "test", Ct))
        );
    }

    [Fact]
    public async Task A_cancel_right_after_update_secret_ok_returns()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);

        for (int attempt = 0; attempt < 100; attempt++)
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
            Task call = conn.UpdateSecretAsync("s", "test", cts.Token);
            Assert.Equal(Method.ConnectionUpdateSecret, (await broker.ReadAsync(Ct)).Method);
            // The read loop's work for the reply, done here so that the cancel is right behind it
            conn.HandleConnectionMethod(FakeBroker.U32(Method.ConnectionUpdateSecretOk));
#pragma warning disable CA1849 // CancelAsync would give the reply time to reach the caller
            cts.Cancel();
#pragma warning restore CA1849

            await Within(call);
        }
        Task next = conn.UpdateSecretAsync("s", "test", Ct);
        Assert.Equal(Method.ConnectionUpdateSecret, (await broker.ReadAsync(Ct)).Method);
        await broker.SendAsync(0, Method.ConnectionUpdateSecretOk, [], Ct);
        await Within(next);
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
        conn.Blocked += (_, _) =>
        {
            bool ranMeanwhile = unblocked.Wait(TimeSpan.FromMilliseconds(200), Ct);
            state = "blocked";
            overtaken.TrySetResult(ranMeanwhile);
            return Task.CompletedTask;
        };
        conn.Unblocked += _ =>
        {
            state = "unblocked";
            unblocked.Set();
            return Task.CompletedTask;
        };

        await broker.SendAsync(0, Method.ConnectionBlocked, [3, .. "low"u8], Ct);
        await broker.SendAsync(0, Method.ConnectionUnblocked, [], Ct);

        Assert.False(
            await Within(overtaken.Task),
            "Unblocked ran while the Blocked handler was running"
        );
        Assert.True(unblocked.Wait(Timeout, Ct));
        Assert.Equal("unblocked", state);
    }

    [Fact]
    public async Task WaitWhileBlockedAsync_waits_until_the_broker_unblocks_or_the_connection_closes()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        Assert.True(conn.WaitWhileBlockedAsync(Ct).IsCompletedSuccessfully);

        await broker.SendAsync(0, Method.ConnectionBlocked, [3, .. "low"u8], Ct);
        Assert.True(SpinWait.SpinUntil(() => conn.IsBlocked, Timeout));
        Task unblocked = conn.WaitWhileBlockedAsync(Ct);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        Task cancelled = conn.WaitWhileBlockedAsync(cancel.Token);
        await cancel.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Within(cancelled));
        Assert.False(unblocked.IsCompleted);
        await broker.SendAsync(0, Method.ConnectionUnblocked, [], Ct);
        await Within(unblocked);
        Assert.False(conn.IsBlocked);

        await broker.SendAsync(0, Method.ConnectionBlocked, [3, .. "low"u8], Ct);
        Assert.True(SpinWait.SpinUntil(() => conn.IsBlocked, Timeout));
        Task closed = conn.WaitWhileBlockedAsync(Ct);
        Assert.False(closed.IsCompleted);
        await broker.SendCloseAsync(Ct);
        await Within(closed);
        Assert.True(conn.IsClosed);
    }

    [Fact]
    public async Task A_handler_that_throws_does_not_stop_later_events()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        var unblocked = Signal<bool>();
        conn.Blocked += (_, _) => throw new InvalidOperationException("A bug in the handler");
        conn.Unblocked += _ =>
        {
            unblocked.TrySetResult(true);
            return Task.CompletedTask;
        };

        await broker.SendAsync(0, Method.ConnectionBlocked, [3, .. "low"u8], Ct);
        await broker.SendAsync(0, Method.ConnectionUnblocked, [], Ct);

        Assert.True(await Within(unblocked.Task));
        Assert.False(conn.IsClosed);
    }

    [Fact]
    public async Task An_async_handler_that_fails_after_an_await_is_logged_and_does_not_stop_later_events()
    {
        int logged = 0;
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(
            Ct,
            new ConnectionOptions
            {
                Logger = new LogHook("EventHandlerFailed", () => Interlocked.Increment(ref logged)),
            }
        );
        var unblocked = Signal<int>();
        conn.Blocked += async (_, _) =>
        {
            await Task.Yield();
            throw new InvalidOperationException("A bug in the handler");
        };
        conn.Unblocked += _ =>
        {
            unblocked.TrySetResult(Volatile.Read(ref logged));
            return Task.CompletedTask;
        };

        await broker.SendAsync(0, Method.ConnectionBlocked, [3, .. "low"u8], Ct);
        await broker.SendAsync(0, Method.ConnectionUnblocked, [], Ct);

        Assert.Equal(1, await Within(unblocked.Task));
        Assert.False(conn.IsClosed);
    }

    [Fact]
    public async Task A_handler_that_fails_is_logged_and_does_not_stop_the_other_handlers_of_the_event()
    {
        int logged = 0;
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(
            Ct,
            new ConnectionOptions
            {
                Logger = new LogHook("EventHandlerFailed", () => Interlocked.Increment(ref logged)),
            }
        );
        var last = Signal<int>();
        conn.Blocked += (_, _) => throw new InvalidOperationException("Thrown by the handler");
        conn.Blocked += (_, _) =>
            Task.FromException(new InvalidOperationException("In the handler's task"));
        conn.Blocked += (_, _) =>
        {
            last.TrySetResult(Volatile.Read(ref logged));
            return Task.CompletedTask;
        };

        await broker.SendAsync(0, Method.ConnectionBlocked, [3, .. "low"u8], Ct);

        Assert.Equal(2, await Within(last.Task));
    }

    [Fact]
    public async Task Handlers_of_an_event_run_one_at_a_time_in_the_order_they_subscribed()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        var order = new ConcurrentQueue<string>();
        var started = Signal<bool>();
        var release = Signal<bool>();
        var done = Signal<bool>();
        conn.Blocked += async (_, token) =>
        {
            order.Enqueue("first starts");
            started.TrySetResult(true);
            await release.Task.WaitAsync(token);
            order.Enqueue("first ends");
        };
        conn.Blocked += async (_, _) =>
        {
            order.Enqueue("second starts");
            await Task.Yield();
            order.Enqueue("second ends");
        };
        conn.Blocked += (_, _) =>
        {
            order.Enqueue("third");
            return Task.CompletedTask;
        };
        conn.Unblocked += _ =>
        {
            order.Enqueue("unblocked");
            done.TrySetResult(true);
            return Task.CompletedTask;
        };

        await broker.SendAsync(0, Method.ConnectionBlocked, [3, .. "low"u8], Ct);
        await broker.SendAsync(0, Method.ConnectionUnblocked, [], Ct);
        await Within(started.Task);
        await Task.WhenAny(done.Task, Task.Delay(100, Ct));
        Assert.Equal(["first starts"], order);
        release.TrySetResult(true);
        await Within(done.Task);

        Assert.Equal(
            ["first starts", "first ends", "second starts", "second ends", "third", "unblocked"],
            order
        );
    }

    [Fact]
    public async Task A_close_cancels_the_token_and_releases_a_handler_that_waits()
    {
        int logged = 0;
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(
            Ct,
            new ConnectionOptions
            {
                Logger = new LogHook("EventHandlerFailed", () => Interlocked.Increment(ref logged)),
            }
        );
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        var waiting = Signal<bool>();
        var closed = Signal<bool>();
        conn.Blocked += async (_, token) =>
        {
            waiting.TrySetResult(token.IsCancellationRequested);
            await Task.Delay(System.Threading.Timeout.Infinite, token);
        };
        ch.Closed += (_, _, token) =>
        {
            closed.TrySetResult(token.IsCancellationRequested);
            return Task.CompletedTask;
        };

        await broker.SendAsync(0, Method.ConnectionBlocked, [3, .. "low"u8], Ct);
        Assert.False(await Within(waiting.Task), "The token was cancelled before the close");
        await Within(conn.CloseAsync(cancellationToken: Ct));

        Assert.True(
            await Within(closed.Task),
            "Closed ran after the close without a cancelled token"
        );
        await Within(conn.EventLoop);
        Assert.Equal(0, Volatile.Read(ref logged));
    }

    [Fact]
    public async Task A_failing_callback_on_the_token_of_a_handler_is_logged_and_does_not_stop_the_close()
    {
        var logged = Signal<bool>();
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(
            Ct,
            new ConnectionOptions
            {
                Logger = new LogHook("EventHandlerFailed", () => logged.TrySetResult(true)),
            }
        );
        var registered = Signal<bool>();
        conn.Blocked += (_, token) =>
        {
            token.Register(() => throw new InvalidOperationException("A bug in the callback"));
            registered.TrySetResult(true);
            return Task.CompletedTask;
        };

        await broker.SendAsync(0, Method.ConnectionBlocked, [3, .. "low"u8], Ct);
        await Within(registered.Task);
        await Within(conn.CloseAsync(cancellationToken: Ct));

        await Within(conn.Completion);
        await Within(logged.Task);
    }

    [Fact]
    public async Task The_close_does_not_wait_for_a_handler_that_the_token_releases()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        using var release = new ManualResetEventSlim();
        var never = Signal<bool>();
        var waiting = Signal<bool>();
        var released = Signal<bool>();
        var closed = Signal<bool>();
        conn.Blocked += async (_, token) =>
        {
            waiting.TrySetResult(true);
            try
            {
                await never.Task.WaitAsync(token);
            }
            catch (OperationCanceledException)
            {
                released.TrySetResult(true);
                release.Wait(Ct);
            }
        };
        ch.Closed += (_, _, _) =>
        {
            closed.TrySetResult(release.IsSet);
            return Task.CompletedTask;
        };
        await broker.SendAsync(0, Method.ConnectionBlocked, [3, .. "low"u8], Ct);
        await Within(waiting.Task);

        Task close = Task.Run(() => conn.CloseAsync(), Ct);

        await Within(released.Task);
        await Within(close);
        await Within(conn.Completion);
        Assert.False(closed.Task.IsCompleted, "Closed ran while the Blocked handler was running");
        release.Set();
        Assert.True(await Within(closed.Task), "Closed ran before the Blocked handler was done");
        await Within(conn.EventLoop);
    }

    [Fact]
    public async Task A_handler_that_runs_after_DisposeAsync_can_use_its_token()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        var blocked = Signal<bool>();
        var release = Signal<bool>();
        var closed = Signal<Exception?>();
        conn.Blocked += async (_, _) =>
        {
            blocked.TrySetResult(true);
            await release.Task;
        };
        ch.Closed += async (_, _, token) =>
            closed.TrySetResult(
                await Record.ExceptionAsync(async () =>
                {
                    bool ran = false;
                    using CancellationTokenRegistration registration = token.Register(() =>
                        ran = true
                    );
                    Assert.True(ran, "The callback did not run on the cancelled token");
                    using var linked = CancellationTokenSource.CreateLinkedTokenSource(token);
                    Assert.True(linked.IsCancellationRequested);
                    Assert.True(token.WaitHandle.WaitOne(0));
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                        Task.Delay(Timeout, token)
                    );
                })
            );
        await broker.SendAsync(0, Method.ConnectionBlocked, [3, .. "low"u8], Ct);
        await Within(blocked.Task);

        await Within(conn.DisposeAsync());
        release.TrySetResult(true);

        Assert.Null(await Within(closed.Task));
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
        conn.Blocked += (_, _) =>
        {
            blocked.TrySetResult(true);
            release.Wait(Ct);
            return Task.CompletedTask;
        };
        ch.Closed += (_, _, _) =>
        {
            closed.TrySetResult(release.IsSet);
            return Task.CompletedTask;
        };

        await broker.SendAsync(0, Method.ConnectionBlocked, [3, .. "low"u8], Ct);
        await broker.SendCloseAsync(Ct);

        await Within(blocked.Task);
        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(conn.Completion));
        Assert.False(conn.EventLoop.IsCompleted);
        release.Set();
        Assert.True(await Within(closed.Task), "Closed ran before the Blocked handler was done");
        await Within(conn.EventLoop);
    }

    [Fact]
    public async Task Confirms_that_arrive_before_a_close_settle_after_a_slow_return_handler()
    {
        static byte[] Content(byte type, ushort channel, byte[] payload) =>
            [
                type,
                .. FakeBroker.U16(channel),
                .. FakeBroker.U32((uint)payload.Length),
                .. payload,
                0xCE,
            ];
        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        Task select = ch.ConfirmSelectAsync(Ct);
        Assert.Equal(Method.ConfirmSelect, (await broker.ReadAsync(Ct)).Method);
        await broker.SendAsync(ch.Id, Method.ConfirmSelectOk, [], Ct);
        await Within(select);
        using var release = new ManualResetEventSlim();
        TaskCompletionSource<bool> handling = Signal<bool>();
        ch.MessageReturned += (_, _) =>
        {
            handling.TrySetResult(true);
            release.Wait(Ct);
            return Task.CompletedTask;
        };

        Task returned = ch.BasicPublishConfirmAsync(
                "a"u8.ToArray(),
                "",
                "nowhere",
                mandatory: true,
                cancellationToken: Ct
            )
            .AsTask();
        Task acked = ch.BasicPublishConfirmAsync("b"u8.ToArray(), "", "q", cancellationToken: Ct)
            .AsTask();
        for (int i = 0; i < 6; i++)
            await broker.ReadAsync(Ct);
        await broker.SendFramesAsync(
            [
                .. FakeBroker.MethodFrame(
                    ch.Id,
                    Method.BasicReturn,
                    [.. FakeBroker.U16(312), 8, .. "NO_ROUTE"u8, 0, 7, .. "nowhere"u8]
                ),
                .. Content(2, ch.Id, [0, 60, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0]),
                .. Content(3, ch.Id, "a"u8.ToArray()),
                .. FakeBroker.MethodFrame(ch.Id, Method.BasicAck, [0, 0, 0, 0, 0, 0, 0, 2, 1]),
                .. FakeBroker.MethodFrame(
                    ch.Id,
                    Method.ChannelClose,
                    [.. FakeBroker.U16(404), 9, .. "NOT_FOUND"u8, 0, 0, 0, 0]
                ),
            ],
            Ct
        );
        await Within(handling.Task);
        Assert.Equal(Method.ChannelCloseOk, (await broker.ReadAsync(Ct)).Method);
        release.Set();

        await Assert.ThrowsAsync<PublishReturnedException>(() => Within(returned));
        await Within(acked);
    }

    [Fact]
    public async Task An_event_after_the_close_runs_after_the_events_queued_before_it()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        using var release = new ManualResetEventSlim();
        var blocked = Signal<bool>();
        var late = Signal<bool>();
        conn.Blocked += (_, _) =>
        {
            blocked.TrySetResult(true);
            release.Wait(Ct);
            return Task.CompletedTask;
        };
        await broker.SendAsync(0, Method.ConnectionBlocked, [3, .. "low"u8], Ct);
        await broker.SendCloseAsync(Ct);
        await Within(blocked.Task);
        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(conn.Completion));

        conn.QueueEvent(_ =>
        {
            late.TrySetResult(release.IsSet);
            return Task.CompletedTask;
        });

        await Task.WhenAny(late.Task, Task.Delay(100, Ct));
        Assert.False(late.Task.IsCompleted, "The event ran while the Blocked handler was running");
        release.Set();
        Assert.True(await Within(late.Task));
    }

    [Fact]
    public async Task Events_after_the_close_run_one_at_a_time_in_order()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        await broker.SendCloseAsync(Ct);
        await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(conn.Completion));
        await Within(conn.EventLoop);
        using var release = new ManualResetEventSlim();
        var first = Signal<bool>();
        var second = Signal<bool>();

        conn.QueueEvent(_ =>
        {
            first.TrySetResult(true);
            release.Wait(Ct);
            return Task.CompletedTask;
        });
        conn.QueueEvent(_ =>
        {
            second.TrySetResult(release.IsSet);
            return Task.CompletedTask;
        });

        await Within(first.Task);
        await Task.WhenAny(second.Task, Task.Delay(100, Ct));
        Assert.False(second.Task.IsCompleted, "The 2nd event ran while the 1st was running");
        release.Set();
        Assert.True(await Within(second.Task));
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
