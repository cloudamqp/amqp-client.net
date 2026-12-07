using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using CloudAMQP.Amqp.Protocol;
using CloudAMQP.Amqp.Tests.LowLevel;
using CloudAMQP.Amqp.Tests.Support;
using Xunit;

namespace CloudAMQP.Amqp.Tests.Extra;

/// <summary>
/// Reproductions for the low-level findings of issue 18 ("Likely bugs" and "A broker that
/// misbehaves"). A test marked "fails on main" documents an open finding.
/// </summary>
public class LowLevelFindingsTests : LowLevelTest
{
    // Finding: the channel accepts sends after channel.close is written. Fails on main.
    [Fact]
    public async Task A_send_after_channel_close_is_written_is_refused()
    {
        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);

        Task closing = ch.CloseAsync();
        Assert.Equal(Method.ChannelClose, (await broker.ReadAsync(Ct)).Method);

        Assert.False(closing.IsCompleted);
        await Assert.ThrowsAnyAsync<AmqpException>(() =>
            ch.BasicAckAsync(1, cancellationToken: Ct).AsTask()
        );
    }

    // Finding: the channel accepts sends after channel.close is written. This shows what a broker
    // does with a synchronous method on the closed channel. Fails on main.
    [Fact]
    public async Task A_call_during_CloseAsync_does_not_cost_the_connection()
    {
        await using var proxy = new TcpProxy();
        AmqpConnection conn = await ConnectAsync(ConnectionOptions.Parse(proxy.Uri()));
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        proxy.FreezeReplies();
        Task closing = ch.CloseAsync();

        Task call = ch.BasicQosAsync(1, cancellationToken: Ct);
        proxy.Unfreeze();
        await Within(closing);
        Exception? e = await Record.ExceptionAsync(() => Within(call));
        await Task.WhenAny(conn.Completion, Task.Delay(500, Ct));

        Assert.True(
            !conn.IsClosed,
            $"The call failed with {e?.GetType().Name} and the broker closed the connection: "
                + conn.CloseReason?.Message
        );
    }

    // Finding: Message.AckAsync marks the message settled before the frame is buffered. Fails on
    // main.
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
        byte[] filler = new byte[1024 * 1024];
        Task waiting;
        do
        {
            waiting = ch.BasicPublishAsync(filler, "", "nowhere", cancellationToken: Ct).AsTask();
        } while (await Task.WhenAny(waiting, Task.Delay(300, Ct)) == waiting);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            message.AckAsync(new CancellationToken(true)).AsTask()
        );
        bool settledAfterCancel = message.IsSettled;
        proxy.Unfreeze();
        await Within(waiting);
        await Within(message.AckAsync(Ct));
        await Within(ch.CloseAsync());

        // An ack that never reached the broker puts the message back when the channel closes
        uint requeued = 0;
        for (int i = 0; i < 10 && requeued == 0; i++)
        {
            await Task.Delay(50, Ct);
            requeued = await MessageCountAsync(other, queue);
        }
        Assert.True(
            requeued == 0,
            $"The ack was never sent: {requeued} message back in the queue. IsSettled after the "
                + $"cancelled ack was {settledAfterCancel}"
        );
    }

    // Finding: Message.AckAsync marks the message settled before the frame is buffered. The other
    // case: the cancel comes after the ack is buffered, so the ack is sent and the message must
    // stay settled. Passes on main, and fails if the flag is cleared on every failed send.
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

        Assert.IsType<TaskCanceledException>(e);
        Assert.True(message.IsSettled);
        await Within(message.AckAsync(Ct));
        // A second ack for the same tag would make the broker close the channel with 406
        Assert.Equal(0u, await MessageCountAsync(ch, queue));
        await Within(ch.CloseAsync());
        await Task.Delay(200, Ct);
        Assert.Equal(0u, await MessageCountAsync(other, queue));
    }

    // Finding: a cancel that arrives just after the reply loses the result. Fails on main.
    [Fact]
    public async Task A_cancel_right_after_the_reply_does_not_lose_the_result()
    {
        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        byte[] declareOk = [.. U32(Method.QueueDeclareOk), 1, (byte)'q', .. U32(0), .. U32(0)];

        for (int attempt = 1; attempt <= 100; attempt++)
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
            Task<QueueDeclareResult> call = ch.QueueDeclareAsync("q", cancellationToken: cts.Token);
            Assert.Equal(Method.QueueDeclare, (await broker.ReadAsync(Ct)).Method);
            // The read loop's work for the reply, done here so that the cancel is right behind it
            ch.HandleMethod(declareOk);
#pragma warning disable CA1849 // CancelAsync would give the reply time to reach the caller
            cts.Cancel();
#pragma warning restore CA1849

            Exception? e = await Record.ExceptionAsync(() => Within(call));

            Assert.True(
                e is null || ch.IsClosed,
                $"Attempt {attempt}: the reply was handled and the call still threw "
                    + $"{e?.GetType().Name}. The channel stays open, so the declare took effect."
            );
            if (ch.IsClosed)
                return;
        }
    }

    // Finding: a cancel that arrives just after the reply loses the result, here an open channel
    // whose ID is released. Fails on main.
    [Fact]
    public async Task A_cancel_right_after_open_ok_does_not_free_the_ID_of_an_open_channel()
    {
        await using var broker = new FakeBroker();
        AmqpConnection conn = await broker.ConnectAsync(Ct);
        FieldInfo channels = typeof(AmqpConnection).GetField(
            "_channels",
            BindingFlags.NonPublic | BindingFlags.Instance
        )!;

        for (int attempt = 1; attempt <= 100; attempt++)
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
            Task<AmqpChannel> open = conn.OpenChannelAsync(cts.Token);
            ushort id = (await broker.ReadAsync(Ct)).Channel;
            AmqpChannel opening = ((AmqpChannel?[])channels.GetValue(conn)!)[id]!;
            // The read loop's work for the reply, done here so that the cancel is right behind it
            opening.HandleMethod([.. U32(Method.ChannelOpenOk), .. U32(0)]);
#pragma warning disable CA1849 // CancelAsync would give the reply time to reach the caller
            cts.Cancel();
#pragma warning restore CA1849
            Exception? e = await Record.ExceptionAsync(() => Within(open));
            if (e is null)
                continue;

            // The broker has this channel open and got no channel.close for it
            Assert.False(opening.IsClosed);
            _ = conn.OpenChannelAsync(Ct);
            ushort nextId = (await broker.ReadAsync(Ct)).Channel;
            Assert.True(
                nextId != id,
                $"Attempt {attempt}: OpenChannelAsync threw {e.GetType().Name} after open-ok, and "
                    + $"the next call sent channel.open for the same ID {id}"
            );
            return;
        }
    }

    // Finding: CloseAsync can take much longer than 5 s. Fails on main.
    [Fact]
    public async Task CloseAsync_keeps_its_time_limit_when_the_write_buffer_is_full()
    {
        await using var proxy = new TcpProxy();
        ConnectionOptions options = ConnectionOptions.Parse(proxy.Uri("?heartbeat=0")) with
        {
            MaxPendingWriteBytes = 256 * 1024,
        };
        AmqpConnection conn = await ConnectAsync(options);
        AmqpChannel ch = await conn.OpenChannelAsync(Ct);
        proxy.Freeze();
        byte[] filler = new byte[1024 * 1024];
        Task waiting;
        do
        {
            waiting = ch.BasicPublishAsync(filler, "", "nowhere", cancellationToken: Ct).AsTask();
        } while (await Task.WhenAny(waiting, Task.Delay(300, Ct)) == waiting);

        Task close = conn.CloseAsync();
        Task first = await Task.WhenAny(close, Task.Delay(TimeSpan.FromSeconds(7), Ct));
        bool returned = first == close;
        // Lets the close go on, so that the test does not leave a connection that hangs
        proxy.Cut();
        await Within(close);

        Assert.True(returned, "CloseAsync did not return within 7 s (documented: at most 5 s)");
    }

    // Finding: UpdateSecretAsync: a late reply completes the next call. Fails on main.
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
        if (conn.IsClosed)
            return;

        Task second = conn.UpdateSecretAsync("two", "test", Ct);
        Assert.Equal(Method.ConnectionUpdateSecret, (await broker.ReadAsync(Ct)).Method);
        // The broker's reply to the first call. It has not answered the second one.
        await broker.SendAsync(0, Method.ConnectionUpdateSecretOk, [], Ct);
        await Task.WhenAny(second, Task.Delay(300, Ct));

        Assert.False(
            second.IsCompletedSuccessfully,
            "The second call returned on the reply to the first one"
        );
    }

    // Finding: MessageReturned, Blocked and Unblocked can run out of order (Blocked and Unblocked).
    // Fails on main.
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
            bool ranMeanwhile = unblocked.Wait(TimeSpan.FromMilliseconds(500), Ct);
            state = "blocked";
            overtaken.TrySetResult(ranMeanwhile);
        };
        conn.Unblocked += () =>
        {
            state = "unblocked";
            unblocked.Set();
        };

        await broker.WriteAsync(
            [
                .. MethodFrame(0, Method.ConnectionBlocked, [3, (byte)'l', (byte)'o', (byte)'w']),
                .. MethodFrame(0, Method.ConnectionUnblocked, []),
            ],
            Ct
        );

        Assert.False(
            await Within(overtaken.Task),
            "Unblocked ran while the Blocked handler was running. The handlers ended in state "
                + $"'{state}', IsBlocked is {conn.IsBlocked}"
        );
    }

    // Finding: MessageReturned, Blocked and Unblocked can run out of order (basic.return and the
    // confirm of the same publish). Fails on main.
    [Fact]
    public async Task The_confirm_does_not_return_before_the_MessageReturned_handler_is_done()
    {
        AmqpChannel ch = await OpenChannelAsync();
        using var confirmed = new ManualResetEventSlim();
        TaskCompletionSource<bool> overtaken = Signal<bool>();
        ch.MessageReturned += _ =>
            overtaken.TrySetResult(confirmed.Wait(TimeSpan.FromMilliseconds(500), Ct));

        await ch.BasicPublishConfirmAsync(
            "m"u8.ToArray(),
            "",
            Broker.Name("nowhere"),
            mandatory: true,
            cancellationToken: Ct
        );
        confirmed.Set();

        Assert.False(
            await Within(overtaken.Task),
            "BasicPublishConfirmAsync returned while the MessageReturned handler of the same "
                + "publish was still running"
        );
    }

    // Finding: close-ok is often not sent when the broker closes the connection. Fails on main.
    [Fact]
    public async Task Close_ok_is_sent_when_the_broker_closes_the_connection()
    {
        const int Connections = 100;
        byte[] closeOk = MethodFrame(0, Method.ConnectionCloseOk, []);
        int sent = 0;
        for (int i = 0; i < Connections; i++)
        {
            await using var broker = new FakeBroker();
            AmqpConnection conn = await broker.ConnectAsync(Ct);

            await broker.SendAsync(
                0,
                Method.ConnectionClose,
                [.. U16(320), 6, .. "FORCED"u8, .. U16(0), .. U16(0)],
                Ct
            );

            await Assert.ThrowsAsync<ConnectionClosedException>(() => Within(conn.Completion));
            if ((await broker.ReadToEndAsync(Ct)).AsSpan().IndexOf(closeOk) >= 0)
                sent++;
        }

        Assert.Equal(Connections, sent);
    }

    // Finding: the reply to channel.flow is flow-ok, but nothing stops publishing. Fails on main.
    [Fact]
    public async Task No_publish_is_sent_after_the_broker_stopped_the_flow()
    {
        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        await broker.SendAsync(ch.Id, Method.ChannelFlow, [0], Ct);
        Frame reply = await broker.ReadAsync(Ct);
        // On main this is flow-ok with active = false: the client says that it has stopped
        if (reply.Method != Method.ChannelFlowOk)
            return;
        Assert.Equal((byte)0, reply.Payload[4]);

        Task publish = ch.BasicPublishAsync("m"u8.ToArray(), "", "q", cancellationToken: Ct)
            .AsTask();
        using var wait = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        wait.CancelAfter(500);
        Frame? next = null;
        try
        {
            next = await broker.ReadAsync(wait.Token);
        }
        catch (OperationCanceledException)
        {
            // Nothing was sent
        }

        Assert.True(
            next?.Method != Method.BasicPublish,
            $"The client sent basic.publish after flow-ok. The publish task: {publish.Status}"
        );
    }

    // Finding: a header frame can announce a body of up to Array.MaxLength, and the client
    // allocates it before a body byte arrives. Fails on main.
    [Fact]
    public async Task A_header_frame_alone_does_not_make_the_client_allocate_the_announced_body()
    {
        const int Announced = 64 * 1024 * 1024;
        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        FieldInfo body = typeof(AmqpChannel).GetField(
            "_contentBody",
            BindingFlags.NonPublic | BindingFlags.Instance
        )!;

        await broker.WriteAsync(
            [
                .. MethodFrame(
                    ch.Id,
                    Method.BasicDeliver,
                    [1, (byte)'c', .. U32(0), .. U32(1), 0, 0, 1, (byte)'q']
                ),
                .. RawFrame(2, ch.Id, [.. U16(60), .. U16(0), .. U32(0), .. U32(Announced), 0, 0]),
            ],
            Ct
        );

        int allocated = 0;
        for (int i = 0; i < 50 && allocated == 0; i++)
        {
            await Task.Delay(10, Ct);
            allocated = ((byte[])body.GetValue(ch)!).Length;
        }
        Assert.True(
            allocated == 0,
            $"The client allocated {allocated} bytes for a header frame with no body frame"
        );
    }

    // Finding: Negotiate checks the client's frame_max but not the server's. Fails on main.
    [Fact]
    public async Task A_tune_with_frame_max_8_is_refused()
    {
        await using var broker = new FakeBroker();

        await Assert.ThrowsAnyAsync<AmqpException>(() => broker.ConnectAsync(Ct, frameMax: 8));
    }

    // Finding: a tune with frame_max 8 makes FrameWriter.WriteBody loop forever. Passes on main:
    // WriteBody loops only with a frame_max of 8 or less, a channel needs 13 to open and a publish
    // needs 22, where a body chunk is 14 bytes.
    [Fact]
    public async Task A_small_frame_max_does_not_make_a_publish_loop()
    {
        await using (var tiny = new FakeBroker())
        {
            AmqpConnection conn = await tiny.ConnectAsync(Ct, frameMax: 8);
            Assert.Equal(8, conn.FrameMax);
            await Assert.ThrowsAsync<ArgumentException>(() => conn.OpenChannelAsync(Ct));
        }
        await using (var small = new FakeBroker())
        {
            await small.ConnectAsync(Ct, frameMax: 21);
            AmqpChannel refused = await small.OpenChannelAsync(Ct);
            await Assert.ThrowsAsync<ArgumentException>(() =>
                refused.BasicPublishAsync(new byte[100], "", "q", cancellationToken: Ct).AsTask()
            );
        }

        await using var broker = new FakeBroker();
        await broker.ConnectAsync(Ct, frameMax: 22);
        AmqpChannel ch = await broker.OpenChannelAsync(Ct);
        await Task.Run(() => ch.BasicPublishAsync(new byte[100], "", "q").AsTask(), Ct)
            .WaitAsync(TimeSpan.FromSeconds(5), Ct);
        Assert.Equal(Method.BasicPublish, (await broker.ReadAsync(Ct)).Method);
        Assert.Equal((byte)2, (await broker.ReadAsync(Ct)).Type);
        var chunks = new List<int>();
        while (chunks.Sum() < 100)
            chunks.Add((await broker.ReadAsync(Ct)).Payload.Length);
        Assert.Equal(8, chunks.Count);
        Assert.Equal(14, chunks.Max());
    }

    // Finding: a peer that answers with a protocol header is reported as "Frame size 1342177289
    // exceeds frame_max". Fails on main.
    [Theory]
    [InlineData(new byte[] { 0, 0, 9, 1 })]
    [InlineData(new byte[] { 0, 1, 0, 0 })]
    public async Task A_protocol_header_from_the_peer_is_not_reported_as_a_frame_size(
        byte[] version
    )
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        Task peer = Task.Run(
            async () =>
            {
                using TcpClient client = await listener.AcceptTcpClientAsync(Ct);
                NetworkStream stream = client.GetStream();
                await stream.ReadExactlyAsync(new byte[8], Ct);
                await stream.WriteAsync((byte[])[.. "AMQP"u8, .. version], Ct);
            },
            Ct
        );

        Exception e = await Assert.ThrowsAnyAsync<Exception>(() =>
            AmqpConnection.ConnectAsync(
                $"amqp://127.0.0.1:{((IPEndPoint)listener.LocalEndpoint).Port}/",
                Ct
            )
        );

        await peer;
        Assert.DoesNotContain("Frame size", e.Message, StringComparison.Ordinal);
    }

    private sealed record Frame(byte Type, ushort Channel, byte[] Payload)
    {
        public uint Method => Type == 1 ? BinaryPrimitives.ReadUInt32BigEndian(Payload) : 0;
    }

    private static byte[] U16(int value) => [(byte)(value >> 8), (byte)value];

    private static byte[] U32(uint value) =>
        [(byte)(value >> 24), (byte)(value >> 16), (byte)(value >> 8), (byte)value];

    private static byte[] RawFrame(byte type, ushort channel, byte[] payload) =>
        [type, .. U16(channel), .. U32((uint)payload.Length), .. payload, 0xCE];

    private static byte[] MethodFrame(ushort channel, uint method, byte[] args) =>
        RawFrame(1, channel, [.. U32(method), .. args]);

    /// <summary>
    /// A hand-written broker for 1 connection. It does the handshake; after that it sends only
    /// what the test tells it to, and the test reads what the client sends.
    /// </summary>
    private sealed class FakeBroker : IAsyncDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private TcpClient? _peer;
        private AmqpConnection? _connection;

        public FakeBroker() => _listener.Start();

        public async Task<AmqpConnection> ConnectAsync(
            CancellationToken ct,
            uint frameMax = 131_072
        )
        {
            Task handshake = HandshakeAsync(frameMax, ct);
            _connection = await AmqpConnection.ConnectAsync(
                $"amqp://127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}/",
                ct
            );
            await handshake;
            return _connection;
        }

        private async Task HandshakeAsync(uint frameMax, CancellationToken ct)
        {
            _peer = await _listener.AcceptTcpClientAsync(ct);
            await _peer.GetStream().ReadExactlyAsync(new byte[8], ct);
            byte[] plain = [.. U32(5), .. "PLAIN"u8];
            byte[] locale = [.. U32(5), .. "en_US"u8];
            await SendAsync(0, Method.ConnectionStart, [0, 9, .. U32(0), .. plain, .. locale], ct);
            await ReadAsync(ct); // start-ok
            await SendAsync(
                0,
                Method.ConnectionTune,
                [.. U16(2047), .. U32(frameMax), .. U16(0)],
                ct
            );
            await ReadAsync(ct); // tune-ok
            await ReadAsync(ct); // open
            await SendAsync(0, Method.ConnectionOpenOk, [0], ct);
        }

        public async Task<AmqpChannel> OpenChannelAsync(CancellationToken ct)
        {
            Task<AmqpChannel> open = _connection!.OpenChannelAsync(ct);
            Frame request = await ReadAsync(ct);
            await SendAsync(request.Channel, Method.ChannelOpenOk, U32(0), ct);
            return await open;
        }

        public async Task<Frame> ReadAsync(CancellationToken ct)
        {
            NetworkStream stream = _peer!.GetStream();
            byte[] header = new byte[7];
            await stream.ReadExactlyAsync(header, ct);
            byte[] payload = new byte[BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(3)) + 1];
            await stream.ReadExactlyAsync(payload, ct);
            return new Frame(
                header[0],
                BinaryPrimitives.ReadUInt16BigEndian(header.AsSpan(1)),
                payload[..^1]
            );
        }

        /// <summary>Everything the client sends until it closes the socket.</summary>
        public async Task<byte[]> ReadToEndAsync(CancellationToken ct)
        {
            using var received = new MemoryStream();
            try
            {
                await _peer!.GetStream().CopyToAsync(received, ct);
            }
            catch (IOException)
            {
                // The client reset the socket
            }
            return received.ToArray();
        }

        public Task SendAsync(ushort channel, uint method, byte[] args, CancellationToken ct) =>
            WriteAsync(MethodFrame(channel, method, args), ct);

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
