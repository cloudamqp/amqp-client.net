using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.IO.Pipelines;
using System.Reflection;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using CloudAMQP.Amqp.Protocol;

namespace CloudAMQP.Amqp;

/// <summary>Writes frames into the output buffer. Runs under the connection write lock.</summary>
internal delegate void FrameWriteAction<TState>(IBufferWriter<byte> output, TState state);

public sealed partial class AmqpConnection
{
    /// <summary>
    /// Writes frames atomically: no other frame can come between the frames that
    /// <paramref name="write"/> adds. Completes synchronously, without allocating, unless more than
    /// <see cref="ConnectionOptions.MaxPendingWriteBytes"/> are unsent; then writers wait for the
    /// socket.
    /// </summary>
    internal ValueTask WriteAsync<TState>(
        TState state,
        FrameWriteAction<TState> write,
        CancellationToken cancellationToken
    )
    {
        Task pending;
        lock (_writeGate)
        {
            pending = _pendingFlush;
            if (pending.IsCompleted)
            {
                ThrowIfClosed();
                if (_closeSent)
                    throw new ConnectionClosedException("Connection closed by the client");
                write(_outgoing.Writer, state);
#pragma warning disable CA2012 // Consumed once on each path: Result when done, else AsTask
                ValueTask<FlushResult> flush = _outgoing.Writer.FlushAsync(CancellationToken.None);
                if (!flush.IsCompletedSuccessfully)
                {
                    // Over the limit: everyone waits for this flush before writing more.
                    _pendingFlush = pending = flush.AsTask();
                    return AwaitFlushAsync(pending, cancellationToken);
                }
                FlushResult result = flush.Result;
#pragma warning restore CA2012
                if (result.IsCanceled || result.IsCompleted)
                    ThrowIfClosed();
                return ValueTask.CompletedTask;
            }
        }
        return WriteAfterFlushAsync(pending, state, write, cancellationToken);
    }

    private async ValueTask AwaitFlushAsync(Task flush, CancellationToken cancellationToken)
    {
        await flush.WaitAsync(cancellationToken).ConfigureAwait(false);
        ThrowIfClosed();
    }

    private async ValueTask WriteAfterFlushAsync<TState>(
        Task pending,
        TState state,
        FrameWriteAction<TState> write,
        CancellationToken cancellationToken
    )
    {
        await pending.WaitAsync(cancellationToken).ConfigureAwait(false);
        await WriteAsync(state, write, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Copies the output buffer to the socket. Batches everything written since the last send.
    /// </summary>
    private async Task WriteLoopAsync()
    {
        byte[] scratch = Pool.Rent(65_536);
        try
        {
            while (true)
            {
                ReadResult result = await _outgoing
                    .Reader.ReadAsync(_shutdown.Token)
                    .ConfigureAwait(false);
                ReadOnlySequence<byte> buffer = result.Buffer;
                if (!buffer.IsEmpty)
                {
                    await SendAsync(buffer, scratch).ConfigureAwait(false);
                    Volatile.Write(ref _lastWriteTicks, Environment.TickCount64);
                }
                _outgoing.Reader.AdvanceTo(buffer.End);
                if (result.IsCompleted || result.IsCanceled)
                    return;
            }
        }
        catch (OperationCanceledException) when (_shutdown.IsCancellationRequested)
        {
            return;
        }
        catch (Exception e) when (e is IOException or ObjectDisposedException)
        {
            Shutdown(
                new ConnectionClosedException($"Write to {_options.Host} failed: {e.Message}", e)
            );
        }
        finally
        {
            Pool.Return(scratch);
        }
    }

    /// <summary>
    /// Sends small segments as one write, so TLS makes fewer records and TCP fewer packets.
    /// </summary>
    private async ValueTask SendAsync(ReadOnlySequence<byte> buffer, byte[] scratch)
    {
        if (buffer.IsSingleSegment)
        {
            await _stream.WriteAsync(buffer.First, _shutdown.Token).ConfigureAwait(false);
            return;
        }
        int filled = 0;
        foreach (ReadOnlyMemory<byte> segment in buffer)
        {
            if (segment.Length > scratch.Length - filled)
            {
                if (filled > 0)
                    await _stream
                        .WriteAsync(scratch.AsMemory(0, filled), _shutdown.Token)
                        .ConfigureAwait(false);
                filled = 0;
                if (segment.Length > scratch.Length)
                {
                    await _stream.WriteAsync(segment, _shutdown.Token).ConfigureAwait(false);
                    continue;
                }
            }
            segment.Span.CopyTo(scratch.AsSpan(filled));
            filled += segment.Length;
        }
        if (filled > 0)
            await _stream
                .WriteAsync(scratch.AsMemory(0, filled), _shutdown.Token)
                .ConfigureAwait(false);
    }

    private async Task ReadLoopAsync()
    {
        ReadOnlySequence<byte> buffer = default;
        try
        {
            while (true)
            {
                ReadResult result = await _reader.ReadAsync(_shutdown.Token).ConfigureAwait(false);
                buffer = result.Buffer;
                if (!buffer.IsEmpty)
                    Volatile.Write(ref _lastReadTicks, Environment.TickCount64);
                while (
                    FrameReader.TryRead(
                        ref buffer,
                        (uint)FrameMax,
                        out byte type,
                        out ushort channel,
                        out ReadOnlySequence<byte> payload
                    )
                )
                {
                    if (!HandleFrame(type, channel, payload))
                        return;
                }
                _reader.AdvanceTo(buffer.Start, buffer.End);
                if (result.IsCompleted)
                {
                    Shutdown(
                        new ConnectionClosedException(
                            $"Connection to {_options.Host} closed by peer"
                        )
                    );
                    return;
                }
            }
        }
        catch (OperationCanceledException) when (_shutdown.IsCancellationRequested)
        {
            return;
        }
        catch (Exception e) when (e is IOException or ObjectDisposedException)
        {
            Shutdown(
                new ConnectionClosedException($"Read from {_options.Host} failed: {e.Message}", e)
            );
        }
        catch (Exception e)
        {
            // A parse error or a bug: the connection must close
            var error = new AmqpProtocolException($"Read loop failed: {e.Message}", e);
            if (MarkClosed(error))
                await CloseAfterProtocolErrorAsync(
                        error,
                        e is AmqpProtocolException p ? p.ReplyCode : (ushort)502,
                        buffer
                    )
                    .ConfigureAwait(false);
            await _reader.CompleteAsync(e).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Sends <c>connection.close</c> with <paramref name="code"/> after a protocol error, waits for
    /// close-ok and closes the socket, within <see cref="CloseTimeout"/>. Discards every other
    /// frame, and after a framing error every byte. Sends nothing while the broker blocks the
    /// connection, as <see cref="CloseAsync"/>.
    /// </summary>
    private async Task CloseAfterProtocolErrorAsync(
        AmqpProtocolException error,
        ushort code,
        ReadOnlySequence<byte> unread
    )
    {
        using var timeout = new CancellationTokenSource(CloseTimeout);
        try
        {
            _reader.AdvanceTo(unread.Start);
            if (_blocked)
                return;
            await _writeLoop.WaitAsync(timeout.Token).ConfigureAwait(false);
            bool closeSent;
            lock (_writeGate)
                closeSent = _closeSent;
            if (!closeSent)
            {
                string name = code switch
                {
                    501 => "FRAME_ERROR",
                    502 => "SYNTAX_ERROR",
                    _ => "UNEXPECTED_FRAME",
                };
                byte[] text = new byte[255];
                Encoding
                    .UTF8.GetEncoder()
                    .Convert(
                        $"{name} - {error.InnerException!.Message}",
                        text,
                        true,
                        out _,
                        out int length,
                        out _
                    );
                var frame = new ArrayBufferWriter<byte>();
                var w = new WireWriter(
                    FrameWriter.BeginMethod(frame, 0, Method.ConnectionClose, 7 + length)
                );
                w.WriteUInt16(code);
                w.WriteUInt8((byte)length);
                w.WriteBytes(text.AsSpan(0, length));
                w.WriteUInt32(0);
                FrameWriter.Finish(frame, 7 + length);
                await _stream.WriteAsync(frame.WrittenMemory, timeout.Token).ConfigureAwait(false);
            }
            bool framed = true;
            while (true)
            {
                ReadResult result = await _reader.ReadAsync(timeout.Token).ConfigureAwait(false);
                ReadOnlySequence<byte> buffer = result.Buffer;
                try
                {
                    while (
                        framed
                        && FrameReader.TryRead(
                            ref buffer,
                            (uint)FrameMax,
                            out byte type,
                            out ushort channel,
                            out ReadOnlySequence<byte> payload
                        )
                    )
                    {
                        if (type != FrameType.Method || channel != 0 || payload.Length < 4)
                            continue;
                        uint method = BinaryPrimitives.ReadUInt32BigEndian(
                            payload.Slice(0, 4).ToArray()
                        );
                        if (method == Method.ConnectionClose)
                            await _stream
                                .WriteAsync(CloseOkFrame, timeout.Token)
                                .ConfigureAwait(false);
                        if (method is Method.ConnectionCloseOk or Method.ConnectionClose)
                            return;
                    }
                }
                catch (AmqpProtocolException)
                {
                    framed = false;
                }
                _reader.AdvanceTo(framed ? buffer.Start : buffer.End, buffer.End);
                if (result.IsCompleted)
                    return;
            }
        }
        catch (Exception e)
            when (e is OperationCanceledException or IOException or ObjectDisposedException) { }
        finally
        {
            CloseSocket(error);
        }
    }

    /// <summary>Dispatches one frame. Returns false when the read loop must stop.</summary>
    private bool HandleFrame(byte type, ushort channelId, ReadOnlySequence<byte> payload)
    {
        if (type == FrameType.Heartbeat)
            return true;
        if (channelId == 0)
        {
            if (type != FrameType.Method)
                throw new AmqpProtocolException($"Unexpected frame type {type} on channel 0");
            return WithContiguous(payload, this, static (span, self) =>
                self.HandleConnectionMethod(span)
            );
        }
        AmqpChannel? channel = GetChannel(channelId);
        if (channel is null)
            return true; // Frames for a channel the client already closed
        if (type == FrameType.Body)
        {
            channel.HandleBody(payload);
            return true;
        }
        return WithContiguous(payload, (channel, type), static (span, s) =>
        {
            if (s.type == FrameType.Method)
                s.channel.HandleMethod(span);
            else if (s.type == FrameType.Header)
                s.channel.HandleHeader(span);
            else
                throw new AmqpProtocolException(
                    $"Unexpected frame type {s.type} on channel {s.channel.Id}"
                );
            return true;
        });
    }

    private delegate bool SpanFunc<TState>(ReadOnlySpan<byte> span, TState state);

    private static bool WithContiguous<TState>(
        ReadOnlySequence<byte> payload,
        TState state,
        SpanFunc<TState> func
    )
    {
        if (payload.IsSingleSegment)
            return func(payload.FirstSpan, state);
        byte[] rented = Pool.Rent((int)payload.Length);
        try
        {
            payload.CopyTo(rented);
            return func(rented.AsSpan(0, (int)payload.Length), state);
        }
        finally
        {
            Pool.Return(rented);
        }
    }

    internal bool HandleConnectionMethod(ReadOnlySpan<byte> payload)
    {
        var reader = new WireReader(payload);
        uint method = reader.ReadUInt32();
        switch (method)
        {
            case Method.ConnectionClose:
                ushort code = reader.ReadUInt16();
                string text = reader.ReadShortString();
                ushort classId = reader.ReadUInt16();
                ushort methodId = reader.ReadUInt16();
                Shutdown(new ConnectionClosedException(code, text, classId, methodId), drain: true);
                return false;
            case Method.ConnectionCloseOk:
                _closeOk.TrySetResult();
                return true;
            case Method.ConnectionBlocked:
                RaiseBlocked(reader.Remaining > 0 ? reader.ReadShortString() : "");
                return true;
            case Method.ConnectionUnblocked:
                RaiseUnblocked();
                return true;
            case Method.ConnectionUpdateSecretOk:
                TaskCompletionSource? ok = _updateSecretOk;
                if (++_updateSecretOksRead >= (long?)ok?.Task.AsyncState)
                    ok!.TrySetResult();
                return true;
            default:
                throw new AmqpProtocolException(
                    $"Unexpected method {Method.Name(method)} on channel 0"
                );
        }
    }

    /// <summary>
    /// Sends heartbeats when idle and closes the connection when the broker is silent for 2
    /// intervals.
    /// </summary>
    private async Task HeartbeatLoopAsync()
    {
        long intervalMs = (long)Heartbeat.TotalMilliseconds;
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(intervalMs / 2));
        Task heartbeat = Task.CompletedTask;
        try
        {
            while (await timer.WaitForNextTickAsync(_shutdown.Token).ConfigureAwait(false))
            {
                long now = Environment.TickCount64;
                if (now - Volatile.Read(ref _lastReadTicks) > 2 * intervalMs)
                {
                    Shutdown(
                        new ConnectionClosedException(
                            $"No data from {_options.Host} for {2 * Heartbeat.TotalSeconds}s (missed heartbeats)"
                        )
                    );
                    return;
                }
                // Not awaited: a publisher blocked on backpressure holds the write lock, and the
                // dead-peer check above must keep running.
                if (
                    heartbeat.IsCompleted
                    && now - Volatile.Read(ref _lastWriteTicks) >= intervalMs / 2
                )
                    heartbeat = SendHeartbeatAsync();
            }
        }
        catch (OperationCanceledException)
        {
            // The connection is closed; Shutdown already recorded why.
        }
        finally
        {
            await heartbeat.ConfigureAwait(false);
        }
    }

    private async Task SendHeartbeatAsync()
    {
        try
        {
            await WriteAsync(
                    0,
                    static (output, _) => FrameWriter.WriteHeartbeat(output),
                    _shutdown.Token
                )
                .ConfigureAwait(false);
        }
        catch (Exception e) when (e is OperationCanceledException or AmqpException)
        {
            // The connection is closed; Shutdown already recorded why.
        }
    }

    private async Task HandshakeAsync(CancellationToken cancellationToken)
    {
        uint expected = Method.ConnectionStart;
        try
        {
            await _stream
                .WriteAsync(ProtocolHeader.ToArray(), cancellationToken)
                .ConfigureAwait(false);
            byte[] start = await ReadHandshakeMethodAsync(expected, cancellationToken)
                .ConfigureAwait(false);
            ServerProperties = ParseStart(start);
            expected = Method.ConnectionTune;
            await WriteHandshakeAsync(BuildStartOk(), cancellationToken).ConfigureAwait(false);

            byte[] tune = await ReadHandshakeMethodAsync(expected, cancellationToken)
                .ConfigureAwait(false);
            Negotiate(tune);
            expected = Method.ConnectionOpenOk;
            await WriteHandshakeAsync(BuildTuneOkAndOpen(), cancellationToken)
                .ConfigureAwait(false);
            await ReadHandshakeMethodAsync(expected, cancellationToken).ConfigureAwait(false);
        }
        catch (IOException e)
        {
            // On Windows a cancelled socket read fails with IOException, not the cancellation.
            cancellationToken.ThrowIfCancellationRequested();
            throw new ConnectionClosedException(
                $"Handshake with {_options.Host} failed (expected {Method.Name(expected)}): "
                    + $"{e.Message.TrimEnd('.')}. "
                    + "Wrong vhost, bad credentials, TLS mismatch or frame_max too low?",
                e
            );
        }
        _channels = new AmqpChannel?[ChannelMax + 1];
    }

    private async ValueTask WriteHandshakeAsync(
        ArrayBufferWriter<byte> frames,
        CancellationToken cancellationToken
    )
    {
        await _stream.WriteAsync(frames.WrittenMemory, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Limit before frame_max is negotiated, so a bad peer can't make the client buffer gigabytes.
    /// </summary>
    private const uint HandshakeFrameMax = 131_072;

    private async Task<byte[]> ReadHandshakeMethodAsync(
        uint expected,
        CancellationToken cancellationToken
    )
    {
        while (true)
        {
            ReadResult result = await _reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            ReadOnlySequence<byte> buffer = result.Buffer;
            if (expected == Method.ConnectionStart && buffer.Length >= ProtocolHeader.Length)
            {
                byte[] header = buffer.Slice(0, ProtocolHeader.Length).ToArray();
                if (header.AsSpan().StartsWith("AMQP"u8))
                    throw new AmqpProtocolException(
                        $"{_options.Host} refused the AMQP 0-9-1 protocol header and answered "
                            + $"with protocol header AMQP {header[4]} {header[5]} {header[6]} "
                            + $"{header[7]}"
                    );
            }
            if (
                FrameReader.TryRead(
                    ref buffer,
                    HandshakeFrameMax,
                    out byte type,
                    out _,
                    out ReadOnlySequence<byte> payload
                )
            )
            {
                byte[] bytes = payload.ToArray();
                _reader.AdvanceTo(buffer.Start);
                if (type == FrameType.Heartbeat)
                    continue;
                uint method =
                    bytes.Length >= 4
                        ? (uint)(bytes[0] << 24 | bytes[1] << 16 | bytes[2] << 8 | bytes[3])
                        : 0;
                if (method == expected)
                    return bytes;
                if (method == Method.ConnectionClose)
                    throw HandshakeClosed(bytes);
                throw new AmqpProtocolException(
                    $"Expected {Method.Name(expected)} in handshake, got {Method.Name(method)}"
                );
            }
            _reader.AdvanceTo(buffer.Start, buffer.End);
            if (result.IsCompleted)
                throw new EndOfStreamException("Connection closed by the peer");
        }
    }

    private static ConnectionClosedException HandshakeClosed(byte[] payload)
    {
        var reader = new WireReader(payload.AsSpan(4));
        ushort code = reader.ReadUInt16();
        string text = reader.ReadShortString();
        return new ConnectionClosedException(code, text, reader.ReadUInt16(), reader.ReadUInt16());
    }

    private static Dictionary<string, object?> ParseStart(byte[] payload)
    {
        var reader = new WireReader(payload.AsSpan(4));
        reader.ReadUInt8(); // version major
        reader.ReadUInt8(); // version minor
        Dictionary<string, object?> properties = reader.ReadTable();
        string mechanisms = reader.ReadLongString();
        if (!mechanisms.Split(' ').AsSpan().Contains("PLAIN"))
            throw new AmqpException(
                $"Broker does not support PLAIN authentication, only: {mechanisms}"
            );
        return properties;
    }

    private ArrayBufferWriter<byte> BuildStartOk()
    {
        var clientProperties = new Dictionary<string, object?>
        {
            ["product"] = "CloudAMQP.AmqpClient",
            ["version"] = typeof(AmqpConnection)
                .Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()
                ?.InformationalVersion
                ?? "0",
            ["platform"] = $".NET {Environment.Version}",
            ["information"] = "https://github.com/cloudamqp/amqp-client.net",
            ["connection_name"] = _options.ConnectionName ?? AppDomain.CurrentDomain.FriendlyName,
            ["capabilities"] = new Dictionary<string, object?>
            {
                ["authentication_failure_close"] = true,
                ["publisher_confirms"] = true,
                ["consumer_cancel_notify"] = true,
                ["exchange_exchange_bindings"] = true,
                ["basic.nack"] = true,
                ["connection.blocked"] = true,
                ["per_consumer_qos"] = true,
            },
        };
        int userLength = Encoding.UTF8.GetByteCount(_options.User);
        byte[] response = new byte[2 + userLength + Encoding.UTF8.GetByteCount(_options.Password)];
        Encoding.UTF8.GetBytes(_options.User, response.AsSpan(1));
        Encoding.UTF8.GetBytes(_options.Password, response.AsSpan(2 + userLength));
        int size = FieldTable.Size(clientProperties) + 1 + 5 + 4 + response.Length + 1 + 5;
        var output = new ArrayBufferWriter<byte>(FrameType.Overhead + 4 + size);
        var w = new WireWriter(FrameWriter.BeginMethod(output, 0, Method.ConnectionStartOk, size));
        w.WriteTable(clientProperties);
        w.WriteShortString("PLAIN");
        w.WriteLongString(response);
        w.WriteShortString("en_US");
        FrameWriter.Finish(output, size);
        return output;
    }

    private void Negotiate(byte[] tune)
    {
        var reader = new WireReader(tune.AsSpan(4));
        int channelMax = reader.ReadUInt16();
        int frameMax = (int)Math.Min(reader.ReadUInt32(), int.MaxValue);
        if (frameMax is > 0 and < 4096)
            throw new AmqpProtocolException(
                $"The broker's frame_max {frameMax} is below the AMQP minimum of 4096"
            );
        int heartbeat = reader.ReadUInt16();
        ChannelMax = NegotiateValue(
            channelMax == 0 ? ushort.MaxValue : channelMax,
            _options.ChannelMax
        );
        FrameMax = NegotiateValue(frameMax, _options.FrameMax);
        Heartbeat = TimeSpan.FromSeconds(
            _options.Heartbeat?.TotalSeconds switch
            {
                null => heartbeat,
                0 => 0,
                double wanted => NegotiateValue(heartbeat, (int)wanted),
            }
        );
    }

    /// <summary>The smaller value, where 0 means no limit.</summary>
    private static int NegotiateValue(int server, int client) =>
        server == 0 ? client
        : client == 0 ? server
        : Math.Min(server, client);

    private ArrayBufferWriter<byte> BuildTuneOkAndOpen()
    {
        var output = new ArrayBufferWriter<byte>(256);
        var w = new WireWriter(FrameWriter.BeginMethod(output, 0, Method.ConnectionTuneOk, 8));
        w.WriteUInt16((ushort)ChannelMax);
        w.WriteUInt32((uint)FrameMax);
        w.WriteUInt16((ushort)Heartbeat.TotalSeconds);
        FrameWriter.Finish(output, 8);
        int size =
            WireWriter.ShortStringSize(_options.VirtualHost, nameof(_options.VirtualHost)) + 2;
        w = new WireWriter(FrameWriter.BeginMethod(output, 0, Method.ConnectionOpen, size));
        w.WriteShortString(_options.VirtualHost);
        w.WriteUInt8(0); // reserved capabilities
        w.WriteUInt8(0); // reserved insist
        FrameWriter.Finish(output, size);
        return output;
    }
}
