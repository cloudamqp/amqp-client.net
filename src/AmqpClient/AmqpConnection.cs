using System;
using System.Buffers;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.IO.Pipelines;
using System.Linq;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using CloudAMQP.Amqp.Protocol;

namespace CloudAMQP.Amqp;

/// <summary>A low-level AMQP 0-9-1 connection. It does not reconnect.</summary>
/// <remarks>
/// Each method maps to 1 AMQP method. Use <see cref="AmqpClient"/> for automatic recovery and a
/// higher-level API. All members are thread safe.
/// </remarks>
/// <example>
/// Connect, open a channel, declare a queue, publish a message and consume it:
/// <code language="csharp">
/// await using AmqpConnection conn = await AmqpConnection.ConnectAsync("amqp://localhost");
/// AmqpChannel ch = await conn.OpenChannelAsync();
///
/// QueueDeclareResult q = await ch.QueueDeclareAsync();
/// await ch.BasicPublishConfirmAsync("hello"u8.ToArray(), exchange: "", routingKey: q.QueueName);
///
/// await ch.BasicQosAsync(prefetchCount: 100);
/// AmqpConsumer consumer = await ch.BasicConsumeAsync(q.QueueName);
/// await foreach (Message m in consumer.ReadAllAsync())
///     await m.AckAsync();
/// </code>
/// </example>
public sealed partial class AmqpConnection : IAsyncDisposable
{
    private readonly ConnectionOptions _options;
    private readonly Socket _socket;
    private readonly Stream _stream;
    private readonly PipeReader _reader;
    private readonly Pipe _outgoing;
    private readonly object _writeGate = new();
    private readonly object _channelsLock = new();
    private Task _pendingFlush = Task.CompletedTask;
    private readonly CancellationTokenSource _shutdown = new();
    private readonly CancellationTokenSource _handlerStop = new();
    private readonly CancellationToken _handlerToken;
    private readonly TaskCompletionSource _completion = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private readonly TaskCompletionSource _closeOk = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private AmqpChannel?[] _channels = [];
    private Exception? _closeReason;
    private Task _readLoop = Task.CompletedTask;
    private Task _writeLoop = Task.CompletedTask;
    private Task _heartbeatLoop = Task.CompletedTask;
    private Task _eventLoop = Task.CompletedTask;
    private Task? _lateEvents;
    private readonly Channel<Func<CancellationToken, Task>> _events = Channel.CreateUnbounded<
        Func<CancellationToken, Task>
    >(new UnboundedChannelOptions { SingleReader = true });
    private long _lastReadTicks;
    private long _lastWriteTicks;
    private volatile bool _blocked;
    private TaskCompletionSource? _unblocked; // While blocked; completes on unblock or close
    private int _closeStarted;
    private bool _closeSent; // Under the write gate

    private AmqpConnection(ConnectionOptions options, Socket socket, Stream stream)
    {
        _completion.Task.ObserveFault();
        _handlerToken = _handlerStop.Token;
        _options = options;
        _socket = socket;
        _stream = stream;
        _reader = PipeReader.Create(
            stream,
            new StreamPipeReaderOptions(
                bufferSize: 65_536,
                minimumReadSize: 16_384,
                leaveOpen: true
            )
        );
        _outgoing = new Pipe(
            new PipeOptions(
                pauseWriterThreshold: options.MaxPendingWriteBytes,
                resumeWriterThreshold: options.MaxPendingWriteBytes / 2,
                minimumSegmentSize: 16_384,
                useSynchronizationContext: false
            )
        );
    }

    /// <summary>
    /// Server properties from <c>connection.start</c>, for example product and version.
    /// </summary>
    public IReadOnlyDictionary<string, object?> ServerProperties { get; private set; } =
        new Dictionary<string, object?>();

    /// <summary>Negotiated maximum frame size in bytes.</summary>
    public int FrameMax { get; private set; }

    /// <summary>Negotiated maximum channel ID.</summary>
    public int ChannelMax { get; private set; }

    /// <summary>Negotiated heartbeat interval. Zero means off.</summary>
    public TimeSpan Heartbeat { get; private set; }

    /// <summary>The settings this connection uses.</summary>
    public ConnectionOptions Options => _options;

    /// <summary>True once the connection is closed for any reason.</summary>
    public bool IsClosed => Volatile.Read(ref _closeReason) is not null;

    /// <summary>
    /// True while the broker blocks publishing, for example on low disk or memory.
    /// </summary>
    public bool IsBlocked => _blocked;

    /// <summary>
    /// Waits while the broker blocks the connection (<see cref="IsBlocked"/>). Completes at once
    /// when the connection is not blocked.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <see cref="AmqpClient"/> waits here before each publish.
    /// <see cref="AmqpChannel.BasicPublishAsync"/> does not wait.
    /// </para>
    /// <para>
    /// While blocked, RabbitMQ stops reading from the connection, so a publish stays in the write
    /// buffer, and then waits for the socket once more than
    /// <see cref="ConnectionOptions.MaxPendingWriteBytes"/> are not sent. Call this first to wait
    /// before the message is buffered, for example to cancel it.
    /// </para>
    /// </remarks>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>
    /// A task that completes when the connection is not blocked, or when the connection closes.
    /// </returns>
    /// <exception cref="OperationCanceledException">
    /// <paramref name="cancellationToken"/> was cancelled during the wait.
    /// </exception>
    public Task WaitWhileBlockedAsync(CancellationToken cancellationToken = default) =>
        Volatile.Read(ref _unblocked) is { } unblocked
            ? unblocked.Task.WaitAsync(cancellationToken)
            : Task.CompletedTask;

    /// <summary>
    /// Completes when the connection closes. Faults with <see cref="ConnectionClosedException"/>
    /// unless the client closed it.
    /// </summary>
    /// <remarks>
    /// Reading it is optional. An unread fault does not reach
    /// <see cref="TaskScheduler.UnobservedTaskException"/>.
    /// </remarks>
    public Task Completion => _completion.Task;

    /// <summary>
    /// Raised when the broker blocks publishing. The first argument is the reason.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The handlers run on the event loop of the connection. The event loop runs the handlers of
    /// <see cref="Blocked"/>, <see cref="Unblocked"/>, <see cref="AmqpChannel.MessageReturned"/>
    /// and <see cref="AmqpChannel.Closed"/> one at a time, in the order the broker sent the frames,
    /// on the thread pool. It awaits the task of each handler before it runs the next one, and runs
    /// the handlers of one event in the order they subscribed. A handler whose task does not
    /// complete holds up the later events of this connection, and the confirms on every channel
    /// that has a return queued behind it. So a handler must not await a confirm of a channel of
    /// the same connection, or another event of it: they can wait for the handler.
    /// </para>
    /// <para>
    /// The token of a handler is cancelled when the connection has closed. Pass it on to what the
    /// handler awaits, so that a close of the connection releases the handler. The close does not
    /// wait for the handlers: the token releases them on the thread pool, and
    /// <see cref="CloseAsync"/> can return and <see cref="Completion"/> can complete while a
    /// handler still runs. A handler that runs after the connection has closed gets a token that
    /// is already cancelled. Expect that in a <see cref="AmqpChannel.Closed"/> handler when the
    /// connection closes. The token can be used after <see cref="DisposeAsync"/> too.
    /// </para>
    /// <para>
    /// An exception from a handler, thrown or in its task, does not stop the later handlers and
    /// events. It is logged to <see cref="ConnectionOptions.Logger"/>, or written to
    /// <see cref="Trace"/> when no logger is set, and so is an exception from a callback that a
    /// handler registered on its token. A handler that is cancelled through its token is not
    /// reported. The loop ends after the connection is closed and the queued events have run.
    /// </para>
    /// </remarks>
    public event Func<string, CancellationToken, Task>? Blocked;

    /// <summary>
    /// Raised when the broker unblocks publishing. Runs on the event loop of the connection, after
    /// the tasks of the <see cref="Blocked"/> handlers have completed.
    /// </summary>
    public event Func<CancellationToken, Task>? Unblocked;

    /// <summary>
    /// Connects to the broker at <paramref name="uri"/>, for example
    /// <c>amqp://guest:guest@localhost/</c>.
    /// </summary>
    /// <param name="uri">
    /// An <c>amqp://</c> or <c>amqps://</c> URI. <see cref="ConnectionOptions.Parse"/> lists the
    /// query parameters.
    /// </param>
    /// <param name="cancellationToken">Cancels the connect.</param>
    /// <returns>The open connection.</returns>
    /// <inheritdoc cref="ConnectAsync(ConnectionOptions, CancellationToken)" path="/remarks"/>
    /// <inheritdoc cref="ConnectAsync(ConnectionOptions, CancellationToken)" path="/exception"/>
    public static Task<AmqpConnection> ConnectAsync(
        string uri,
        CancellationToken cancellationToken = default
    ) => ConnectAsync(ConnectionOptions.Parse(uri), cancellationToken);

    /// <summary>Connects to the broker with <paramref name="options"/>.</summary>
    /// <param name="options">The connection settings.</param>
    /// <param name="cancellationToken">Cancels the connect.</param>
    /// <returns>The open connection.</returns>
    /// <remarks>
    /// A failed connect throws the exception of its cause. <c>catch (AmqpException)</c> covers
    /// <see cref="ConnectionClosedException"/>, <see cref="TlsAuthenticationException"/> and
    /// <see cref="AmqpProtocolException"/>. It does not cover <see cref="SocketException"/>,
    /// <see cref="TimeoutException"/> and <see cref="OperationCanceledException"/>.
    /// </remarks>
    /// <exception cref="SocketException">
    /// The host name does not resolve, or the host refuses the TCP connection.
    /// </exception>
    /// <exception cref="TimeoutException">
    /// The TCP connect, the TLS handshake and the AMQP handshake together took longer than
    /// <see cref="ConnectionOptions.ConnectTimeout"/>, for example when a firewall drops the
    /// packets.
    /// </exception>
    /// <exception cref="ConnectionClosedException">
    /// The broker closed the connection during the handshake.
    /// <see cref="ConnectionClosedException.ReplyCode"/> is 403 (ACCESS_REFUSED) when the broker
    /// refuses the user or the password, and 530 (NOT_ALLOWED) when the vhost does not exist or the
    /// user has no access to it. It is 0 when the connection closed without a reason from the
    /// broker, for example when a TLS port gets a connection without TLS.
    /// </exception>
    /// <exception cref="TlsAuthenticationException">
    /// The TLS handshake failed, for example because the broker's certificate is not valid. It
    /// derives from <see cref="ConnectionClosedException"/>.
    /// </exception>
    /// <exception cref="AmqpProtocolException">
    /// The peer does not answer like an AMQP 0-9-1 broker, for example with another protocol
    /// version or with a frame_max below 4096.
    /// </exception>
    /// <exception cref="AmqpException">
    /// The broker does not offer the PLAIN authentication mechanism.
    /// </exception>
    /// <exception cref="OperationCanceledException">
    /// <paramref name="cancellationToken"/> was cancelled.
    /// </exception>
    /// <exception cref="ArgumentException">The URI or an option is not valid.</exception>
    public static async Task<AmqpConnection> ConnectAsync(
        ConnectionOptions options,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(options.ConnectTimeout);
        Socket socket = CreateSocket(options);
        Stream? stream = null;
        try
        {
            await socket
                .ConnectAsync(options.Host, options.Port, timeout.Token)
                .ConfigureAwait(false);
            stream = new NetworkStream(socket, ownsSocket: true);
            if (options.Tls)
                stream = await AuthenticateTlsAsync(stream, options, timeout.Token)
                    .ConfigureAwait(false);
            var connection = new AmqpConnection(options, socket, stream);
            await connection.HandshakeAsync(timeout.Token).ConfigureAwait(false);
            connection.Start();
            return connection;
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            Dispose(socket, stream);
            throw new TimeoutException(
                $"Could not connect to {options} within {options.ConnectTimeout.TotalSeconds}s"
            );
        }
        catch
        {
            Dispose(socket, stream);
            throw;
        }
    }

    private static void Dispose(Socket socket, Stream? stream)
    {
        stream?.Dispose();
        socket.Dispose();
    }

    private static Socket CreateSocket(ConnectionOptions options)
    {
        var socket = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        if (options.Keepalive is not var (idle, interval, count))
            return socket;
        try
        {
            socket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, true);
            socket.SetSocketOption(
                SocketOptionLevel.Tcp,
                SocketOptionName.TcpKeepAliveTime,
                (int)idle.TotalSeconds
            );
            socket.SetSocketOption(
                SocketOptionLevel.Tcp,
                SocketOptionName.TcpKeepAliveInterval,
                (int)interval.TotalSeconds
            );
            socket.SetSocketOption(
                SocketOptionLevel.Tcp,
                SocketOptionName.TcpKeepAliveRetryCount,
                count
            );
        }
        catch
        {
            socket.Dispose();
            throw;
        }
        return socket;
    }

    private static async Task<Stream> AuthenticateTlsAsync(
        Stream stream,
        ConnectionOptions options,
        CancellationToken cancellationToken
    )
    {
        var ssl = new SslStream(stream, leaveInnerStreamOpen: false);
        RemoteCertificateValidationCallback? validate = options.CertificateValidation;
        string? refused = null;
#pragma warning disable CA5359 // Skipping verification is opt-in: VerifyPeer = false
        var auth = new SslClientAuthenticationOptions
        {
            TargetHost = options.Host,
            ClientCertificates = options.ClientCertificates,
            RemoteCertificateValidationCallback =
                validate is null && !options.VerifyPeer
                    ? static (_, _, _, _) => true
                    : (sender, certificate, chain, errors) =>
                    {
                        bool accepted = validate?.Invoke(sender, certificate, chain, errors)
                            ?? errors == SslPolicyErrors.None;
                        if (!accepted)
                            refused =
                                (
                                    validate is null
                                        ? $"{errors}"
                                        : $"refused by CertificateValidation, policy errors {errors}"
                                )
                                + (
                                    chain is { ChainStatus: { Length: > 0 } status }
                                        ? $" ({string.Join(", ", status.Select(s => s.Status))})"
                                        : ""
                                )
                                + (
                                    certificate is X509Certificate2 cert
                                        ? $"; certificate {cert.Subject}, expires {cert.NotAfter.ToUniversalTime():u}"
                                        : ""
                                );
                        return accepted;
                    },
        };
#pragma warning restore CA5359
        try
        {
            await ssl.AuthenticateAsClientAsync(auth, cancellationToken).ConfigureAwait(false);
        }
        catch (IOException e)
        {
            // On Windows a cancelled socket read fails with IOException, not the cancellation.
            cancellationToken.ThrowIfCancellationRequested();
            throw new ConnectionClosedException(
                $"Connection to {options.Host} closed during the TLS handshake: {e.Message}",
                e
            );
        }
        catch (AuthenticationException e)
        {
            throw new TlsAuthenticationException(
                $"TLS handshake with {options.Host} failed: {refused ?? e.Message}",
                e
            );
        }
        return ssl;
    }

    private void Start()
    {
        _lastReadTicks = Environment.TickCount64;
        _lastWriteTicks = Environment.TickCount64;
        _eventLoop = Task.Run(EventLoopAsync);
        _readLoop = Task.Run(ReadLoopAsync);
        _writeLoop = Task.Run(WriteLoopAsync);
        if (Heartbeat > TimeSpan.Zero)
            _heartbeatLoop = Task.Run(HeartbeatLoopAsync);
    }

    /// <summary>Opens a new channel with the lowest free ID.</summary>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>The open channel.</returns>
    /// <exception cref="AmqpException">All channels are in use.</exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public async Task<AmqpChannel> OpenChannelAsync(CancellationToken cancellationToken = default)
    {
        AmqpChannel channel = AllocateChannel();
        try
        {
            await channel.OpenAsync(cancellationToken).ConfigureAwait(false);
            return channel;
        }
        catch when (!channel.IsClosed)
        {
            ReleaseChannel(channel);
            throw;
        }
    }

    private AmqpChannel AllocateChannel()
    {
        lock (_channelsLock)
        {
            ThrowIfClosed();
            for (int id = 1; id < _channels.Length; id++)
            {
                if (_channels[id] is null)
                {
                    var channel = new AmqpChannel(this, (ushort)id);
                    _channels[id] = channel;
                    return channel;
                }
            }
        }
        throw new AmqpException($"All {ChannelMax} channels are in use");
    }

    internal void ReleaseChannel(AmqpChannel channel)
    {
        lock (_channelsLock)
        {
            if (ReferenceEquals(_channels[channel.Id], channel))
                _channels[channel.Id] = null;
        }
    }

    internal AmqpChannel? GetChannel(ushort id)
    {
        AmqpChannel?[] channels = Volatile.Read(ref _channels);
        return id < channels.Length ? channels[id] : null;
    }

    /// <summary>
    /// Sends <c>connection.update-secret</c>, for example to refresh an OAuth token.
    /// </summary>
    /// <remarks>One call runs at a time. A second call waits for the first.</remarks>
    /// <param name="secret">The new password or token.</param>
    /// <param name="reason">Reason for the update, sent to the broker.</param>
    /// <param name="cancellationToken">Cancels the wait for the reply.</param>
    /// <returns>
    /// A task that completes when the broker sends <c>connection.update-secret-ok</c>.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// <paramref name="secret"/> or <paramref name="reason"/> is null,
    /// <paramref name="reason"/> is longer than 255 UTF-8 bytes, or the method does not fit in 1
    /// frame.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    /// <exception cref="AmqpProtocolException">
    /// The connection closed because of a protocol error while the call waited for the reply.
    /// </exception>
    public async Task UpdateSecretAsync(
        string secret,
        string reason,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(secret);
        ArgumentNullException.ThrowIfNull(reason);
        await _updateSecretLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await UpdateSecretCoreAsync(secret, reason, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _updateSecretOk?.Task.ObserveFault();
            _updateSecretLock.Release();
        }
    }

    private async Task UpdateSecretCoreAsync(
        string secret,
        string reason,
        CancellationToken cancellationToken
    )
    {
        var ok = new TaskCompletionSource(
            _updateSecretsSent + 1,
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        _updateSecretOk = ok;
        int size =
            WireWriter.LongStringSize(secret) + WireWriter.ShortStringSize(reason, nameof(reason));
        if (FrameMax > 0 && size + 4 + FrameType.Overhead > FrameMax)
            throw new ArgumentException(
                $"The secret is {size} bytes with the reason, more than frame_max {FrameMax}",
                nameof(secret)
            );
        await WriteAsync(
                (connection: this, secret, reason, size),
                static (output, s) =>
                {
                    var w = new WireWriter(
                        FrameWriter.BeginMethod(output, 0, Method.ConnectionUpdateSecret, s.size)
                    );
                    w.WriteLongString(s.secret);
                    w.WriteShortString(s.reason);
                    FrameWriter.Finish(output, s.size);
                    s.connection._updateSecretsSent++;
                },
                cancellationToken
            )
            .ConfigureAwait(false);
        try
        {
            await ok.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ok.Task.IsCompletedSuccessfully) { }
    }

    // Its AsyncState is the number of the request it waits for. The read loop counts the replies
    // and skips those to earlier requests, whose callers cancelled.
    private TaskCompletionSource? _updateSecretOk;
    private long _updateSecretsSent;
    private long _updateSecretOksRead;

    // One update-secret at a time: the broker's reply carries nothing to match it to a request
    private readonly SemaphoreSlim _updateSecretLock = new(1, 1);

    /// <summary>
    /// The time limit of <see cref="CloseAsync"/>, and of the close after a protocol error, for the
    /// write of <c>connection.close</c> and the wait for close-ok together. Tests change it.
    /// </summary>
    internal TimeSpan CloseTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Closes the connection. Sends <c>connection.close</c>, waits for the broker's close-ok and
    /// then closes the socket.
    /// </summary>
    /// <remarks>
    /// The wait is at most 5 seconds in total, also when the write buffer is full. Once
    /// <c>connection.close</c> is sent, every send on the connection and its channels throws
    /// <see cref="ConnectionClosedException"/>. A second call during the close sends nothing and
    /// waits for the close-ok too.
    /// </remarks>
    /// <param name="reason">Reply text of <c>connection.close</c>.</param>
    /// <param name="code">Reply code of <c>connection.close</c>.</param>
    /// <param name="cancellationToken">
    /// Ends the wait for the broker early, like the time limit: the socket closes at once and the
    /// call returns with the connection closed. It does not throw
    /// <see cref="OperationCanceledException"/>.
    /// </param>
    /// <returns>A task that completes when the connection is closed.</returns>
    public async Task CloseAsync(
        string reason = "",
        ushort code = 200,
        CancellationToken cancellationToken = default
    )
    {
        if (IsClosed)
        {
            await _completion
                .Task.ContinueWith(static _ => { }, TaskScheduler.Default)
                .ConfigureAwait(false);
            return;
        }
        int size = 2 + WireWriter.ShortStringSize(reason, nameof(reason)) + 4;
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(CloseTimeout);
        try
        {
            if (Interlocked.Exchange(ref _closeStarted, 1) == 1)
            {
                await _closeOk.Task.WaitAsync(timeout.Token).ConfigureAwait(false);
            }
            else if (!_blocked)
            {
                await WriteCloseAsync(reason, code, size, timeout.Token).ConfigureAwait(false);
                await _closeOk.Task.WaitAsync(timeout.Token).ConfigureAwait(false);
            }
        }
        catch (Exception e) when (e is AmqpException or OperationCanceledException or IOException)
        {
            // The connection is going away either way; close the socket below.
        }
        Shutdown(null);
        await Task.WhenAll(_readLoop, _writeLoop, _heartbeatLoop).ConfigureAwait(false);
        // When the broker closed first, the socket closes after the write loop has drained
        await _completion
            .Task.ContinueWith(static _ => { }, TaskScheduler.Default)
            .ConfigureAwait(false);
    }

    private ValueTask WriteCloseAsync(
        string reason,
        ushort code,
        int size,
        CancellationToken cancellationToken
    ) =>
        WriteAsync(
            (connection: this, reason, code, size),
            static (output, s) =>
            {
                var w = new WireWriter(
                    FrameWriter.BeginMethod(output, 0, Method.ConnectionClose, s.size)
                );
                w.WriteUInt16(s.code);
                w.WriteShortString(s.reason);
                w.WriteUInt32(0);
                FrameWriter.Finish(output, s.size);
                s.connection._closeSent = true;
            },
            cancellationToken
        );

    /// <summary>Closes the connection like <see cref="CloseAsync"/>.</summary>
    /// <returns>A task that completes when the connection is closed.</returns>
    public async ValueTask DisposeAsync()
    {
        await CloseAsync().ConfigureAwait(false);
        _shutdown.Dispose();
    }

    /// <summary>
    /// The one shutdown path. Marks the connection closed, fails every channel and stops the loops.
    /// A null reason means the client closed the connection. With <paramref name="drain"/> the
    /// write loop first sends what is buffered and then close-ok is sent, all within 1 second,
    /// before the socket closes.
    /// </summary>
    internal void Shutdown(Exception? reason, bool drain = false)
    {
        if (!MarkClosed(reason ?? new ConnectionClosedException("Connection closed by the client")))
            return;
        if (drain)
            _ = SendCloseOkAndCloseAsync(reason!);
        else
            CloseSocket(reason);
    }

    /// <summary>
    /// Marks the connection closed, fails every channel and stops the write loop, and leaves the
    /// socket open. Returns false if the connection was already closed.
    /// </summary>
    private bool MarkClosed(Exception closed)
    {
        if (Interlocked.CompareExchange(ref _closeReason, closed, null) is not null)
            return false;
        AmqpChannel?[] channels;
        lock (_channelsLock)
            channels = _channels;
        foreach (AmqpChannel? channel in channels)
            channel?.OnConnectionClosed(closed);
        Interlocked.Exchange(ref _unblocked, null)?.TrySetResult();
        _events.Writer.TryComplete();
        _closeOk.TrySetResult();
        _updateSecretOk?.TrySetException(Closed(closed));
        _outgoing.Writer.CancelPendingFlush();
        _outgoing.Reader.CancelPendingRead();
        return true;
    }

    private static readonly byte[] CloseOkFrame = [1, 0, 0, 0, 0, 0, 4, 0, 10, 0, 51, 0xCE];

    private async Task SendCloseOkAndCloseAsync(Exception reason)
    {
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(1));
        try
        {
            await _writeLoop.WaitAsync(limit.Token).ConfigureAwait(false);
            await _stream.WriteAsync(CloseOkFrame, limit.Token).ConfigureAwait(false);
        }
        catch (Exception e)
            when (e is OperationCanceledException or IOException or ObjectDisposedException) { }
        finally
        {
            CloseSocket(reason);
        }
    }

    private void CloseSocket(Exception? reason)
    {
        _shutdown.Cancel();
        // On the thread pool, so that the close does not wait for the handlers that the token
        // releases. Never disposed: a dispose before the callbacks run would drop them.
        _ = _handlerStop
            .CancelAsync()
            .ContinueWith(
                static (t, s) => ((AmqpConnection)s!).ReportHandlerFailure(t.Exception!),
                this,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted,
                TaskScheduler.Default
            );
        try
        {
            _socket.Shutdown(SocketShutdown.Both);
        }
        catch (Exception e) when (e is SocketException or ObjectDisposedException)
        {
            Trace.WriteLine($"amqp: socket shutdown failed: {e.Message}");
        }
        _stream.Dispose();
        if (reason is null)
            _completion.TrySetResult();
        else
            _completion.TrySetException(reason);
    }

    internal void ThrowIfClosed()
    {
        Exception? reason = Volatile.Read(ref _closeReason);
        if (reason is not null)
            throw Closed(reason);
    }

    internal static Exception Closed(Exception reason) =>
        reason switch
        {
            ConnectionClosedException c when c.ReplyCode != 0 => new ConnectionClosedException(
                c.ReplyCode,
                c.ReplyText,
                c.ClassId,
                c.MethodId
            ),
            AmqpException a => new ConnectionClosedException(a.Message, a),
            _ => new ConnectionClosedException($"Connection closed: {reason.Message}", reason),
        };

    internal Exception? CloseReason => Volatile.Read(ref _closeReason);

    private void RaiseBlocked(string reason)
    {
        Interlocked.CompareExchange(
            ref _unblocked,
            new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            null
        );
        _blocked = true;
        if (IsClosed)
            Interlocked.Exchange(ref _unblocked, null)?.TrySetResult();
        foreach (var handler in Delegate.EnumerateInvocationList(Blocked))
            QueueEvent(token => handler(reason, token));
    }

    private void RaiseUnblocked()
    {
        _blocked = false;
        Interlocked.Exchange(ref _unblocked, null)?.TrySetResult();
        foreach (var handler in Delegate.EnumerateInvocationList(Unblocked))
            QueueEvent(handler);
    }

    /// <summary>
    /// Runs <paramref name="run"/> on the event loop, after the tasks of the events queued before
    /// it have completed. Once the connection is closed and the loop takes no more events, runs it
    /// on the thread pool after the loop has run the queued events. Its token is cancelled when the
    /// connection has closed.
    /// </summary>
    internal void QueueEvent(Func<CancellationToken, Task> run)
    {
        if (_events.Writer.TryWrite(run))
            return;
        lock (_events)
            _lateEvents = (_lateEvents ?? _eventLoop)
                .ContinueWith(
                    _ => RunEventAsync(run),
                    CancellationToken.None,
                    TaskContinuationOptions.None,
                    TaskScheduler.Default
                )
                .Unwrap();
    }

    /// <summary>Completes when the event loop has run every queued event, after the close.</summary>
    internal Task EventLoop => _eventLoop;

    private async Task EventLoopAsync()
    {
        await foreach (
            Func<CancellationToken, Task> run in _events.Reader.ReadAllAsync().ConfigureAwait(false)
        )
            await RunEventAsync(run).ConfigureAwait(false);
    }

    private async Task RunEventAsync(Func<CancellationToken, Task> run)
    {
        try
        {
            await run(_handlerToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (_handlerToken.IsCancellationRequested) { }
#pragma warning disable CA1031 // A handler's exception must not stop the events after it
        catch (Exception e)
#pragma warning restore CA1031
        {
            ReportHandlerFailure(e);
        }
    }

    private void ReportHandlerFailure(Exception e)
    {
        if (_options.Logger is { } logger)
            Log.EventHandlerFailed(logger, e);
        else
            Trace.WriteLine($"amqp: event handler failed: {e}");
    }

    internal static ReadOnlySpan<byte> ProtocolHeader => "AMQP\0\0\x09\x01"u8;

    internal static ArrayPool<byte> Pool => ArrayPool<byte>.Shared;
}
