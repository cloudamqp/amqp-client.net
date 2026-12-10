using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace CloudAMQP.Amqp;

/// <summary>
/// High-level AMQP client. Reconnects automatically and restores the exchanges, queues, bindings
/// and subscriptions declared through it.
/// </summary>
/// <example>
/// <code>
/// await using var client = new AmqpClient("amqp://localhost");
/// await client.StartAsync();
/// var queue = await client.QueueAsync("orders");
/// await queue.SubscribeAsync(async msg => Console.WriteLine(msg.Parse&lt;Order&gt;()));
/// await queue.PublishAsync(new Order(42));
/// </code>
/// </example>
public sealed partial class AmqpClient : IAsyncDisposable
{
    private readonly ConnectionOptions _connectionOptions;
    private readonly ClientOptions _options;
    private readonly ILogger _logger;
    private readonly object _serverPort;
    private readonly object _lock = new();
    private readonly SemaphoreSlim _channelLock = new(1, 1);
    private readonly CancellationTokenSource _stopping = new();
    private TaskCompletionSource<Session> _ready = NewReady();
    private Session? _session;
    private Task _supervisor = Task.CompletedTask;
    private int _started;
    private Task? _start;
    private Task? _stop;
    private Exception? _stopReason;

    /// <summary>
    /// Creates a client for <paramref name="uri"/>. Call <see cref="StartAsync"/> to connect.
    /// </summary>
    /// <param name="uri">
    /// The broker URI, for example <c>amqp://user:password@host:port/vhost</c>. Use
    /// <c>amqps://</c> for TLS.
    /// </param>
    /// <param name="options">Settings for the client. Null uses the defaults.</param>
    /// <exception cref="ArgumentNullException"><paramref name="uri"/> is null.</exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="uri"/> is not a valid AMQP URI, or an option is not valid.
    /// </exception>
    public AmqpClient(string uri, ClientOptions? options = null)
        : this(ConnectionOptions.Parse(uri), options) { }

    /// <summary>Creates a client. Call <see cref="StartAsync"/> to connect.</summary>
    /// <param name="connectionOptions">The broker to connect to, and how.</param>
    /// <param name="options">Settings for the client. Null uses the defaults.</param>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="connectionOptions"/> is null.
    /// </exception>
    /// <exception cref="ArgumentException">An option is not valid.</exception>
    public AmqpClient(ConnectionOptions connectionOptions, ClientOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(connectionOptions);
        connectionOptions.Validate();
        _serverPort = connectionOptions.Port;
        _options = options ?? new ClientOptions();
        _options.Validate();
        _logger = _options.Logger ?? NullLogger.Instance;
        _connectionOptions = connectionOptions with
        {
            Logger = connectionOptions.Logger ?? _options.Logger,
        };
        Codecs = _options.Codecs ?? new MessageCodecs();
        Topology = new Topology(this);
    }

    /// <summary>Serializers and transforms used for publishing and parsing.</summary>
    public MessageCodecs Codecs { get; }

    /// <summary>True while connected.</summary>
    public bool IsConnected => _session is { Connection.IsClosed: false };

    /// <summary>True between <see cref="StartAsync"/> and <see cref="StopAsync"/>.</summary>
    public bool IsStarted => Volatile.Read(ref _started) == 1 && !_stopping.IsCancellationRequested;

    /// <summary>The current low-level connection, or null while disconnected.</summary>
    public AmqpConnection? Connection => _session?.Connection;

    private static TaskCompletionSource<Session> NewReady()
    {
        var ready = new TaskCompletionSource<Session>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        ready.Task.ObserveFault();
        return ready;
    }

    /// <summary>
    /// Connects, then keeps the connection up in the background. Throws if the first connect fails.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A call after a successful start returns the same task and does nothing more.
    /// </para>
    /// <para>
    /// The first connect is not tried again: it throws the exception of its cause, and
    /// <see cref="StartAsync"/> can be called again. After the first connect, the client retries
    /// all of these failures. <c>catch (AmqpException)</c> covers
    /// <see cref="ConnectionClosedException"/>, <see cref="TlsAuthenticationException"/> and
    /// <see cref="AmqpProtocolException"/>. It does not cover
    /// <see cref="System.Net.Sockets.SocketException"/>, <see cref="TimeoutException"/>,
    /// <see cref="OperationCanceledException"/>, or what
    /// <see cref="ClientOptions.CredentialsProvider"/> throws unless that derives from
    /// <see cref="AmqpException"/>.
    /// </para>
    /// </remarks>
    /// <param name="cancellationToken">Cancels the first connect.</param>
    /// <returns>A task that completes when the client is connected.</returns>
    /// <exception cref="System.Net.Sockets.SocketException">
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
    /// <paramref name="cancellationToken"/> was cancelled, or the client was stopped during the
    /// connect.
    /// </exception>
    /// <exception cref="Exception">
    /// <see cref="ClientOptions.CredentialsProvider"/> threw. The exception is passed on as it is.
    /// </exception>
    public Task StartAsync(CancellationToken cancellationToken = default)
    {
        lock (_lock)
        {
            if (_start is not null)
                return _start;
            Task start = StartCoreAsync(cancellationToken);
            // A start that failed before its first await has already cleared _start
            if (!start.IsFaulted && !start.IsCanceled)
                _start = start;
            return start;
        }
    }

    private async Task StartCoreAsync(CancellationToken cancellationToken)
    {
        Volatile.Write(ref _started, 1);
        if (_connectionOptions is { Tls: true, VerifyPeer: false, CertificateValidation: null })
            Log.PeerNotVerified(_logger, _connectionOptions.ToString());
        try
        {
            // StopAsync cancels a first connect that is still in progress
            using var connect = CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken,
                _stopping.Token
            );
            Session session = await ConnectAsync(connect.Token).ConfigureAwait(false);
            _supervisor = Task.Run(() => SuperviseAsync(session), CancellationToken.None);
        }
        catch
        {
            Volatile.Write(ref _started, 0);
            lock (_lock)
                _start = null;
            throw;
        }
    }

    /// <summary>
    /// Stops the subscriptions, closes the connection and stops reconnecting.
    /// </summary>
    /// <remarks>
    /// <para>
    /// First the client cancels the subscriptions. Then it waits up to
    /// <see cref="ClientOptions.StopTimeout"/> for their running handlers, so that the handlers can
    /// ack. That includes the handlers of a subscription that is already stopping, for example
    /// after <see cref="Subscription.CancelAsync"/> or a cancel by the broker. Pending operations
    /// fail, and so does a subscribe from the first call on. Every caller waits for the same stop.
    /// </para>
    /// <para>
    /// A subscription handler that starts the stop is not waited for, and neither are the other
    /// handlers of its subscription. Ack the message first, or the broker delivers it again. When
    /// the stop is already running, a call from a handler, from
    /// <see cref="ClientOptions.OnConnected"/> or from <see cref="ClientOptions.OnFailed"/> returns
    /// at once, because the stop may be waiting for that caller.
    /// </para>
    /// </remarks>
    /// <returns>A task that completes when the connection is closed.</returns>
    public Task StopAsync()
    {
        bool running;
        Task stop;
        lock (_lock)
        {
            running = _stop is not null;
            // Task.Run, so that no part of the stop runs under the lock
            stop = _stop ??= Task.Run(StopCoreAsync);
        }
        return running && !stop.IsCompleted && (Worker.Value is not null || InCallback)
            ? Task.CompletedTask
            : stop;
    }

    private async Task StopCoreAsync()
    {
        try
        {
            await Task.WhenAll(Array.ConvertAll(Topology.Unfinished(), s => s.CancelAsync()))
                .WaitAsync(_options.StopTimeout)
                .ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            Log.StopTimedOut(_logger, _options.StopTimeout);
        }
        // WhenAny ignores the failure of a callback on the token, which is thrown after the cleanup
        Task cancelled = _stopping.CancelAsync();
        await Task.WhenAny(cancelled).ConfigureAwait(false);
        // Inside OnConnected or OnFailed, start or the supervisor waits on this call, so waiting
        // back deadlocks
        bool inCallback = InCallback;
        Task? start;
        lock (_lock)
            start = _start;
        if (start is not null && !inCallback)
        {
            // WhenAny ignores its failure, which already went to the StartAsync caller
            await Task.WhenAny(start).ConfigureAwait(false);
        }
        Session? session = _session;
        if (session is not null)
            await session.Connection.CloseAsync().ConfigureAwait(false);
        _ready.TrySetException(new ConnectionClosedException("The client is stopped"));
        if (!inCallback)
            await _supervisor.ConfigureAwait(false);
        // A reconnect that was past its last cancellation check has set its session only now
        if (_session is { } late && late != session)
            await late.Connection.CloseAsync().ConfigureAwait(false);
        await cancelled.ConfigureAwait(false);
    }

    private readonly AsyncLocal<bool> _inOnFailed = new();

    private bool InCallback => _onConnectedRun.Value?.Value is not null || _inOnFailed.Value;

    /// <summary>
    /// Stops the client like <see cref="StopAsync"/> and releases its resources when the stop is
    /// done.
    /// </summary>
    /// <returns>A task that completes when the client is stopped.</returns>
    public async ValueTask DisposeAsync()
    {
        Task stopped = StopAsync();
        // Not after the await: inside a handler or OnConnected the stop can still be running
        _ = _stop!.ContinueWith(
            _ =>
            {
                _stopping.Dispose();
                _channelLock.Dispose();
                _rpcLock.Dispose();
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default
        );
        await stopped.ConfigureAwait(false);
    }

    private async Task<Session> ConnectAsync(CancellationToken cancellationToken)
    {
        ConnectionOptions connectionOptions = _connectionOptions;
        DateTimeOffset fetched = DateTimeOffset.UtcNow;
        DateTimeOffset? expiresAt = null;
        if (_options.CredentialsProvider is { } provider)
        {
            Credentials credentials = await provider(cancellationToken).ConfigureAwait(false);
            connectionOptions = connectionOptions with
            {
                User = credentials.User,
                Password = credentials.Password,
            };
            expiresAt = credentials.ExpiresAt;
        }
        AmqpConnection connection = await AmqpConnection
            .ConnectAsync(connectionOptions, cancellationToken)
            .ConfigureAwait(false);
        if (expiresAt is { } expires)
            RefreshCredentialsAsync(connection, fetched + (expires - fetched) * 0.8).ObserveFault();
        var session = new Session(connection);
        try
        {
            await Topology.RestoreAsync(session, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await connection
                .CloseAsync(cancellationToken: CancellationToken.None)
                .ConfigureAwait(false);
            throw;
        }
        lock (_lock)
        {
            _session = session;
            _ready.TrySetResult(session);
        }
        Log.Connected(_logger, connectionOptions.ToString());
        await RunOnConnectedAsync(session).ConfigureAwait(false);
        return session;
    }

    /// <summary>
    /// Sends a new password from <see cref="ClientOptions.CredentialsProvider"/> on
    /// <paramref name="connection"/> at <paramref name="refreshAt"/>, and again before each new
    /// password expires, until the connection closes or the client stops.
    /// </summary>
    private async Task RefreshCredentialsAsync(AmqpConnection connection, DateTimeOffset refreshAt)
    {
        using var connected = CancellationTokenSource.CreateLinkedTokenSource(_stopping.Token);
        Task refreshing = RefreshLoopAsync(connected.Token);
        await Task.WhenAny(refreshing, connection.Completion).ConfigureAwait(false);
        await connected.CancelAsync().ConfigureAwait(false);
        await refreshing.ConfigureAwait(false);

        async Task RefreshLoopAsync(CancellationToken cancellationToken)
        {
            DateTimeOffset? next = refreshAt;
            int failures = 0;
            try
            {
                while (next is { } at)
                {
                    TimeSpan wait = at - DateTimeOffset.UtcNow;
                    if (wait > TimeSpan.Zero)
                    {
                        await Task.Delay(
                                wait < TimeSpan.FromDays(1) ? wait : TimeSpan.FromDays(1),
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                        continue;
                    }
                    DateTimeOffset fetched = DateTimeOffset.UtcNow;
                    try
                    {
                        Credentials credentials = await _options
                            .CredentialsProvider!(cancellationToken)
                            .ConfigureAwait(false);
                        next = null;
                        if (credentials.ExpiresAt is { } expires)
                        {
                            if (expires - fetched < TimeSpan.FromSeconds(1))
                                throw new AmqpException(
                                    "CredentialsProvider returned credentials that expire in less than 1 second"
                                );
                            next = fetched + (expires - fetched) * 0.8;
                        }
                        await connection
                            .UpdateSecretAsync(credentials.Password, "Refresh", cancellationToken)
                            .ConfigureAwait(false);
                        failures = 0;
                    }
                    catch (Exception e)
                        when (!cancellationToken.IsCancellationRequested && !connection.IsClosed)
                    {
                        failures++;
                        Log.CredentialsRefreshFailed(_logger, e, failures);
                        next = DateTimeOffset.UtcNow + Backoff(failures);
                    }
                }
            }
            catch (Exception)
                when (cancellationToken.IsCancellationRequested || connection.IsClosed) { }
        }
    }

    // Holds the session whose OnConnected callback the caller runs in. It flows into everything
    // the callback starts, and is emptied when the callback returns.
    private readonly AsyncLocal<StrongBox<Session?>?> _onConnectedRun = new();

    private async Task RunOnConnectedAsync(Session session)
    {
        if (_options.OnConnected is not { } onConnected)
            return;
        var run = new StrongBox<Session?>(session);
        _onConnectedRun.Value = run;
        try
        {
            await onConnected(this, _stopping.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (_stopping.IsCancellationRequested) { }
#pragma warning disable CA1031 // User callback: log and keep the connection
        catch (Exception e)
#pragma warning restore CA1031
        {
            Log.OnConnectedFailed(_logger, e);
        }
        finally
        {
            run.Value = null;
        }
    }

    /// <summary>Waits for the connection to drop, then reconnects with backoff.</summary>
    private async Task SuperviseAsync(Session session)
    {
        int failures = 0;
        while (!_stopping.IsCancellationRequested)
        {
            try
            {
                await session.Connection.Completion.ConfigureAwait(false);
            }
            catch (Exception e) when (e is AmqpException)
            {
                Log.ConnectionLost(_logger, e.Message);
            }
            if (_stopping.IsCancellationRequested)
                return;
            ForgetSession(session);
            Session? next = await ReconnectAsync(failures).ConfigureAwait(false);
            if (next is null)
                return;
            session = next;
        }
    }

    private async Task<Session?> ReconnectAsync(int failures)
    {
        bool tlsFailing = false;
        while (!_stopping.IsCancellationRequested)
        {
            TimeSpan delay = Backoff(failures);
            try
            {
                await Task.Delay(delay, _stopping.Token).ConfigureAwait(false);
                Session session = await ConnectAsync(_stopping.Token).ConfigureAwait(false);
                if (Telemetry.Reconnects.Enabled)
                    Telemetry.Reconnects.Add(1, MetricTags(null));
                return session;
            }
            catch (OperationCanceledException) when (_stopping.IsCancellationRequested)
            {
                return null;
            }
#pragma warning disable CA1031 // An exception that escapes would end the supervisor
            catch (Exception e)
#pragma warning restore CA1031
            {
                failures++;
                if (e is TlsAuthenticationException && !tlsFailing)
                    Log.TlsAuthenticationFailed(_logger, failures, e.Message);
                else if (
                    e
                    is AmqpException
                        or System.Net.Sockets.SocketException
                        or System.IO.IOException
                        or TimeoutException
                )
                    Log.ReconnectFailed(_logger, failures, e.Message);
                else
                    Log.ReconnectFailedUnexpectedly(_logger, e, failures);
                tlsFailing = e is TlsAuthenticationException;
                if (_options.MaxRetries is { } max && failures >= max)
                {
                    Log.GaveUp(_logger, e, failures);
                    var gaveUp = new ConnectionClosedException(
                        $"Gave up after {failures} reconnect attempts",
                        e
                    );
                    Volatile.Write(ref _stopReason, gaveUp);
                    _ready.TrySetException(gaveUp);
                    try
                    {
                        await _stopping.CancelAsync().ConfigureAwait(false);
                    }
                    catch (AggregateException failure)
                    {
                        Log.CancelCallbackFailed(_logger, failure);
                    }
                    foreach (Subscription subscription in Topology.Subscriptions())
                        subscription.Stop(gaveUp);
                    _inOnFailed.Value = true;
                    try
                    {
                        if (_options.OnFailed is { } onFailed)
                            await onFailed(e).ConfigureAwait(false);
                    }
#pragma warning disable CA1031 // User callback: log and finish the stop
                    catch (Exception failure)
#pragma warning restore CA1031
                    {
                        Log.OnFailedFailed(_logger, failure);
                    }
                    return null;
                }
            }
        }
        return null;
    }

    /// <summary>
    /// The wait before a subscription requeues a message whose decode failed for a transient
    /// reason, after the first failure in a row. It doubles with each further failure. Tests
    /// shorten it.
    /// </summary>
    internal TimeSpan DecodeRetryDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>The longest wait of <see cref="DecodeRetryDelay"/>.</summary>
    internal TimeSpan MaxDecodeRetryDelay { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// 75 to 125 % of the doubled delay. Capped, 60 to 100 % of
    /// <see cref="ClientOptions.MaxReconnectDelay"/>.
    /// </summary>
    internal TimeSpan Backoff(long failures)
    {
        double longest = Math.Min(
            _options.ReconnectDelay.TotalMilliseconds * Math.Pow(2, Math.Min(failures, 16)) * 1.25,
            _options.MaxReconnectDelay.TotalMilliseconds
        );
        return TimeSpan.FromMilliseconds(longest * (0.6 + Random.Shared.NextDouble() * 0.4));
    }

    /// <summary>Returns the current session, waiting for a reconnect if needed.</summary>
    private ValueTask<Session> SessionAsync(CancellationToken cancellationToken)
    {
        Session? session = _session;
        if (session is not null && !session.Connection.IsClosed)
            return ValueTask.FromResult(session);
        if (Volatile.Read(ref _started) == 0)
            throw new InvalidOperationException("Call StartAsync before using the client");
        if (!_stopping.IsCancellationRequested)
        {
            // The supervisor waits for OnConnected, so a wait for the next session would never end
            if (_onConnectedRun.Value?.Value is { } own)
                own.Connection.ThrowIfClosed();
            // The supervisor may not have seen the drop yet; don't hand out the closed session
            if (session is not null)
                ForgetSession(session);
            // StopAsync fails only the source it finds, so read it before the check
            Task<Session> ready = _ready.Task;
            if (!_stopping.IsCancellationRequested)
                return new ValueTask<Session>(ready.WaitAsync(cancellationToken));
        }
        throw Volatile.Read(ref _stopReason) is { } reason
            ? new ConnectionClosedException(reason.Message, reason)
            : new ConnectionClosedException("The client is stopped");
    }

    private void ForgetSession(Session closed)
    {
        lock (_lock)
        {
            if (_session != closed)
                return;
            _session = null;
            if (_ready.Task.IsCompletedSuccessfully)
                _ready = NewReady();
        }
    }

    /// <summary>
    /// The channel for declarations and other synchronous calls. Reopened if the broker closed it,
    /// after the wait of <see cref="LowDiskDelayAsync"/>.
    /// </summary>
    private ValueTask<AmqpChannel> OpsChannelAsync(CancellationToken cancellationToken) =>
        ChannelAsync(
            static s => s.Ops,
            static (s, ch) => s.Ops = ch,
            confirm: false,
            cancellationToken
        );

    /// <summary>The confirm channel for publishing.</summary>
    private ValueTask<AmqpChannel> PublishChannelAsync(CancellationToken cancellationToken) =>
        ChannelAsync(
            static s => s.Publish,
            static (s, ch) => s.Publish = ch,
            confirm: true,
            cancellationToken
        );

    private ValueTask<AmqpChannel> ChannelAsync(
        Func<Session, AmqpChannel?> get,
        Action<Session, AmqpChannel> set,
        bool confirm,
        CancellationToken cancellationToken
    )
    {
        Session? session = _session;
        if (session is not null && get(session) is { IsClosed: false } channel)
            return ValueTask.FromResult(channel);
        return OpenChannelAsync(get, set, confirm, cancellationToken);
    }

    private async ValueTask<AmqpChannel> OpenChannelAsync(
        Func<Session, AmqpChannel?> get,
        Action<Session, AmqpChannel> set,
        bool confirm,
        CancellationToken cancellationToken
    )
    {
        Session session = await SessionAsync(cancellationToken).ConfigureAwait(false);
        await LowDiskDelayAsync(get(session), cancellationToken).ConfigureAwait(false);
        await _channelLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (get(session) is { IsClosed: false } existing)
                return existing;
            AmqpChannel channel = await session
                .Connection.OpenChannelAsync(cancellationToken)
                .ConfigureAwait(false);
            if (confirm)
            {
                await channel.ConfirmSelectAsync(cancellationToken).ConfigureAwait(false);
                channel.MessageReturned += (returned, _) =>
                {
                    if (Telemetry.Returns.Enabled)
                        Telemetry.Returns.Add(1, MetricTags(null));
                    if (
                        returned.Properties.Headers?.TryGetValue(PublishIdHeader, out object? id)
                            != true
                        || id is not long publish
                        || !_returns.TryUpdate(
                            publish,
                            new PublishReturnedException(
                                returned.ReplyCode,
                                returned.ReplyText,
                                returned.Exchange,
                                returned.RoutingKey
                            ),
                            null
                        )
                    )
                        Log.MessageReturned(
                            _logger,
                            returned.Exchange,
                            returned.RoutingKey,
                            returned.ReplyCode,
                            returned.ReplyText
                        );
                    return Task.CompletedTask;
                };
            }
            set(session, channel);
            return channel;
        }
        finally
        {
            _channelLock.Release();
        }
    }

    /// <summary>
    /// If LavinMQ closed <paramref name="channel"/> because it is low on disk space, waits until
    /// <see cref="ClientOptions.ReconnectDelay"/> has passed since the close.
    /// </summary>
    private Task LowDiskDelayAsync(AmqpChannel? channel, CancellationToken cancellationToken)
    {
        if (
            channel?.CloseReason is not ChannelClosedException { ReplyCode: 406 } closed
            || !closed.ReplyText.Contains("low on disk space", StringComparison.Ordinal)
        )
            return Task.CompletedTask;
        TimeSpan left =
            _options.ReconnectDelay
            - TimeSpan.FromMilliseconds(Environment.TickCount64 - channel.BrokerCloseTicks);
        return left > TimeSpan.Zero ? Task.Delay(left, cancellationToken) : Task.CompletedTask;
    }

    internal ILogger Logger => _logger;

    /// <summary>The subscription whose worker the caller runs on, or null.</summary>
    internal AsyncLocal<Subscription?> Worker { get; } = new();

    internal CancellationToken StoppingToken => _stopping.Token;

    internal int? MaxRetries => _options.MaxRetries;

    internal sealed class Session(AmqpConnection connection)
    {
        public AmqpConnection Connection { get; } = connection;
        public AmqpChannel? Ops { get; set; }
        public AmqpChannel? Publish { get; set; }
        public RpcClient? Rpc { get; set; }
    }

    internal Topology Topology { get; }
}
