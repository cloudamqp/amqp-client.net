using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace CloudAMQP.Amqp;

/// <summary>
/// RPC calls over direct reply-to (<c>amq.rabbitmq.reply-to</c>): one channel per connection,
/// replies matched to calls by correlation ID.
/// </summary>
internal sealed class RpcClient
{
    public const string ReplyTo = "amq.rabbitmq.reply-to";
    private readonly ConcurrentDictionary<string, TaskCompletionSource<Message>> _pending = new(
        StringComparer.Ordinal
    );

    private RpcClient(AmqpChannel channel) => Channel = channel;

    public AmqpChannel Channel { get; }

    public static async Task<RpcClient> CreateAsync(
        AmqpConnection connection,
        ILogger logger,
        CancellationToken cancellationToken
    )
    {
        AmqpChannel channel = await connection
            .OpenChannelAsync(cancellationToken)
            .ConfigureAwait(false);
        AmqpConsumer consumer = await channel
            .BasicConsumeAsync(ReplyTo, noAck: true, cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        var client = new RpcClient(channel);
        channel.MessageReturned += (returned, _) =>
        {
            if (
                returned.Properties.CorrelationId is { } id
                && client._pending.TryRemove(id, out var call)
            )
                call.TrySetException(
                    new PublishReturnedException(
                        returned.ReplyCode,
                        returned.ReplyText,
                        returned.Exchange,
                        returned.RoutingKey
                    )
                );
            else
                Log.MessageReturned(
                    logger,
                    returned.Exchange,
                    returned.RoutingKey,
                    returned.ReplyCode,
                    returned.ReplyText
                );
            return Task.CompletedTask;
        };
        _ = client.ReceiveAsync(consumer);
        return client;
    }

    private async Task ReceiveAsync(AmqpConsumer consumer)
    {
        Exception error;
        try
        {
            await foreach (Message reply in consumer.ReadAllAsync().ConfigureAwait(false))
            {
                // Replies to calls that timed out have no entry and are dropped.
                if (
                    reply.Properties.CorrelationId is { } id
                    && _pending.TryRemove(id, out var call)
                )
                    call.TrySetResult(reply);
            }
            error = new ChannelClosedException("RPC reply consumer ended");
        }
        catch (AmqpException e)
        {
            error = e;
        }
        foreach (string id in _pending.Keys)
            if (_pending.TryRemove(id, out var call))
                call.TrySetException(error);
    }

    /// <summary>
    /// Sends a request whose <see cref="MessageProperties.CorrelationId"/> and
    /// <see cref="MessageProperties.ReplyTo"/> are set, and waits for the reply with that
    /// correlation ID. The timeout also covers a wait while the broker blocks the connection,
    /// before the send.
    /// </summary>
    public async Task<Message> CallAsync(
        string queue,
        ReadOnlyMemory<byte> body,
        MessageProperties properties,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        long start = Stopwatch.GetTimestamp();
        await Channel
            .Connection.WaitWhileBlockedAsync(cancellationToken)
            .WaitAsync(timeout, cancellationToken)
            .ConfigureAwait(false);
        string id = properties.CorrelationId!;
        var call = new TaskCompletionSource<Message>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        _pending[id] = call;
        try
        {
            await Channel
                .BasicPublishAsync(body, "", queue, properties, true, cancellationToken)
                .ConfigureAwait(false);
            if (timeout != Timeout.InfiniteTimeSpan)
                timeout = TimeSpan.FromTicks(
                    Math.Max(0, (timeout - Stopwatch.GetElapsedTime(start)).Ticks)
                );
            return await call.Task.WaitAsync(timeout, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e)
            when (e is TimeoutException or OperationCanceledException
                && call.Task.Exception?.InnerException is PublishReturnedException returned
            )
        {
            throw returned;
        }
        finally
        {
            _pending.TryRemove(id, out _);
            call.Task.ObserveFault();
        }
    }
}

public sealed partial class AmqpClient
{
    private readonly SemaphoreSlim _rpcLock = new(1, 1);

    /// <summary>
    /// Sends <paramref name="request"/> to the queue <paramref name="queue"/> and waits for the
    /// reply.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Read the reply with <see cref="Message.Parse{T}"/>. The request's
    /// <see cref="MessageProperties.Expiration"/> is set to <paramref name="timeout"/>, unless it
    /// is infinite or <paramref name="properties"/> sets a shorter one, so the broker drops or
    /// dead-letters a request whose caller has given up.
    /// </para>
    /// <para>
    /// While the broker blocks the connection (<see cref="AmqpConnection.IsBlocked"/>), the call
    /// waits before it sends the request, like <see cref="PublishAsync"/>. The
    /// <paramref name="timeout"/> covers that wait and the wait for the reply, so a call that times
    /// out while the connection is blocked sends nothing. When LavinMQ is low on disk space, it
    /// refuses the request and closes the channel of the RPC calls. Then the next call opens a new
    /// channel only when <see cref="ClientOptions.ReconnectDelay"/> has passed since the close.
    /// </para>
    /// </remarks>
    /// <typeparam name="T">The type of the request body.</typeparam>
    /// <param name="queue">The name of the queue that the RPC server consumes from.</param>
    /// <param name="request">
    /// The request body. The client serializes it like the body of
    /// <see cref="PublishAsync"/>.
    /// </param>
    /// <param name="timeout">
    /// How long to wait for the reply. Null waits 30 seconds.
    /// <see cref="Timeout.InfiniteTimeSpan"/> waits without a limit.
    /// </param>
    /// <param name="properties">The request properties and headers. Null uses the defaults.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>The reply message.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="queue"/> is null.</exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="timeout"/> is negative, or longer than about 49.7 days.
    /// </exception>
    /// <exception cref="TimeoutException">No reply within <paramref name="timeout"/> (default 30
    /// seconds), counted from when the client is ready to send the request.</exception>
    /// <exception cref="PublishReturnedException">No queue <paramref name="queue"/> exists, so the
    /// broker returned the request with 312 (NO_ROUTE). The call fails then, without waiting for
    /// the timeout. Also thrown instead of a timeout or a cancel that comes after the return. A
    /// return that comes after the call has ended is logged as a warning.</exception>
    /// <exception cref="MessageDecodeException">The reply can never be decoded. Other exceptions
    /// of a transform or key provider are thrown as they are.</exception>
    /// <exception cref="InvalidOperationException">
    /// <see cref="StartAsync"/> was not called, or it failed.
    /// </exception>
    /// <exception cref="ConnectionClosedException">
    /// The client is stopped, or the connection closed during the call.
    /// </exception>
    /// <example>
    /// <code language="csharp">
    /// await client.RpcServerAsync&lt;int[], int&gt;(
    ///     "sum",
    ///     numbers =&gt; Task.FromResult(numbers!.Sum())
    /// );
    ///
    /// Message reply = await client.RpcCallAsync("sum", new[] { 1, 2, 3 });
    /// int sum = reply.Parse&lt;int&gt;(); // 6
    /// </code>
    /// </example>
    public Task<Message> RpcCallAsync<T>(
        string queue,
        T request,
        TimeSpan? timeout = null,
        MessageProperties? properties = null,
        CancellationToken cancellationToken = default
    )
    {
        string correlationId = RandomNumberGenerator.GetHexString(32, lowercase: true);
        return Telemetry.Publishing
            ? RpcCallTracedAsync(
                queue,
                request,
                timeout,
                properties,
                correlationId,
                cancellationToken
            )
            : RpcCallCoreAsync(
                queue,
                request,
                timeout,
                properties,
                correlationId,
                cancellationToken
            );
    }

    private async Task<Message> RpcCallTracedAsync<T>(
        string queue,
        T request,
        TimeSpan? timeout,
        MessageProperties? properties,
        string correlationId,
        CancellationToken cancellationToken
    )
    {
        Activity? activity = StartActivity(ActivityKind.Client, "call", "send", "", queue, null);
        if (activity is not null)
        {
            properties = Telemetry.Inject(activity, properties);
            activity.SetTag("messaging.message.conversation_id", correlationId);
        }
        long started = Stopwatch.GetTimestamp();
        Exception? error = null;
        try
        {
            return await RpcCallCoreAsync(
                    queue,
                    request,
                    timeout,
                    properties,
                    correlationId,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (Exception e)
        {
            error = e;
            throw;
        }
        finally
        {
            Published(activity, "call", started, error, false);
        }
    }

    private async Task<Message> RpcCallCoreAsync<T>(
        string queue,
        T request,
        TimeSpan? timeout,
        MessageProperties? properties,
        string correlationId,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(queue);
        TimeSpan wait = timeout ?? TimeSpan.FromSeconds(30);
        long ms = (long)Math.Ceiling(wait.TotalMilliseconds);
        if (wait != Timeout.InfiniteTimeSpan && (wait < TimeSpan.Zero || ms > uint.MaxValue - 1))
            throw new ArgumentOutOfRangeException(
                nameof(timeout),
                timeout,
                "Must not be negative or longer than about 49.7 days"
            );
        MessageProperties callProperties = (properties ?? new MessageProperties()) with
        {
            CorrelationId = correlationId,
            ReplyTo = RpcClient.ReplyTo,
            DeliveryMode = properties?.DeliveryMode ?? 1,
            Expiration =
                wait == Timeout.InfiniteTimeSpan
                || (
                    long.TryParse(
                        properties?.Expiration,
                        NumberStyles.None,
                        CultureInfo.InvariantCulture,
                        out long set
                    )
                    && set <= ms
                )
                    ? properties?.Expiration
                    : ms.ToString(CultureInfo.InvariantCulture),
        };
        (ReadOnlyMemory<byte> body, MessageProperties props) = await EncodeAsync(
                request,
                "",
                queue,
                callProperties,
                RpcRole.Request,
                queue,
                cancellationToken
            )
            .ConfigureAwait(false);
        props.ReplyTo = callProperties.ReplyTo;
        props.DeliveryMode = callProperties.DeliveryMode;
        props.Expiration = callProperties.Expiration;
        RpcClient rpc = await RpcClientAsync(cancellationToken).ConfigureAwait(false);
        Message reply = await rpc.CallAsync(queue, body, props, wait, cancellationToken)
            .ConfigureAwait(false);
        try
        {
            await Codecs
                .DecodeAsync(reply, RpcRole.Reply, queue, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception e)
            when (e is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            CountDecodeError("call", e);
            throw;
        }
        return reply;
    }

    /// <summary>
    /// Serves RPC requests on <paramref name="queue"/>, which is declared first. The handler's
    /// return value is sent to the caller.
    /// </summary>
    /// <remarks>
    /// The content type of the reply is chosen as for a published message, not copied from the
    /// request. If the handler throws or the request can never be decoded,
    /// the request is rejected without requeue and the caller times out:
    /// <see cref="SubscribeOptions.RequeueOnReject"/> is not used. A request whose decode fails for
    /// a transient reason is requeued after a wait, as in a subscription.
    /// </remarks>
    /// <typeparam name="TRequest">The type that the request body is parsed to.</typeparam>
    /// <typeparam name="TResponse">The type of the reply body.</typeparam>
    /// <param name="queue">The name of the queue to serve. Empty lets the broker choose it.</param>
    /// <param name="handler">
    /// Gets the parsed request and returns the reply body.
    /// </param>
    /// <param name="options">
    /// Settings for the subscription. <see cref="SubscribeOptions.RequeueOnReject"/> is not used.
    /// </param>
    /// <param name="queueOptions">Settings for the queue. Null uses the defaults.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>The subscription that serves the requests.</returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="queue"/> or <paramref name="handler"/> is null.
    /// </exception>
    /// <exception cref="InvalidOperationException">
    /// <see cref="StartAsync"/> was not called, or it failed.
    /// </exception>
    /// <exception cref="ConnectionClosedException">
    /// The client is stopped, or the connection closed during the call.
    /// </exception>
    /// <example>
    /// <code language="csharp">
    /// await client.RpcServerAsync&lt;int[], int&gt;(
    ///     "sum",
    ///     numbers =&gt; Task.FromResult(numbers!.Sum())
    /// );
    /// </code>
    /// </example>
    public async Task<Subscription> RpcServerAsync<TRequest, TResponse>(
        string queue,
        Func<TRequest?, Task<TResponse>> handler,
        SubscribeOptions? options = null,
        QueueOptions? queueOptions = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(handler);
        AmqpQueue q = await QueueAsync(queue, queueOptions, cancellationToken)
            .ConfigureAwait(false);
        options = (options ?? new SubscribeOptions()) with
        {
            RequeueOnReject = false,
            RpcRole = RpcRole.Request,
        };
        return await SubscribeCoreAsync(
                q,
                async message =>
                {
                    // The name the request was decrypted with, before a reconnect can rename q
                    string queueName = q.Name;
                    TResponse response = await handler(message.Parse<TRequest>())
                        .ConfigureAwait(false);
                    if (message.Properties.ReplyTo is not { Length: > 0 } replyTo)
                        return;
                    var props = new MessageProperties
                    {
                        CorrelationId = message.Properties.CorrelationId,
                        DeliveryMode = 1,
                    };
                    using var publish = CancellationTokenSource.CreateLinkedTokenSource(
                        StoppingToken
                    );
                    (ReadOnlyMemory<byte> body, MessageProperties replyProps) = await EncodeAsync(
                            response,
                            "",
                            replyTo,
                            props,
                            RpcRole.Reply,
                            queueName,
                            publish.Token
                        )
                        .ConfigureAwait(false);
                    await SendAndForgetAsync(body, "", replyTo, replyProps, false, publish.Token)
                        .ConfigureAwait(false);
                },
                options,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private async ValueTask<RpcClient> RpcClientAsync(CancellationToken cancellationToken)
    {
        Session session = await SessionAsync(cancellationToken).ConfigureAwait(false);
        if (session.Rpc is { Channel.IsClosed: false } rpc)
            return rpc;
        await LowDiskDelayAsync(session.Rpc?.Channel, cancellationToken).ConfigureAwait(false);
        await _rpcLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (session.Rpc is { Channel.IsClosed: false } existing)
                return existing;
            session.Rpc = await RpcClient
                .CreateAsync(session.Connection, _logger, cancellationToken)
                .ConfigureAwait(false);
            return session.Rpc;
        }
        finally
        {
            _rpcLock.Release();
        }
    }
}
