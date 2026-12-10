using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;

namespace CloudAMQP.Amqp;

public sealed partial class AmqpClient
{
    // ---- Declarations ----

    /// <summary>
    /// Declares a queue and returns it. The client declares the queue again after a reconnect.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A queue with a name is durable, not exclusive and not auto-delete by default. An empty name
    /// declares a queue that the broker names, and that is exclusive, auto-delete and not durable.
    /// Declaring the same name again returns the same object.
    /// </para>
    /// <para>
    /// When LavinMQ is low on disk space, it refuses the declare of a new queue with 406
    /// (PRECONDITION_FAILED) and closes the channel, and the call fails with
    /// <see cref="ChannelClosedException"/>. The declare, bind, unbind, purge, delete and
    /// <see cref="GetAsync"/> calls of the client share that channel. The next of them opens a new
    /// channel only when <see cref="ClientOptions.ReconnectDelay"/> has passed since the close.
    /// </para>
    /// </remarks>
    /// <param name="name">The queue name. Empty lets the broker choose the name.</param>
    /// <param name="options">Settings for the queue. Null uses the defaults.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>The declared queue.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="name"/> is null.</exception>
    /// <exception cref="InvalidOperationException">
    /// <see cref="StartAsync"/> was not called, or it failed.
    /// </exception>
    /// <exception cref="ConnectionClosedException">
    /// The client is stopped, or the connection closed during the call.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The broker refused the call, for example with 404 (NOT_FOUND) or 406
    /// (PRECONDITION_FAILED).
    /// </exception>
    /// <example>
    /// <code language="csharp">
    /// AmqpQueue orders = await client.QueueAsync("orders");
    ///
    /// AmqpQueue events = await client.QueueAsync("events", new QueueOptions
    /// {
    ///     Arguments = new Dictionary&lt;string, object?&gt; { ["x-queue-type"] = "stream" },
    /// });
    /// </code>
    /// </example>
    public async Task<AmqpQueue> QueueAsync(
        string name = "",
        QueueOptions? options = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(name);
        if (Topology.FindQueue(name) is { } existing)
            return existing;
        var queue = new AmqpQueue(this, name, options ?? new QueueOptions());
        await WithOpsChannelAsync(
                async ch =>
                {
                    await queue.DeclareAsync(ch, cancellationToken).ConfigureAwait(false);
                    queue = Topology.AddOrGet(queue);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
        return queue;
    }

    /// <summary>Declares an exchange of any type and returns it. Durable by default.</summary>
    /// <remarks>
    /// The client declares the exchange again after a reconnect. Declaring the same name again
    /// returns the same object. Neither applies to the default exchange and the <c>amq.*</c>
    /// exchanges, which the broker always has.
    /// </remarks>
    /// <param name="name">The exchange name.</param>
    /// <param name="type">
    /// The exchange type, for example <c>direct</c>, <c>fanout</c>, <c>topic</c> or <c>headers</c>.
    /// </param>
    /// <param name="options">Settings for the exchange. Null uses the defaults.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>The declared exchange.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="name"/> is null.</exception>
    /// <exception cref="ArgumentException"><paramref name="type"/> is null or empty.</exception>
    /// <exception cref="InvalidOperationException">
    /// <see cref="StartAsync"/> was not called, or it failed.
    /// </exception>
    /// <exception cref="ConnectionClosedException">
    /// The client is stopped, or the connection closed during the call.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The broker refused the call, for example with 404 (NOT_FOUND) or 406
    /// (PRECONDITION_FAILED).
    /// </exception>
    public async Task<AmqpExchange> ExchangeAsync(
        string name,
        string type,
        ExchangeOptions? options = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(name);
        ArgumentException.ThrowIfNullOrEmpty(type);
        if (Topology.FindExchange(name) is { } existing)
            return existing;
        var exchange = new AmqpExchange(this, name, type, options ?? new ExchangeOptions());
        await WithOpsChannelAsync(
                async ch =>
                {
                    await exchange.DeclareAsync(ch, cancellationToken).ConfigureAwait(false);
                    if (!exchange.IsBuiltIn)
                        Topology.Add(exchange);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
        return exchange;
    }

    /// <summary>Declares a direct exchange. Default: the built-in <c>amq.direct</c>.</summary>
    /// <param name="name">The exchange name.</param>
    /// <param name="options">Settings for the exchange. Null uses the defaults.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>The declared exchange.</returns>
    public Task<AmqpExchange> DirectExchangeAsync(
        string name = "amq.direct",
        ExchangeOptions? options = null,
        CancellationToken cancellationToken = default
    ) => ExchangeAsync(name, "direct", options, cancellationToken);

    /// <summary>Declares a fanout exchange. Default: the built-in <c>amq.fanout</c>.</summary>
    /// <param name="name">The exchange name.</param>
    /// <param name="options">Settings for the exchange. Null uses the defaults.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>The declared exchange.</returns>
    public Task<AmqpExchange> FanoutExchangeAsync(
        string name = "amq.fanout",
        ExchangeOptions? options = null,
        CancellationToken cancellationToken = default
    ) => ExchangeAsync(name, "fanout", options, cancellationToken);

    /// <summary>Declares a topic exchange. Default: the built-in <c>amq.topic</c>.</summary>
    /// <param name="name">The exchange name.</param>
    /// <param name="options">Settings for the exchange. Null uses the defaults.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>The declared exchange.</returns>
    public Task<AmqpExchange> TopicExchangeAsync(
        string name = "amq.topic",
        ExchangeOptions? options = null,
        CancellationToken cancellationToken = default
    ) => ExchangeAsync(name, "topic", options, cancellationToken);

    /// <summary>Declares a headers exchange. Default: the built-in <c>amq.headers</c>.</summary>
    /// <param name="name">The exchange name.</param>
    /// <param name="options">Settings for the exchange. Null uses the defaults.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>The declared exchange.</returns>
    public Task<AmqpExchange> HeadersExchangeAsync(
        string name = "amq.headers",
        ExchangeOptions? options = null,
        CancellationToken cancellationToken = default
    ) => ExchangeAsync(name, "headers", options, cancellationToken);

    /// <summary>The default exchange, which routes to the queue named by the routing key.</summary>
    public AmqpExchange DefaultExchange => new(this, "", "direct", new ExchangeOptions());

    // ---- Publishing ----

    /// <summary>
    /// Publishes a message and waits for the broker to confirm it.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Messages are persistent unless <see cref="MessageProperties.DeliveryMode"/> says otherwise.
    /// Many concurrent calls give much higher throughput than 1 call at a time.
    /// </para>
    /// <para>
    /// All calls share 1 channel, and the broker closes it when a publish fails, for example one
    /// to a missing exchange. A call that finds the channel closed before it has sent the message
    /// sends it on a new channel.
    /// </para>
    /// <para>
    /// While the broker blocks the connection (<see cref="AmqpConnection.IsBlocked"/>), the call
    /// waits before it sends the message, until the broker unblocks the connection, the
    /// connection closes or <paramref name="cancellationToken"/> is cancelled. When LavinMQ is low
    /// on disk space, it refuses each publish and closes the channel. Then the next call opens a
    /// new channel only when <see cref="ClientOptions.ReconnectDelay"/> has passed since the close.
    /// </para>
    /// <para>
    /// Without <paramref name="mandatory"/>, the broker drops a message that it cannot route to a
    /// queue, for example because no queue is bound for the routing key, and still confirms it.
    /// With <paramref name="mandatory"/>, it returns the message (basic.return) and then confirms
    /// it. Leave it off where no queue can be normal, for example for events to a fanout or topic
    /// exchange that nobody subscribes to yet. With <paramref name="mandatory"/>, the client adds
    /// the header <c>x-amqp-client-publish-id</c> after the transforms, with a number that is
    /// unique in the client, and matches the return to the call by it. Consumers see the header.
    /// The client logs a return that comes after the call has ended, for example after a cancel,
    /// as a warning, and counts every return in the metric <c>amqp.client.publish.returns</c>.
    /// </para>
    /// </remarks>
    /// <typeparam name="T">The type of the body.</typeparam>
    /// <param name="body">
    /// The message body. A <see cref="string"/> is sent as UTF-8. A <c>byte[]</c> or memory is sent
    /// as it is. The client serializes other objects by content type, JSON by default.
    /// </param>
    /// <param name="exchange">The exchange to publish to. Empty for the default exchange.</param>
    /// <param name="routingKey">The routing key.</param>
    /// <param name="properties">The message properties and headers. Null uses the defaults.</param>
    /// <param name="mandatory">
    /// True makes the broker return a message that it cannot route to a queue.
    /// </param>
    /// <param name="cancellationToken">
    /// Cancels the wait. The broker can still get the message if the client has sent it.
    /// </param>
    /// <returns>A task that completes when the broker confirms the message.</returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="exchange"/> or <paramref name="routingKey"/> is null.
    /// </exception>
    /// <exception cref="PublishNackedException">The broker refused the message.</exception>
    /// <exception cref="PublishReturnedException">
    /// With <paramref name="mandatory"/>, the broker returned the message, for example with 312
    /// (NO_ROUTE). Also thrown instead of a cancel or a channel close that comes after the return.
    /// </exception>
    /// <exception cref="PublishOutcomeUnknownException">
    /// The channel closed after the message was sent and before the broker confirmed it, so the
    /// broker may or may not have the message. The close can come from another publish. Publish
    /// the message again if duplicates are acceptable or the consumer is idempotent.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The broker closed the channel because of this publish, for example with 404 (NOT_FOUND) for
    /// a missing exchange, or with 406 (PRECONDITION_FAILED) and the reply text "Server low on disk
    /// space" from LavinMQ. The client knows that only when this was the only unconfirmed publish
    /// on the channel, <see cref="PublishAndForgetAsync"/> messages included. When others were
    /// unconfirmed, this call throws <see cref="PublishOutcomeUnknownException"/> like the calls
    /// that wait for them. Also thrown, without a reply
    /// code, when the message was not sent because the channel closed 3 times before the client
    /// could send it.
    /// </exception>
    /// <exception cref="InvalidOperationException">
    /// <see cref="StartAsync"/> was not called, or it failed.
    /// </exception>
    /// <exception cref="ConnectionClosedException">
    /// The client is stopped, or the connection closed during the call. If the connection closed
    /// after the message was sent, the broker may or may not have the message.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="exchange"/> or <paramref name="routingKey"/> is longer than 255 UTF-8 bytes,
    /// or the properties do not fit in 1 frame.
    /// </exception>
    /// <exception cref="NotSupportedException">
    /// A header has a value of a type that AMQP cannot encode, or the serializer does not support
    /// <typeparamref name="T"/>.
    /// </exception>
    /// <example>
    /// <code language="csharp">
    /// try
    /// {
    ///     await client.PublishAsync(new Order(42, "book"), "", "no-such-queue", mandatory: true);
    /// }
    /// catch (PublishReturnedException e)
    /// {
    ///     Console.WriteLine($"No queue got it: {e.ReplyCode} {e.ReplyText}"); // 312 NO_ROUTE
    /// }
    /// </code>
    /// </example>
    public Task PublishAsync<T>(
        T body,
        string exchange,
        string routingKey = "",
        MessageProperties? properties = null,
        bool mandatory = false,
        CancellationToken cancellationToken = default
    ) =>
        Telemetry.Publishing
            ? PublishTracedAsync(
                body,
                exchange,
                routingKey,
                properties,
                mandatory,
                true,
                cancellationToken
            )
            : PublishCoreAsync(
                body,
                exchange,
                routingKey,
                properties,
                mandatory,
                cancellationToken
            );

    private async Task PublishTracedAsync<T>(
        T body,
        string exchange,
        string routingKey,
        MessageProperties? properties,
        bool mandatory,
        bool confirm,
        CancellationToken cancellationToken
    )
    {
        Activity? activity = StartActivity(
            ActivityKind.Producer,
            "publish",
            "send",
            exchange,
            routingKey,
            null
        );
        if (activity is not null)
            properties = Telemetry.Inject(activity, properties);
        long started = Stopwatch.GetTimestamp();
        Exception? error = null;
        try
        {
            await (
                confirm
                    ? PublishCoreAsync(
                        body,
                        exchange,
                        routingKey,
                        properties,
                        mandatory,
                        cancellationToken
                    )
                    : PublishAndForgetCoreAsync(
                        body,
                        exchange,
                        routingKey,
                        properties,
                        mandatory,
                        cancellationToken
                    )
            ).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            error = e;
            throw;
        }
        finally
        {
            Published(activity, "publish", started, error, confirm);
        }
    }

    private async Task PublishCoreAsync<T>(
        T body,
        string exchange,
        string routingKey,
        MessageProperties? properties,
        bool mandatory,
        CancellationToken cancellationToken
    )
    {
        (ReadOnlyMemory<byte> bytes, MessageProperties props) = await EncodeAsync(
                body,
                exchange,
                routingKey,
                properties,
                RpcRole.None,
                null,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (mandatory)
        {
            long id = Interlocked.Increment(ref _publishIds);
            props.Headers = props.Headers is { } headers
                ? new Dictionary<string, object?>(headers)
                : new Dictionary<string, object?>(1);
            props.Headers[PublishIdHeader] = id;
            _returns[id] = null;
        }
        try
        {
            for (int attempt = 1; ; attempt++)
            {
                AmqpChannel channel = await PublishChannelAsync(cancellationToken)
                    .ConfigureAwait(false);
                await channel
                    .Connection.WaitWhileBlockedAsync(cancellationToken)
                    .ConfigureAwait(false);
                try
                {
                    await channel
                        .BasicPublishConfirmAsync(
                            bytes,
                            exchange,
                            routingKey,
                            props,
                            mandatory,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    if (
                        mandatory
                        && props.Headers![PublishIdHeader] is long id
                        && _returns.TryRemove(id, out PublishReturnedException? returned)
                        && returned is not null
                    )
                        throw returned;
                    return;
                }
                catch (ChannelClosedException e) when (e.UnconfirmedPublishes == 0)
                {
                    // Nothing was written, so another try can't make a duplicate
                    if (attempt == PublishAttempts)
                        throw new ChannelClosedException(
                            $"The message to exchange '{exchange}' was not sent, because the publish "
                                + $"channel closed {PublishAttempts} times before the client could "
                                + $"send it. The last close: {e.Message}",
                            e
                        );
                }
                // The only unconfirmed publish on a channel that the broker closed for a
                // basic.publish (60/40) is the one that caused the close
                catch (ChannelClosedException e)
                    when (e is not { UnconfirmedPublishes: 1, ClassId: 60, MethodId: 40 })
                {
                    throw new PublishOutcomeUnknownException(
                        $"The publish channel closed before the broker confirmed the message to "
                            + $"exchange '{exchange}', routing key '{routingKey}'. The broker may or "
                            + $"may not have the message. The close can come from another publish: "
                            + e.Message,
                        e
                    );
                }
            }
        }
        catch (Exception)
            when (mandatory
                && props.Headers![PublishIdHeader] is long id
                && _returns.TryGetValue(id, out PublishReturnedException? returned)
                && returned is not null
            )
        {
            _returns.TryRemove(id, out _);
            throw returned;
        }
        finally
        {
            if (
                mandatory
                && props.Headers![PublishIdHeader] is long id
                && _returns.TryRemove(id, out PublishReturnedException? returned)
                && returned is not null
            )
                Log.MessageReturned(
                    _logger,
                    returned.Exchange,
                    returned.RoutingKey,
                    returned.ReplyCode,
                    returned.ReplyText
                );
        }
    }

    /// <summary>
    /// The header that identifies a mandatory <see cref="PublishAsync"/>, so that its return is
    /// matched to the call.
    /// </summary>
    internal const string PublishIdHeader = "x-amqp-client-publish-id";

    // The waiting mandatory publishes by ID, with the return the broker sent for each
    private readonly ConcurrentDictionary<long, PublishReturnedException?> _returns = new();
    private long _publishIds;

    private const int PublishAttempts = 3;

    /// <summary>
    /// Publishes a message without waiting for a confirm. Call <see cref="WaitForConfirmsAsync"/>
    /// to wait for every publish so far.
    /// </summary>
    /// <remarks>
    /// The channel is the one that <see cref="PublishAsync"/> uses. A call that finds it closed
    /// sends the message on a new channel. Like <see cref="PublishAsync"/>, the call waits while
    /// the broker blocks the connection, and after LavinMQ refused a publish for low disk space.
    /// With <paramref name="mandatory"/>, the broker returns a message that it cannot route to a
    /// queue, and the client logs the return as a warning. <see cref="WaitForConfirmsAsync"/>
    /// returns true for a returned message, because the broker acks it.
    /// </remarks>
    /// <typeparam name="T">The type of the body.</typeparam>
    /// <param name="body">
    /// The message body. A <see cref="string"/> is sent as UTF-8. A <c>byte[]</c> or memory is sent
    /// as it is. The client serializes other objects by content type, JSON by default.
    /// </param>
    /// <param name="exchange">The exchange to publish to. Empty for the default exchange.</param>
    /// <param name="routingKey">The routing key.</param>
    /// <param name="properties">The message properties and headers. Null uses the defaults.</param>
    /// <param name="mandatory">
    /// True makes the broker return a message that it cannot route to a queue.
    /// </param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>A task that completes when the message is buffered for sending.</returns>
    /// <exception cref="ArgumentNullException">
    /// <paramref name="exchange"/> or <paramref name="routingKey"/> is null.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The message was not sent, because the channel closed 3 times before the client could send
    /// it.
    /// </exception>
    /// <exception cref="InvalidOperationException">
    /// <see cref="StartAsync"/> was not called, or it failed.
    /// </exception>
    /// <exception cref="ConnectionClosedException">
    /// The client is stopped, or the connection closed during the call.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="exchange"/> or <paramref name="routingKey"/> is longer than 255 UTF-8 bytes,
    /// or the properties do not fit in 1 frame.
    /// </exception>
    /// <exception cref="NotSupportedException">
    /// A header has a value of a type that AMQP cannot encode, or the serializer does not support
    /// <typeparamref name="T"/>.
    /// </exception>
    public Task PublishAndForgetAsync<T>(
        T body,
        string exchange,
        string routingKey = "",
        MessageProperties? properties = null,
        bool mandatory = false,
        CancellationToken cancellationToken = default
    ) =>
        Telemetry.Publishing
            ? PublishTracedAsync(
                body,
                exchange,
                routingKey,
                properties,
                mandatory,
                false,
                cancellationToken
            )
            : PublishAndForgetCoreAsync(
                body,
                exchange,
                routingKey,
                properties,
                mandatory,
                cancellationToken
            );

    private async Task PublishAndForgetCoreAsync<T>(
        T body,
        string exchange,
        string routingKey,
        MessageProperties? properties,
        bool mandatory,
        CancellationToken cancellationToken
    )
    {
        (ReadOnlyMemory<byte> bytes, MessageProperties props) = await EncodeAsync(
                body,
                exchange,
                routingKey,
                properties,
                RpcRole.None,
                null,
                cancellationToken
            )
            .ConfigureAwait(false);
        await SendAndForgetAsync(bytes, exchange, routingKey, props, mandatory, cancellationToken)
            .ConfigureAwait(false);
    }

    private async Task SendAndForgetAsync(
        ReadOnlyMemory<byte> bytes,
        string exchange,
        string routingKey,
        MessageProperties props,
        bool mandatory,
        CancellationToken cancellationToken
    )
    {
        for (int attempt = 1; ; attempt++)
        {
            AmqpChannel channel = await PublishChannelAsync(cancellationToken)
                .ConfigureAwait(false);
            await channel.Connection.WaitWhileBlockedAsync(cancellationToken).ConfigureAwait(false);
            AmqpChannel? previous = Interlocked.Exchange(ref _forgetChannel, channel);
            if (previous != channel)
                KeepLostError(previous);
            try
            {
                await channel
                    .BasicPublishAsync(
                        bytes,
                        exchange,
                        routingKey,
                        props,
                        mandatory,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                return;
            }
            catch (ChannelClosedException e)
            {
                if (attempt == PublishAttempts)
                    throw new ChannelClosedException(
                        $"The message to exchange '{exchange}' was not sent, because the publish "
                            + $"channel closed {PublishAttempts} times before the client could "
                            + $"send it. The last close: {e.Message}",
                        e
                    );
            }
        }
    }

    /// <summary>Waits until the broker confirms every message published so far.</summary>
    /// <remarks>
    /// A nack is reported by every call that covers it, until one of them has returned false. A
    /// canceled call does not count, so the next call reports the nack.
    /// </remarks>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>
    /// True when the broker confirmed every message. False when it nacked 1 or more of them.
    /// </returns>
    /// <exception cref="PublishOutcomeUnknownException">
    /// The publish channel closed before the broker confirmed every message, or before a call
    /// reported a nack. The broker may or may not have the unconfirmed messages. The close can
    /// come from another publish. The exception comes once. The next call waits on the new
    /// channel.
    /// </exception>
    /// <exception cref="ConnectionClosedException">
    /// The connection closed before the broker confirmed every message, or before a call reported
    /// a nack.
    /// </exception>
    public async Task<bool> WaitForConfirmsAsync(CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref _forgetChannel) is { IsClosed: true } forget)
        {
            Interlocked.CompareExchange(ref _forgetChannel, null, forget);
            KeepLostError(forget);
        }
        if (Interlocked.Exchange(ref _forgetLost, null) is { } lost)
            throw lost;
        AmqpChannel channel = await PublishChannelAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return await channel.WaitForConfirmsAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (AmqpException e) when (channel.IsClosed)
        {
            // This call reports the loss, so the next call must not report it again
            Interlocked.CompareExchange(ref _forgetChannel, null, channel);
            if (e is ChannelClosedException closed)
                throw LostConfirms(closed);
            throw;
        }
    }

    private void KeepLostError(AmqpChannel? channel)
    {
        if (channel?.LostConfirmsError is { } error)
            Interlocked.CompareExchange(
                ref _forgetLost,
                error is ChannelClosedException closed ? LostConfirms(closed) : error,
                null
            );
    }

    private static PublishOutcomeUnknownException LostConfirms(ChannelClosedException closed) =>
        new(
            "The publish channel closed before the broker confirmed every message. The close can "
                + "come from another publish: "
                + closed.Message,
            closed
        );

    // The channel the last PublishAndForgetAsync used, and an unreported loss on an older one
    private AmqpChannel? _forgetChannel;
    private Exception? _forgetLost;

    private async ValueTask<(ReadOnlyMemory<byte>, MessageProperties)> EncodeAsync<T>(
        T body,
        string exchange,
        string routingKey,
        MessageProperties? properties,
        RpcRole rpcRole,
        string? rpcQueue,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(exchange);
        ArgumentNullException.ThrowIfNull(routingKey);
        // Copy, because serializers and transforms set properties and the caller may reuse theirs.
        MessageProperties props = properties is null ? new() : properties with { };
        props.DeliveryMode ??= 2;
        ReadOnlyMemory<byte> bytes = Codecs.Serialize(body, props);
        if (Codecs.Transforms.Count > 0)
            bytes = await Codecs
                .EncodeAsync(
                    bytes,
                    new MessageContext(props, exchange, routingKey)
                    {
                        RpcRole = rpcRole,
                        RpcQueue = rpcQueue,
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
        return (bytes, props);
    }

    // ---- Consuming ----

    /// <summary>
    /// Consumes from <paramref name="queue"/> with <paramref name="handler"/>. The subscription
    /// starts again after a reconnect.
    /// </summary>
    /// <remarks>
    /// Messages are decrypted and decompressed before the handler runs. A message is acked when the
    /// handler returns, and rejected when it throws: requeued on a first delivery, dead-lettered or
    /// dropped if <see cref="Message.Redelivered"/> is set (see
    /// <see cref="SubscribeOptions.RequeueOnReject"/>). Messages that can never be decoded are
    /// rejected without requeue. After another decode failure, for example of a key service, the
    /// message is requeued after a growing wait (see <see cref="IMessageTransform.DecodeAsync"/>).
    /// </remarks>
    /// <param name="queue">The name of the queue to consume from.</param>
    /// <param name="handler">Runs for each message.</param>
    /// <param name="options">Settings for the subscription. Null uses the defaults.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>The subscription, after the broker has accepted the consumer.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="handler"/> is null.</exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <see cref="SubscribeOptions.Workers"/> is less than 1.
    /// </exception>
    /// <exception cref="InvalidOperationException">
    /// <see cref="StartAsync"/> was not called, or it failed.
    /// </exception>
    /// <exception cref="ConnectionClosedException">
    /// The client is stopped, or the connection closed during the call.
    /// </exception>
    public Task<Subscription> SubscribeAsync(
        string queue,
        Func<Message, Task> handler,
        SubscribeOptions? options = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(handler);
        AmqpQueue q = Topology.FindQueue(queue) ?? new AmqpQueue(this, queue, new QueueOptions());
        return SubscribeCoreAsync(q, handler, options, cancellationToken);
    }

    internal async Task<Subscription> SubscribeCoreAsync(
        AmqpQueue queue,
        Func<Message, Task>? handler,
        SubscribeOptions? options,
        CancellationToken cancellationToken
    )
    {
        options ??= new SubscribeOptions();
        if (options.Workers < 1)
            throw new ArgumentOutOfRangeException(nameof(options), "Workers must be at least 1");
        var subscription = new Subscription(this, queue, handler, options);
        Topology.Starting(queue);
        try
        {
            Session session = await SessionAsync(cancellationToken).ConfigureAwait(false);
            await subscription
                .ResumeAsync(session.Connection, declare: false, cancellationToken)
                .ConfigureAwait(false);
        }
        catch
        {
            Topology.NotStarted(queue);
            throw;
        }
        Topology.Add(subscription);
        // A stop takes its list of subscriptions after it sets these, so one side sees the other
        bool stopped;
        lock (_lock)
            stopped = _stop is not null || _stopping.IsCancellationRequested;
        if (stopped)
        {
            subscription.Stop(null);
            throw new ConnectionClosedException("The client is stopped");
        }
        subscription.StartWorkers();
        return subscription;
    }

    internal void Unregister(Subscription subscription) => Topology.Remove(subscription);

    /// <summary>
    /// Fetches one message from <paramref name="queue"/>, or null if it is empty.
    /// </summary>
    /// <remarks>
    /// Ack the message before the connection closes, or the broker requeues it. A message that can
    /// never be decoded is rejected without requeue, and <see cref="MessageDecodeException"/> is
    /// thrown. If the decode fails in another way, for example because a key service does not
    /// answer, the message goes back to the queue, unless it is redelivered, and the exception is
    /// thrown. A get that is cancelled during the decode always puts the message back. With
    /// <paramref name="noAck"/>, the broker has already removed the message. After the get,
    /// <see cref="Message.Parse{T}"/> runs in your code: settle the message when it throws.
    /// </remarks>
    /// <param name="queue">The name of the queue.</param>
    /// <param name="noAck">True makes the broker remove the message when it sends it.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>The message, or null when the queue is empty.</returns>
    /// <exception cref="MessageDecodeException">The message can never be decoded.</exception>
    /// <exception cref="InvalidOperationException">
    /// <see cref="StartAsync"/> was not called, or it failed.
    /// </exception>
    /// <exception cref="ConnectionClosedException">
    /// The client is stopped, or the connection closed during the call.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The broker refused the call, for example with 404 (NOT_FOUND) or 406
    /// (PRECONDITION_FAILED).
    /// </exception>
    public Task<Message?> GetAsync(
        string queue,
        bool noAck = false,
        CancellationToken cancellationToken = default
    ) =>
        Telemetry.Receiving
            ? GetTracedAsync(queue, noAck, cancellationToken)
            : GetCoreAsync(queue, noAck, cancellationToken);

    private async Task<Message?> GetTracedAsync(
        string queue,
        bool noAck,
        CancellationToken cancellationToken
    )
    {
        DateTimeOffset startTime = DateTimeOffset.UtcNow;
        long started = Stopwatch.GetTimestamp();
        Message? message = null;
        Exception? error = null;
        try
        {
            message = await GetCoreAsync(queue, noAck, cancellationToken).ConfigureAwait(false);
            return message;
        }
        catch (Exception e)
        {
            error = e;
            throw;
        }
        finally
        {
            if (message is not null || error is not null)
            {
                ActivityContext producer =
                    message is not null && Telemetry.Source.HasListeners()
                        ? Telemetry.Extract(message.Properties)
                        : default;
                using Activity? activity = StartActivity(
                    ActivityKind.Client,
                    "receive",
                    "receive",
                    message?.Exchange ?? "",
                    message?.RoutingKey ?? "",
                    queue,
                    links: producer == default ? null : [new ActivityLink(producer)],
                    startTime: startTime
                );
                if (activity is not null && message is not null)
                    Telemetry.SetMessage(activity, message);
                if (error is not null)
                    Telemetry.Fail(activity, error);
                RecordDuration(Telemetry.OperationDuration, "receive", "receive", started, error);
            }
        }
    }

    private async Task<Message?> GetCoreAsync(
        string queue,
        bool noAck,
        CancellationToken cancellationToken
    )
    {
        Message? message = null;
        await WithOpsChannelAsync(
                async ch =>
                    message = await ch.BasicGetAsync(queue, noAck, cancellationToken)
                        .ConfigureAwait(false),
                cancellationToken
            )
            .ConfigureAwait(false);
        if (message is null)
            return null;
        try
        {
            await Codecs
                .DecodeAsync(message, RpcRole.None, null, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception e)
        {
            bool cancelled =
                e is OperationCanceledException && cancellationToken.IsCancellationRequested;
            if (!cancelled)
                CountDecodeError("receive", e);
            bool requeue = cancelled || (e is not MessageDecodeException && !message.Redelivered);
            await message.RejectAsync(requeue, CancellationToken.None).ConfigureAwait(false);
            CountSettled(message, requeue ? "requeue" : "reject");
            throw;
        }
        CountConsumed("receive");
        return message;
    }

    // ---- Bindings and deletes ----

    internal async Task BindQueueAsync(
        AmqpQueue queue,
        string exchange,
        string key,
        IReadOnlyDictionary<string, object?>? arguments,
        CancellationToken cancellationToken
    )
    {
        var binding = new Topology.Binding(false, queue, queue.Name, exchange, key, arguments);
        await WithOpsChannelAsync(
                async ch =>
                {
                    await Topology.BindAsync(ch, binding, cancellationToken).ConfigureAwait(false);
                    Topology.Add(binding);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal async Task UnbindQueueAsync(
        AmqpQueue queue,
        string exchange,
        string key,
        IReadOnlyDictionary<string, object?>? arguments,
        CancellationToken cancellationToken
    )
    {
        var binding = new Topology.Binding(false, queue, queue.Name, exchange, key, arguments);
        await WithOpsChannelAsync(
                async ch =>
                {
                    await ch.QueueUnbindAsync(
                            queue.Name,
                            exchange,
                            key,
                            binding.Arguments,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    Topology.Remove(binding);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Binds queue <paramref name="queue"/> to <paramref name="exchange"/>. Restored after
    /// reconnects.
    /// </summary>
    /// <param name="queue">The name of the queue.</param>
    /// <param name="exchange">The name of the exchange.</param>
    /// <param name="bindingKey">The binding key. Empty by default.</param>
    /// <param name="arguments">Binding arguments, for example for a headers exchange.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>A task that completes when the broker has made the binding.</returns>
    /// <exception cref="InvalidOperationException">
    /// <see cref="StartAsync"/> was not called, or it failed.
    /// </exception>
    /// <exception cref="ConnectionClosedException">
    /// The client is stopped, or the connection closed during the call.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="exchange"/> or <paramref name="bindingKey"/> is null, or longer than 255
    /// UTF-8 bytes.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The broker refused the call, for example with 404 (NOT_FOUND) or 406
    /// (PRECONDITION_FAILED).
    /// </exception>
    public Task BindQueueAsync(
        string queue,
        string exchange,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    ) =>
        BindQueueAsync(
            Topology.FindQueue(queue) ?? new AmqpQueue(this, queue, new QueueOptions()),
            exchange,
            bindingKey,
            arguments,
            cancellationToken
        );

    /// <summary>Removes a queue binding.</summary>
    /// <param name="queue">The name of the queue.</param>
    /// <param name="exchange">The name of the exchange.</param>
    /// <param name="bindingKey">The binding key. Empty by default.</param>
    /// <param name="arguments">Binding arguments, for example for a headers exchange.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>A task that completes when the broker has removed the binding.</returns>
    /// <exception cref="InvalidOperationException">
    /// <see cref="StartAsync"/> was not called, or it failed.
    /// </exception>
    /// <exception cref="ConnectionClosedException">
    /// The client is stopped, or the connection closed during the call.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="exchange"/> or <paramref name="bindingKey"/> is null, or longer than 255
    /// UTF-8 bytes.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The broker refused the call, for example with 404 (NOT_FOUND) or 406
    /// (PRECONDITION_FAILED).
    /// </exception>
    public Task UnbindQueueAsync(
        string queue,
        string exchange,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    ) =>
        UnbindQueueAsync(
            Topology.FindQueue(queue) ?? new AmqpQueue(this, queue, new QueueOptions()),
            exchange,
            bindingKey,
            arguments,
            cancellationToken
        );

    /// <summary>
    /// Binds exchange <paramref name="destination"/> to <paramref name="source"/>. Restored after
    /// reconnects.
    /// </summary>
    /// <param name="destination">The name of the exchange that gets the messages.</param>
    /// <param name="source">The name of the exchange that routes the messages.</param>
    /// <param name="bindingKey">The binding key. Empty by default.</param>
    /// <param name="arguments">Binding arguments, for example for a headers exchange.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>A task that completes when the broker has made the binding.</returns>
    /// <exception cref="InvalidOperationException">
    /// <see cref="StartAsync"/> was not called, or it failed.
    /// </exception>
    /// <exception cref="ConnectionClosedException">
    /// The client is stopped, or the connection closed during the call.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The broker refused the call, for example with 404 (NOT_FOUND) or 406
    /// (PRECONDITION_FAILED).
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="source"/> or <paramref name="bindingKey"/> is null, or longer than 255
    /// UTF-8 bytes.
    /// </exception>
    public async Task BindExchangeAsync(
        string destination,
        string source,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    )
    {
        var binding = new Topology.Binding(true, null, destination, source, bindingKey, arguments);
        await WithOpsChannelAsync(
                async ch =>
                {
                    await Topology.BindAsync(ch, binding, cancellationToken).ConfigureAwait(false);
                    Topology.Add(binding);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    /// <summary>Removes an exchange-to-exchange binding.</summary>
    /// <param name="destination">The name of the exchange that gets the messages.</param>
    /// <param name="source">The name of the exchange that routes the messages.</param>
    /// <param name="bindingKey">The binding key. Empty by default.</param>
    /// <param name="arguments">Binding arguments, for example for a headers exchange.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>A task that completes when the broker has removed the binding.</returns>
    /// <exception cref="InvalidOperationException">
    /// <see cref="StartAsync"/> was not called, or it failed.
    /// </exception>
    /// <exception cref="ConnectionClosedException">
    /// The client is stopped, or the connection closed during the call.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The broker refused the call, for example with 404 (NOT_FOUND) or 406
    /// (PRECONDITION_FAILED).
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="source"/> or <paramref name="bindingKey"/> is null, or longer than 255
    /// UTF-8 bytes.
    /// </exception>
    public async Task UnbindExchangeAsync(
        string destination,
        string source,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    )
    {
        var binding = new Topology.Binding(true, null, destination, source, bindingKey, arguments);
        await WithOpsChannelAsync(
                async ch =>
                {
                    await ch.ExchangeUnbindAsync(
                            destination,
                            source,
                            bindingKey,
                            binding.Arguments,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    Topology.Remove(binding);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    /// <summary>Removes all ready messages from a queue.</summary>
    /// <param name="queue">The name of the queue.</param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>The number of messages that the broker removed.</returns>
    /// <exception cref="InvalidOperationException">
    /// <see cref="StartAsync"/> was not called, or it failed.
    /// </exception>
    /// <exception cref="ConnectionClosedException">
    /// The client is stopped, or the connection closed during the call.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The broker refused the call, for example with 404 (NOT_FOUND) or 406
    /// (PRECONDITION_FAILED).
    /// </exception>
    public async Task<uint> PurgeQueueAsync(
        string queue,
        CancellationToken cancellationToken = default
    )
    {
        uint count = 0;
        await WithOpsChannelAsync(
                async ch =>
                    count = await ch.QueuePurgeAsync(queue, cancellationToken)
                        .ConfigureAwait(false),
                cancellationToken
            )
            .ConfigureAwait(false);
        return count;
    }

    /// <summary>Deletes a queue and stops restoring it.</summary>
    /// <param name="queue">The name of the queue.</param>
    /// <param name="ifUnused">
    /// True deletes the queue only if it has no consumers. Otherwise the broker refuses with 406
    /// (PRECONDITION_FAILED).
    /// </param>
    /// <param name="ifEmpty">
    /// True deletes the queue only if it has no messages. Otherwise the broker refuses with 406
    /// (PRECONDITION_FAILED).
    /// </param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>The number of messages that the queue held.</returns>
    /// <exception cref="InvalidOperationException">
    /// <see cref="StartAsync"/> was not called, or it failed.
    /// </exception>
    /// <exception cref="ConnectionClosedException">
    /// The client is stopped, or the connection closed during the call.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The broker refused the call, for example with 404 (NOT_FOUND) or 406
    /// (PRECONDITION_FAILED).
    /// </exception>
    public async Task<uint> DeleteQueueAsync(
        string queue,
        bool ifUnused = false,
        bool ifEmpty = false,
        CancellationToken cancellationToken = default
    )
    {
        uint count = 0;
        await WithOpsChannelAsync(
                async ch =>
                {
                    count = await ch.QueueDeleteAsync(queue, ifUnused, ifEmpty, cancellationToken)
                        .ConfigureAwait(false);
                    Topology.RemoveQueue(queue);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
        return count;
    }

    /// <summary>Deletes an exchange and stops restoring it.</summary>
    /// <param name="exchange">The name of the exchange.</param>
    /// <param name="ifUnused">
    /// True deletes the exchange only if it has no bindings. Otherwise the broker refuses with 406
    /// (PRECONDITION_FAILED).
    /// </param>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>A task that completes when the broker has deleted the exchange.</returns>
    /// <exception cref="InvalidOperationException">
    /// <see cref="StartAsync"/> was not called, or it failed.
    /// </exception>
    /// <exception cref="ConnectionClosedException">
    /// The client is stopped, or the connection closed during the call.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The broker refused the call, for example with 404 (NOT_FOUND) or 406
    /// (PRECONDITION_FAILED).
    /// </exception>
    public async Task DeleteExchangeAsync(
        string exchange,
        bool ifUnused = false,
        CancellationToken cancellationToken = default
    )
    {
        await WithOpsChannelAsync(
                async ch =>
                {
                    await ch.ExchangeDeleteAsync(exchange, ifUnused, cancellationToken)
                        .ConfigureAwait(false);
                    Topology.RemoveExchange(exchange);
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private readonly SemaphoreSlim _opsLock = new(1, 1);

    /// <summary>
    /// Runs one call at a time on the ops channel. Callers wait here and not on the channel, so a
    /// call that makes the broker close the channel fails alone and the next call gets a new one.
    /// A call that changes the record of the topology does that in <paramref name="action"/>,
    /// after the broker's answer, so the broker and the record change under one lock.
    /// </summary>
    private async Task WithOpsChannelAsync(
        Func<AmqpChannel, Task> action,
        CancellationToken cancellationToken
    )
    {
        while (true)
        {
            // Taken before the lock: a caller that holds the lock must not wait for a reconnect
            AmqpChannel channel = await OpsChannelAsync(cancellationToken).ConfigureAwait(false);
            await _opsLock.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                if (channel.IsClosed)
                    continue;
                await action(channel).ConfigureAwait(false);
                return;
            }
            finally
            {
                _opsLock.Release();
            }
        }
    }

    /// <summary>
    /// Runs <paramref name="action"/> under the lock of <see cref="WithOpsChannelAsync"/>, for a
    /// declare on another channel that must not cross a client call. The action must not wait for
    /// a reconnect: a call in <see cref="ClientOptions.OnConnected"/> waits for this lock, and the
    /// reconnect waits for that callback.
    /// </summary>
    internal async Task WithOpsLockAsync(Func<Task> action, CancellationToken cancellationToken)
    {
        await _opsLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await action().ConfigureAwait(false);
        }
        finally
        {
            _opsLock.Release();
        }
    }
}
