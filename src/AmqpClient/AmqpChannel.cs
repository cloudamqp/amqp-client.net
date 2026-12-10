using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using CloudAMQP.Amqp.Protocol;

namespace CloudAMQP.Amqp;

/// <summary>Writes the arguments of a method frame.</summary>
internal delegate void ArgsWriter<TState>(ref WireWriter writer, in TState state);

/// <summary>A low-level AMQP channel. Each method maps to 1 AMQP method.</summary>
/// <remarks>
/// <para>
/// All members are thread safe. On 1 channel, synchronous methods (declare, bind, get) run one at
/// a time. Publishes, acks and consumers on 1 channel can run at the same time.
/// </para>
/// <para>
/// A cancel of a synchronous method after the request is sent closes the channel. Otherwise a
/// late reply would be taken as the reply to the next call. A cancel that comes after the reply
/// returns the result, because the broker did the call.
/// </para>
/// </remarks>
public sealed partial class AmqpChannel : IAsyncDisposable
{
    private readonly SemaphoreSlim _rpcLock = new(1, 1);
    private readonly ConcurrentDictionary<string, AmqpConsumer> _consumers = new(
        StringComparer.Ordinal
    );
    private readonly ConcurrentDictionary<AmqpConsumer, byte> _endedWithBuffer = new();
    private readonly TaskCompletionSource _closeOk = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private PendingRpc? _rpc;
    private ConfirmTracker? _confirms;
    private Exception? _closeReason;
    private int _queuedEvents;
    private ChannelClosedException? _closing;
    private bool _closedByBroker;
    private long _brokerCloseTicks;

    internal AmqpChannel(AmqpConnection connection, ushort id)
    {
        Connection = connection;
        Id = id;
    }

    /// <summary>Channel ID.</summary>
    public ushort Id { get; }

    /// <summary>The connection this channel belongs to.</summary>
    public AmqpConnection Connection { get; }

    /// <summary>
    /// True once the channel is closed, by the client, the broker or a connection error.
    /// </summary>
    public bool IsClosed => Volatile.Read(ref _closeReason) is not null;

    /// <summary>Why the channel closed, or null while open.</summary>
    public Exception? CloseReason => Volatile.Read(ref _closeReason);

    /// <summary>True after <see cref="ConfirmSelectAsync"/>.</summary>
    public bool ConfirmMode => _confirms is not null;

    /// <summary>Number of publishes waiting for a broker confirm.</summary>
    public int UnconfirmedCount => _confirms?.Outstanding ?? 0;

    internal Exception? LostConfirmsError => _confirms?.LostError;

    /// <summary>
    /// <see cref="Environment.TickCount64"/> when the broker closed the channel. Set before
    /// <see cref="CloseReason"/>.
    /// </summary>
    internal long BrokerCloseTicks => Volatile.Read(ref _brokerCloseTicks);

    /// <summary>How long <see cref="CloseAsync"/> waits for close-ok. Tests shorten it.</summary>
    internal TimeSpan CloseTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Raised for mandatory messages the broker could not route. Runs on the connection's event
    /// loop.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The handlers run in order with the other events of the connection (see
    /// <see cref="AmqpConnection.Blocked"/>). A confirm that the broker sends after the return
    /// completes after the task of the handler has completed.
    /// </para>
    /// <para>
    /// A handler must not await a confirm of a channel of the same connection, for example from
    /// <see cref="BasicPublishConfirmAsync"/> or <see cref="WaitForConfirmsAsync"/>. A confirm of
    /// this channel waits for the handler, and so does a confirm of another channel that has a
    /// return queued behind the handler. Pass the token on to what the handler awaits. It is
    /// cancelled when the connection has closed.
    /// </para>
    /// </remarks>
    public event Func<ReturnedMessage, CancellationToken, Task>? MessageReturned;

    /// <summary>
    /// Raised once when the channel closes, with the channel and the reason. Runs on the
    /// connection's event loop.
    /// </summary>
    /// <remarks>
    /// The handlers run after the events that came before the close (see
    /// <see cref="AmqpConnection.Blocked"/>). The token is cancelled when the connection has
    /// closed. When the channel closes because the connection closes, the token is already
    /// cancelled, or it is cancelled soon after the handler starts.
    /// </remarks>
    public event Func<AmqpChannel, Exception, CancellationToken, Task>? Closed;

    internal Task OpenAsync(CancellationToken cancellationToken) =>
        CallAsync(
            Method.ChannelOpen,
            1,
            0,
            static (ref WireWriter w, in int _) => w.WriteUInt8(0),
            Method.ChannelOpenOk,
            cancellationToken
        );

    /// <summary>
    /// Closes the channel and waits for the broker's close-ok. Unacked messages go back to their
    /// queues.
    /// </summary>
    /// <remarks>
    /// Once the close is sent, every send on the channel throws
    /// <see cref="ChannelClosedException"/>. Deliveries and confirms that the broker sent before
    /// the close are still handled. A second call during the close sends nothing and waits for the
    /// close-ok too. A call while the connection closes sends nothing and returns once the
    /// connection is closed.
    /// </remarks>
    /// <param name="reason">Reply text of <c>channel.close</c>.</param>
    /// <param name="code">Reply code of <c>channel.close</c>.</param>
    /// <param name="cancellationToken">
    /// Ends the wait of the caller: for room in the write buffer and for close-ok. The channel is
    /// closed anyway.
    /// </param>
    /// <exception cref="TimeoutException">
    /// The broker did not answer within 30 seconds. The channel is closed anyway, and its ID is
    /// not used again on this connection.
    /// </exception>
    /// <exception cref="OperationCanceledException">
    /// <paramref name="cancellationToken"/> was cancelled before the broker answered. The channel
    /// is closed anyway. If <c>channel.close</c> is sent already, the ID is not used again on this
    /// connection. If the close waited for room in the write buffer, <c>channel.close</c> is sent
    /// when the buffer has room, and the ID is free again after the broker's close-ok.
    /// </exception>
    /// <returns>A task that completes when the channel is closed.</returns>
    public Task CloseAsync(
        string reason = "",
        ushort code = 200,
        CancellationToken cancellationToken = default
    ) =>
        CloseCoreAsync(
            reason,
            code,
            0,
            new ChannelClosedException($"Channel {Id} closed by the client"),
            cancellationToken
        );

    /// <summary>
    /// Closes the channel with the class and method ID of <paramref name="method"/>, the method
    /// that caused the close, or 0. Sends fail with <paramref name="closing"/>.
    /// </summary>
    private async Task CloseCoreAsync(
        string reason,
        ushort code,
        uint method,
        ChannelClosedException closing,
        CancellationToken cancellationToken
    )
    {
        if (IsClosed)
            return;
        int size = 2 + WireWriter.ShortStringSize(reason, nameof(reason)) + 4;
        try
        {
            await Connection
                .WriteAsync(
                    (channel: this, closing, reason, code, method, size),
                    static (output, s) =>
                    {
                        AmqpChannel ch = s.channel;
                        if (ch._closing is not null)
                            return;
                        ch.ThrowIfClosed();
                        var w = new WireWriter(
                            FrameWriter.BeginMethod(output, ch.Id, Method.ChannelClose, s.size)
                        );
                        w.WriteUInt16(s.code);
                        w.WriteShortString(s.reason);
                        w.WriteUInt32(s.method);
                        FrameWriter.Finish(output, s.size);
                        Volatile.Write(ref ch._closing, s.closing);
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
            await _closeOk.Task.WaitAsync(CloseTimeout, cancellationToken).ConfigureAwait(false);
        }
        catch (ConnectionClosedException)
        {
            await _closeOk.Task.WaitAsync(CloseTimeout, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (Volatile.Read(ref _closing) is null)
        {
            if (OnClosed(closing))
                _ = AbortAsync(closing, reason, code);
            throw;
        }
        finally
        {
            OnClosed(closing);
            if (Volatile.Read(ref _closing) == closing && _closeOk.Task.IsCompleted)
                Connection.ReleaseChannel(this);
        }
    }

    /// <summary>
    /// Closes the channel like <see cref="CloseAsync"/>, but does not throw when the channel is
    /// already closed or the broker does not answer.
    /// </summary>
    /// <returns>A task that completes when the channel is closed.</returns>
    public async ValueTask DisposeAsync()
    {
        try
        {
            await CloseAsync().ConfigureAwait(false);
        }
        catch (Exception e) when (e is AmqpException or TimeoutException)
        {
            // Already closed by the broker or the connection, or the broker didn't answer.
        }
    }

    // ---- Exchanges ----

    /// <summary>Declares an exchange with <c>exchange.declare</c>.</summary>
    /// <param name="name">Exchange name.</param>
    /// <param name="type">
    /// Exchange type: <c>direct</c>, <c>fanout</c>, <c>topic</c>, <c>headers</c> or a plugin type.
    /// </param>
    /// <param name="durable">True if the exchange survives a broker restart.</param>
    /// <param name="autoDelete">
    /// True if the broker deletes the exchange when its last binding is removed.
    /// </param>
    /// <param name="internal">True if clients cannot publish to the exchange directly.</param>
    /// <param name="passive">
    /// True to only check that the exchange exists. The broker closes the channel with 404
    /// (NOT_FOUND) if it does not.
    /// </param>
    /// <param name="arguments">Optional arguments, or null.</param>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>A task that completes when the broker sends <c>exchange.declare-ok</c>.</returns>
    /// <exception cref="ArgumentException">
    /// A name is null or longer than 255 UTF-8 bytes, or <paramref name="arguments"/> is nested
    /// more than 32 levels deep.
    /// </exception>
    /// <exception cref="NotSupportedException">
    /// A value in <paramref name="arguments"/> has a type with no AMQP field type.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or the broker closed it because of this call.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public Task ExchangeDeclareAsync(
        string name,
        string type,
        bool durable = true,
        bool autoDelete = false,
        bool @internal = false,
        bool passive = false,
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    )
    {
        int size =
            2 + Ss(name, nameof(name)) + Ss(type, nameof(type)) + 1 + FieldTable.Size(arguments);
        byte bits = Bits(passive, durable, autoDelete, @internal);
        return CallAsync(
            Method.ExchangeDeclare,
            size,
            (name, type, bits, arguments),
            static (
                ref WireWriter w,
                in (
                    string name,
                    string type,
                    byte bits,
                    IReadOnlyDictionary<string, object?>? args
                ) s
            ) =>
            {
                w.WriteUInt16(0);
                w.WriteShortString(s.name);
                w.WriteShortString(s.type);
                w.WriteUInt8(s.bits);
                w.WriteTable(s.args);
            },
            Method.ExchangeDeclareOk,
            cancellationToken
        );
    }

    /// <summary>Deletes an exchange with <c>exchange.delete</c>.</summary>
    /// <param name="name">Exchange name.</param>
    /// <param name="ifUnused">True to delete the exchange only if it has no bindings.</param>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>A task that completes when the broker sends <c>exchange.delete-ok</c>.</returns>
    /// <exception cref="ArgumentException">
    /// A name is null or longer than 255 UTF-8 bytes.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or the broker closed it because of this call.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public Task ExchangeDeleteAsync(
        string name,
        bool ifUnused = false,
        CancellationToken cancellationToken = default
    )
    {
        int size = 2 + Ss(name, nameof(name)) + 1;
        return CallAsync(
            Method.ExchangeDelete,
            size,
            (name, ifUnused),
            static (ref WireWriter w, in (string name, bool ifUnused) s) =>
            {
                w.WriteUInt16(0);
                w.WriteShortString(s.name);
                w.WriteUInt8(Bits(s.ifUnused));
            },
            Method.ExchangeDeleteOk,
            cancellationToken
        );
    }

    /// <summary>
    /// Binds exchange <paramref name="destination"/> to exchange <paramref name="source"/> with
    /// <c>exchange.bind</c>.
    /// </summary>
    /// <param name="destination">Exchange that gets the messages.</param>
    /// <param name="source">Exchange that sends the messages.</param>
    /// <param name="bindingKey">Binding key that the routing key of a message must match.</param>
    /// <param name="arguments">Optional arguments, or null.</param>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>A task that completes when the broker sends <c>exchange.bind-ok</c>.</returns>
    /// <exception cref="ArgumentException">
    /// A name is null or longer than 255 UTF-8 bytes, or <paramref name="arguments"/> is nested
    /// more than 32 levels deep.
    /// </exception>
    /// <exception cref="NotSupportedException">
    /// A value in <paramref name="arguments"/> has a type with no AMQP field type.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or the broker closed it because of this call.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public Task ExchangeBindAsync(
        string destination,
        string source,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    ) =>
        BindCallAsync(
            Method.ExchangeBind,
            Method.ExchangeBindOk,
            destination,
            source,
            bindingKey,
            arguments,
            cancellationToken
        );

    /// <summary>Removes an exchange-to-exchange binding with <c>exchange.unbind</c>.</summary>
    /// <param name="destination">Exchange that gets the messages.</param>
    /// <param name="source">Exchange that sends the messages.</param>
    /// <param name="bindingKey">Binding key of the binding.</param>
    /// <param name="arguments">Arguments of the binding, or null.</param>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>A task that completes when the broker sends <c>exchange.unbind-ok</c>.</returns>
    /// <exception cref="ArgumentException">
    /// A name is null or longer than 255 UTF-8 bytes, or <paramref name="arguments"/> is nested
    /// more than 32 levels deep.
    /// </exception>
    /// <exception cref="NotSupportedException">
    /// A value in <paramref name="arguments"/> has a type with no AMQP field type.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or the broker closed it because of this call.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public Task ExchangeUnbindAsync(
        string destination,
        string source,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    ) =>
        BindCallAsync(
            Method.ExchangeUnbind,
            Method.ExchangeUnbindOk,
            destination,
            source,
            bindingKey,
            arguments,
            cancellationToken
        );

    // ---- Queues ----

    /// <summary>Declares a queue with <c>queue.declare</c>.</summary>
    /// <remarks>
    /// When <paramref name="durable"/>, <paramref name="exclusive"/> or
    /// <paramref name="autoDelete"/> is null, it follows the name, like <see cref="QueueOptions"/>.
    /// A queue with a name is durable, not exclusive and not auto-delete. A queue that the broker
    /// names is not durable, exclusive and auto-delete.
    /// </remarks>
    /// <param name="name">
    /// Queue name. An empty name makes the broker assign one. Read it from the result.
    /// </param>
    /// <param name="durable">
    /// True if the queue survives a broker restart. Null follows the name.
    /// </param>
    /// <param name="exclusive">
    /// True if only this connection can use the queue, and the queue goes away with the
    /// connection. Null follows the name.
    /// </param>
    /// <param name="autoDelete">
    /// True if the broker deletes the queue when its last consumer is cancelled. Null follows the
    /// name.
    /// </param>
    /// <param name="passive">
    /// True to only check that the queue exists. The broker closes the channel with 404
    /// (NOT_FOUND) if it does not.
    /// </param>
    /// <param name="arguments">Optional arguments, or null.</param>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>The queue name, and its counts of ready messages and consumers.</returns>
    /// <exception cref="ArgumentException">
    /// A name is null or longer than 255 UTF-8 bytes, or <paramref name="arguments"/> is nested
    /// more than 32 levels deep.
    /// </exception>
    /// <exception cref="NotSupportedException">
    /// A value in <paramref name="arguments"/> has a type with no AMQP field type.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or the broker closed it because of this call.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public async Task<QueueDeclareResult> QueueDeclareAsync(
        string name = "",
        bool? durable = null,
        bool? exclusive = null,
        bool? autoDelete = null,
        bool passive = false,
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(name);
        int size = 2 + Ss(name, nameof(name)) + 1 + FieldTable.Size(arguments);
        bool serverNamed = name.Length == 0;
        byte bits = Bits(
            passive,
            durable ?? !serverNamed,
            exclusive ?? serverNamed,
            autoDelete ?? serverNamed
        );
        object? result = await CallAsync(
                Method.QueueDeclare,
                size,
                (name, bits, arguments),
                static (
                    ref WireWriter w,
                    in (string name, byte bits, IReadOnlyDictionary<string, object?>? args) s
                ) =>
                {
                    w.WriteUInt16(0);
                    w.WriteShortString(s.name);
                    w.WriteUInt8(s.bits);
                    w.WriteTable(s.args);
                },
                Method.QueueDeclareOk,
                0,
                null,
                cancellationToken
            )
            .ConfigureAwait(false);
        return (QueueDeclareResult)result!;
    }

    /// <summary>Binds a queue to an exchange with <c>queue.bind</c>.</summary>
    /// <param name="queue">Queue name.</param>
    /// <param name="exchange">Exchange name.</param>
    /// <param name="bindingKey">Binding key that the routing key of a message must match.</param>
    /// <param name="arguments">Optional arguments, or null.</param>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>A task that completes when the broker sends <c>queue.bind-ok</c>.</returns>
    /// <exception cref="ArgumentException">
    /// A name is null or longer than 255 UTF-8 bytes, or <paramref name="arguments"/> is nested
    /// more than 32 levels deep.
    /// </exception>
    /// <exception cref="NotSupportedException">
    /// A value in <paramref name="arguments"/> has a type with no AMQP field type.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or the broker closed it because of this call.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public Task QueueBindAsync(
        string queue,
        string exchange,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    ) =>
        BindCallAsync(
            Method.QueueBind,
            Method.QueueBindOk,
            queue,
            exchange,
            bindingKey,
            arguments,
            cancellationToken
        );

    /// <summary>Removes a queue binding with <c>queue.unbind</c>.</summary>
    /// <param name="queue">Queue name.</param>
    /// <param name="exchange">Exchange name.</param>
    /// <param name="bindingKey">Binding key of the binding.</param>
    /// <param name="arguments">Arguments of the binding, or null.</param>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>A task that completes when the broker sends <c>queue.unbind-ok</c>.</returns>
    /// <exception cref="ArgumentException">
    /// A name is null or longer than 255 UTF-8 bytes, or <paramref name="arguments"/> is nested
    /// more than 32 levels deep.
    /// </exception>
    /// <exception cref="NotSupportedException">
    /// A value in <paramref name="arguments"/> has a type with no AMQP field type.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or the broker closed it because of this call.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public Task QueueUnbindAsync(
        string queue,
        string exchange,
        string bindingKey = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    )
    {
        // queue.unbind has no no-wait bit, unlike the other bind methods.
        int size =
            2
            + Ss(queue, nameof(queue))
            + Ss(exchange, nameof(exchange))
            + Ss(bindingKey, nameof(bindingKey))
            + FieldTable.Size(arguments);
        return CallAsync(
            Method.QueueUnbind,
            size,
            (queue, exchange, bindingKey, arguments),
            static (
                ref WireWriter w,
                in (string q, string x, string key, IReadOnlyDictionary<string, object?>? args) s
            ) =>
            {
                w.WriteUInt16(0);
                w.WriteShortString(s.q);
                w.WriteShortString(s.x);
                w.WriteShortString(s.key);
                w.WriteTable(s.args);
            },
            Method.QueueUnbindOk,
            cancellationToken
        );
    }

    /// <summary>Removes all ready messages from a queue with <c>queue.purge</c>.</summary>
    /// <param name="queue">Queue name.</param>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>The number of messages that the broker removed.</returns>
    /// <exception cref="ArgumentException">
    /// A name is null or longer than 255 UTF-8 bytes.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or the broker closed it because of this call.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public async Task<uint> QueuePurgeAsync(
        string queue,
        CancellationToken cancellationToken = default
    )
    {
        int size = 2 + Ss(queue, nameof(queue)) + 1;
        object? result = await CallAsync(
                Method.QueuePurge,
                size,
                queue,
                static (ref WireWriter w, in string q) =>
                {
                    w.WriteUInt16(0);
                    w.WriteShortString(q);
                    w.WriteUInt8(0);
                },
                Method.QueuePurgeOk,
                0,
                null,
                cancellationToken
            )
            .ConfigureAwait(false);
        return (uint)result!;
    }

    /// <summary>Deletes a queue with <c>queue.delete</c>.</summary>
    /// <param name="queue">Queue name.</param>
    /// <param name="ifUnused">True to delete the queue only if it has no consumers.</param>
    /// <param name="ifEmpty">True to delete the queue only if it has no messages.</param>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>The number of messages that the queue held.</returns>
    /// <exception cref="ArgumentException">
    /// A name is null or longer than 255 UTF-8 bytes.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or the broker closed it because of this call.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public async Task<uint> QueueDeleteAsync(
        string queue,
        bool ifUnused = false,
        bool ifEmpty = false,
        CancellationToken cancellationToken = default
    )
    {
        int size = 2 + Ss(queue, nameof(queue)) + 1;
        object? result = await CallAsync(
                Method.QueueDelete,
                size,
                (queue, Bits(ifUnused, ifEmpty)),
                static (ref WireWriter w, in (string q, byte bits) s) =>
                {
                    w.WriteUInt16(0);
                    w.WriteShortString(s.q);
                    w.WriteUInt8(s.bits);
                },
                Method.QueueDeleteOk,
                0,
                null,
                cancellationToken
            )
            .ConfigureAwait(false);
        return (uint)result!;
    }

    // ---- Basic ----

    /// <summary>
    /// Limits unacked messages per consumer, or per channel with <paramref name="global"/>.
    /// Sends <c>basic.qos</c>.
    /// </summary>
    /// <param name="prefetchCount">Maximum number of unacked messages. 0 means no limit.</param>
    /// <param name="prefetchSize">
    /// Maximum size of unacked messages in bytes. 0 means no limit.
    /// </param>
    /// <param name="global">
    /// True to apply the limit to the channel, false for each consumer.
    /// </param>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>A task that completes when the broker sends <c>basic.qos-ok</c>.</returns>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or the broker closed it because of this call.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public Task BasicQosAsync(
        ushort prefetchCount,
        uint prefetchSize = 0,
        bool global = false,
        CancellationToken cancellationToken = default
    ) =>
        CallAsync(
            Method.BasicQos,
            7,
            (prefetchCount, prefetchSize, global),
            static (ref WireWriter w, in (ushort count, uint size, bool global) s) =>
            {
                w.WriteUInt32(s.size);
                w.WriteUInt16(s.count);
                w.WriteUInt8(Bits(s.global));
            },
            Method.BasicQosOk,
            cancellationToken
        );

    /// <summary>
    /// Starts a consumer with <c>basic.consume</c>. Read deliveries from the returned
    /// <see cref="AmqpConsumer"/>.
    /// </summary>
    /// <remarks>The consumer is registered before any delivery can arrive.</remarks>
    /// <param name="queue">Queue name.</param>
    /// <param name="noAck">True if the broker treats messages as acked when it sends them.</param>
    /// <param name="exclusive">True if no other consumer can consume from the queue.</param>
    /// <param name="consumerTag">Consumer tag. An empty tag makes the broker assign one.</param>
    /// <param name="arguments">Optional arguments, or null.</param>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>The consumer.</returns>
    /// <exception cref="ArgumentException">
    /// A name is null or longer than 255 UTF-8 bytes, or <paramref name="arguments"/> is nested
    /// more than 32 levels deep.
    /// </exception>
    /// <exception cref="NotSupportedException">
    /// A value in <paramref name="arguments"/> has a type with no AMQP field type.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or the broker closed it because of this call.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public async Task<AmqpConsumer> BasicConsumeAsync(
        string queue,
        bool noAck = false,
        bool exclusive = false,
        string consumerTag = "",
        IReadOnlyDictionary<string, object?>? arguments = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(queue);
        ArgumentNullException.ThrowIfNull(consumerTag);
        var consumer = new AmqpConsumer(this, queue, noAck);
        int size =
            2
            + Ss(queue, nameof(queue))
            + Ss(consumerTag, nameof(consumerTag))
            + 1
            + FieldTable.Size(arguments);
        byte bits = Bits(false, noAck, exclusive);
        await CallAsync(
                Method.BasicConsume,
                size,
                (queue, consumerTag, bits, arguments),
                static (
                    ref WireWriter w,
                    in (
                        string q,
                        string tag,
                        byte bits,
                        IReadOnlyDictionary<string, object?>? args
                    ) s
                ) =>
                {
                    w.WriteUInt16(0);
                    w.WriteShortString(s.q);
                    w.WriteShortString(s.tag);
                    w.WriteUInt8(s.bits);
                    w.WriteTable(s.args);
                },
                Method.BasicConsumeOk,
                0,
                consumer,
                cancellationToken
            )
            .ConfigureAwait(false);
        return consumer;
    }

    /// <summary>Cancels a consumer with <c>basic.cancel</c>.</summary>
    /// <remarks>Messages already delivered stay readable on the consumer.</remarks>
    /// <param name="consumerTag">Tag of the consumer.</param>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>A task that completes when the broker sends <c>basic.cancel-ok</c>.</returns>
    /// <exception cref="ArgumentException">
    /// <paramref name="consumerTag"/> is null or longer than 255 UTF-8 bytes.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or the broker closed it because of this call.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public Task BasicCancelAsync(string consumerTag, CancellationToken cancellationToken = default)
    {
        int size = Ss(consumerTag, nameof(consumerTag)) + 1;
        return CallAsync(
            Method.BasicCancel,
            size,
            consumerTag,
            static (ref WireWriter w, in string tag) =>
            {
                w.WriteShortString(tag);
                w.WriteUInt8(0);
            },
            Method.BasicCancelOk,
            cancellationToken
        );
    }

    /// <summary>Fetches one message from a queue with <c>basic.get</c>.</summary>
    /// <param name="queue">Queue name.</param>
    /// <param name="noAck">True if the broker treats the message as acked when it sends it.</param>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>The message, or null if the queue is empty.</returns>
    /// <exception cref="ArgumentException">
    /// A name is null or longer than 255 UTF-8 bytes.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or the broker closed it because of this call.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public async Task<Message?> BasicGetAsync(
        string queue,
        bool noAck = false,
        CancellationToken cancellationToken = default
    )
    {
        int size = 2 + Ss(queue, nameof(queue)) + 1;
        object? result = await CallAsync(
                Method.BasicGet,
                size,
                (queue, noAck),
                static (ref WireWriter w, in (string q, bool noAck) s) =>
                {
                    w.WriteUInt16(0);
                    w.WriteShortString(s.q);
                    w.WriteUInt8(Bits(s.noAck));
                },
                Method.BasicGetOk,
                Method.BasicGetEmpty,
                null,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (result is Message message)
            message.NoAck = noAck;
        return (Message?)result;
    }

    /// <summary>
    /// Acknowledges a delivery, or every delivery up to the tag with <paramref name="multiple"/>.
    /// Sends <c>basic.ack</c>.
    /// </summary>
    /// <param name="deliveryTag">Delivery tag of the message.</param>
    /// <param name="multiple">
    /// True to acknowledge every delivery up to and including the tag.
    /// </param>
    /// <param name="cancellationToken">Cancels the wait for room in the write buffer.</param>
    /// <returns>A task that completes when the frame is buffered for sending.</returns>
    /// <exception cref="ChannelClosedException">The channel is closed.</exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public ValueTask BasicAckAsync(
        ulong deliveryTag,
        bool multiple = false,
        CancellationToken cancellationToken = default
    ) =>
        SendAsync(
            Method.BasicAck,
            9,
            (deliveryTag, multiple),
            static (ref WireWriter w, in (ulong tag, bool multiple) s) =>
            {
                w.WriteUInt64(s.tag);
                w.WriteUInt8(Bits(s.multiple));
            },
            cancellationToken
        );

    /// <summary>Negatively acknowledges deliveries with <c>basic.nack</c>.</summary>
    /// <param name="deliveryTag">Delivery tag of the message.</param>
    /// <param name="multiple">True to nack every delivery up to and including the tag.</param>
    /// <param name="requeue">
    /// True to put the messages back in the queue. False makes the broker dead-letter or drop them.
    /// </param>
    /// <param name="cancellationToken">Cancels the wait for room in the write buffer.</param>
    /// <returns>A task that completes when the frame is buffered for sending.</returns>
    /// <exception cref="ChannelClosedException">The channel is closed.</exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public ValueTask BasicNackAsync(
        ulong deliveryTag,
        bool multiple = false,
        bool requeue = false,
        CancellationToken cancellationToken = default
    ) =>
        SendAsync(
            Method.BasicNack,
            9,
            (deliveryTag, Bits(multiple, requeue)),
            static (ref WireWriter w, in (ulong tag, byte bits) s) =>
            {
                w.WriteUInt64(s.tag);
                w.WriteUInt8(s.bits);
            },
            cancellationToken
        );

    /// <summary>Rejects a delivery with <c>basic.reject</c>.</summary>
    /// <param name="deliveryTag">Delivery tag of the message.</param>
    /// <param name="requeue">
    /// True to put the message back in the queue. False makes the broker dead-letter or drop it.
    /// </param>
    /// <param name="cancellationToken">Cancels the wait for room in the write buffer.</param>
    /// <returns>A task that completes when the frame is buffered for sending.</returns>
    /// <exception cref="ChannelClosedException">The channel is closed.</exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public ValueTask BasicRejectAsync(
        ulong deliveryTag,
        bool requeue = false,
        CancellationToken cancellationToken = default
    ) =>
        SendAsync(
            Method.BasicReject,
            9,
            (deliveryTag, requeue),
            static (ref WireWriter w, in (ulong tag, bool requeue) s) =>
            {
                w.WriteUInt64(s.tag);
                w.WriteUInt8(Bits(s.requeue));
            },
            cancellationToken
        );

    /// <summary>
    /// Asks the broker to deliver all unacked messages on this channel again. Sends
    /// <c>basic.recover</c>.
    /// </summary>
    /// <param name="requeue">True to put the messages back in their queues.</param>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>A task that completes when the broker sends <c>basic.recover-ok</c>.</returns>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or the broker closed it because of this call.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public Task BasicRecoverAsync(
        bool requeue = true,
        CancellationToken cancellationToken = default
    ) =>
        CallAsync(
            Method.BasicRecover,
            1,
            requeue,
            static (ref WireWriter w, in bool requeue) => w.WriteUInt8(Bits(requeue)),
            Method.BasicRecoverOk,
            cancellationToken
        );

    // ---- Confirm and Tx ----

    /// <summary>Turns on publisher confirms with <c>confirm.select</c>.</summary>
    /// <remarks>A call on a channel that is already in confirm mode sends nothing.</remarks>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>A task that completes when the channel is in confirm mode.</returns>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or the broker closed it because of this call.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public async Task ConfirmSelectAsync(CancellationToken cancellationToken = default)
    {
        if (_confirms is not null)
            return;
        await CallAsync(
                Method.ConfirmSelect,
                1,
                this,
                static (ref WireWriter w, in AmqpChannel ch) =>
                {
                    w.WriteUInt8(0);
                    // Created in the same critical section as the select frame, so sequence numbers
                    // start right after it.
                    ch._confirms ??= new ConfirmTracker();
                },
                Method.ConfirmSelectOk,
                0,
                null,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    /// <summary>Waits until the broker confirms every publish so far.</summary>
    /// <remarks>
    /// A nack is reported by every call that covers it, until one of them has returned false. A
    /// canceled call does not count, so the next call reports the nack.
    /// </remarks>
    /// <param name="cancellationToken">Cancels the wait.</param>
    /// <returns>True if the broker acked every publish, false if it nacked any of them.</returns>
    /// <exception cref="InvalidOperationException">The channel is not in confirm mode.</exception>
    /// <exception cref="ChannelClosedException">The channel is closed.</exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public async Task<bool> WaitForConfirmsAsync(CancellationToken cancellationToken = default)
    {
        ConfirmTracker confirms = _confirms
            ?? throw new InvalidOperationException("Call ConfirmSelectAsync first");
        return await confirms.WaitForAllAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Puts the channel in transaction mode with <c>tx.select</c>.</summary>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>A task that completes when the broker sends <c>tx.select-ok</c>.</returns>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or the broker closed it because of this call.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public Task TxSelectAsync(CancellationToken cancellationToken = default) =>
        CallAsync(
            Method.TxSelect,
            0,
            0,
            static (ref WireWriter _, in int _) => { },
            Method.TxSelectOk,
            cancellationToken
        );

    /// <summary>Commits the current transaction with <c>tx.commit</c>.</summary>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>A task that completes when the broker sends <c>tx.commit-ok</c>.</returns>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or the broker closed it because of this call.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public Task TxCommitAsync(CancellationToken cancellationToken = default) =>
        CallAsync(
            Method.TxCommit,
            0,
            0,
            static (ref WireWriter _, in int _) => { },
            Method.TxCommitOk,
            cancellationToken
        );

    /// <summary>Rolls back the current transaction with <c>tx.rollback</c>.</summary>
    /// <param name="cancellationToken">
    /// Cancels the wait for the reply. A cancel after the request is sent closes the channel.
    /// </param>
    /// <returns>A task that completes when the broker sends <c>tx.rollback-ok</c>.</returns>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or the broker closed it because of this call.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public Task TxRollbackAsync(CancellationToken cancellationToken = default) =>
        CallAsync(
            Method.TxRollback,
            0,
            0,
            static (ref WireWriter _, in int _) => { },
            Method.TxRollbackOk,
            cancellationToken
        );

    // ---- Helpers ----

    private Task<object?> BindCallAsync(
        uint method,
        uint reply,
        string destination,
        string source,
        string key,
        IReadOnlyDictionary<string, object?>? arguments,
        CancellationToken cancellationToken
    )
    {
        int size =
            2
            + Ss(destination, nameof(destination))
            + Ss(source, nameof(source))
            + Ss(key, "bindingKey")
            + 1
            + FieldTable.Size(arguments);
        return CallAsync(
            method,
            size,
            (destination, source, key, arguments),
            static (
                ref WireWriter w,
                in (
                    string dest,
                    string src,
                    string key,
                    IReadOnlyDictionary<string, object?>? args
                ) s
            ) =>
            {
                w.WriteUInt16(0);
                w.WriteShortString(s.dest);
                w.WriteShortString(s.src);
                w.WriteShortString(s.key);
                w.WriteUInt8(0);
                w.WriteTable(s.args);
            },
            reply,
            cancellationToken
        );
    }

    private static int Ss(string value, string name)
    {
        ArgumentNullException.ThrowIfNull(value, name);
        return WireWriter.ShortStringSize(value, name);
    }

    internal static byte Bits(
        bool b0,
        bool b1 = false,
        bool b2 = false,
        bool b3 = false,
        bool b4 = false
    ) => (byte)((b0 ? 1 : 0) | (b1 ? 2 : 0) | (b2 ? 4 : 0) | (b3 ? 8 : 0) | (b4 ? 16 : 0));

    internal void ThrowIfClosed()
    {
        Exception? reason = Volatile.Read(ref _closeReason) ?? Volatile.Read(ref _closing);
        if (reason is not null)
            throw ClosedError(reason);
    }

    internal static Exception ClosedError(Exception reason, int unconfirmedPublishes = 0) =>
        reason switch
        {
            ChannelClosedException c when c.ReplyCode != 0 => new ChannelClosedException(
                c.ChannelId,
                c.ReplyCode,
                c.ReplyText,
                c.ClassId,
                c.MethodId
            )
            {
                UnconfirmedPublishes = unconfirmedPublishes,
            },
            ChannelClosedException c => new ChannelClosedException(c.Message, c)
            {
                UnconfirmedPublishes = unconfirmedPublishes,
            },
            _ => AmqpConnection.Closed(reason),
        };

    /// <inheritdoc/>
    public override string ToString() => $"AmqpChannel({Id})";
}
