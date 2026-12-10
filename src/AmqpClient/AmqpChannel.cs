using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using CloudAMQP.Amqp.Protocol;

namespace CloudAMQP.Amqp;

/// <summary>Writes the arguments of a method frame.</summary>
internal delegate void ArgsWriter<TState>(ref WireWriter writer, in TState state);

/// <summary>
/// A low-level AMQP channel. Methods map 1:1 to AMQP methods. Synchronous methods are serialized
/// per channel; publishes, acks and consumers can run concurrently.
/// </summary>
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
    /// loop, in order with the other events of the connection (see
    /// <see cref="AmqpConnection.Blocked"/>). A confirm that the broker sends after the return
    /// completes after the task of the handler has completed.
    /// </summary>
    /// <remarks>
    /// A handler must not await a confirm of a channel of the same connection, for example from
    /// <see cref="BasicPublishConfirmAsync"/> or <see cref="WaitForConfirmsAsync"/>. A confirm of
    /// this channel waits for the handler, and so does a confirm of another channel that has a
    /// return queued behind the handler. Pass the token on to what the handler awaits. It is
    /// cancelled when the connection has closed.
    /// </remarks>
    public event Func<ReturnedMessage, CancellationToken, Task>? MessageReturned;

    /// <summary>
    /// Raised once when the channel closes, with the channel and the reason. Runs on the
    /// connection's event loop, after the events that came before the close (see
    /// <see cref="AmqpConnection.Blocked"/>).
    /// </summary>
    /// <remarks>
    /// The token is cancelled when the connection has closed. When the channel closes because the
    /// connection closes, the token is already cancelled, or it is cancelled soon after the
    /// handler starts.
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
    /// queues. Once the close is sent, every send on the channel throws
    /// <see cref="ChannelClosedException"/>, while deliveries and confirms that the broker sent
    /// before it are still handled. A second call during the close sends nothing and waits for
    /// the close-ok too. A call while the connection closes sends nothing and returns once the
    /// connection is closed.
    /// </summary>
    /// <param name="reason">Reply text of channel.close.</param>
    /// <param name="code">Reply code of channel.close.</param>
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
    /// is closed anyway. If channel.close is sent already, the ID is not used again on this
    /// connection. If the close waited for room in the write buffer, channel.close is sent when
    /// the buffer has room, and the ID is free again after the broker's close-ok.
    /// </exception>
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

    /// <summary>
    /// Declares an exchange. Types: direct, fanout, topic, headers, or a plugin type.
    /// </summary>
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

    /// <summary>Deletes an exchange.</summary>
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
    /// Binds exchange <paramref name="destination"/> to exchange <paramref name="source"/>.
    /// </summary>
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

    /// <summary>Removes an exchange-to-exchange binding.</summary>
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

    /// <summary>
    /// Declares a queue. An empty name makes the broker assign one; read it from the result.
    /// When <paramref name="durable"/>, <paramref name="exclusive"/> or
    /// <paramref name="autoDelete"/> is null, it follows the name, like <see cref="QueueOptions"/>:
    /// a queue with a name is durable, not exclusive and not auto-delete, and a queue that the
    /// broker names is not durable, exclusive and auto-delete.
    /// </summary>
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

    /// <summary>Binds a queue to an exchange.</summary>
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

    /// <summary>Removes a queue binding.</summary>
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

    /// <summary>Removes all ready messages from a queue. Returns how many were removed.</summary>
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

    /// <summary>Deletes a queue. Returns the number of messages it held.</summary>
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
    /// Limits unacked messages per consumer (or per channel with <paramref name="global"/>).
    /// </summary>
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
    /// Starts a consumer. Read deliveries from the returned <see cref="AmqpConsumer"/>. The
    /// consumer is registered before any delivery can arrive.
    /// </summary>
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

    /// <summary>
    /// Cancels a consumer. Messages already delivered stay readable on the consumer.
    /// </summary>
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

    /// <summary>Fetches one message from a queue. Null if the queue is empty.</summary>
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
    /// </summary>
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

    /// <summary>Negatively acknowledges deliveries.</summary>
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

    /// <summary>Rejects a delivery.</summary>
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

    /// <summary>Asks the broker to redeliver all unacked messages on this channel.</summary>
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

    /// <summary>Turns on publisher confirms. Safe to call more than once.</summary>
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

    /// <summary>
    /// Waits until every publish so far is confirmed. False if the broker nacked any of them.
    /// </summary>
    /// <remarks>
    /// A nack is reported by every call that covers it, until one of them has returned false. A
    /// canceled call does not count, so the next call reports the nack.
    /// </remarks>
    public async Task<bool> WaitForConfirmsAsync(CancellationToken cancellationToken = default)
    {
        ConfirmTracker confirms = _confirms
            ?? throw new InvalidOperationException("Call ConfirmSelectAsync first");
        return await confirms.WaitForAllAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Starts a transaction mode on the channel.</summary>
    public Task TxSelectAsync(CancellationToken cancellationToken = default) =>
        CallAsync(
            Method.TxSelect,
            0,
            0,
            static (ref WireWriter _, in int _) => { },
            Method.TxSelectOk,
            cancellationToken
        );

    /// <summary>Commits the current transaction.</summary>
    public Task TxCommitAsync(CancellationToken cancellationToken = default) =>
        CallAsync(
            Method.TxCommit,
            0,
            0,
            static (ref WireWriter _, in int _) => { },
            Method.TxCommitOk,
            cancellationToken
        );

    /// <summary>Rolls back the current transaction.</summary>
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
