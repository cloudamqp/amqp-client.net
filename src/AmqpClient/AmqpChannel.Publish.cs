using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using CloudAMQP.Amqp.Protocol;

namespace CloudAMQP.Amqp;

public sealed partial class AmqpChannel
{
    private readonly record struct PublishState(
        AmqpChannel Channel,
        ReadOnlyMemory<byte> Body,
        string Exchange,
        string RoutingKey,
        MessageProperties? Properties,
        int PropsSize,
        int ArgsSize,
        bool Mandatory,
        ConfirmWaiter? Waiter
    );

    /// <summary>Publishes a message with <c>basic.publish</c>.</summary>
    /// <remarks>
    /// <para>
    /// The call returns when the frames are buffered for sending. The body can be used again right
    /// away. On a confirm channel, use <see cref="BasicPublishConfirmAsync"/> or
    /// <see cref="WaitForConfirmsAsync"/> to know that the broker has the message.
    /// </para>
    /// <para>
    /// A cancel can come after the frames are buffered. Then the broker still gets the message.
    /// </para>
    /// </remarks>
    /// <param name="body">Message body.</param>
    /// <param name="exchange">Exchange name. An empty name is the default exchange.</param>
    /// <param name="routingKey">Routing key.</param>
    /// <param name="properties">Message properties, or null.</param>
    /// <param name="mandatory">
    /// True if the broker returns the message with <c>basic.return</c> when it cannot route the
    /// message to a queue.
    /// </param>
    /// <param name="cancellationToken">Cancels the wait for room in the write buffer.</param>
    /// <returns>A task that completes when the frames are buffered for sending.</returns>
    /// <exception cref="ArgumentException">
    /// <paramref name="exchange"/> or <paramref name="routingKey"/> is null or longer than 255
    /// UTF-8 bytes, the headers are nested more than 32 levels deep, or the properties do not fit
    /// in 1 frame.
    /// </exception>
    /// <exception cref="NotSupportedException">
    /// A header value has a type with no AMQP field type.
    /// </exception>
    /// <exception cref="ChannelClosedException">The channel is closed.</exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public ValueTask BasicPublishAsync(
        ReadOnlyMemory<byte> body,
        string exchange,
        string routingKey,
        MessageProperties? properties = null,
        bool mandatory = false,
        CancellationToken cancellationToken = default
    ) =>
        PublishCoreAsync(
            body,
            exchange,
            routingKey,
            properties,
            mandatory,
            null,
            cancellationToken
        );

    /// <summary>
    /// Publishes a message and waits for the broker to confirm it. Turns on confirm mode if needed.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Concurrent calls on the same channel are fine. The broker confirms each one on its own.
    /// </para>
    /// <para>
    /// A cancel can come after the frames are buffered, or while the client waits for the confirm.
    /// Then the cancel stops only the wait, and the broker still gets the message.
    /// </para>
    /// <para>
    /// The call returns after the tasks of the <see cref="MessageReturned"/> handlers of every
    /// return that the broker sent on this channel before the confirm have completed, so do not
    /// await it in an event handler of the same connection. A <c>basic.return</c> does not say
    /// which publish it belongs to. The client knows it when exactly 1 unconfirmed mandatory
    /// publish on the channel has the exchange and routing key of the return, and then this call
    /// throws <see cref="PublishReturnedException"/>. If several had them when the return arrived,
    /// the returned one completes normally, and only the <see cref="MessageReturned"/> handler
    /// tells about the return.
    /// </para>
    /// </remarks>
    /// <param name="body">Message body.</param>
    /// <param name="exchange">Exchange name. An empty name is the default exchange.</param>
    /// <param name="routingKey">Routing key.</param>
    /// <param name="properties">Message properties, or null.</param>
    /// <param name="mandatory">
    /// True if the broker returns the message with <c>basic.return</c> when it cannot route the
    /// message to a queue.
    /// </param>
    /// <param name="cancellationToken">
    /// Cancels the wait for room in the write buffer and for the confirm. When the call turns on
    /// confirm mode, a cancel after <c>confirm.select</c> is sent closes the channel.
    /// </param>
    /// <returns>A task that completes when the broker acks the message.</returns>
    /// <exception cref="PublishNackedException">The broker nacked the message.</exception>
    /// <exception cref="PublishReturnedException">
    /// The broker returned the mandatory message, for example because no queue is bound for its
    /// routing key.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="exchange"/> or <paramref name="routingKey"/> is null or longer than 255
    /// UTF-8 bytes, the headers are nested more than 32 levels deep, or the properties do not fit
    /// in 1 frame.
    /// </exception>
    /// <exception cref="NotSupportedException">
    /// A header value has a type with no AMQP field type.
    /// </exception>
    /// <exception cref="ChannelClosedException">
    /// The channel is closed, or it closed before the broker confirmed the message.
    /// </exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask BasicPublishConfirmAsync(
        ReadOnlyMemory<byte> body,
        string exchange,
        string routingKey,
        MessageProperties? properties = null,
        bool mandatory = false,
        CancellationToken cancellationToken = default
    )
    {
        ConfirmTracker confirms = _confirms
            ?? await EnableConfirmsAsync(cancellationToken).ConfigureAwait(false);
        ConfirmWaiter waiter = confirms.RentWaiter();
        await PublishCoreAsync(
                body,
                exchange,
                routingKey,
                properties,
                mandatory,
                waiter,
                cancellationToken
            )
            .ConfigureAwait(false);
        ValueTask<bool> confirm = waiter.Task;
        bool ack;
        // AsTask allocates, so only pay for it when the caller can cancel
        if (cancellationToken.CanBeCanceled)
        {
            Task<bool> confirmed = confirm.AsTask();
            try
            {
                ack = await confirmed.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                confirmed.ObserveFault();
            }
        }
        else
        {
            ack = await confirm.ConfigureAwait(false);
        }
        if (!ack)
            throw new PublishNackedException(
                $"The broker nacked the message to exchange '{exchange}', "
                    + $"routing key '{routingKey}'"
            );
    }

    private async ValueTask<ConfirmTracker> EnableConfirmsAsync(CancellationToken cancellationToken)
    {
        await ConfirmSelectAsync(cancellationToken).ConfigureAwait(false);
        return _confirms!;
    }

    private ValueTask PublishCoreAsync(
        ReadOnlyMemory<byte> body,
        string exchange,
        string routingKey,
        MessageProperties? properties,
        bool mandatory,
        ConfirmWaiter? waiter,
        CancellationToken cancellationToken
    )
    {
        // Validate and size everything before the write lock, so the write can't fail halfway
        int argsSize = 2 + Ss(exchange, nameof(exchange)) + Ss(routingKey, nameof(routingKey)) + 1;
        int propsSize = properties?.EncodedSize() ?? 2;
        if (propsSize + 12 + FrameType.Overhead > Connection.FrameMax)
            throw new ArgumentException(
                $"Properties are {propsSize} bytes, more than frame_max {Connection.FrameMax}"
            );
        ThrowIfClosed();
        var state = new PublishState(
            this,
            body,
            exchange,
            routingKey,
            properties,
            propsSize,
            argsSize,
            mandatory,
            waiter
        );
        return Connection.WriteAsync(
            state,
            static (output, s) =>
            {
                s.Channel.ThrowIfClosed();
                // The method and header frames are committed together, so a publish that fails
                // to encode sends nothing and takes no confirm sequence number
                int methodSize = FrameType.Overhead + 4 + s.ArgsSize;
                int headerSize = FrameType.Overhead + 12 + s.PropsSize;
                Span<byte> span = output.GetSpan(methodSize + headerSize);
                var w = new WireWriter(
                    FrameWriter.BeginMethod(span, s.Channel.Id, Method.BasicPublish, s.ArgsSize)
                );
                w.WriteUInt16(0);
                w.WriteShortString(s.Exchange);
                w.WriteShortString(s.RoutingKey);
                w.WriteUInt8(Bits(s.Mandatory));
                FrameWriter.WriteHeader(
                    span[methodSize..],
                    s.Channel.Id,
                    s.Body.Length,
                    s.Properties,
                    s.PropsSize
                );
                s.Channel._confirms?.Register(
                    s.Waiter,
                    s.Mandatory ? (s.Exchange, s.RoutingKey) : null
                );
                output.Advance(methodSize + headerSize);
                FrameWriter.WriteBody(
                    output,
                    s.Channel.Id,
                    s.Body.Span,
                    s.Channel.Connection.FrameMax
                );
            },
            cancellationToken
        );
    }

    // ---- Method sending ----

    private sealed class PendingRpc(uint expected, uint alternative, AmqpConsumer? consumer)
    {
        public readonly uint Expected = expected;
        public readonly uint Alternative = alternative;
        public readonly AmqpConsumer? Consumer = consumer;
        public readonly TaskCompletionSource<object?> Result = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        public volatile bool Sent;

        public bool Matches(uint method) =>
            method == Expected || (Alternative != 0 && method == Alternative);
    }

    // The broker closes the whole connection on an oversized frame, so refuse it here
    private void ThrowIfOverFrameMax(int argsSize)
    {
        int frameMax = Connection.FrameMax;
        if (frameMax > 0 && argsSize + 4 + FrameType.Overhead > frameMax)
            throw new ArgumentException(
                $"Method arguments are {argsSize} bytes, more than frame_max {frameMax}"
            );
    }

    internal ValueTask SendAsync<TState>(
        uint method,
        int argsSize,
        TState state,
        ArgsWriter<TState> args,
        CancellationToken cancellationToken
    )
    {
        ThrowIfClosed();
        ThrowIfOverFrameMax(argsSize);
        return Connection.WriteAsync(
            (this, method, argsSize, state, args),
            static (output, s) =>
            {
                if (s.method != Method.ChannelCloseOk)
                    s.Item1.ThrowIfClosed();
                var w = new WireWriter(
                    FrameWriter.BeginMethod(output, s.Item1.Id, s.method, s.argsSize)
                );
                s.args(ref w, s.state);
                FrameWriter.Finish(output, s.argsSize);
            },
            cancellationToken
        );
    }

    private Task<object?> CallAsync<TState>(
        uint method,
        int argsSize,
        TState state,
        ArgsWriter<TState> args,
        uint reply,
        CancellationToken cancellationToken
    ) => CallAsync(method, argsSize, state, args, reply, 0, null, cancellationToken);

    /// <summary>
    /// Sends a synchronous method and waits for its reply. One call at a time per channel. If the
    /// caller cancels after the request is sent, the channel is closed, because a late reply would
    /// otherwise be taken as the reply to the next call. A cancel that comes after the reply
    /// returns the result, because the broker has done the call.
    /// </summary>
    private async Task<object?> CallAsync<TState>(
        uint method,
        int argsSize,
        TState state,
        ArgsWriter<TState> args,
        uint reply,
        uint alternative,
        AmqpConsumer? consumer,
        CancellationToken cancellationToken
    )
    {
        ThrowIfClosed();
        ThrowIfOverFrameMax(argsSize);
        await _rpcLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        var pending = new PendingRpc(reply, alternative, consumer);
        try
        {
            ThrowIfClosed();
            // Registered before sending, so a fast reply can't be missed
            Volatile.Write(ref _rpc, pending);
            await Connection
                .WriteAsync(
                    (this, method, argsSize, state, args, pending),
                    static (output, s) =>
                    {
                        s.Item1.ThrowIfClosed();
                        var w = new WireWriter(
                            FrameWriter.BeginMethod(output, s.Item1.Id, s.method, s.argsSize)
                        );
                        s.args(ref w, s.state);
                        FrameWriter.Finish(output, s.argsSize);
                        s.pending.Sent = true;
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
            return await pending.Result.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (pending.Sent)
        {
            if (pending.Result.Task.IsCompletedSuccessfully)
                return pending.Result.Task.Result;
            Abort($"Call {Method.Name(method)} was cancelled while waiting for its reply");
            throw;
        }
        finally
        {
            Interlocked.CompareExchange(ref _rpc, null, pending);
            pending.Result.Task.ObserveFault();
            _rpcLock.Release();
        }
    }

    /// <summary>
    /// Closes the channel without waiting. The ID stays reserved until the broker's close-ok.
    /// </summary>
    private void Abort(string reason)
    {
        var closing = new ChannelClosedException($"Channel {Id}: {reason}");
        if (!OnClosed(closing))
            return;
        _ = AbortAsync(closing, "", 200);
    }

    private async Task AbortAsync(ChannelClosedException closing, string reason, ushort code)
    {
        int size = 2 + WireWriter.ShortStringSize(reason, nameof(reason)) + 4;
        try
        {
            await Connection
                .WriteAsync(
                    (channel: this, closing, reason, code, size),
                    static (output, s) =>
                    {
                        AmqpChannel ch = s.channel;
                        if (ch._closing is not null || Volatile.Read(ref ch._closedByBroker))
                            return;
                        var w = new WireWriter(
                            FrameWriter.BeginMethod(output, ch.Id, Method.ChannelClose, s.size)
                        );
                        w.WriteUInt16(s.code);
                        w.WriteShortString(s.reason);
                        w.WriteUInt32(0);
                        FrameWriter.Finish(output, s.size);
                        Volatile.Write(ref ch._closing, s.closing);
                    },
                    CancellationToken.None
                )
                .ConfigureAwait(false);
            if (Volatile.Read(ref _closing) != closing)
                return;
            await _closeOk.Task.WaitAsync(CloseTimeout).ConfigureAwait(false);
        }
        catch (Exception e) when (e is AmqpException or TimeoutException) { }
        if (Volatile.Read(ref _closing) == closing && _closeOk.Task.IsCompleted)
            Connection.ReleaseChannel(this);
    }
}
