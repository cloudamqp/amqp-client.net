using System;
using System.Buffers;
using System.Threading;
using System.Threading.Tasks;
using CloudAMQP.Amqp.Protocol;

namespace CloudAMQP.Amqp;

/// <summary>
/// Frame handling. Everything here runs on the connection's read loop and must not block.
/// </summary>
public sealed partial class AmqpChannel
{
    private enum ContentKind : byte
    {
        None,
        Deliver,
        GetOk,
        Return,
    }

    // State of the message being assembled from method, header and body frames.
    private ContentKind _contentKind;
    private ulong _contentDeliveryTag;
    private bool _contentRedelivered;
    private string _contentExchange = "";
    private string _contentRoutingKey = "";
    private string? _contentConsumerTag;
    private uint _contentMessageCount;
    private ushort _contentReplyCode;
    private string _contentReplyText = "";
    private MessageProperties? _contentProperties;
    private MessageDecodeException? _contentPropertiesError;
    private byte[] _contentBody = [];
    private int _contentReceived;

    // Exchange, routing key and consumer tag repeat between deliveries; reuse the strings.
    private readonly ShortStringCache _exchangeCache = new();
    private readonly ShortStringCache _routingKeyCache = new();
    private readonly ShortStringCache _consumerTagCache = new();

    internal void HandleMethod(ReadOnlySpan<byte> payload)
    {
        var r = new WireReader(payload);
        uint method = r.ReadUInt32();
        if (IsClosed && method is not (Method.ChannelCloseOk or Method.ChannelClose))
            return;
        switch (method)
        {
            case Method.BasicDeliver:
                StartDeliver(ref r);
                break;
            case Method.BasicAck:
                Settle(r.ReadUInt64(), (r.ReadUInt8() & 1) != 0, ack: true);
                break;
            case Method.BasicNack:
                Settle(r.ReadUInt64(), (r.ReadUInt8() & 1) != 0, ack: false);
                break;
            case Method.BasicGetOk:
                StartGetOk(ref r);
                break;
            case Method.BasicReturn:
                StartReturn(ref r);
                break;
            case Method.BasicCancel:
                HandleServerCancel(ref r);
                break;
            case Method.ChannelClose:
                HandleServerClose(ref r);
                break;
            case Method.ChannelCloseOk:
                _closeOk.TrySetResult();
                break;
            case Method.ChannelFlow:
                _ = RefuseFlowAsync();
                break;
            default:
                HandleReply(method, ref r);
                break;
        }
    }

    /// <summary>
    /// Settles confirms at once, or after the queued events of this channel when there are any, so
    /// that a confirm never overtakes a <see cref="MessageReturned"/> handler of an earlier return.
    /// </summary>
    private void Settle(ulong tag, bool multiple, bool ack)
    {
        ConfirmTracker? confirms = _confirms;
        if (confirms is null)
            return;
        if (Volatile.Read(ref _queuedEvents) == 0)
            confirms.Settle(tag, multiple, ack);
        else
            QueueEvent(
                static (s, _) =>
                {
                    s.confirms.Settle(s.tag, s.multiple, s.ack);
                    return Task.CompletedTask;
                },
                (confirms, tag, multiple, ack)
            );
    }

    /// <summary>
    /// Queues <paramref name="run"/> on the connection's event loop. It counts as queued until its
    /// task completes.
    /// </summary>
    private void QueueEvent<TState>(Func<TState, CancellationToken, Task> run, TState state)
    {
        Interlocked.Increment(ref _queuedEvents);
        Connection.QueueEvent(async token =>
        {
            try
            {
                await run(state, token).ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Decrement(ref _queuedEvents);
            }
        });
    }

    private void HandleReply(uint method, ref WireReader r)
    {
        PendingRpc? pending = Volatile.Read(ref _rpc);
        if (pending is null || !pending.Matches(method))
            throw new AmqpProtocolException(
                $"Unexpected method {Method.Name(method)} on channel {Id}, waiting for "
                    + (pending is null ? "nothing" : Method.Name(pending.Expected))
            );
        object? result = method switch
        {
            Method.QueueDeclareOk => new QueueDeclareResult(
                r.ReadShortString(),
                r.ReadUInt32(),
                r.ReadUInt32()
            ),
            Method.QueuePurgeOk or Method.QueueDeleteOk => r.ReadUInt32(),
            Method.BasicConsumeOk => RegisterConsumer(pending.Consumer!, r.ReadShortString()),
            Method.BasicCancelOk => RemoveConsumer(r.ReadShortString()),
            _ => null,
        };
        pending.Result.TrySetResult(result);
    }

    private AmqpConsumer RegisterConsumer(AmqpConsumer consumer, string tag)
    {
        // Registered here on the read loop, before the next frame, so deliveries right behind
        // consume-ok aren't lost.
        consumer.ConsumerTag = tag;
        _consumers[tag] = consumer;
        return consumer;
    }

    private object? RemoveConsumer(string tag)
    {
        if (_consumers.TryRemove(tag, out AmqpConsumer? consumer))
            EndConsumer(consumer, null);
        return null;
    }

    /// <summary>
    /// Completes a cancelled consumer. Until its buffered messages are read, a close of the channel
    /// still drops them.
    /// </summary>
    private void EndConsumer(AmqpConsumer consumer, Exception? error)
    {
        if (!consumer.NoAck && consumer.Reader.Count > 0)
        {
            _endedWithBuffer[consumer] = 0;
            _ = consumer.Completion.ContinueWith(
                static (completion, state) =>
                {
                    var (channel, ended) = ((AmqpChannel, AmqpConsumer))state!;
                    channel._endedWithBuffer.TryRemove(ended, out _);
                },
                (this, consumer),
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );
        }
        consumer.Complete(error);
    }

    private void HandleServerCancel(ref WireReader r)
    {
        string tag = r.ReadShortString();
        bool noWait = (r.ReadUInt8() & 1) != 0;
        if (_consumers.TryRemove(tag, out AmqpConsumer? consumer))
            EndConsumer(
                consumer,
                new ConsumerCancelledException(
                    $"Consumer {tag} on queue '{consumer.Queue}' cancelled by the broker"
                )
            );
        if (!noWait)
        {
            _ = SendIgnoringClosedAsync(
                Method.BasicCancelOk,
                WireWriter.ShortStringSize(tag, "tag"),
                tag,
                static (ref WireWriter w, in string t) => w.WriteShortString(t)
            );
        }
    }

    private void HandleServerClose(ref WireReader r)
    {
        ushort code = r.ReadUInt16();
        string text = r.ReadShortString();
        ushort classId = r.ReadUInt16();
        ushort methodId = r.ReadUInt16();
        Volatile.Write(ref _brokerCloseTicks, Environment.TickCount64);
        OnClosed(new ChannelClosedException(Id, code, text, classId, methodId));
        Volatile.Write(ref _closedByBroker, true);
        _ = SendCloseOkAndReleaseAsync();
    }

    private async Task SendCloseOkAndReleaseAsync()
    {
        await SendIgnoringClosedAsync(
                Method.ChannelCloseOk,
                0,
                0,
                static (ref WireWriter _, in int _) => { }
            )
            .ConfigureAwait(false);
        if (Volatile.Read(ref _closing) is null)
            Connection.ReleaseChannel(this);
    }

    private async Task RefuseFlowAsync()
    {
        const string Reason = "NOT_IMPLEMENTED - channel.flow is not supported";
        try
        {
            await CloseCoreAsync(
                    Reason,
                    540,
                    Method.ChannelFlow,
                    new ChannelClosedException(Id, 540, Reason, 20, 20),
                    CancellationToken.None
                )
                .ConfigureAwait(false);
        }
        catch (Exception e) when (e is AmqpException or TimeoutException)
        {
            // Closed meanwhile, or the broker did not answer; the channel is closed either way.
        }
    }

    private async Task SendIgnoringClosedAsync<TState>(
        uint method,
        int size,
        TState state,
        ArgsWriter<TState> args
    )
    {
        try
        {
            await Connection
                .WriteAsync(
                    (channel: this, method, size, state, args),
                    static (output, s) =>
                    {
                        if (s.method != Method.ChannelCloseOk)
                            s.channel.ThrowIfClosed();
                        var w = new WireWriter(
                            FrameWriter.BeginMethod(output, s.channel.Id, s.method, s.size)
                        );
                        s.args(ref w, s.state);
                        FrameWriter.Finish(output, s.size);
                    },
                    CancellationToken.None
                )
                .ConfigureAwait(false);
        }
        catch (AmqpException)
        {
            // The channel or the connection closed; the broker no longer needs the reply.
        }
    }

    private void StartDeliver(ref WireReader r)
    {
        _contentKind = ContentKind.Deliver;
        _contentConsumerTag = _consumerTagCache.Read(ref r);
        _contentDeliveryTag = r.ReadUInt64();
        _contentRedelivered = (r.ReadUInt8() & 1) != 0;
        _contentExchange = _exchangeCache.Read(ref r);
        _contentRoutingKey = _routingKeyCache.Read(ref r);
    }

    private void StartGetOk(ref WireReader r)
    {
        _contentKind = ContentKind.GetOk;
        _contentConsumerTag = null;
        _contentDeliveryTag = r.ReadUInt64();
        _contentRedelivered = (r.ReadUInt8() & 1) != 0;
        _contentExchange = _exchangeCache.Read(ref r);
        _contentRoutingKey = _routingKeyCache.Read(ref r);
        _contentMessageCount = r.ReadUInt32();
    }

    private void StartReturn(ref WireReader r)
    {
        _contentKind = ContentKind.Return;
        _contentReplyCode = r.ReadUInt16();
        _contentReplyText = r.ReadShortString();
        _contentExchange = _exchangeCache.Read(ref r);
        _contentRoutingKey = _routingKeyCache.Read(ref r);
    }

    internal void HandleHeader(ReadOnlySpan<byte> payload)
    {
        if (IsClosed)
            return;
        if (_contentKind == ContentKind.None)
            throw new AmqpProtocolException(
                $"Header frame without a content method on channel {Id}"
            );
        var r = new WireReader(payload);
        r.ReadUInt16(); // class
        r.ReadUInt16(); // weight
        ulong bodySize = r.ReadUInt64();
        int maxMessageSize = Connection.Options.MaxMessageSize;
        if (bodySize > (ulong)maxMessageSize)
            throw new AmqpProtocolException(
                $"Body size {bodySize} on channel {Id} is larger than MaxMessageSize "
                    + maxMessageSize
            )
            {
                ReplyCode = 501,
            };
        Exception? error;
        try
        {
            _contentProperties = MessageProperties.Decode(ref r, out error);
        }
#pragma warning disable CA1031 // The frame is intact, so bad properties cost only this message
        catch (Exception e)
#pragma warning restore CA1031
        {
            _contentProperties = new MessageProperties();
            error = e;
        }
        _contentPropertiesError = error is null
            ? null
            : new MessageDecodeException(
                $"Could not decode the message properties on channel {Id}: {error.Message}",
                error
            );
        _contentBody = bodySize == 0 ? [] : GC.AllocateUninitializedArray<byte>((int)bodySize);
        _contentReceived = 0;
        if (bodySize == 0)
            CompleteContent();
    }

    internal void HandleBody(ReadOnlySequence<byte> payload)
    {
        if (IsClosed)
            return;
        if (_contentKind == ContentKind.None || _contentProperties is null)
            throw new AmqpProtocolException($"Body frame without a header on channel {Id}");
        if (_contentReceived + payload.Length > _contentBody.Length)
            throw new AmqpProtocolException($"Body on channel {Id} is larger than its header said")
            {
                ReplyCode = 501,
            };
        payload.CopyTo(_contentBody.AsSpan(_contentReceived));
        _contentReceived += (int)payload.Length;
        if (_contentReceived == _contentBody.Length)
            CompleteContent();
    }

    private void CompleteContent()
    {
        MessageProperties properties = _contentProperties!;
        byte[] body = _contentBody;
        ContentKind kind = _contentKind;
        _contentKind = ContentKind.None;
        _contentProperties = null;
        _contentBody = [];
        switch (kind)
        {
            case ContentKind.Deliver:
                Deliver(properties, body);
                break;
            case ContentKind.GetOk:
                CompleteGet(properties, body);
                break;
            case ContentKind.Return:
                RaiseReturned(properties, body);
                break;
        }
    }

    private void Deliver(MessageProperties properties, byte[] body)
    {
        string tag = _contentConsumerTag!;
        if (!_consumers.TryGetValue(tag, out AmqpConsumer? consumer))
            return; // Cancelled meanwhile
        consumer.Deliver(
            new Message(
                this,
                _contentDeliveryTag,
                _contentRedelivered,
                _contentExchange,
                _contentRoutingKey,
                properties,
                body
            )
            {
                ConsumerTag = tag,
                NoAck = consumer.NoAck,
                PropertiesError = _contentPropertiesError,
            }
        );
    }

    private void CompleteGet(MessageProperties properties, byte[] body)
    {
        var message = new Message(
            this,
            _contentDeliveryTag,
            _contentRedelivered,
            _contentExchange,
            _contentRoutingKey,
            properties,
            body
        )
        {
            MessageCount = _contentMessageCount,
            PropertiesError = _contentPropertiesError,
        };
        PendingRpc? pending = Volatile.Read(ref _rpc);
        if (pending is null || !pending.Matches(Method.BasicGetOk))
            throw new AmqpProtocolException($"Unexpected basic.get-ok on channel {Id}");
        pending.Result.TrySetResult(message);
    }

    private void RaiseReturned(MessageProperties properties, byte[] body)
    {
        _confirms?.Return(
            _contentReplyCode,
            _contentReplyText,
            _contentExchange,
            _contentRoutingKey
        );
        Func<ReturnedMessage, CancellationToken, Task>? handlers = MessageReturned;
        if (handlers is null)
            return;
        var returned = new ReturnedMessage(
            _contentReplyCode,
            _contentReplyText,
            _contentExchange,
            _contentRoutingKey,
            properties,
            body
        )
        {
            PropertiesError = _contentPropertiesError,
        };
        foreach (var handler in Delegate.EnumerateInvocationList(handlers))
            QueueEvent(static (s, token) => s.handler(s.returned, token), (handler, returned));
    }

    internal void OnConnectionClosed(Exception reason)
    {
        OnClosed(AmqpConnection.Closed(reason));
        _closeOk.TrySetResult();
    }

    /// <summary>
    /// Marks the channel closed and fails everything waiting on it. Returns false if it was already
    /// closed.
    /// </summary>
    private bool OnClosed(Exception reason)
    {
        if (Interlocked.CompareExchange(ref _closeReason, reason, null) is not null)
            return false;
        _rpc?.Result.TrySetException(ClosedError(reason));
        ConfirmTracker? confirms = _confirms;
        if (confirms is not null && Volatile.Read(ref _queuedEvents) > 0)
            QueueEvent(
                static (s, _) =>
                {
                    s.confirms.Close(s.reason);
                    return Task.CompletedTask;
                },
                (confirms, reason)
            );
        else
            confirms?.Close(reason);
        foreach (AmqpConsumer consumer in _consumers.Values)
            consumer.Complete(ClosedError(reason));
        _consumers.Clear();
        foreach (AmqpConsumer consumer in _endedWithBuffer.Keys)
            consumer.Complete(ClosedError(reason));
        _endedWithBuffer.Clear();
        foreach (var handler in Delegate.EnumerateInvocationList(Closed))
            Connection.QueueEvent(token => handler(this, reason, token));
        return true;
    }
}
