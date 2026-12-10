using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace CloudAMQP.Amqp;

/// <summary>
/// A basic.consume subscription on a low-level channel. Read deliveries with
/// <see cref="ReadAllAsync"/> or <see cref="Reader"/>.
/// </summary>
/// <remarks>
/// <para>
/// Deliveries are buffered without a limit. Set a prefetch with
/// <see cref="AmqpChannel.BasicQosAsync"/> to bound memory; in no-ack mode the broker sends as fast
/// as it can.
/// </para>
/// <para>
/// When the channel or the connection closes, the consumer drops the buffered messages that need
/// an ack, also after a cancel: the broker delivers them again, and an ack on the closed channel
/// would fail. A no-ack consumer keeps its buffered messages. After a cancel the channel stays
/// open, and the buffered messages can still be read and acked until it closes.
/// </para>
/// </remarks>
public sealed class AmqpConsumer : IAsyncDisposable
{
    private readonly TaskCompletionSource _ended = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private readonly Channel<Message> _messages =
        System.Threading.Channels.Channel.CreateUnbounded<Message>(
            new UnboundedChannelOptions
            {
                SingleWriter = true,
                AllowSynchronousContinuations = false,
            }
        );

    internal AmqpConsumer(AmqpChannel channel, string queue, bool noAck)
    {
        Channel = channel;
        Queue = queue;
        NoAck = noAck;
    }

    /// <summary>The channel the consumer runs on.</summary>
    public AmqpChannel Channel { get; }

    /// <summary>The queue consumed from.</summary>
    public string Queue { get; }

    /// <summary>Consumer tag, assigned by the client or the broker.</summary>
    public string ConsumerTag { get; internal set; } = "";

    /// <summary>True if messages are acknowledged on delivery.</summary>
    public bool NoAck { get; }

    /// <summary>Delivered messages.</summary>
    public ChannelReader<Message> Reader => _messages.Reader;

    /// <summary>
    /// Completes when the consumer ends and no buffered message is left to read. Faults with
    /// <see cref="ChannelClosedException"/> or <see cref="ConnectionClosedException"/> if the
    /// channel closes, or <see cref="ConsumerCancelledException"/> if the broker cancels it, for
    /// example because the queue was deleted.
    /// </summary>
    public Task Completion => _messages.Reader.Completion;

    /// <summary>Reads messages until the consumer ends.</summary>
    public async IAsyncEnumerable<Message> ReadAllAsync(
        [EnumeratorCancellation] CancellationToken cancellationToken = default
    )
    {
        ChannelReader<Message> reader = _messages.Reader;
        while (await reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false))
        {
            while (reader.TryRead(out Message? message))
                yield return message;
        }
    }

    /// <summary>
    /// Cancels the consumer with basic.cancel. Buffered messages can still be read and acked.
    /// </summary>
    public Task CancelAsync(CancellationToken cancellationToken = default) =>
        Channel.BasicCancelAsync(ConsumerTag, cancellationToken);

    /// <summary>Cancels the consumer if the channel is still open.</summary>
    public async ValueTask DisposeAsync()
    {
        if (Completion.IsCompleted || Channel.IsClosed)
            return;
        try
        {
            await CancelAsync().ConfigureAwait(false);
        }
        catch (AmqpException)
        {
            // The channel closed while cancelling; the consumer is gone either way.
        }
    }

    internal void Deliver(Message message) => _messages.Writer.TryWrite(message);

    /// <summary>Completes when the consumer ends, also while buffered messages are left.</summary>
    internal Task Ended => _ended.Task;

    internal void Complete(Exception? error = null)
    {
        _messages.Writer.TryComplete(error);
        _ended.TrySetResult();
        // The broker delivers these again, and an ack on the closed channel would fail
        if (Channel.IsClosed && !NoAck)
        {
            while (_messages.Reader.TryRead(out _)) { }
        }
    }
}

/// <summary>The broker cancelled the consumer, for example because its queue was deleted.</summary>
public class ConsumerCancelledException : AmqpException
{
    /// <summary>Creates an exception.</summary>
    public ConsumerCancelledException() { }

    /// <summary>Creates an exception with a message.</summary>
    public ConsumerCancelledException(string message)
        : base(message) { }

    /// <summary>Creates an exception with a message and an inner exception.</summary>
    public ConsumerCancelledException(string message, Exception innerException)
        : base(message, innerException) { }
}
