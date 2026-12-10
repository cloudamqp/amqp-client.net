using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using CloudAMQP.Amqp.Protocol;

namespace CloudAMQP.Amqp;

/// <summary>A message delivered by a consumer or fetched with <c>basic.get</c>.</summary>
public sealed class Message
{
    private int _settled;

    internal Message(
        AmqpChannel channel,
        ulong deliveryTag,
        bool redelivered,
        string exchange,
        string routingKey,
        MessageProperties properties,
        ReadOnlyMemory<byte> body
    )
    {
        Channel = channel;
        DeliveryTag = deliveryTag;
        Redelivered = redelivered;
        Exchange = exchange;
        RoutingKey = routingKey;
        Properties = properties;
        Body = body;
    }

    /// <summary>The channel the message arrived on. Acks must go to this channel.</summary>
    public AmqpChannel Channel { get; }

    /// <summary>Delivery tag, unique per channel.</summary>
    public ulong DeliveryTag { get; }

    /// <summary>
    /// True if the broker delivered this message before, to this or another consumer.
    /// </summary>
    public bool Redelivered { get; }

    /// <summary>Exchange the message was published to. Empty for the default exchange.</summary>
    public string Exchange { get; }

    /// <summary>Routing key the message was published with.</summary>
    public string RoutingKey { get; }

    /// <summary>Message properties.</summary>
    public MessageProperties Properties { get; }

    /// <summary>
    /// Set if the client could not decode the headers, for example because they are nested too
    /// deep.
    /// </summary>
    /// <remarks>
    /// <see cref="Properties"/> then has null headers and every other property as sent. If the
    /// properties are broken outside the headers table, <see cref="Properties"/> is empty. The body
    /// is as the broker sent it. <see cref="AmqpClient"/> rejects such a message without requeue
    /// and does not give it to the handler. In no-ack mode there is nothing to reject, because the
    /// broker has already removed the message.
    /// </remarks>
    public MessageDecodeException? PropertiesError { get; internal init; }

    /// <summary>
    /// The body. With <see cref="AmqpClient"/> this is the body after decryption and decompression.
    /// The memory belongs to the message and stays valid after the handler returns.
    /// </summary>
    public ReadOnlyMemory<byte> Body { get; internal set; }

    /// <summary>Consumer tag, or null for <c>basic.get</c>.</summary>
    public string? ConsumerTag { get; internal init; }

    /// <summary>For <c>basic.get</c>: number of messages left in the queue.</summary>
    public uint MessageCount { get; internal init; }

    /// <summary>
    /// True if delivered in no-ack mode, by a consumer or <c>basic.get</c>. Ack, nack and reject
    /// then do nothing.
    /// </summary>
    public bool NoAck { get; internal set; }

    internal MessageCodecs? Codecs { get; set; }

    /// <summary>
    /// Runs once when an ack, nack or reject is buffered, or is called on a closed channel. The
    /// argument is true for a nack or reject with requeue.
    /// </summary>
    internal Action<bool>? Settling;

    /// <summary>The body decoded as UTF-8.</summary>
    public string BodyString => Encoding.UTF8.GetString(Body.Span);

    /// <summary>
    /// Deserializes the body by its content type, with the serializers registered on the client.
    /// </summary>
    /// <remarks>
    /// A message without a client uses JSON with the web defaults of System.Text.Json
    /// (camelCase). In a trimmed or Native AOT app, a message without a client reads only strings
    /// and bytes. For other types, deserialize <see cref="Body"/> with a source-generated context.
    /// </remarks>
    /// <typeparam name="T">
    /// The type to read. <see cref="string"/>, <c>byte[]</c> and
    /// <see cref="ReadOnlyMemory{T}"/> of <see cref="byte"/> return the body without a serializer.
    /// </typeparam>
    /// <returns>The deserialized body.</returns>
    /// <exception cref="MessageDecodeException">
    /// No serializer is registered for the content type, or the body could not be deserialized as
    /// <typeparamref name="T"/>.
    /// </exception>
    public T? Parse<T>() => (Codecs ?? MessageCodecs.Default).Deserialize<T>(this);

    /// <summary>
    /// True once an ack, nack or reject of the message is buffered for sending.
    /// </summary>
    public bool IsSettled => Volatile.Read(ref _settled) != 0;

    /// <summary>Acknowledges the message. Only the first ack, nack or reject is sent.</summary>
    /// <remarks>
    /// A cancel before the frame is buffered sends nothing and leaves the message unsettled. A
    /// cancel can also come after the frame is buffered. Then the broker still gets the ack.
    /// </remarks>
    /// <param name="cancellationToken">Cancels the wait for room in the write buffer.</param>
    /// <returns>
    /// A task that completes when the frame is buffered for sending, or at once when nothing is
    /// sent.
    /// </returns>
    /// <exception cref="ChannelClosedException">The channel is closed.</exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public ValueTask AckAsync(CancellationToken cancellationToken = default) =>
        SettleAsync(Method.BasicAck, 0, false, cancellationToken);

    /// <summary>
    /// Rejects the message. Without requeue, the broker dead-letters or drops it. Only the first
    /// ack, nack or reject is sent.
    /// </summary>
    /// <remarks>
    /// A cancel before the frame is buffered sends nothing and leaves the message unsettled. A
    /// cancel can also come after the frame is buffered. Then the broker still gets the reject.
    /// </remarks>
    /// <param name="requeue">True to put the message back in the queue.</param>
    /// <param name="cancellationToken">Cancels the wait for room in the write buffer.</param>
    /// <returns>
    /// A task that completes when the frame is buffered for sending, or at once when nothing is
    /// sent.
    /// </returns>
    /// <exception cref="ChannelClosedException">The channel is closed.</exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public ValueTask RejectAsync(
        bool requeue = false,
        CancellationToken cancellationToken = default
    ) => SettleAsync(Method.BasicReject, AmqpChannel.Bits(requeue), requeue, cancellationToken);

    /// <summary>
    /// Negatively acknowledges the message, the same as reject. Only the first ack, nack or reject
    /// is sent.
    /// </summary>
    /// <remarks>
    /// A cancel before the frame is buffered sends nothing and leaves the message unsettled. A
    /// cancel can also come after the frame is buffered. Then the broker still gets the nack.
    /// </remarks>
    /// <param name="requeue">True to put the message back in the queue.</param>
    /// <param name="cancellationToken">Cancels the wait for room in the write buffer.</param>
    /// <returns>
    /// A task that completes when the frame is buffered for sending, or at once when nothing is
    /// sent.
    /// </returns>
    /// <exception cref="ChannelClosedException">The channel is closed.</exception>
    /// <exception cref="ConnectionClosedException">The connection is closed.</exception>
    public ValueTask NackAsync(
        bool requeue = false,
        CancellationToken cancellationToken = default
    ) =>
        SettleAsync(Method.BasicNack, AmqpChannel.Bits(false, requeue), requeue, cancellationToken);

    private ValueTask SettleAsync(
        uint method,
        byte bits,
        bool requeue,
        CancellationToken cancellationToken
    )
    {
        if (NoAck || IsSettled)
            return ValueTask.CompletedTask;
        if (Channel.IsClosed)
            Interlocked.Exchange(ref Settling, null)?.Invoke(requeue);
        Channel.ThrowIfClosed();
        return Channel.Connection.WriteAsync(
            (message: this, method, bits, requeue),
            static (output, s) =>
            {
                Message m = s.message;
                if (m._settled != 0)
                    return;
                m.Channel.ThrowIfClosed();
                var w = new WireWriter(FrameWriter.BeginMethod(output, m.Channel.Id, s.method, 9));
                w.WriteUInt64(m.DeliveryTag);
                w.WriteUInt8(s.bits);
                FrameWriter.Finish(output, 9);
                Volatile.Write(ref m._settled, 1);
                Interlocked.Exchange(ref m.Settling, null)?.Invoke(s.requeue);
            },
            cancellationToken
        );
    }
}

/// <summary>
/// A mandatory message the broker could not route and sent back with <c>basic.return</c>.
/// </summary>
public sealed class ReturnedMessage
{
    internal ReturnedMessage(
        ushort replyCode,
        string replyText,
        string exchange,
        string routingKey,
        MessageProperties properties,
        ReadOnlyMemory<byte> body
    )
    {
        ReplyCode = replyCode;
        ReplyText = replyText;
        Exchange = exchange;
        RoutingKey = routingKey;
        Properties = properties;
        Body = body;
    }

    /// <summary>Reply code, for example 312 (NO_ROUTE).</summary>
    public ushort ReplyCode { get; }

    /// <summary>Reply text, for example NO_ROUTE.</summary>
    public string ReplyText { get; }

    /// <summary>Exchange the message was published to.</summary>
    public string Exchange { get; }

    /// <summary>Routing key the message was published with.</summary>
    public string RoutingKey { get; }

    /// <summary>Message properties.</summary>
    public MessageProperties Properties { get; }

    /// <summary>
    /// Set if the client could not decode the headers. <see cref="Properties"/> then has null
    /// headers and every other property as sent, or is empty if the properties are broken outside
    /// the headers table.
    /// </summary>
    public MessageDecodeException? PropertiesError { get; internal init; }

    /// <summary>The raw body.</summary>
    public ReadOnlyMemory<byte> Body { get; }

    /// <summary>The body decoded as UTF-8.</summary>
    public string BodyString => Encoding.UTF8.GetString(Body.Span);
}

/// <summary>Result of <c>queue.declare</c>.</summary>
/// <param name="QueueName">The queue name. The broker assigns it when the request name is
/// empty.</param>
/// <param name="MessageCount">Number of ready messages.</param>
/// <param name="ConsumerCount">Number of active consumers.</param>
public readonly record struct QueueDeclareResult(
    string QueueName,
    uint MessageCount,
    uint ConsumerCount
);
