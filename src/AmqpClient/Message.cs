using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace CloudAMQP.Amqp;

/// <summary>A message delivered by a consumer or fetched with basic.get.</summary>
public sealed class Message
{
    private int _settled;

    internal Message(
        AmqpChannel channel,
        ulong deliveryTag,
        bool redelivered,
        string exchange,
        string routingKey,
        Properties properties,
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
    public Properties Properties { get; }

    /// <summary>
    /// Set if the client could not decode the headers, for example because they are nested too
    /// deep. <see cref="Properties"/> then has null headers and every other property as sent. If
    /// the properties are broken outside the headers table, <see cref="Properties"/> is empty. The
    /// body is as the broker sent it. <see cref="AmqpClient"/> rejects such a message without
    /// requeue and does not give it to the handler. In no-ack mode there is nothing to reject:
    /// the broker has already removed the message.
    /// </summary>
    public MessageDecodeException? PropertiesError { get; internal init; }

    /// <summary>
    /// The body. With <see cref="AmqpClient"/> this is the body after decryption and decompression.
    /// The memory belongs to the message and stays valid after the handler returns.
    /// </summary>
    public ReadOnlyMemory<byte> Body { get; internal set; }

    /// <summary>Consumer tag, or null for basic.get.</summary>
    public string? ConsumerTag { get; internal init; }

    /// <summary>For basic.get: number of messages left in the queue.</summary>
    public uint MessageCount { get; internal init; }

    /// <summary>
    /// True if delivered in no-ack mode (consumer or basic.get); ack, nack and reject then do
    /// nothing.
    /// </summary>
    public bool NoAck { get; internal set; }

    internal MessageCodecs? Codecs { get; set; }

    /// <summary>The body decoded as UTF-8.</summary>
    public string BodyString => Encoding.UTF8.GetString(Body.Span);

    /// <summary>
    /// Deserializes the body by its content type, with the serializers registered on the client.
    /// Without a client, JSON with the web defaults of System.Text.Json (camelCase). In a trimmed
    /// or Native AOT app that reads only strings and bytes: deserialize <see cref="Body"/> with a
    /// source-generated context for other types.
    /// </summary>
    public T? Parse<T>() => (Codecs ?? MessageCodecs.Default).Deserialize<T>(this);

    /// <summary>True once the message is acked, nacked or rejected.</summary>
    public bool IsSettled => Volatile.Read(ref _settled) != 0;

    /// <summary>Acknowledges the message. Only the first ack, nack or reject is sent.</summary>
    public ValueTask AckAsync(CancellationToken cancellationToken = default) =>
        TrySettle()
            ? Channel.BasicAckAsync(DeliveryTag, false, cancellationToken)
            : ValueTask.CompletedTask;

    /// <summary>
    /// Rejects the message. Without requeue, the broker dead-letters or drops it.
    /// </summary>
    public ValueTask RejectAsync(
        bool requeue = false,
        CancellationToken cancellationToken = default
    ) =>
        TrySettle()
            ? Channel.BasicRejectAsync(DeliveryTag, requeue, cancellationToken)
            : ValueTask.CompletedTask;

    /// <summary>Negatively acknowledges the message, the same as reject.</summary>
    public ValueTask NackAsync(
        bool requeue = false,
        CancellationToken cancellationToken = default
    ) =>
        TrySettle()
            ? Channel.BasicNackAsync(DeliveryTag, false, requeue, cancellationToken)
            : ValueTask.CompletedTask;

    private bool TrySettle() => !NoAck && Interlocked.Exchange(ref _settled, 1) == 0;
}

/// <summary>
/// A mandatory message the broker could not route and sent back with basic.return.
/// </summary>
public sealed class ReturnedMessage
{
    internal ReturnedMessage(
        ushort replyCode,
        string replyText,
        string exchange,
        string routingKey,
        Properties properties,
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
    public Properties Properties { get; }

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

/// <summary>Result of queue.declare.</summary>
/// <param name="QueueName">The queue name. The broker assigns it when the request name is
/// empty.</param>
/// <param name="MessageCount">Number of ready messages.</param>
/// <param name="ConsumerCount">Number of active consumers.</param>
public readonly record struct QueueDeclareResult(
    string QueueName,
    uint MessageCount,
    uint ConsumerCount
);
